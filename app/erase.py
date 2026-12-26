"""Erase one person from all four stores, then scan the raw files and write a report.

A dry run unless --confirm is given. Safe to stop at any moment and run again: the person's details are kept
in a job file until the scan is clean, because after the first delete no store can be asked for them.
"""

import json
import re
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, TopicPartition
from pyiceberg.expressions import EqualTo
from qdrant_client import models

from app import config, index, lake
from app.scan import FIELDS, STORES, keyed_hash, scan, scan_store, search_terms, searchable

JOBS, REPORTS = Path("/jobs"), Path("reports")
REDACTED = "[redacted]"


def log(text):
    print(f"{datetime.now():%H:%M:%S} {text}", flush=True)


def wait_until(test, what, seconds=300, pause=2):
    deadline = time.monotonic() + seconds
    while not test():
        if time.monotonic() > deadline:
            raise RuntimeError(f"gave up waiting: {what}")
        time.sleep(pause)


# --- who ---

def find_person(conn, customer_id):
    found = conn.execute(f"SELECT {', '.join(FIELDS)} FROM customers WHERE id = %s", [customer_id]).fetchone()
    return dict(zip(FIELDS, found)) if found else None


def pattern(value):
    """For Python and Postgres: the words of a value, with any space or line break between them."""
    return r"[\s\u00a0]+".join(map(re.escape, value.split()))


def refusal(conn, person):
    """Why this person cannot be erased safely, or None."""
    bad = [f for f in FIELDS if not searchable(person[f])]
    if bad:
        return f"cannot search for this value: {', '.join(bad)}"
    terms = [pattern(person[f]) for f in FIELDS]
    shared = conn.execute(f"""
        SELECT count(*) FROM customers, unnest(%s::text[]) term
        WHERE id <> %s AND concat_ws(E'\\x01', {', '.join(FIELDS)}) ~* term""",
                          [terms, person["id"]]).fetchone()[0]
    if shared:
        return "another customer's details contain one of these identifiers, so their data would be damaged"


def redact(text, person):
    # longest first, in case one identifier contains another
    terms = sorted((person[f] for f in FIELDS), key=len, reverse=True)
    return re.sub("|".join(map(pattern, terms)), REDACTED, text, flags=re.IGNORECASE)


def mentions(conn, person, lock=""):
    """Other people's tickets that contain one of the identifiers."""
    return conn.execute(f"""
        SELECT id, subject, body FROM tickets WHERE customer_id <> %s AND EXISTS (
            SELECT 1 FROM unnest(%s::text[]) term WHERE subject ~* term OR body ~* term) {lock}""",
                        [person["id"], [pattern(person[f]) for f in FIELDS]]).fetchall()


# --- delete ---

def delete(conn, job, save):
    """One transaction: redact mentions, then delete the tickets and the customer. Debezium passes it on."""
    person = job["person"]
    with conn.transaction():
        # blocks new tickets for this customer until the delete is done
        conn.execute("SELECT 1 FROM customers WHERE id = %s FOR UPDATE", [person["id"]])
        others = mentions(conn, person, "FOR UPDATE")  # or an edit made meanwhile would be lost
        for ticket, subject, body in others:
            conn.execute("UPDATE tickets SET subject = %s, body = %s WHERE id = %s",
                         [redact(subject, person), redact(body, person), ticket])
        own = conn.execute("DELETE FROM tickets WHERE customer_id = %s", [person["id"]]).rowcount
        if conn.execute("DELETE FROM customers WHERE id = %s", [person["id"]]).rowcount:
            job["tickets_deleted"], job["tickets_redacted"] = own, len(others)
        else:  # a rerun: keep the counts of the first run
            job["tickets_redacted"] += len(others)
        save()  # before the commit, so that a stop in between cannot lose the counts


def nudge(conn):
    """Write one unchanged row per table. Kafka and Debezium only let go of old data when new data arrives."""
    for table in lake.SCHEMAS:
        conn.execute(f"UPDATE {table} SET id = id WHERE id = (SELECT min(id) FROM {table})")


def lag():
    """Messages the consumer has not applied yet."""
    consumer = Consumer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "group.id": config.CONSUMER_GROUP})
    try:
        total = 0
        for p in consumer.committed([TopicPartition(t, 0) for t in config.TOPICS], timeout=20):
            low, high = consumer.get_watermark_offsets(p, timeout=20)
            total += high - max(p.offset, low)
        return total
    finally:
        consumer.close()


def wait_for_pipeline(conn):
    """Wait until every change made so far has reached Iceberg and Qdrant."""
    # before the nudge: with the consumer down, nudges would let Kafka drop a delete it has not applied
    wait_until(lambda: lag() == 0, "the consumer is behind. See `docker compose logs consumer`")
    here = conn.execute("SELECT pg_current_wal_lsn()").fetchone()[0]
    nudge(conn)
    wait_until(lambda: conn.execute("SELECT bool_and(confirmed_flush_lsn >= %s) FROM pg_replication_slots",
                                    [here]).fetchone()[0],
               "Debezium is behind. See `docker compose logs debezium`")
    wait_until(lambda: lag() == 0, "the consumer is behind. See `docker compose logs consumer`")


# --- clean up old copies ---

def clean_kafka(conn, terms):
    """Compaction skips the segment being written, and drops delete markers a minute after the values."""
    def clean():
        if all(r["verdict"] == "gone" for r in scan_store("kafka", terms)):
            return True
        if lag() == 0:
            nudge(conn)
        return False

    wait_until(clean, "Kafka still holds the person. New data may name them", seconds=900, pause=15)


def rewrite_postgres(conn):
    """New table and statistics files, without dead rows or old samples."""
    for table in lake.SCHEMAS:
        conn.execute(f"VACUUM FULL {table}")
    conn.execute("ANALYZE")  # new samples first, then drop the old ones
    conn.execute("VACUUM FULL pg_statistic")


def clean_postgres(conn):
    def log_dropped():
        nudge(conn)
        conn.execute("CHECKPOINT")
        return conn.execute("SELECT bool_and(restart_lsn >= %s) FROM pg_replication_slots", [end]).fetchone()[0]

    # twice: Postgres keeps dead statistics rows until Debezium has moved past them, so the first pass leaves
    # some, and the second copies them into the new log
    for _ in range(2):
        rewrite_postgres(conn)
        end = conn.execute("SELECT pg_switch_wal()").fetchone()[0]
        wait_until(log_dropped, "Debezium still needs the old write-ahead log", pause=5)
    rewrite_postgres(conn)  # the nudges left dead rows
    conn.execute("CHECKPOINT")


def trino(sql):
    request = urllib.request.Request(f"{config.TRINO}/v1/statement", sql.encode(), {"X-Trino-User": "erase"})
    while True:
        with urllib.request.urlopen(request, timeout=120) as reply:
            result = json.load(reply)
        if "error" in result:  # not the message: it could quote data
            raise RuntimeError(f"Trino failed: {result['error']['errorName']}")
        if "nextUri" not in result:
            return
        request = result["nextUri"]


def forget(person):
    """Normally there is nothing left to do. But if the consumer was down for long, Kafka may have dropped the
    delete before it was applied, and no new one will come."""
    tables, person_id = lake.tables(), person["id"]
    tables["customers"].delete(EqualTo("id", person_id))
    tables["tickets"].delete(EqualTo("customer_id", person_id))
    index.client().delete(config.COLLECTION, models.FilterSelector(filter=models.Filter(must=[
        models.FieldCondition(key="customer_id", match=models.MatchValue(value=person_id))])), wait=True)


def clean_iceberg(conn):
    for table in lake.SCHEMAS:
        for step in ("optimize_manifests",  # manifests keep the min and max values of files already removed
                     "expire_snapshots(retention_threshold => '0s')",
                     "remove_orphan_files(retention_threshold => '0s')"):
            trino(f"ALTER TABLE iceberg.{config.NAMESPACE}.{table} EXECUTE {step}")
    time.sleep(5)  # SeaweedFS marks the deleted files a few seconds later
    urllib.request.urlopen(f"{config.SEAWEED_MASTER}/vol/vacuum?garbageThreshold=0.00001", timeout=300).close()


def clean_qdrant(conn):
    index.rebuild(index.client())


def clean_up(conn, person):
    """Clean every store until a scan finds nothing, at most 3 times. Return the rows of the last scan."""
    for _ in range(3):
        log("clean kafka, about 3 minutes the first time")
        clean_kafka(conn, search_terms(person))
        wait_for_pipeline(conn)
        # the consumer takes the same lock: removing orphan files while it writes would delete its new files
        conn.execute("SELECT pg_advisory_lock(%s)", [config.WRITE_LOCK])
        try:
            forget(person)
            for clean in (clean_iceberg, clean_qdrant, clean_postgres):
                log(clean.__name__.replace("_", " "))
                clean(conn)
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", [config.WRITE_LOCK])
        log("scanning")
        rows = scan(person)["rows"]
        if is_clean(rows):
            break
        left = {f"{r['store']}: {r['note'] or r['verdict']}" for r in rows if not is_clean_row(r)}
        log(f"not clean yet ({'; '.join(sorted(left))})")
    return rows


# --- report ---

def is_clean_row(r):
    """A log that expires may stay, but only if the person was not seen in it."""
    return r["verdict"] == "gone" or r["verdict"] == "expires" and not r["identifiers"]


def is_clean(rows):
    """Clean means that every store was read and none holds the person."""
    return {r["store"] for r in rows} >= set(STORES) and all(map(is_clean_row, rows))


def markdown(report):
    def table(rows):
        return ["| Verdict | Store | Location | Identifiers | Note |", "|---|---|---|---|---|",
                *(f"| {r['verdict']} | {r['store']} | `{r['location']}` | {', '.join(r['identifiers'])} | {r['note']} |"
                  for r in rows)]

    return "\n".join([
        "# Erasure report", "",
        f"**{report['status']}**: customer `{report['identifiers']['id'][:12]}`, "
        f"{report['started']} to {report['finished']}.", "",
        "Technical evidence, not legal advice. People are named only by a keyed hash.", "",
        f"- Tickets deleted: {report['tickets_deleted']}",
        f"- Other people's tickets redacted: {report['tickets_redacted']}", "",
        "## After", "", *table(report["after"]), "", "## Before", "", *table(report["before"]), ""])


def write(path, text):
    """Replace the file in one step, so a stop never leaves half a file."""
    part = path.with_name(path.name + ".part")
    part.touch(mode=0o600)
    part.write_text(text)
    part.replace(path)


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def erase(conn, customer_id, confirm=False):
    """Return True when the person is erased, or when a dry run is done."""
    key = keyed_hash(customer_id.lower().encode())
    job_file, report_file = JOBS / f"{key}.json", REPORTS / f"erase-{key[:12]}.json"
    if job_file.exists():
        log("continuing an unfinished erase")
        job = json.loads(job_file.read_text())
    else:
        person = find_person(conn, customer_id)
        if not person:
            log(f"no such customer. Already erased? See {report_file}" if report_file.exists() else "no such customer")
            return report_file.exists() and json.loads(report_file.read_text())["status"] == "complete"
        if reason := refusal(conn, person):
            log(f"refused: {reason}")
            return False
        job = {"person": person, "started": now(), "before": scan(person)["rows"],
               "tickets_deleted": 0, "tickets_redacted": 0}
    person = job["person"]
    if not confirm:
        own = conn.execute("SELECT count(*) FROM tickets WHERE customer_id = %s", [person["id"]]).fetchone()[0]
        for r in job["before"]:
            print(f"{r['verdict']:<8} {r['store']:<9} {r['location']}  {','.join(r['identifiers'])}  {r['note']}")
        log(f"dry run, nothing changed. Would delete 1 customer and {own} tickets, "
            f"and redact {len(mentions(conn, person))} tickets of other people. Add CONFIRM=1 to do it.")
        return True

    def save():
        write(job_file, json.dumps(job))

    save()
    delete(conn, job, save)
    log(f"deleted {job['tickets_deleted']} tickets, redacted {job['tickets_redacted']}")
    wait_for_pipeline(conn)
    rows = clean_up(conn, person)

    report = {"status": "complete" if is_clean(rows) else "incomplete", "started": job["started"], "finished": now(),
              "identifiers": {f: keyed_hash(t) for f, t in search_terms(person).items()},
              "tickets_deleted": job["tickets_deleted"], "tickets_redacted": job["tickets_redacted"],
              "before": job["before"], "after": rows}
    write(report_file.with_suffix(".md"), markdown(report))
    write(report_file, json.dumps(report, indent=1) + "\n")
    for r in rows:
        print(f"{r['verdict']:<8} {r['store']:<9} {r['location']}  {','.join(r['identifiers'])}  {r['note']}")
    log(f"{report['status']}. Saved {report_file} and .md")
    if report["status"] == "complete":
        job_file.unlink()
        return True
    log("run it again to continue")
    return False


def main():
    args = [a for a in sys.argv[1:] if a != "--confirm"]
    if len(args) != 1:
        sys.exit("usage: make erase ID=<customer> [CONFIRM=1]")
    # autocommit: a long open transaction would stop the clean-up
    with psycopg.connect(config.PG_DSN, autocommit=True) as conn:
        if not conn.execute("SELECT pg_try_advisory_lock(%s)", [config.ERASE_LOCK]).fetchone()[0]:
            sys.exit("another erase is running")
        try:
            done = erase(conn, args[0], confirm="--confirm" in sys.argv)
        except RuntimeError as e:
            sys.exit(f"stopped: {e}. Run it again to continue")
    sys.exit(0 if done else 1)


if __name__ == "__main__":
    main()
