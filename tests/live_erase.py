"""Stop an erase at every step, rerun it, and end with a clean scan each time.

Needs the running stack: `make test-erase`. Erases one real (fake) customer, so `make eval` scores change after it.
On the way it also has: a ticket too long for Debezium to repeat, a name cut by a line break, and a delete that the
consumer never saw.
"""

import json
import secrets
import sys

import psycopg
import pyarrow as pa
from qdrant_client import QdrantClient

from app import config, erase, index, lake


class Stopped(BaseException):
    """Like a kill: nothing in the code catches it."""


def stop_at(owner, name, when, call=1):
    """Replace owner.name so that its `call`-th use stops the run, before or after doing its work."""
    real, count = getattr(owner, name), [0]

    def wrapper(*args, **kwargs):
        count[0] += 1
        if count[0] == call and when == "before":
            raise Stopped
        result = real(*args, **kwargs)
        if count[0] == call and when == "after":
            raise Stopped
        return result

    setattr(owner, name, wrapper)
    return lambda: setattr(owner, name, real)


STOPS = [(erase, "write", "after", 1), (erase, "write", "after", 2),  # 2: just before the commit
         (erase, "wait_for_pipeline", "before", 1), (erase, "wait_for_pipeline", "after", 1),
         (erase, "clean_kafka", "after", 1), (erase, "trino", "after", 1), (erase, "trino", "after", 5),
         (index, "_point_alias", "before", 1), (index, "_point_alias", "after", 1),
         (QdrantClient, "delete_collection", "after", 1),
         (erase, "clean_postgres", "before", 1), (erase, "scan", "after", 1),
         (erase, "write", "after", 3)]  # 3: one report file written, the other not


def connect():
    return psycopg.connect(config.PG_DSN, autocommit=True)


def body(conn, ticket):
    return conn.execute("SELECT body FROM tickets WHERE id = %s", [ticket]).fetchone()[0]


def set_body(conn, ticket, text):
    conn.execute("UPDATE tickets SET body = %s WHERE id = %s", [text, ticket])


def bring_back(person):
    """As if Kafka had dropped the delete before the consumer read it."""
    lake.tables()["customers"].append(pa.Table.from_pylist([person], schema=lake.SCHEMAS["customers"]))


def main(customer):
    with connect() as conn:
        person = erase.find_person(conn, customer)
        assert erase.refusal(conn, person) is None
        with conn.transaction(force_rollback=True):
            conn.execute("INSERT INTO customers VALUES ('CUST-9999', %s, 'x@example.com', '+1-999')", [person["full_name"].replace(" ", "\n")])
            assert "another customer" in erase.refusal(conn, person)
        # `nudge` updates the first ticket without touching its text
        first, last = conn.execute("SELECT min(id), max(id) FROM tickets").fetchone()
        assert not conn.execute("SELECT 1 FROM tickets WHERE id IN (%s, %s) AND customer_id = %s", [first, last, customer]).fetchone()
        before = {t: body(conn, t) for t in (first, last)}
        long = " ".join(secrets.token_hex(8) for _ in range(1200))
        set_body(conn, first, long)
        set_body(conn, last, f"Please ask {person['full_name'].replace(' ', chr(10))} about this.")
        tickets = conn.execute("SELECT count(*) FROM tickets WHERE customer_id = %s", [customer]).fetchone()[0]
        named = len(erase.mentions(conn, person))
    for owner, name, when, call in STOPS:
        restore = stop_at(owner, name, when, call)
        try:
            with connect() as conn:
                erase.erase(conn, customer, confirm=True)
            sys.exit(f"FAIL: never stopped at {name} {call}")
        except Stopped:
            print(f"--- stopped {when} {name} {call}", flush=True)
            if (name, when) == ("wait_for_pipeline", "after"):
                bring_back(person)
        finally:
            restore()
    with connect() as conn:
        assert erase.erase(conn, customer, confirm=True)
        left = conn.execute("SELECT count(*) FROM tickets").fetchone()[0]
        assert body(conn, last) == "Please ask [redacted] about this."
        kept = {r["id"]: r["body"] for r in lake.tables()["tickets"].scan().to_arrow().to_pylist()}
        assert kept[first] == long and kept == dict(conn.execute("SELECT id, body FROM tickets").fetchall()), "Iceberg differs"
        for ticket, text in before.items():
            set_body(conn, ticket, text)
    [path] = erase.REPORTS.glob(f"erase-{erase.keyed_hash(customer.lower().encode())[:12]}.json")
    report = json.loads(path.read_text())
    assert (report["tickets_deleted"], report["tickets_redacted"]) == (tickets, named), report
    assert any(r["verdict"] == "found" for r in report["before"])
    assert not [r for r in report["after"] if r["identifiers"]], "still in a log"
    assert erase.is_clean(report["after"]) and not list(erase.JOBS.iterdir())
    # not the erased person's copy alone: everyone else must still be there
    chunks = index.client().scroll(config.COLLECTION, limit=10000, with_payload=True)[0]
    assert not any("unavailable_value" in p.payload["text"] for p in chunks)
    assert len({p.payload["ticket_id"] for p in chunks}) == left
    print("PASS")


if __name__ == "__main__":
    main(sys.argv[1])
