"""Look for one person in the raw files of all four stores. Read-only.

Every store function returns rows shaped {store, location, verdict, identifiers, note}. Verdicts:
found, expires (a log that removes itself later), gone, or unknown (could not be fully read).
"""

import gzip
import hashlib
import hmac
import json
import os
import re
import stat
import struct
import sys
import time
from pathlib import Path

import psycopg

from app import config, formats, lake

ROOT = Path("/raw")
UNREADABLE = (ValueError, IndexError, struct.error)
FIELDS = ("id", "full_name", "email", "phone")


# between two words of a name: spaces, line breaks (also as JSON writes them) or a no-break space
GAP = rb"(?:\s|\\[nrt]|\xc2\xa0|\\u00a0)+"


def count(data, term):
    words = term.split()
    return data.count(term) if len(words) == 1 else len(re.findall(GAP.join(map(re.escape, words)), data))


def hits(data, terms):
    """Which identifiers appear in `data`, ignoring case, and how often."""
    data = data.lower()
    return {f: n for f, t in terms.items() if (n := count(data, t))}


def searchable(value):
    """Other values can be stored in more than one way (É or é, \\" in JSON), so a miss would prove nothing."""
    return (bool(value) and len(value) > 3 and value.isascii() and value.isprintable()
            and not set('"\\') & set(value) and value == " ".join(value.split()))


def search_terms(person):
    return {f: person[f].lower().encode() for f in FIELDS if searchable(person.get(f))}


def row(store, location, verdict, identifiers=(), note=""):
    return {"store": store, "location": location, "verdict": verdict,
            "identifiers": sorted(identifiers), "note": note}


class Store:
    """Collects the rows of one store: a row per hit or problem, plus one for everything clean."""

    def __init__(self, name, terms):
        self.name, self.terms, self.rows, self.clean = name, terms, [], 0

    def add(self, location, parts, note="", terms=None, hit="found"):
        """Search each piece of `parts`. A decoder error makes the location `unknown`."""
        seen, problem = set(), ""
        try:
            for part in parts:
                seen |= hits(part, terms or self.terms).keys()
        except UNREADABLE as e:
            problem = str(e)
        if seen:
            self.rows.append(row(self.name, location, hit, seen, note))
        elif problem:
            self.rows.append(row(self.name, location, "unknown", note=f"not fully readable: {problem}"))
        else:
            self.clean += 1

    def done(self):
        return self.rows + [row(self.name, f"{self.clean} other locations", "gone")] if self.clean else self.rows


def files(*parts):
    """Every file, or an error: a file renamed meanwhile or a folder that will not open must not count as clean."""
    def fail(error):
        raise error

    everything = [Path(folder, name) for folder, _, names in os.walk(ROOT.joinpath(*parts), onerror=fail) for name in names]
    found = [f for f in sorted(everything) if stat.S_ISREG(f.stat().st_mode)]
    if not found:
        raise RuntimeError("no files to read")
    return [(str(f.relative_to(ROOT)), f) for f in found]


def scan_postgres(terms):
    store = Store("postgres", terms)
    with psycopg.connect(config.PG_DSN, autocommit=True) as conn:
        conn.execute("CHECKPOINT")  # otherwise recent changes are only in memory and the log
        # tables whose rows or statistics can hold customer text, and the side tables for their long values
        rels = conn.execute("""
            SELECT c.relname, pg_relation_filepath(c.oid), pg_relation_filepath(nullif(c.reltoastrelid, 0))
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE c.relkind = 'r' AND (n.nspname = 'public' OR c.relname LIKE 'pg_statistic%')""").fetchall()
    names = {f"postgres/{path}": name for name, path, _ in rels}
    toast = {f"postgres/{path}": name for name, _, path in rels if path}

    def parts(name, data):
        yield data
        yield from formats.pglz_values(data)
        if name in toast:
            yield from formats.toast_values(data)
        if name in names or name in toast:
            for _, free, _ in formats.pg_pages(data):
                if any(free):  # half-overwritten old rows: compressed text in them cannot be ruled out
                    raise ValueError("old bytes in free space")

    for name, path in files("postgres"):
        data = path.read_bytes()
        if "/pg_wal/" in name and len(path.name) == 24:
            # never `gone`: long values are split between records, so a miss proves nothing
            wal = formats.pg_wal(data)
            seen = set(hits(wal, terms))
            for value in formats.pglz_values(wal):
                seen |= hits(value, terms).keys()
            store.rows.append(row("postgres", name, "expires", seen,
                                  "write-ahead log: deleted once Postgres and Debezium have moved past it. No fixed date"))
            continue
        base = name.split(".")[0]  # big tables continue in <file>.1, .2, ...
        table = names.get(base) or (f"long values of {toast[base]}" if base in toast else "")
        store.add(name, parts(base, data), f"table {table}" if table else "")
    return store.done()


def scan_kafka(terms):
    store = Store("kafka", terms)

    def parts(name, data):
        yield data
        if ".log" in name:  # also .log.deleted and .log.cleaned
            formats.kafka_check(data)

    for name, path in files("kafka"):
        store.add(name, parts(path.name, path.read_bytes()))
    return store.done()


def scan_iceberg(terms):
    store = Store("iceberg", terms)
    current, known = set(), set()
    for table in lake.all_tables():
        current |= {t.file.file_path for t in table.scan().plan_files()}
        known |= set(table.inspect.all_files()["file_path"].to_pylist())
    # manifests keep only the first 16 characters of a value, and may change the last of those
    short = {f: t[:15] if len(t) > 16 else t for f, t in terms.items()}

    for name, path in files("seaweedfs"):
        data = path.read_bytes()
        if path.suffix != ".dat" or path.name.startswith("_meta"):
            store.add(name, [data] if path.suffix != ".dat" else (c for _, c in unzipped(data)))
            continue
        try:
            for file, content in formats.needles(data):
                try:
                    kind, text = formats.lake_file(content)
                except ValueError as e:
                    store.rows.append(row("iceberg", f"{name}:{file}", "unknown", note=f"not readable: {e}"))
                    continue
                url = file.replace("/buckets/", "s3://", 1)
                note = kind if kind != "parquet" else ("current data" if url in current else
                                                       "old snapshot" if url in known else
                                                       "no table points to it")
                store.add(f"{name}:{file}", [text], note, short if kind == "avro" else terms)
        except UNREADABLE as e:
            store.rows.append(row("iceberg", name, "unknown", note=f"not fully readable: {e}"))
    for name, path in files("catalog"):
        data = path.read_bytes()
        store.add(name, [data, *formats.pglz_values(data)], "catalog database")
    return store.done()


def unzipped(data):
    """SeaweedFS's own log of file names."""
    for name, content in formats.needles(data):
        yield name, gzip.decompress(content) if content[:2] == b"\x1f\x8b" else content


def scan_qdrant(terms):
    store = Store("qdrant", terms)

    def parts(path, data):
        yield data
        if path.parent.name == "payload_storage" and path.name.startswith("page_"):
            yield from formats.gridstore(data)

    for name, path in files("qdrant"):
        store.add(name, parts(path, path.read_bytes()))
    return store.done()


STORES = {"postgres": scan_postgres, "kafka": scan_kafka, "iceberg": scan_iceberg, "qdrant": scan_qdrant}


def scan_store(name, terms, tries=5):
    """A running store can replace a file while we read. It may only have been renamed, so start again."""
    for left in reversed(range(tries)):
        try:
            return STORES[name](terms)
        except FileNotFoundError:
            if not left:
                raise
            time.sleep(1)


def scan(person):
    """Scan for {field: value}. A field that cannot be searched is reported as `unknown`, never skipped quietly."""
    terms = search_terms(person)
    missing = [f for f in FIELDS if f not in terms]
    rows = []
    for name in STORES:
        try:
            rows += scan_store(name, terms)
        except Exception as e:  # any failure is a verdict, not a crash. The message may name the person.
            rows.append(row(name, "whole store", "unknown", note=f"scan failed: {type(e).__name__}"))
    if missing:
        rows.append(row("all", "whole scan", "unknown", missing, "no value that can be searched for"))
    return {"identifiers": {f: keyed_hash(t) for f, t in terms.items()}, "rows": rows}


def keyed_hash(value):
    return hmac.new(config.REPORT_KEY, value, hashlib.sha256).hexdigest()


def main():
    if len(sys.argv) != 2:
        sys.exit("usage: make scan ID=<customer>")
    with psycopg.connect(config.PG_DSN) as conn:
        found = conn.execute(f"SELECT {', '.join(FIELDS)} FROM customers WHERE id = %s", sys.argv[1:]).fetchone()
    report = scan(dict(zip(FIELDS, found)) if found else {"id": sys.argv[1]})
    for r in report["rows"]:
        print(f"{r['verdict']:<8} {r['store']:<9} {r['location']}  {','.join(r['identifiers'])}  {r['note']}")
    path = Path("reports") / f"scan-{keyed_hash(sys.argv[1].lower().encode())[:12]}.json"
    path.write_text(json.dumps(report, indent=1) + "\n")
    print(f"saved {path}")


if __name__ == "__main__":
    main()
