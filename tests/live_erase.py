"""Phase 4 "Done when": stop an erase at every step, rerun it, and end with a clean scan each time.

Needs the running stack: `make test-erase`. Erases one real (fake) customer, so `make eval` scores change after it.
"""

import json
import sys

import psycopg
from qdrant_client import QdrantClient

from app import config, erase, index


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


def main(customer):
    with connect() as conn:
        person = erase.find_person(conn, customer)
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
        finally:
            restore()
    with connect() as conn:
        assert erase.erase(conn, customer, confirm=True)
        left = conn.execute("SELECT count(*) FROM tickets").fetchone()[0]
    [path] = erase.REPORTS.glob(f"erase-{erase.keyed_hash(customer.lower().encode())[:12]}.json")
    report = json.loads(path.read_text())
    assert (report["tickets_deleted"], report["tickets_redacted"]) == (tickets, named), report
    assert any(r["verdict"] == "found" for r in report["before"])
    assert not [r for r in report["after"] if r["identifiers"]], "still in a log"
    assert erase.is_clean(report["after"]) and not list(erase.JOBS.iterdir())
    # not the erased person's copy alone: everyone else must still be there
    chunks = index.client().scroll(config.COLLECTION, limit=10000, with_payload=["ticket_id"])[0]
    assert len({p.payload["ticket_id"] for p in chunks}) == left
    print("PASS")


if __name__ == "__main__":
    main(sys.argv[1])
