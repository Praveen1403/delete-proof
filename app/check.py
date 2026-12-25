"""Phase 1 "Done when": Postgres and Iceberg counts match and every ticket has a Qdrant chunk."""

import sys
import time

import psycopg

from app import config, index, lake


def snapshot():
    with psycopg.connect(config.PG_DSN) as conn:
        pg = {t: conn.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in lake.SCHEMAS}
        ids = {row[0] for row in conn.execute("SELECT id FROM tickets")}
    iceberg = {name: t.scan().count() for name, t in lake.tables().items()}
    qdrant, indexed, offset = index.client(), set(), None
    while True:
        points, offset = qdrant.scroll(config.COLLECTION, limit=1000, offset=offset,
                                       with_payload=["ticket_id"])
        indexed |= {p.payload["ticket_id"] for p in points}
        if offset is None:
            break
    return pg, iceberg, ids - indexed


def main(wait=300):
    deadline = time.monotonic() + wait
    while True:
        try:
            pg, iceberg, missing = snapshot()
            done = pg == iceberg and all(pg.values()) and not missing
        except Exception:
            # right after `make up` the consumer may still be creating the tables
            if time.monotonic() > deadline:
                raise
            done = False
        if done or time.monotonic() > deadline:
            break
        time.sleep(3)
    for t in pg:
        print(f"{t}: postgres={pg[t]} iceberg={iceberg[t]}")
    print(f"tickets without a Qdrant chunk: {len(missing)}")
    print("PASS" if done else "FAIL")
    sys.exit(0 if done else 1)


if __name__ == "__main__":
    main()
