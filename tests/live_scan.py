"""Plant a person in each store, an old snapshot and an orphan file; find all six.

Needs the running stack: `make test-live`. Four of the six are deleted the normal way before the scan.
"""

import json
import time
import uuid

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from pyarrow.fs import S3FileSystem
from qdrant_client import models

from app import config, index, lake
from app.erase import rewrite_postgres
from app.scan import FIELDS, scan

NAME = "scan_plant"  # not in Debezium's table list, so a plant stays in the one store it was put in


def person():
    # new every run: old plants can stay in the raw files and would make a rerun pass by mistake
    tag = uuid.uuid4().hex[:10]
    return {"id": f"PLANT-{tag}", "full_name": f"Plant {tag[::-1]}",
            "email": f"p{tag}@example.com", "phone": f"+1-555-{int(tag, 16) % 10**9:09d}"}


def schema():
    return pa.schema([(f, pa.string()) for f in FIELDS])


def plant_postgres(p):
    with psycopg.connect(config.PG_DSN) as conn:
        conn.execute(f"CREATE TABLE {NAME} (id text, full_name text, email text, phone text)")
        conn.execute(f"INSERT INTO {NAME} VALUES (%s, %s, %s, %s)", list(p.values()))
    with psycopg.connect(config.PG_DSN) as conn:
        conn.execute(f"DELETE FROM {NAME}")


def plant_kafka(p):
    admin = AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP})
    admin.create_topics([NewTopic(NAME, 1, 1, config={"cleanup.policy": "compact"})])[NAME].result(30)
    producer = Producer({"bootstrap.servers": config.KAFKA_BOOTSTRAP})
    producer.produce(NAME, key="1", value=json.dumps(p))
    producer.produce(NAME, key="1", value=None)
    assert producer.flush(30) == 0


def plant_qdrant(p):
    qdrant = index.client()
    qdrant.create_collection(NAME, vectors_config=models.VectorParams(size=2, distance=models.Distance.COSINE))
    qdrant.upsert(NAME, [models.PointStruct(id=1, vector=[1, 0], payload=p)], wait=True)
    time.sleep(8)  # Qdrant writes payloads to disk every 5 seconds
    qdrant.delete(NAME, models.PointIdsList(points=[1]), wait=True)


def plant_iceberg(current, old, orphan):
    table = lake.catalog().create_table(f"{config.NAMESPACE}.{NAME}", schema())
    table.append(pa.Table.from_pylist([old], schema=schema()))
    table.delete(f"id = '{old['id']}'")
    table.append(pa.Table.from_pylist([current], schema=schema()))
    s3 = S3FileSystem(endpoint_override=config.S3_ENDPOINT, access_key=config.S3_KEY,
                      secret_key=config.S3_SECRET, region="local")
    pq.write_table(pa.Table.from_pylist([orphan], schema=schema()),
                   f"{table.location().removeprefix('s3://')}/data/orphan.parquet", filesystem=s3, compression="zstd")


def clean_up():
    def quietly(step):
        try:
            step()
        except Exception as e:
            print("clean-up:", type(e).__name__)

    def drop_postgres():
        with psycopg.connect(config.PG_DSN) as conn:
            conn.execute(f"DROP TABLE IF EXISTS {NAME}")

    def drop_iceberg():
        if lake.catalog().table_exists(f"{config.NAMESPACE}.{NAME}"):
            lake.catalog().purge_table(f"{config.NAMESPACE}.{NAME}")

    quietly(drop_postgres)
    admin = AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP})
    quietly(lambda: admin.delete_topics([NAME])[NAME].result(30))
    quietly(lambda: index.client().delete_collection(NAME))
    quietly(drop_iceberg)


def main():
    people = {k: person() for k in ("postgres", "kafka", "qdrant", "iceberg", "old snapshot", "orphan file", "nobody")}
    # where each one must turn up: (store, text in the location or note)
    expected = {"postgres": ("postgres", f"table {NAME}"), "kafka": ("kafka", NAME),
                "qdrant": ("qdrant", "payload_storage"), "iceberg": ("iceberg", "current data"),
                "old snapshot": ("iceberg", "old snapshot"), "orphan file": ("iceberg", "no table points to it")}
    with psycopg.connect(config.PG_DSN, autocommit=True) as conn:
        rewrite_postgres(conn)  # half-overwritten rows from earlier updates are `unknown`, and not what this tests
    try:
        plant_postgres(people["postgres"])
        plant_kafka(people["kafka"])
        plant_iceberg(people["iceberg"], people["old snapshot"], people["orphan file"])
        plant_qdrant(people["qdrant"])
        failed = 0
        for name, p in people.items():
            report = scan(p)
            found = [r for r in report["rows"] if r["verdict"] == "found"]
            unknown = [r for r in report["rows"] if r["verdict"] == "unknown"]
            if name == "nobody":
                ok = not found
            else:
                store, text = expected[name]
                ok = {r["store"] for r in found} == {store} and any(
                    text in r["location"] + r["note"] and r["identifiers"] == sorted(FIELDS) for r in found)
            leaked = any(v.lower() in json.dumps(report).lower() for v in p.values())
            ok = ok and not leaked and not unknown
            failed += not ok
            print("PASS" if ok else "FAIL", name, [(r["store"], r["note"]) for r in found], unknown, flush=True)
    finally:
        clean_up()
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
