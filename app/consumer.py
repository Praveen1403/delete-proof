"""Copy Debezium change events from Kafka into Iceberg and Qdrant."""

import json

import psycopg
import pyarrow as pa
from confluent_kafka import Consumer, KafkaException
from pyiceberg.expressions import In

from app import config, index, lake


def collapse(messages):
    """Reduce (table, key, value) messages to {table: {id: row or None}}; the last one wins."""
    changes = {name: {} for name in config.TOPICS.values()}
    for table, key, value in messages:
        event = json.loads(value) if value is not None else None
        # a tombstone counts as a delete: compaction may have removed the "d" event before it
        row = None if event is None or event["op"] == "d" else event["after"]
        changes[table][json.loads(key)["id"]] = row
    return changes


def write(tables, qdrant, changes):
    # both writes are idempotent, so replaying a batch after a crash is safe
    for name, rows in changes.items():
        upserts = [r for r in rows.values() if r is not None]
        deletes = [k for k, r in rows.items() if r is None]
        if deletes:
            tables[name].delete(In("id", deletes))
        if upserts:
            tables[name].upsert(pa.Table.from_pylist(upserts, schema=lake.SCHEMAS[name]), join_cols=["id"])
        if name == "tickets":
            index.apply(qdrant, upserts, deletes)


def main():
    lake.setup()
    tables, qdrant = lake.tables(), index.client()
    consumer = Consumer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "group.id": config.CONSUMER_GROUP,
                         "auto.offset.reset": "earliest", "enable.auto.commit": False,
                         # embedding a large batch can be slow on a busy Mac
                         "max.poll.interval.ms": 900000})
    consumer.subscribe(list(config.TOPICS))
    print("consumer ready")
    while True:
        messages = consumer.consume(500, timeout=2)
        if not messages:
            continue
        for m in messages:
            if m.error():
                # crash and let compose restart us: nothing is committed yet
                raise KafkaException(m.error())
        with psycopg.connect(config.PG_DSN, autocommit=True) as conn:
            conn.execute("SELECT pg_advisory_lock(%s)", [config.WRITE_LOCK])  # closing the connection releases it
            write(tables, qdrant, collapse((config.TOPICS[m.topic()], m.key(), m.value()) for m in messages))
        consumer.commit(asynchronous=False)
        print(f"applied {len(messages)} messages")


if __name__ == "__main__":
    main()
