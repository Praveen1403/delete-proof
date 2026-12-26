import json

from app import index
from app.consumer import UNCHANGED, collapse, fill
from app.generate import generate
from app.index import split


def test_generated_data_is_fake_and_has_mentions():
    customers, tickets = generate()
    assert (len(customers), len(tickets)) == (200, 1000)
    for column in range(4):
        assert len({c[column] for c in customers}) == 200
    assert all(c[2].endswith("@example.com") and "-555-01" in c[3] for c in customers)
    assert {t[1] for t in tickets} == {c[0] for c in customers}
    names = {c[0]: c[1] for c in customers}
    mentions = [t for t in tickets if any(n in t[3] for cid, n in names.items() if cid != t[1])]
    assert len(mentions) == 125
    assert generate() == (customers, tickets)


def test_split_covers_every_word():
    words = [str(i) for i in range(250)]
    chunks = split(" ".join(words))
    assert {w for c in chunks for w in c.split()} == set(words)
    assert all(len(c.split()) <= 120 for c in chunks)
    assert split("short text") == ["short text"]


def test_collapse_keeps_last_change_and_treats_tombstone_as_delete():
    def message(i, op=None):
        value = None if op is None else json.dumps({"op": op, "after": None if op == "d" else {"id": i}})
        return "tickets", json.dumps({"id": i}), value

    changes = collapse([message(1, "c"), message(1, "d"), message(2), message(3, "r")])
    assert changes == {"customers": {}, "tickets": {1: None, 2: None, 3: {"id": 3}}}


def test_a_long_text_that_debezium_left_out_is_read_from_postgres():
    class Postgres:
        def execute(self, sql, args):
            self.found = {1: (1, "CUST-0001", "s", "the real text")}.get(args[0])
            return self

        def fetchone(self):
            return self.found

    def ticket(i, body):
        return {"id": i, "customer_id": "CUST-0001", "subject": "s", "body": body}

    changes = {"customers": {}, "tickets": {1: ticket(1, UNCHANGED), 2: ticket(2, UNCHANGED), 3: ticket(3, "new"), 4: None}}
    fill(Postgres(), changes)
    # 2 has been deleted since: its delete event is on the way
    assert changes["tickets"] == {1: ticket(1, "the real text"), 2: None, 3: ticket(3, "new"), 4: None}


def test_a_short_qdrant_copy_is_never_switched_to():
    class Count:
        def __init__(self, count):
            self.count = count

    class Qdrant:
        switched = False
        create_collection = create_payload_index = upsert = lambda *a, **k: None

        def scroll(self, *a, **k):
            return [], None

        def count(self, name):
            return Count(5 if name == "tickets" else 4)

        def update_collection_aliases(self, _):
            self.switched = True

    qdrant = Qdrant()
    try:
        index.rebuild(qdrant)
    except RuntimeError:
        pass
    else:
        raise AssertionError("no error")
    assert not qdrant.switched
