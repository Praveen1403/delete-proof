import json

from app.consumer import collapse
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
