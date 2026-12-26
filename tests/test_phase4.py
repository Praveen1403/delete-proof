import json
from contextlib import nullcontext

import pytest

from app import erase, scan

PERSON = {"id": "CUST-0001", "full_name": "Juniper Exemplar", "email": "juniper.exemplar@example.com",
          "phone": "+1-200-555-0100"}


def test_redact_removes_every_identifier_in_any_case():
    text = "JUNIPER exemplar (cust-0001), Juniper.Exemplar@example.com, +1-200-555-0100. Juniper called."
    assert erase.redact(text, PERSON) == "[redacted] ([redacted]), [redacted], [redacted]. Juniper called."


def test_redact_a_name_across_a_line_break():
    assert erase.redact("Ask Juniper\nExemplar or JUNIPER \u00a0 Exemplar.", PERSON) == "Ask [redacted] or [redacted]."


def test_values_a_raw_scan_could_miss_are_unknown():
    for value in ("Élodie Exemplar", 'Juniper "June" Exemplar', "back\\slash", "tab\there", "", None, "Al",
                  "Juniper Exemplar ", " Juniper", "Juniper  Exemplar"):
        assert not scan.searchable(value)
    assert scan.searchable("Mary O'Fakewell")


def row(store, verdict):
    return scan.row(store, "somewhere", verdict)


def test_clean_needs_every_store():
    rows = [row(s, "gone") for s in scan.STORES]
    assert erase.is_clean(rows) and erase.is_clean(rows + [row("postgres", "expires")])
    assert not erase.is_clean(rows[1:])
    assert not erase.is_clean(rows + [row("kafka", "found")])
    assert not erase.is_clean(rows + [row("qdrant", "unknown")])
    # still readable in the Postgres log: not erased yet
    assert not erase.is_clean(rows + [scan.row("postgres", "somewhere", "expires", ["email"])])


def test_clean_up_waits_locks_and_removes_the_person_directly(monkeypatch):
    done = []

    class Conn:
        def execute(self, sql, args=()):
            done.append(sql.split("(")[0].removeprefix("SELECT "))

    monkeypatch.setattr(erase, "log", lambda text: None)
    for name in ("clean_kafka", "wait_for_pipeline", "forget", "clean_iceberg", "clean_qdrant", "clean_postgres"):
        monkeypatch.setattr(erase, name, lambda *a, name=name: done.append(name))
    monkeypatch.setattr(erase, "scan", lambda person: {"rows": [row(s, "gone") for s in scan.STORES]})
    erase.clean_up(Conn(), PERSON)
    assert done == ["clean_kafka", "wait_for_pipeline", "pg_advisory_lock", "forget", "clean_iceberg", "clean_qdrant",
                    "clean_postgres", "pg_advisory_unlock"]


def test_no_nudge_while_the_consumer_is_behind(monkeypatch):
    done, lags = [], iter([5, 0, 0])

    class Conn:
        execute = lambda self, *a: self
        fetchone = lambda self: (True,)

    monkeypatch.setattr(erase, "lag", lambda: done.append("lag") or next(lags))
    monkeypatch.setattr(erase, "nudge", lambda conn: done.append("nudge"))
    monkeypatch.setattr(erase.time, "sleep", lambda s: None)
    erase.wait_for_pipeline(Conn())
    assert done == ["lag", "lag", "nudge", "lag"]


def test_a_file_that_vanishes_restarts_the_store(monkeypatch):
    calls = []

    def moving(terms):
        calls.append(1)
        if len(calls) < 3:
            raise FileNotFoundError
        return [row("kafka", "gone")]

    monkeypatch.setattr(scan.time, "sleep", lambda s: None)
    monkeypatch.setattr(scan, "STORES", {"kafka": moving})
    assert scan.scan_store("kafka", {})[0]["verdict"] == "gone" and len(calls) == 3
    with pytest.raises(FileNotFoundError):
        calls.clear()
        scan.scan_store("kafka", {}, tries=2)


class Database:
    """Just enough of a connection for erase(): one customer with 2 tickets, named in 1 other ticket."""

    def __init__(self):
        self.customer, self.tickets, self.other = True, 2, "Juniper Exemplar was here"

    def transaction(self):
        return nullcontext()

    def execute(self, sql, args=()):
        self.rows, self.rowcount = [], 0
        if sql.startswith("DELETE FROM tickets"):
            self.rowcount, self.tickets = self.tickets, 0
        elif sql.startswith("DELETE FROM customers"):
            self.rowcount, self.customer = int(self.customer), False
        elif sql.startswith("UPDATE tickets"):
            self.other = args[1]
        elif "SELECT id, subject, body" in sql:
            self.rows = [(9, "s", self.other)] if "Juniper" in self.other else []
        elif "FROM customers WHERE id" in sql and self.customer:
            self.rows = [tuple(PERSON.values())]
        elif "count(*)" in sql:
            self.rows = [(0 if "unnest" in sql else self.tickets,)]
        return self

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


@pytest.fixture
def world(tmp_path, monkeypatch):
    monkeypatch.setattr(erase, "JOBS", tmp_path / "jobs")
    monkeypatch.setattr(erase, "REPORTS", tmp_path / "reports")
    (tmp_path / "jobs").mkdir()
    (tmp_path / "reports").mkdir()
    monkeypatch.setattr(erase, "wait_for_pipeline", lambda conn: None)
    monkeypatch.setattr(erase, "scan", lambda person: {"rows": [row("postgres", "found")]})
    monkeypatch.setattr(erase, "clean_up", lambda conn, person: [row(s, "gone") for s in scan.STORES])
    return tmp_path


def test_dry_run_changes_nothing(world):
    db = Database()
    assert erase.erase(db, "CUST-0001")
    assert db.customer and db.tickets == 2 and "Juniper" in db.other
    assert not [f for f in world.rglob("*") if f.is_file()]


def test_a_stopped_run_continues_and_reports_the_same(world, monkeypatch):
    def stop(*_):
        raise KeyboardInterrupt

    db, good = Database(), erase.clean_up
    monkeypatch.setattr(erase, "clean_up", stop)
    with pytest.raises(KeyboardInterrupt):
        erase.erase(db, "CUST-0001", confirm=True)
    assert not db.customer and list((world / "jobs").iterdir()) and not list((world / "reports").iterdir())
    monkeypatch.setattr(erase, "clean_up", good)
    assert erase.erase(db, "CUST-0001", confirm=True)
    assert not list((world / "jobs").iterdir())
    [report] = [json.loads(f.read_text()) for f in (world / "reports").glob("*.json")]
    assert (report["status"], report["tickets_deleted"], report["tickets_redacted"]) == ("complete", 2, 1)
    text = "".join(f.read_text() for f in (world / "reports").iterdir()).lower()
    assert not any(v.lower() in text for v in PERSON.values())
    assert erase.erase(db, "CUST-0001", confirm=True)  # a second run has nothing to do


def test_an_unclean_scan_is_incomplete_and_keeps_the_job(world, monkeypatch):
    monkeypatch.setattr(erase, "clean_up", lambda conn, person: [row("kafka", "unknown")])
    assert not erase.erase(Database(), "CUST-0001", confirm=True)
    assert list((world / "jobs").iterdir())
    [report] = [json.loads(f.read_text()) for f in (world / "reports").glob("*.json")]
    assert report["status"] == "incomplete"
