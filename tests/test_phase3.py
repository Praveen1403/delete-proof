import gzip
import io
import struct

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from app import formats, scan

NAME = b"Juniper Exemplar"
TEXT = b'{"text": "' + NAME + b" wrote in. Regards, " + NAME + b" " + b"x" * 400 + b" " + NAME + b'"}'


def lz4_payload():
    return struct.pack("<I", len(TEXT)) + pa.Codec("lz4_raw").compress(TEXT, asbytes=True)


def test_gridstore_reads_compressed_payloads_and_rejects_leftovers():
    value = lz4_payload()
    page = value.ljust(256, b"\0") + b"\0" * 256 + value.ljust(256, b"\0")
    assert value.count(NAME) < TEXT.count(NAME)  # a plain search misses some
    assert list(formats.gridstore(page)) == [TEXT, TEXT]
    # a newer, shorter value written over the start leaves the old tail behind
    with pytest.raises(ValueError):
        list(formats.gridstore(b"\0" * 128 + b"\7" * 100 + b"\0" * 28))


def test_pglz():
    # 8 literals, then one back reference that repeats them
    data = b"\x00Juniper " + b"\x01" + bytes([5, 8])
    assert formats.pglz(data, 16) == b"Juniper Juniper "
    whole = struct.pack("<II", (len(data) + 8) << 2 | 2, 16) + data
    assert list(formats.pglz_values(b"\1\1\1" + whole + b"\0" * 9)) == [b"Juniper Juniper "]
    for bad in (data[:-1], data + b"\0"):
        with pytest.raises(ValueError):
            formats.pglz(bad, 16)


def needle(content, deleted=False):
    body = b"" if deleted else struct.pack(">I", len(content)) + content + b"\0" * 5
    entry = struct.pack(">IQi", 1, 2, len(body)) + body + b"\0" * 12
    return entry + b"\0" * (8 - len(entry) % 8)


def test_needles_include_deleted_files_and_reject_a_cut_volume():
    volume = b"\3" + b"\0" * 7 + needle(b"first") + needle(b"", deleted=True) + needle(b"second")
    assert [c for _, c in formats.needles(volume)] == [b"first", b"second"]
    with pytest.raises(ValueError):
        list(formats.needles(volume[:-20]))


def test_lake_file():
    buffer = io.BytesIO()
    pq.write_table(pa.table({"n": [NAME.decode()] * 3}), buffer, compression="zstd", write_statistics=False)
    assert NAME in formats.lake_file(buffer.getvalue())[1]
    assert formats.lake_file(gzip.compress(b"{}")) == ("text", b"{}")
    for bad in (buffer.getvalue()[:-9], b"\xff\xfe\x00", b"Obj\x01broken"):
        with pytest.raises(ValueError):
            formats.lake_file(bad)


def test_wal_value_cut_by_a_page_header():
    page = b"\0\0\0\0" + b"\0" * 20
    wal = page + (b"." * (8192 - 24 - 5) + NAME[:5]) + page + NAME[5:].ljust(8168, b".")
    assert NAME not in wal and NAME in formats.pg_wal(wal)


def test_compressed_kafka_batch_is_rejected():
    batch = bytearray(61)
    struct.pack_into(">i", batch, 8, 49)
    batch[16] = 2
    formats.kafka_check(bytes(batch))
    batch[22] = 4  # zstd
    with pytest.raises(ValueError):
        formats.kafka_check(bytes(batch))


def test_a_name_is_found_however_its_words_are_spaced():
    terms = {"full_name": b"juniper exemplar"}
    for text in (b"Juniper Exemplar", b"Juniper\nExemplar", b"juniper  EXEMPLAR", b'{"body": "Juniper\\nExemplar"}',
                 b"Juniper\\r\\nExemplar", "Juniper\u00a0Exemplar".encode()):
        assert scan.hits(text, terms) == {"full_name": 1}, text
    assert not scan.hits(b"JuniperExemplar, Juniper and Exemplar", terms)


@pytest.fixture
def raw(tmp_path, monkeypatch):
    """Writes files where the scan looks for them."""
    monkeypatch.setattr(scan, "ROOT", tmp_path)

    def write(name, content):
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_bytes(content)
    return write


TERMS = {"full_name": NAME.lower()}


def verdicts(rows):
    return {r["location"]: r["verdict"] for r in rows if r["verdict"] != "gone"}


def test_qdrant_payloads_are_decoded(raw):
    text = b'{"text": "Juniper Juniper Juniper Juniper ' + b"x" * 300 + b'"}'
    raw("qdrant/a/payload_storage/page_0.dat", struct.pack("<I", len(text)) + pa.Codec("lz4_raw").compress(text, asbytes=True))
    raw("qdrant/other", b"nothing")
    terms = {"full_name": b"juniper juniper juniper juniper"}
    assert not scan.hits((scan.ROOT / "qdrant/a/payload_storage/page_0.dat").read_bytes(), terms)
    assert verdicts(scan.scan_qdrant(terms)) == {"qdrant/a/payload_storage/page_0.dat": "found"}


def test_iceberg_files_inside_a_volume_are_searched(raw, monkeypatch):
    monkeypatch.setattr(scan.lake, "all_tables", lambda: [])
    buffer = io.BytesIO()
    pq.write_table(pa.table({"n": ["Juniper " * 40]}), buffer, compression="zstd", write_statistics=False, store_schema=False)
    terms = {"full_name": b"juniper juniper juniper juniper"}
    assert not scan.hits(buffer.getvalue(), terms)
    raw("seaweedfs/1.dat", b"\3" + b"\0" * 7 + needle(buffer.getvalue()) + needle(b"\xff\xfe\x00"))
    raw("catalog/x", b"nothing")
    assert sorted(verdicts(scan.scan_iceberg(terms)).values()) == ["found", "unknown"]


def test_a_compressed_kafka_log_is_unknown(raw):
    batch = bytearray(61)
    struct.pack_into(">i", batch, 8, 49)
    batch[16], batch[22] = 2, 4
    raw("kafka/t-0/0.log", bytes(batch))
    assert verdicts(scan.scan_kafka(TERMS)) == {"kafka/t-0/0.log": "unknown"}


def pg_page(*rows, free=b""):
    """One 8 kB table page: header, item list, free space, rows from the end."""
    items, body, end = b"", b"", 8192
    for r in rows:
        end -= len(r)
        items += struct.pack("<I", end | 1 << 15 | len(r) << 17)
        body = r + body
    lower = 24 + len(items)
    return (b"\0" * 12 + struct.pack("<HH", lower, end) + b"\0" * 8 + items + free).ljust(end, b"\0") + body


def test_postgres_long_values_and_old_bytes(raw, monkeypatch):
    class Database:
        rows = [("tickets", "base/1/10", "base/1/11")]
        execute = lambda self, sql: self
        fetchall = lambda self: self.rows
        __enter__ = lambda self: self
        __exit__ = lambda *a: None

    monkeypatch.setattr(scan.psycopg, "connect", lambda *a, **k: Database())
    # decoded: "Juniper Juniper ". The raw bytes hold the word only once
    value = struct.pack("<I", 16) + b"\x00Juniper " + b"\x01" + bytes([5, 8])
    long = b"\0" * 22 + b"\x18\0" + struct.pack("<II", 1, 0) + bytes([(len(value) + 1) << 1 | 1]) + value
    raw("postgres/base/1/11", pg_page(long))
    raw("postgres/base/1/10", pg_page(b"row"))
    terms = {"full_name": b"juniper juniper"}
    assert verdicts(scan.scan_postgres(terms)) == {"postgres/base/1/11": "found"}
    raw("postgres/base/1/10", pg_page(b"row", free=b"old"))
    assert verdicts(scan.scan_postgres(terms))["postgres/base/1/10"] == "unknown"


def test_a_file_renamed_while_listing_is_not_skipped(raw, monkeypatch):
    raw("kafka/a.log", NAME)
    raw("kafka/b", b"nothing")
    real, renamed = scan.Path.stat, []

    def stat(path, **kw):  # Kafka renames the file between the listing and the first look at it
        if path.name == "a.log" and not renamed:
            renamed.append(path.rename(path.with_name("a.log.deleted")))
        return real(path, **kw)

    monkeypatch.setattr(scan.Path, "stat", stat)
    with pytest.raises(FileNotFoundError):
        scan.files("kafka")
    assert [name for name, _ in scan.files("kafka")] == ["kafka/a.log.deleted", "kafka/b"]


def test_a_folder_that_cannot_be_opened_is_an_error(raw):
    raw("kafka/shut/a.log", NAME)
    raw("kafka/b", b"nothing")
    (scan.ROOT / "kafka/shut").chmod(0)
    try:
        with pytest.raises(PermissionError):
            scan.files("kafka")
    finally:
        (scan.ROOT / "kafka/shut").chmod(0o700)


def test_failures_are_unknown_and_never_name_the_person(monkeypatch):
    def broken(terms):
        raise RuntimeError(NAME.decode())

    monkeypatch.setattr(scan, "STORES", {"kafka": broken})
    report = scan.scan({"id": "CUST-0001"})
    assert [r["verdict"] for r in report["rows"]] == ["unknown", "unknown"]  # the store, and the missing fields
    assert NAME.decode() not in str(report) and "CUST-0001" not in str(report)

    def unreadable():
        yield b"nothing here"
        raise ValueError("cut short")

    store = scan.Store("kafka", {"id": b"cust-0001"})
    store.add("a", unreadable())
    store.add("b", [b"clean"])
    assert [r["verdict"] for r in store.done()] == ["unknown", "gone"]
