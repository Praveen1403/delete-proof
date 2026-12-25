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
