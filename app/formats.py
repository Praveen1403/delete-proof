"""Decoders for the raw formats that hide text. Each one raises ValueError on bytes it cannot fully read."""

import gzip
import io
import re
import struct
import zlib

import pyarrow.parquet as pq


def _copy(out, offset, length):
    if not 0 < offset <= len(out):
        raise ValueError("bad back reference")
    for _ in range(length):  # byte by byte: the source may overlap what is being written
        out.append(out[-offset])


def lz4(data, size):
    """Decode one LZ4 block of known decoded size. Return (text, bytes used)."""
    out, i = bytearray(), 0
    try:
        while True:
            token = data[i]; i += 1
            n = token >> 4
            if n == 15:
                while True:
                    n += data[i]; i += 1
                    if data[i - 1] != 255:
                        break
            if i + n > len(data):
                raise ValueError("truncated")
            out += data[i:i + n]; i += n
            if len(out) >= size:
                break
            offset = data[i] | data[i + 1] << 8; i += 2
            n = token & 15
            if n == 15:
                while True:
                    n += data[i]; i += 1
                    if data[i - 1] != 255:
                        break
            if len(out) + n + 4 > size:
                raise ValueError("too long")
            _copy(out, offset, n + 4)
    except IndexError:
        raise ValueError("truncated") from None
    if len(out) != size:
        raise ValueError("wrong size")
    return bytes(out), i


def pglz(data, size):
    """Decode Postgres's own compression. The input must be used up exactly."""
    out, i = bytearray(), 0
    try:
        while len(out) < size:
            control = data[i]; i += 1
            for bit in range(8):
                if len(out) >= size:
                    break
                if control >> bit & 1:
                    n, offset = (data[i] & 15) + 3, (data[i] & 0xF0) << 4 | data[i + 1]
                    i += 2
                    if n == 18:
                        n += data[i]; i += 1
                    _copy(out, offset, min(n, size - len(out)))
                else:
                    out.append(data[i]); i += 1
    except IndexError:
        raise ValueError("truncated") from None
    if i != len(data):
        raise ValueError("trailing bytes")
    return bytes(out)


# a compressed value under 16 kB: length with low bits 10, then the decoded size (method bits 00 = pglz)
_INLINE = re.compile(rb"(?s)(?=([" + b"".join(re.escape(bytes([b])) for b in range(2, 256, 4))
                     + rb"].\0\0..[\0-\x0f]\0))")


def pglz_values(data):
    """Yield every inline compressed Postgres value in `data`, wherever it sits (dead rows included)."""
    for m in _INLINE.finditer(data):
        head, size = struct.unpack("<II", m[1])
        length = head >> 2
        if length > 8 and size > length - 8:
            try:
                yield pglz(data[m.start() + 8:m.start() + length], size)
            except ValueError:
                pass  # the pattern is only a guess; most matches are other data


def pg_pages(data):
    """Yield (page, free space, [row bytes]) for each used 8 kB page of a Postgres table file."""
    for p in range(0, len(data), 8192):
        page = data[p:p + 8192]
        lower, upper = struct.unpack_from("<HH", page, 12)
        if upper == 0:
            if any(page):
                raise ValueError("bad page")
            continue
        if not 24 <= lower <= upper <= 8192:
            raise ValueError("bad page")
        rows = []
        for (item,) in struct.iter_unpack("<I", page[24:lower]):
            offset, flags, length = item & 0x7FFF, item >> 15 & 3, item >> 17
            if flags == 1:
                rows.append(page[offset:offset + length])
        yield page, page[lower:upper], rows


def toast_values(data):
    """Rejoin the long values that Postgres cuts into chunks, and decompress them."""
    values = {}
    for _, _, rows in pg_pages(data):
        for row in rows:
            body = row[row[22]:]
            chunk_id, seq = struct.unpack_from("<II", body)
            if body[8] & 1:
                chunk = body[9:8 + (body[8] >> 1)]
            else:
                chunk = body[12:8 + (struct.unpack_from("<I", body, 8)[0] >> 2)]
            values.setdefault(chunk_id, {})[seq] = chunk
    for chunks in values.values():
        value = b"".join(chunks[k] for k in sorted(chunks))
        try:
            yield pglz(value[4:], struct.unpack_from("<I", value)[0])
            continue
        except (ValueError, struct.error):
            pass
        # not compressed, or a piece is missing. Only the last chunk is shorter than 1996 bytes.
        if sorted(chunks) != list(range(len(chunks))) or len(chunks[max(chunks)]) == 1996:
            raise ValueError("incomplete value")
        yield value


def pg_wal(data):
    """The write-ahead log without its page headers, which can cut a value in two."""
    return b"".join(data[p + (40 if data[p + 2] & 2 else 24):p + 8192] for p in range(0, len(data), 8192))


def gridstore(data, block=128):
    """Yield every payload in a Qdrant page, then raise if any leftover bytes were not decoded."""
    leftover, p = 0, 0
    while p < len(data):
        if not any(data[p:p + block]):
            p += block
            continue
        size = struct.unpack_from("<I", data, p)[0]
        try:
            if not 2 <= size <= 1 << 24:
                raise ValueError("not a payload")
            text, used = lz4(memoryview(data)[p + 4:p + 4 + size + size // 255 + 16], size)
            if text[:1] != b"{":
                raise ValueError("not a payload")
        except ValueError:
            leftover += 1
            p += block
            continue
        yield text
        p += -(-(used + 4) // block) * block
    if leftover:
        raise ValueError("leftover blocks")


def needles(data):
    """Yield (path, content) for every file in a SeaweedFS volume, deleted ones included."""
    if data[:1] != b"\x03":
        raise ValueError("unknown volume version")
    p = 8
    while p < len(data):
        if p + 16 > len(data):
            raise ValueError("truncated volume")
        size = struct.unpack_from(">i", data, p + 12)[0]
        if size < 0 or p + 16 + size > len(data):
            raise ValueError("truncated volume")
        if size:  # size 0 marks a delete; the old bytes stay where they were
            n = struct.unpack_from(">I", data, p + 16)[0]
            if n > size:
                raise ValueError("bad entry")
            content, rest = data[p + 20:p + 20 + n], data[p + 20 + n:p + 16 + size]
            path = re.search(rb'"Content-Location":"([^"]+)"', rest)
            yield path[1].decode() if path else f"offset {p}", content
        used = 16 + size + 12
        p += used + 8 - used % 8


def avro_blocks(data):
    """Decompress an Avro file. Text inside is stored plainly, so no schema is needed to search it."""
    pos = 4

    def number():
        nonlocal pos
        shift = value = 0
        while True:
            b = data[pos]; pos += 1
            value |= (b & 127) << shift
            shift += 7
            if b < 128:
                return value >> 1 ^ -(value & 1)

    def string():
        nonlocal pos
        n = number()
        if n < 0 or pos + n > len(data):
            raise ValueError("bad avro")
        pos += n
        return data[pos - n:pos]

    try:
        meta = {}
        while count := number():
            if count < 0:
                number()
            for _ in range(abs(count)):
                key = string()
                meta[key] = string()
        codec, sync = meta.get(b"avro.codec", b"null"), data[pos:pos + 16]
        pos += 16
        yield b"\n".join(meta.values())
        while pos < len(data):
            number()
            block = string()
            if codec == b"deflate":
                yield zlib.decompress(block, -15)
            elif codec == b"null":
                yield block
            else:
                raise ValueError("unknown avro codec")
            if data[pos:pos + 16] != sync:
                raise ValueError("bad avro")
            pos += 16
    except (IndexError, zlib.error):
        raise ValueError("bad avro") from None


def lake_file(content):
    """Return (kind, searchable bytes) for one Iceberg file."""
    try:
        if content[:2] == b"\x1f\x8b":
            content = gzip.decompress(content)
        if content[:4] == b"PAR1":
            rows = pq.read_table(io.BytesIO(content)).to_pylist()
            # the raw bytes are included because the footer holds min and max values
            return "parquet", content + "\n".join(str(v) for r in rows for v in r.values()).encode()
        if content[:4] == b"Obj\x01":
            return "avro", b"\n".join(avro_blocks(content))
        content.decode()
        return "text", content
    except Exception as e:  # keep only the type: a library's message could quote the content
        raise ValueError(type(e).__name__) from None


def kafka_check(data):
    """Raise if a Kafka log is compressed or cut short; otherwise its text can be searched as it is."""
    p = 0
    while p < len(data):
        if p + 61 > len(data):
            raise ValueError("truncated log")
        length = struct.unpack_from(">i", data, p + 8)[0]
        if length < 49 or data[p + 16] != 2:
            raise ValueError("unknown record format")
        if struct.unpack_from(">h", data, p + 21)[0] & 7:
            raise ValueError("compressed batch")
        p += 12 + length
    if p != len(data):
        raise ValueError("truncated log")
