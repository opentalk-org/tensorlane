"""Baselines for A: GET each value, XOR it with the salt, PUT the result.

Values up to 64 KiB are packed by the script too (one Parquet object of cells), as Tensorlane
packs inline values; larger ones are one object each, moved concurrently, multipart above the
client's part size."""

import io
import zlib
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

INLINE = 64 << 10


def block(i: int, size: int) -> bytes:
    return np.random.default_rng(i).integers(0, 256, size, dtype=np.uint8).tobytes()


def value(i: int, size: int) -> bytes:
    parts, done = [], 0
    while done < size:
        step = min(64 << 20, size - done)
        parts.append(block(i * 1000 + done, step))
        done += step
    return b"".join(parts)


def setup(client, n: int, size: int) -> dict:
    if size <= INLINE:
        buf = io.BytesIO()
        pq.write_table(pa.table({"data": pa.array([block(i, size) for i in range(n)], pa.binary())}), buf)
        client.put("a/cells.parquet", buf.getvalue())
    else:
        for i in range(n):
            client.put_large(f"a/in/{i}", value(i, size))
    return {}


def xor(data: bytes, salt: int) -> bytes:
    return (np.frombuffer(data, np.uint8) ^ np.uint8(salt)).tobytes()


def transform(client, n: int, size: int, salt: int):
    if size <= INLINE:
        table = pq.read_table(io.BytesIO(client.get("a/cells.parquet")))
        out = [xor(v, salt) for v in table["data"].to_pylist()]
        buf = io.BytesIO()
        pq.write_table(pa.table({"data": pa.array(out, pa.binary())}), buf)
        client.put(f"a/cells-{salt}.parquet", buf.getvalue())
        crcs = [zlib.crc32(v) for v in out]
    else:
        def one(i: int) -> int:
            out = xor(client.get_large(f"a/in/{i}", size), salt)
            client.put_large(f"a/out-{salt}/{i}", out)
            return zlib.crc32(out)
        # Objects move concurrently; each large object also splits into concurrent parts.
        with ThreadPoolExecutor(min(n, max(1, client.concurrency // max(1, size // client.part)))) as pool:
            crcs = list(pool.map(one, range(n)))
    return {"rows": n, "crc": [sum(crcs), min(crcs), max(crcs)]}
