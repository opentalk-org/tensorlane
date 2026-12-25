"""Helpers shared by baseline jobs: the same deterministic inputs as points/common.py GEN and
Parquet GET/PUT through the tournament client."""

import io

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

# Object sizes written by setup in this runner process; a script knows what it wrote.
SIZES: dict[str, int] = {}


def values(n: int) -> np.ndarray:
    i = np.arange(n, dtype=np.int64)
    return (i * 2654435761) % 1000003


def put_table(client, key: str, table: pa.Table) -> None:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    SIZES[key] = buf.tell()
    client.put(key, buf.getvalue())


def get_table(client, key: str) -> pa.Table:
    return pq.read_table(io.BytesIO(client.get(key)))


class RangeFile(io.RawIOBase):
    """A seekable read-only object whose reads are ranged GETs, so pyarrow fetches only the
    footer and the projected column chunks."""

    def __init__(self, client, key: str):
        self.client, self.key, self.size, self.pos = client, key, SIZES[key], 0

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.pos

    def seek(self, offset, whence=io.SEEK_SET):
        self.pos = {io.SEEK_SET: 0, io.SEEK_CUR: self.pos, io.SEEK_END: self.size}[whence] + offset
        return self.pos

    def readinto(self, buffer):
        end = min(self.size, self.pos + len(buffer))
        if end <= self.pos:
            return 0
        data = self.client.get_range(self.key, self.pos, end)
        buffer[: len(data)] = data
        self.pos += len(data)
        return len(data)


def get_columns(client, key: str, columns: list[str]) -> pa.Table:
    return pq.read_table(io.BufferedReader(RangeFile(client, key), 1 << 20), columns=columns)
