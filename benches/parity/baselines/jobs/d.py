"""Baseline for D: an in-process generator pipeline, then one PUT of the result."""

import pyarrow as pa

from jobs.common import put_table


def stream(client, salt: int, n: int):
    source = ((i * 2654435761) % 1000003 for i in range(n))
    value = sum(2 * x + salt for x in source)
    out = pa.table({"value": [value]})
    put_table(client, f"d/out-{salt}.parquet", out)
    return out, {"value": "num"}


def split_setup(client, n: int, size: int) -> dict:
    import numpy as np
    client.put_many([(f"d/src-{i}", np.random.default_rng(i).integers(0, 256, size, dtype=np.uint8).tobytes())
                     for i in range(n)])
    return {}


def split(client, salt: int, n: int):
    """Two machines: the first transforms and hands over through object storage, the second
    reads the hand-off and reduces."""
    import zlib

    import numpy as np
    sources = client.get_many([f"d/src-{i}" for i in range(n)])
    client.put_many([(f"d/mid-{salt}-{i}", (np.frombuffer(x, np.uint8) ^ np.uint8(salt)).tobytes())
                     for i, x in enumerate(sources)])
    out = pa.table({"value": [zlib.crc32(x) for x in client.get_many([f"d/mid-{salt}-{i}" for i in range(n)])]})
    put_table(client, f"d/out-{salt}.parquet", out)
    return out, {"value": "num"}


def client_shm_setup(client, n: int, size: int) -> dict:
    import numpy as np
    rows = [np.random.default_rng(i).integers(0, 256, size, dtype=np.uint8).tobytes() for i in range(n)]
    put_table(client, "d/client_shm.parquet", pa.table({"value": pa.array(rows, type=pa.large_binary())}))
    return {}


def client_shm(client, salt: int):
    from jobs.common import get_table
    return get_table(client, "d/client_shm.parquet"), {"value": "len"}
