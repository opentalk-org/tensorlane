"""Baselines for C: the same expansions and reductions over the stored Parquet inputs."""

import numpy as np
import pyarrow as pa

from jobs.common import get_table, put_table, values

INPUT, OTHER = "c/input.parquet", "c/other.parquet"


def numbers(client, rows: int) -> dict:
    put_table(client, INPUT, pa.table({"value": values(rows)}))
    return {}


def payloads(client, rows: int, size: int) -> dict:
    cells = [int(v).to_bytes(8, "little") * (size // 8) for v in values(rows)]
    put_table(client, INPUT, pa.table({"value": pa.array(cells, pa.binary())}))
    return {}


def facts2(client) -> dict:
    for key, rows in ((INPUT, 100000), (OTHER, 10000)):
        put_table(client, key, pa.table({"k": np.arange(rows) % 1000, "v": values(rows)}))
    return {}


def _finish(client, salt, table, columns):
    put_table(client, f"c/out-{salt}.parquet", table)
    return table, columns


def explode(client, salt: int, n: int):
    x = get_table(client, INPUT)["value"].to_numpy()
    pos = np.tile(np.arange(n), len(x))
    v = np.repeat(x * n, n) + pos + salt
    return _finish(client, salt, pa.table({"pos": pos, "v": v}), {"v": "num", "pos": "num"})


def keep_odd(client, salt: int):
    x = get_table(client, INPUT)["value"].to_numpy() + salt
    return _finish(client, salt, pa.table({"value": x[x % 2 == 1]}), {"value": "num"})


def total(client, salt: int):
    cells = get_table(client, INPUT)["value"].to_pylist()
    value = sum(sum(v[:8]) for v in cells) + len(cells) * salt
    return _finish(client, salt, pa.table({"value": [value]}), {"value": "num"})


def reconcile(client, salt: int):
    a, b = get_table(client, INPUT), get_table(client, OTHER)
    sa = np.bincount(a["k"].to_numpy(), a["v"].to_numpy(), 1000)
    sb = np.bincount(b["k"].to_numpy(), b["v"].to_numpy(), 1000)
    out = (sa - sb).astype(np.int64) + salt
    return _finish(client, salt, pa.table({"value": out}), {"value": "num"})


def window(client, salt: int, size: int):
    x = get_table(client, INPUT)["value"].to_numpy()
    sums = [int(x[i:i + size].sum()) + salt for i in range(0, len(x), size)]
    return _finish(client, salt, pa.table({"value": sums}), {"value": "num"})
