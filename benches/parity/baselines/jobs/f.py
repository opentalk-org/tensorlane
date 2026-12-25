"""Baseline for F: the same per-row function in one process or a pool of processes."""

from multiprocessing import get_context

import pyarrow as pa

from jobs.common import get_table, put_table, values

INPUT = "f/input.parquet"


def setup(client) -> dict:
    put_table(client, INPUT, pa.table({"value": values(40000)}))
    return {}


def _heavy(args):
    x, salt = args
    h = x + salt
    for _ in range(640):
        h = (h * 1103515245 + 12345) & 0xFFFFFFFF
    return h


def heavy(client, salt: int, processes: int):
    xs = [(x, salt) for x in get_table(client, INPUT)["value"].to_pylist()]
    if processes == 1:
        out = [_heavy(a) for a in xs]
    else:
        with get_context("fork").Pool(processes) as pool:
            out = pool.map(_heavy, xs, chunksize=1000)
    table = pa.table({"value": out})
    put_table(client, f"f/out-{salt}.parquet", table)
    return table, {"value": "num"}
