"""Baselines for B: read the stored Parquet input, compute with the same functions (pure Python
per row where Tensorlane calls a Python function per row, numpy where it is vectorized or
native) and PUT each stored result."""

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from jobs.common import get_columns, get_table, put_table, values

ROUNDS = 64
INPUT, WIDE, DIM = "b/input.parquet", "b/wide.parquet", "b/dim.parquet"


def numbers(client, rows: int, keys: int) -> dict:
    put_table(client, INPUT, pa.table({"value": values(rows)}))
    return {}


def facts(client, rows: int, keys: int) -> dict:
    i = np.arange(rows, dtype=np.int64)
    put_table(client, INPUT, pa.table({"k": i % keys, "v": values(rows)}))
    j = np.arange(keys, dtype=np.int64)
    put_table(client, DIM, pa.table({"k": j % keys, "v": values(keys)}))
    return {}


def wide(client, rows: int, keys: int) -> dict:
    x = values(rows)
    put_table(client, WIDE, pa.table({f"c{c}": x + c for c in range(50)}))
    return {}


def _work(x: int, salt: int) -> int:
    h = x + salt
    for _ in range(ROUNDS):
        h = (h * 1103515245 + 12345) & 0xFFFFFFFF
    return h


def _work_v(xs: np.ndarray, salt: int) -> np.ndarray:
    h = xs.astype(np.uint64) + np.uint64(salt)
    for _ in range(ROUNDS):
        h = (h * np.uint64(1103515245) + np.uint64(12345)) & np.uint64(0xFFFFFFFF)
    return h.astype(np.int64)


def _finish(client, salt: int, table: pa.Table, columns: dict):
    put_table(client, f"b/out-{salt}.parquet", table)
    return table, columns


def work(client, salt: int):
    xs = get_table(client, INPUT)["value"].to_pylist()
    return _finish(client, salt, pa.table({"value": [_work(x, salt) for x in xs]}), {"value": "num"})


def work_v(client, salt: int):
    xs = get_table(client, INPUT)["value"].to_numpy()
    return _finish(client, salt, pa.table({"value": _work_v(xs, salt)}), {"value": "num"})


def project(client, salt: int):
    col = get_columns(client, WIDE, ["c7"])["c7"]
    return _finish(client, salt, pa.table({"value": pc.add(col, salt)}), {"value": "num"})


def chain(client, salt: int, depth: int, rows: int):
    col = get_table(client, INPUT)["value"]
    col = pc.add(col, salt)
    for stage in range(2, depth + 1):
        if stage < depth:
            put_table(client, f"b/s{stage - 1}-{salt}.parquet", pa.table({"value": col}))
        col = pc.add(col, 1)
    return _finish(client, salt, pa.table({"value": col}), {"value": "num"})


def group(client, salt: int):
    t = get_table(client, INPUT)
    t = t.append_column("w", pc.add(t["v"], salt))
    out = t.group_by("k").aggregate([("k", "count"), ("w", "sum")])
    out = pa.table({"k": out["k"], "n": out["k_count"], "s": out["w_sum"]})
    return _finish(client, salt, out, {"n": "num", "s": "num", "k": "num"})


def join(client, salt: int):
    f, d = get_table(client, INPUT), get_table(client, DIM)
    j = f.join(d, "k", right_suffix="_d")
    out = pa.table({"k": j["k"], "s": pc.add(pc.add(j["v"], j["v_d"]), salt)})
    return _finish(client, salt, out, {"s": "num", "k": "num"})


def top(client, salt: int):
    v = get_table(client, INPUT)["v"].to_numpy() + salt
    return _finish(client, salt, pa.table({"v": np.sort(v)[-10:][::-1]}), {"v": "num"})


def distinct(client, salt: int):
    t = get_table(client, INPUT)
    t = pa.table({"g": t["k"].to_numpy() % 7, "w": pc.add(t["v"], salt)})
    out = t.group_by("g").aggregate([("w", "count_distinct")])
    out = pa.table({"g": out["g"], "d": out["w_count_distinct"]})
    return _finish(client, salt, out, {"g": "num", "d": "num"})


def read(client, salt: int):
    return get_table(client, INPUT), {"value": "num"}
