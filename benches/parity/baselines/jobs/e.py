"""Baselines for E. The bare script recomputes everything from its input; the
equivalent-guarantees variants keep a sqlite value index (input value -> result) on local disk
and compute only values they have not seen, as a hand-written incremental script would."""

import sqlite3
import tempfile
from pathlib import Path

import numpy as np
import pyarrow as pa

from jobs.b import _work
from jobs.common import get_table, put_table, values

INPUT = "e/input.parquet"
INDEX = Path(tempfile.gettempdir()) / "parity-e-index.sqlite"


def edited(client, rows: int, delta: int) -> dict:
    x = values(rows)
    if rows:
        x[0] += delta
    put_table(client, INPUT, pa.table({"value": x}))
    return {}


def _finish(client, salt, table, columns=None):
    put_table(client, f"e/out-{salt}.parquet", table)
    return table, columns or {"value": "num"}


def rerun(client, salt: int):
    xs = get_table(client, INPUT)["value"].to_pylist()
    return _finish(client, salt, pa.table({"value": [_work(x, 0) for x in xs]}))


def fix(client, salt: int):
    xs = get_table(client, INPUT)["value"].to_pylist()
    return _finish(client, salt, pa.table({"value": [_work(x, 0) + 1 for x in xs]}))


def literal(client, salt: int):
    xs = [(i * 2654435761) % 1000003 for i in range(1000)]
    return _finish(client, salt, pa.table({"value": [_work(x, 0) for x in xs]}))


def explode(client, salt: int):
    x = get_table(client, INPUT)["value"].to_numpy()
    pos = np.tile(np.arange(10), len(x))
    return _finish(client, salt, pa.table({"pos": pos, "v": np.repeat(x * 10, 10) + pos}),
                   {"v": "num", "pos": "num"})


def _indexed(client, salt: int, offset: int):
    xs = get_table(client, INPUT)["value"].to_pylist()
    db = sqlite3.connect(INDEX)
    db.execute("CREATE TABLE IF NOT EXISTS memo (x INTEGER PRIMARY KEY, y INTEGER)")
    known = dict(db.execute("SELECT x, y FROM memo"))
    fresh = {x: _work(x, 0) for x in set(xs) if x not in known}
    db.executemany("INSERT OR REPLACE INTO memo VALUES (?, ?)", fresh.items())
    db.commit()
    db.close()
    known.update(fresh)
    return _finish(client, salt, pa.table({"value": [known[x] + offset for x in xs]}))


def indexed(client, salt: int):
    return _indexed(client, salt, 0)


def fix_indexed(client, salt: int):
    # A code change invalidates the script's memo of the changed function.
    INDEX.unlink(missing_ok=True)
    return _indexed(client, salt, 1)
