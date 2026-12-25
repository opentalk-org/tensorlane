"""Baselines for P: GET one Parquet input, two pure functions per row, PUT one result."""

import io

import pyarrow as pa
import pyarrow.parquet as pq

INPUT, OUTPUT = "p/input.parquet", "p/out.parquet"


def scale(x: int, salt: int) -> int:
    return x * 3 + salt


def shift(x: int) -> int:
    return x - 1


def _put(client, key: str, table: pa.Table) -> None:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    client.put(key, buf.getvalue())


def setup(client, rows: int) -> dict:
    values = [(i * 2654435761) % 1000003 for i in range(rows)]
    _put(client, INPUT, pa.table({"value": pa.array(values, pa.int64())}))
    # The cached result a cold client downloads (P6) is the seeded salt-0 output.
    _put(client, OUTPUT, pa.table({"value": pa.array([shift(scale(x, 0)) for x in values], pa.int64())}))
    return {}


def fixture(client, salt: int):
    table = pq.read_table(io.BytesIO(client.get(INPUT)))
    out = pa.table({"value": pa.array([shift(scale(x, salt)) for x in table["value"].to_pylist()], pa.int64())})
    _put(client, f"p/out-{salt}.parquet", out)
    return out, {"value": "num"}


def download(client, salt: int):
    out = pq.read_table(io.BytesIO(client.get(OUTPUT)))
    return out, {"value": "num"}
