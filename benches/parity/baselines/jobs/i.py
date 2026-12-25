"""Baseline for I: read the external Parquet object, shift one column, PUT the result."""

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from jobs.common import get_table, put_table, values

KEY = "i/input.parquet"


def setup(client, rows: int) -> dict:
    put_table(client, KEY, pa.table({"k": np.arange(rows) % 1000, "v": values(rows)}))
    return {}


def shift(client, salt: int):
    out = pa.table({"value": pc.add(get_table(client, KEY)["v"], salt)})
    put_table(client, f"i/out-{salt}.parquet", out)
    return out, {"value": "num"}
