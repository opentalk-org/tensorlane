import dataclasses
import datetime as dt
import importlib.util
from pathlib import Path

import numpy as np
import pyarrow as pa
import pytest
from conftest import KEYS

from fieldgraph import codec

TORCH = importlib.util.find_spec("torch") is not None


@dataclasses.dataclass
class Inner:
    v: float


@dataclasses.dataclass
class Outer:
    name: str
    inner: Inner
    tags: list[str]


TENSOR = pa.struct([("data", pa.list_(pa.int64())), ("shape", pa.list_(pa.int64()))])
# fmt: off
CASES = [  # value, Arrow type
    (1, pa.int64()), (1.5, pa.float64()), ("s", pa.string()), (True, pa.bool_()), (b"\x00x", pa.binary()),
    (None, pa.null()), (dt.datetime(2024, 1, 2, 3, tzinfo=dt.UTC), pa.timestamp("us", tz="UTC")),
    (dt.date(2024, 1, 2), pa.date32()), ([1, 2], pa.list_(pa.int64())),
    ({"a": 1, "b": 2}, pa.map_(pa.string(), pa.int64())), (Outer("o", Inner(0.5), ["t"]), None),
    (np.arange(6).reshape(2, 3), TENSOR), (pa.scalar(7, pa.int8()), pa.int8()), (Path(__file__), pa.string()),
]
# fmt: on
if TORCH:
    import torch

    CASES.append((torch.arange(6, dtype=torch.float32).reshape(3, 2), None))


@pytest.mark.parametrize(("value", "arrow"), CASES)
def test_codec_round_trip_table(value, arrow):
    blobs = {}
    batch = codec.encode({"v": [value]}, blobs)
    back = codec.decode(batch, blob=lambda h: blobs[h])[0]["v"]
    if arrow is not None:
        assert batch.schema.field("v").type == arrow
    if isinstance(value, np.ndarray):
        assert back.dtype == value.dtype and np.array_equal(back, value) and not back.flags.writeable
    elif isinstance(value, pa.Scalar):
        assert back == value.as_py()
    elif TORCH and isinstance(value, torch.Tensor):
        assert torch.equal(back, value)
    else:
        assert back == value and type(back) is type(value)
    if isinstance(value, Outer):
        assert pa.types.is_struct(batch.schema.field("v").type)
    if isinstance(value, Path):  # a blob ref: the content hash, read back through the store
        assert list(blobs) == batch.column(0).to_pylist() and blobs[batch.column(0)[0].as_py()] == value


def test_cell_key_ignores_encoding_path_and_layout():
    rows = np.arange(24, dtype=np.float32).reshape(4, 6)
    wide = np.zeros((4, 12), np.float32)
    wide[:, ::2] = rows
    strided = wide[:, ::2]
    ways = [[{"v": [1, 2, 3]}, {"v": np.array([1, 2, 3])}]]
    ways.append([{"v": list(rows)}, {"v": rows}, {"v": strided}, {"v": [np.asfortranarray(r) for r in strided]}])  # fmt: skip
    if TORCH:
        ways.append([{"v": torch.from_numpy(rows)}, {"v": torch.from_numpy(strided)}])
        if torch.cuda.is_available():  # @requires_gpu
            ways[-1].append({"v": torch.from_numpy(rows).cuda()})
    for same in ways:
        first = codec.encode(same[0])
        for other in same[1:]:
            assert codec.encode(other).equals(first, check_metadata=True)
            assert codec.encode(other).schema == first.schema


def test_value_keys_match_golden_vectors_shared_with_rust():
    lines = [x for x in KEYS if "value" in x]
    assert len(lines) >= 8
    for line in lines:  # each encoding and chunking, and a slice past the first row
        for ipc in line["value"]["ipc"]:
            col = pa.ipc.open_stream(bytes.fromhex(ipc)).read_all().column(0)
            assert [k.hex() for k in codec.value_keys(col)] == line["keys"]
            assert [k.hex() for k in codec.value_keys(col.slice(1))] == line["keys"][1:]


@pytest.mark.parametrize(
    ("columns", "named"),
    [
        ({"v": [object()]}, "object in v"),
        ({"v": [{"a": [1, {2, 3}]}]}, "set in v"),
        ({"v": [1, "x"]}, "str in v"),
    ],
)
def test_unsupported_values_fail_naming_their_type(columns, named):
    with pytest.raises(TypeError, match=named):
        codec.encode(columns)
