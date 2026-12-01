import dataclasses
import datetime as dt
import importlib.util
from pathlib import Path

import numpy as np
import pyarrow as pa
import pytest
from conftest import KEYS

from fieldgraph import codec
from fieldgraph._native import value_keys
from fieldgraph.blob import Blob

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
CASES = [  # value, Arrow type
    (1, pa.int64()),
    (1.5, pa.float64()),
    ("s", pa.string()),
    (True, pa.bool_()),
    (b"\x00x", pa.binary()),
    (None, pa.null()),
    (dt.datetime(2024, 1, 2, 3, tzinfo=dt.UTC), pa.timestamp("us", tz="UTC")),
    (dt.date(2024, 1, 2), pa.date32()),
    ([1, 2], pa.list_(pa.int64())),
    ({"a": 1, "b": 2}, pa.struct([("a", pa.int64()), ("b", pa.int64())])),
    ({}, pa.struct([])),
    ({1: "x"}, pa.map_(pa.int64(), pa.string())),  # keys that are not names: a map
    (Outer("o", Inner(0.5), ["t"]), None),
    (np.arange(6).reshape(2, 3), TENSOR),
    (pa.scalar(7, pa.int8()), pa.int8()),
    (Path(__file__), codec.BLOB),
    (np.arange(3, dtype=np.float32), pa.list_(pa.float32())),  # a vector: a plain list in SQL
]
if TORCH:
    import torch

    CASES += [
        (torch.arange(6, dtype=torch.float32).reshape(3, 2), None),
        (torch.ones(4), pa.list_(pa.float32())),
    ]


@pytest.mark.parametrize(("value", "arrow"), CASES)
def test_codec_round_trip_table(value, arrow):
    blobs = {}
    batch = codec.encode({"v": [value]}, blobs)
    back = codec.decode(batch, blob=lambda h, at, name: blobs[h])[0]["v"]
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
    assert not isinstance(value, Outer) or pa.types.is_struct(batch.schema.field("v").type)
    if isinstance(value, Path):  # a blob: content hash, file name and place; untouched, never read again
        ((digest, path),) = blobs.items()
        assert (
            batch.column(0).to_pylist() == [{"hash": digest, "name": value.name, "at": None}]
            and path == value
        )
        kept = Blob.at("/nonexistent", "ab" * 32, b"\x01" * 16, "k.bin", fetch=None)
        want = [{"hash": "ab" * 32, "name": "k.bin", "at": b"\x01" * 16}]
        assert codec.encode({"v": [kept]}).column(0).to_pylist() == want


def test_tensor_columns_of_one_shape_and_of_many_decode_to_read_only_views():
    same = [np.arange(6, dtype=np.float32).reshape(2, 3) + i for i in range(4)]
    columns = [
        same,
        list(np.stack(same)),
        [r[0] for r in same],
        [np.ones(()), np.zeros(())],
        [np.zeros(2), np.ones(3), None],
    ]
    for values in columns:
        batch = codec.encode({"v": values})
        for start in (0, 1):  # a slice keeps its own offsets
            back = codec.decode_columns(batch.slice(start))["v"]
            want = values[start:]
            assert [None if b is None else (b.shape, b.tolist()) for b in back] == [
                None if w is None else (w.shape, w.tolist()) for w in want
            ]
            assert all(b is None or not b.flags.writeable for b in back)


def test_lists_of_mixed_items_round_trip_by_position():
    values = [[True, 5, "bytes"], None, [False, 1, "x"]]
    batch = codec.encode({"v": values})
    assert batch.schema.field("v").type == pa.struct(
        [("0", pa.bool_()), ("1", pa.int64()), ("2", pa.string())]
    )
    assert codec.decode_columns(batch)["v"] == values
    pytest.raises(TypeError, codec.encode, {"v": [[True, 5], [1]]}).match("int in v")  # ragged: no positions


def test_cell_key_ignores_encoding_path_and_layout():
    rows = np.arange(24, dtype=np.float32).reshape(4, 6)
    wide = np.zeros((4, 12), np.float32)
    wide[:, ::2] = rows
    strided = wide[:, ::2]
    ways = [[{"v": [1, 2, 3]}, {"v": np.array([1, 2, 3])}]]
    ways.append(
        [{"v": list(rows)}, {"v": rows}, {"v": strided}, {"v": [np.asfortranarray(r) for r in strided]}]
    )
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
    lines = [x for x in KEYS if "value" in x or "blob" in x]
    assert len(lines) >= 9
    for line in lines:  # each encoding and chunking, and a slice past the first row
        for ipc in line.get("value", line.get("blob"))["ipc"]:
            col = pa.ipc.open_stream(bytes.fromhex(ipc)).read_all().column(0).combine_chunks()
            if "blob" in line:  # a blob keys by its hash and name: its pack location stays out
                col = pa.StructArray.from_arrays(
                    [
                        col.field("hash"),
                        col.field("name"),
                        pa.array([b"\x01" * 16] * len(col), pa.binary(16)),
                    ],
                    ["hash", "name", "at"],
                    mask=col.is_null(),
                )
            assert [k.hex() for k in value_keys(pa.record_batch({"v": col}))] == line["keys"]
            assert [k.hex() for k in value_keys(pa.record_batch({"v": col.slice(1)}))] == line["keys"][1:]


@dataclasses.dataclass
class Counts:
    by_word: dict[str, int]


def test_dicts_are_records_over_their_keys_unless_a_map_is_declared():
    rows = [{}, {"k": 1}, {"k": 2.5, "s": "x"}, None]
    one = [codec.encode({"v": [r]}).schema.field("v").type for r in rows[:3]]
    assert one == [
        pa.struct([]),
        pa.struct([("k", pa.int64())]),
        pa.struct([("k", pa.float64()), ("s", pa.string())]),
    ]
    batch = codec.encode({"v": rows})  # the union of the keys, each widened; a missing key is null
    assert batch.schema.field("v").type == pa.struct([("k", pa.float64()), ("s", pa.string())])
    assert codec.decode(batch)[1]["v"] == {"k": 1.0, "s": None} and codec.decode(batch)[3]["v"] is None
    declared = {"v": codec.declared(dict[str, int])}
    assert codec.encode({"v": [{"a": 1}, {}]}, declared=declared).schema.field("v").type == pa.map_(
        pa.string(), pa.int64()
    )
    assert codec.encode({"v": [{}]}, declared=declared).schema.field("v").type == pa.map_(
        pa.string(), pa.int64()
    )
    field = codec.encode({"v": [Counts({"a": 1})]}).schema.field("v").type.field("by_word")
    assert field.type == pa.map_(pa.string(), pa.int64()), "a dataclass field annotated as a dict"


def test_numbers_of_several_kinds_widen_by_the_rules():
    got = codec.encode({"f": [1, np.float64(2)], "i": [1, np.int32(2)], "l": [[1, 0.5], [np.float64(1)]]})
    assert [f.type for f in got.schema] == [pa.float64(), pa.int64(), pa.list_(pa.float64())]
    assert codec.decode(got)[0] == {"f": 1.0, "i": 1, "l": [1.0, 0.5]}
    with pytest.raises(TypeError, match="int in v: bool came first"):
        codec.encode({"v": [True, 1]})


UNSUPPORTED = [
    ({"v": [object()]}, "object in v"),
    ({"v": [{"a": [1, {2, 3}]}]}, "set in v"),
    ({"v": [1, "x"]}, "str in v"),
]


@pytest.mark.parametrize(("columns", "named"), UNSUPPORTED)
def test_unsupported_values_fail_naming_their_type(columns, named):
    pytest.raises(TypeError, codec.encode, columns).match(named)
