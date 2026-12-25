"""Direct ABI, frame ownership, and worker boundary tests for tl-python."""
import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pyarrow as pa
import pytest
import tensorlane_native as native

from tensorlane._values import output_plan
from test_worker import leaf, response, row_input, schema, send, worker  # noqa: F401


def writer(ty="Int", identity=()):
    return output_plan(None, {"": schema(value=ty)}, None, 0, identity).writer((), {})


def test_native_cursor_lifetime_and_sliced_arrow_c_stream():
    batch = pa.record_batch({"x": [99, 1, None, 3]}).slice(1)
    data = native.Inputs(batch, None)
    column = data.project([("", "x", None)], None)
    cursor = column.rows([2, 0, 1])
    del batch, data, column
    out = writer({"Nullable": "Int"})
    assert out.pull(cursor, 10, None) == 3
    frame = next(out.take())
    reader = pa.RecordBatchReader.from_stream(frame)
    del cursor, out, frame
    result = reader.read_all()
    assert result.to_pydict() == {"value": [3, 1, None]}
    assert result.schema.metadata == {b"tl.port": b""}


def test_pre_epoch_utc_microseconds_and_nullable_data():
    stamp = datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=timezone.utc)
    out = writer({"Nullable": "Timestamp"})
    out.push(stamp.astimezone(timezone(timedelta(hours=2))))
    out.push(None)
    out.push(stamp.replace(tzinfo=None))
    batch = next(out.take()).arrow()
    assert batch.column(0).cast(pa.int64()).to_pylist() == [-1, None, -1]
    column = native.Inputs(batch, None).project([("", "value", None)], None)
    assert column.collect(range(3)) == [stamp, None, stamp]
    sql = pa.record_batch({"x": batch.column(0).cast(pa.timestamp("us"))})
    column = native.Inputs(sql, None).project([("", "x", None)], None)
    assert column.collect(range(3)) == [stamp, None, stamp]


def test_a_named_time_zone_is_stored_as_utc():
    # Only fixed offsets were accepted.
    out = writer("Timestamp")
    for month in (1, 7):
        out.push(datetime(2024, month, 1, 12, tzinfo=ZoneInfo("Europe/Warsaw")))
    column = native.Inputs(next(out.take()).arrow(), None).project([("", "value", None)], None)
    assert column.collect(range(2)) == [datetime(2024, m, 1, h, tzinfo=timezone.utc) for m, h in ((1, 11), (7, 10))]


def test_widening_retains_nullability_and_python_types(tmp_path):
    from tensorlane._values import Arguments

    args = Arguments(None, pa.record_batch({"x": [1, None], "xs": [[1, None], None]}), None, tmp_path)
    assert type(args.resolve({"Literal": "1"}, 0, float)) is float
    for name, ty in [("x", float | None), ("xs", list[float | None] | None)]:
        column = args.projection({"Slot": name}, ty)
        assert column(1) is None
        if name == "xs":
            number, missing = column(0)
            assert missing is None
        else:
            number = column(0)
        assert type(number) is float and number == 1.0


def test_typed_literals_match_inline_values(tmp_path):
    from pathlib import Path
    from tensorlane._values import Arguments

    args = Arguments(None, pa.record_batch({"x": [1]}), None, tmp_path)
    value = {"Literal": '"AQD/"'}
    data = args.resolve(value, 0, Path)
    assert data.read_bytes() == args.resolve(value, 0, bytes) == bytes([1, 0, 255])
    stamp = datetime(1970, 1, 1, tzinfo=timezone.utc)
    for text in ["1970-01-01T00:00:00", "1970-01-01T01:00:00+01:00"]:
        assert args.resolve({"Literal": f'"{text}"'}, 0, datetime) == stamp
    with pytest.raises(ValueError, match="microsecond"):
        args.resolve({"Literal": '"1970-01-01T00:00:00.0000001Z"'}, 0, datetime)


@pytest.mark.parametrize("ty,value", [
    ("Bool", True), ("Bytes", b"\x00\xff"), ("Str", "🤗"), ("Float", -4.25),
    ({"List": {"Nullable": "Int"}}, [1, None, -5]),
    ({"Tensor": ["f16", "2"]}, [-65504., 2.**-24]),
    ({"Tensor": ["bool", "2"]}, [False, True]),
    ({"Tensor": ["u16", "2"]}, [0, 65535]),
    ({"Tensor": ["u32", "2"]}, [0, 2**32-1]),
    ({"Tensor": ["u64", "2"]}, [0, 2**64-1]),
    ({"Tensor": []}, [0., 1.]), ({"Tensor": ["u8", "2", "2"]}, [0, 1, 128, 255]),
])
def test_native_nullable_roundtrip(ty, value):
    out = writer({"Nullable": ty})
    out.push(None)
    out.push(value)
    batch = next(out.take()).arrow()
    column = native.Inputs(batch, None).project([("", "value", None)], None)
    assert list(column.rows(range(2))) == [None, value]


@pytest.mark.parametrize("ty,value,error", [
    ({"Tensor": ["u16", "1"]}, [-1], OverflowError),
    ({"Tensor": ["u32", "1"]}, [2**32], OverflowError),
    ({"Tensor": ["u64", "1"]}, [2**64], OverflowError),
    ({"Tensor": ["f16", "1"]}, [False], TypeError),
    ({"Tensor": ["bool", "1"]}, [0], TypeError),
    ("Int", True, TypeError), ("Int", 2**64, OverflowError), ("Float", False, TypeError),
    ("Bool", 1, TypeError), ({"Tensor": ["i8", "2"]}, [1], ValueError),
    ({"Tensor": ["i8", "2"]}, [1, 200], OverflowError), ({"List": "Str"}, [4], TypeError),
])
def test_conversion_failure_drops_the_partial_row(ty, value, error):
    out = writer(ty)
    with pytest.raises(error):
        out.push(value)
    assert list(out.take()) == []


def test_native_identity_is_scoped_and_unambiguous():
    from dataclasses import dataclass

    @dataclass
    class Pair:
        a: str
        b: str

    out = output_plan(SimpleNamespace(), {"": schema(a="Str", b="Str")}, None, 0, ["a", "b"])
    for _ in range(2):
        sink = out.writer((), {})
        sink.push(Pair("ab", "c"))
        sink.push(Pair("a", "bc"))
        assert next(sink.take()).arrow().num_rows == 2
        sink.push(Pair("ab", "c"))
        with pytest.raises(ValueError, match="duplicate output identity"):
            next(sink.take())


@pytest.mark.parametrize("mode", ["List", "Iterator", "AsyncIterator", "Independent", "Single"])
def test_large_payloads_flush_early_without_losing_rows(mode):
    from tensorlane.worker import Delivery

    item = bytes(1 << 20)
    rows = [item] * 19
    sizes = []

    async def generate():
        for row in rows:
            yield row

    def send_frame(frame):
        batch = frame.arrow()
        sizes.append(batch.num_rows)
        assert all(len(value.as_buffer()) == len(item) for value in batch.column(0))

    ports = {"": schema(value="Bytes")}
    if mode == "Independent":
        ports = {str(i): schema(value="Bytes") for i in range(2)}
    output = output_plan(None, ports, None, 0, [])
    delivery = Delivery(output, "Iterator" if mode == "AsyncIterator" else mode, send_frame)
    try:
        if mode == "Single":
            delivery.aligned(rows, 0)
        else:
            result = {"List": rows, "Iterator": iter(rows), "AsyncIterator": generate(),
                      "Independent": (rows, [])}[mode]
            asyncio.run(delivery.deliver(output.writer((), {}), result))
    finally:
        if delivery.stream:
            delivery.stream.close()
    assert max(sizes) <= 8 and sum(sizes) == len(rows)
    if mode == "Independent":
        assert sizes[-1] == 0


def test_map_snapshots_before_the_next_call_and_handles_awaitables(worker, tmp_path):
    (tmp_path / "ops/test.py").write_text("""
from dataclasses import dataclass

@dataclass
class Entry:
    value: int

entry = Entry(0)
async def later(x):
    return Entry(x)

def step(x):
    if x == 3:
        return later(x)
    entry.value = x
    return entry
""")
    op = leaf("step", {"pos:0": row_input()}, {"": schema(value="Int")})
    send(worker, op, {"pos:0": [1, 2, 3, 4]})
    assert response(worker)[1].column(0).to_pylist() == [1, 2, 3, 4]
    assert response(worker) is None


def test_materialized_multi_frame_keys_and_zero_sign():
    out = writer("Float", ["value"])
    values = [float(i) for i in range(native.FRAME_ROWS)] + [-0.0]
    sizes = []

    def emit(w):
        sizes.extend(frame.arrow().num_rows for frame in w.take())

    with pytest.raises(ValueError, match="duplicate output identity"):
        out.load(values, emit)
    assert sizes == [native.FRAME_ROWS]


def test_fixed_tensor_metadata_and_schema(worker):
    op = leaf("transform", {"pos:0": row_input()}, {"": schema(value={"Tensor": ["f32", "2"]})})
    send(worker, op, {"pos:0": [[1.0, 2.0]]})
    _, batch = response(worker)
    assert batch.column(0).to_pylist() == [[1.5, 2.5]]
    assert batch.schema.field(0).metadata[b"tl.tensor"] == b'["f32","2"]'
    assert response(worker) is None


def test_stored_records_keep_nested_field_types_masks_and_order():
    from dataclasses import dataclass

    @dataclass
    class Item:
        z: list[int]
        a: str | None

    @dataclass
    class Reordered:
        a: str
        z: list[int]

    item = schema(z={"Tensor": ["u8", "2"]}, a={"Nullable": "Str"})
    ty = {"Nullable": {"List": {"Nullable": {"Record": ["Item", item]}}}}
    rows = [[], None, [Item([1, 255], "ok"), None, Item([0, 9], None)]]
    out = writer(ty)
    for row in rows:
        out.push(row)
    batch = next(out.take()).arrow()
    child = batch.schema.field(0).type.value_field
    assert child.nullable and [f.name for f in child.type] == ["z", "a"]
    assert child.type[0].metadata[b"tl.tensor"] == b'["u8","2"]'
    assert child.type[0].type.value_type == pa.uint8()
    assert batch.column(0).values.field(0).values.null_count == 0
    assert not child.type[0].nullable and child.type[1].nullable
    column = native.Inputs(batch, None).project([("", "value", Item)], None)
    assert list(column.rows(range(3))) == rows
    for bad in [Item([None, 1], "x"), Reordered("x", [2, 3])]:
        with pytest.raises(TypeError):
            writer(ty).push([bad])


def test_null_record_refuses_oversized_tensor_padding():
    item = schema(z={"Tensor": ["f64", str(native.FRAME // 8 + 1)]})
    out = writer({"List": {"Nullable": {"Record": ["Item", item]}}})
    with pytest.raises(ValueError, match="worker batch too large"):
        out.push([None])
    assert list(out.take()) == []


def test_dynamic_tensor_is_one_cell():
    from tensorlane import Tensor

    cells = [Tensor([], [1.]), None, Tensor([1, 2], [2., 3.])]
    out = writer({"Nullable": {"Tensor": ["f64"]}})
    for value in cells:
        out.push(value)
    batch = next(out.take()).arrow()
    column = native.Inputs(batch, None).project([("", "value", Tensor)], None)
    assert list(column.rows(range(3))) == cells
    for shape in ([False], [True], [0], [-1], [1, 2], [2**128]):
        with pytest.raises(ValueError):
            Tensor(shape, [1.])


def test_typed_projection_reconstructs_nested_inline_blobs_and_fixed_shape():
    from dataclasses import dataclass
    from pathlib import Path
    from tensorlane import Tensor
    from tensorlane._values import Arguments

    @dataclass
    class Item:
        body: Path | None
        raw: bytes

    out = writer({"Tensor": ["f64", "1", "2"]})
    out.push([1., 2.])
    projected = Arguments(None, next(out.take()).arrow(), None, None).projection({"Slot": "value"}, Tensor)
    assert projected(0) == Tensor([1, 2], [1., 2.])

    batch = pa.record_batch({"v": [[dict(body=b"x"*52, raw=b"x"*52), None]]})
    args = Arguments(None, batch, None, None)
    a, b = args.projection({"Slot": "v"}, list[Item | None])(0)
    assert a.body.read_bytes() == a.raw == b"x"*52
    assert b is None
