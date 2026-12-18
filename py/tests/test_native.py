"""Direct ABI, frame ownership, and worker boundary tests for tl-python."""
import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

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


@pytest.mark.parametrize("ty,value", [
    ("Bool", True), ("Bytes", b"\x00\xff"), ("Str", "🤗"), ("Float", -4.25),
    ({"List": {"Nullable": "Int"}}, [1, None, -5]),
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
