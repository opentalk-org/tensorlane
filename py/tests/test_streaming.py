"""Regression tests at the Python worker's actual transport boundary."""

import select
import socket

import pytest

from test_delivery import global_call
from test_worker import leaf, payload, response, row_input, schema, send, send_batch, stream_batch, worker  # noqa: F401


@pytest.mark.parametrize("shared", [True, False])
def test_source_and_ordered_async_tuple_frames(worker, shared):
    op = leaf("source", {"pos:0": {"Literal": '"p"'}},
              {"": schema(word="Str", i="Int")}, "Source")
    send(worker, op, shared=shared)
    port, first = response(worker, shared)
    assert port == ""
    assert first.to_pylist() == [{"word": "p0", "i": 0}]
    rest = stream_batch(worker, 1024, shared)
    assert rest.to_pylist() == [{"word": f"p{i}", "i": i} for i in range(1, 1025)]
    assert response(worker, shared) is None
    args = {"pos:0": row_input(), "kw:offset": {"Literal": "4"}}
    op = leaf("delayed", args, {"0": schema(value="Str"), "1": schema(value="Int")})
    send(worker, op, {"pos:0": [1, 2]}, shared)
    port, labels = response(worker, shared)
    assert port == "0" and labels.column(0).to_pylist() == ["x1", "x2"]
    port, values = response(worker, shared)
    assert port == "1" and values.column(0).to_pylist() == [5, 6]
    assert response(worker, shared) is None


@pytest.mark.parametrize("shared", [False, True])
@pytest.mark.parametrize("count", [1, 32, 1023, 1024, 1025])
def test_flush_before_pull(worker, tmp_path, shared, count):
    op = global_call(tmp_path, "echo", ["Iterator"], [0])
    rows = list(range(count))
    send(worker, op, {"pos:0": rows}, shared, {b"tl.more": b'["pos:0"]'})
    received = []
    while worker.recv(1, socket.MSG_PEEK) != b"I":
        received.extend(response(worker, shared)[1].column(0).to_pylist())
    assert worker.recv(1) == b"I" and payload(worker) == b"pos:0"
    send_batch(worker, {"pos:0": [count]}, shared)
    assert received == rows
    assert response(worker, shared)[1].column(0).to_pylist() == [count]
    assert response(worker, shared) is None


@pytest.mark.parametrize("shared", [False, True])
@pytest.mark.parametrize("prefix", ["", "async "])
def test_yield_reaches_reader_while_generator_waits(worker, tmp_path, monkeypatch, shared, prefix):
    (tmp_path / "ops/test.py").write_text(f"""
import socket

{prefix}def source():
    with socket.socket(socket.AF_UNIX) as control:
        control.settimeout(5)
        control.connect("gate")
        for i in range(3):
            yield i
            control.sendall(b"?")
            assert control.recv(1) == b"!"
""")
    # Bind relative to the worker's directory, as it connects: an absolute
    # path under a deep temp directory can exceed the 108-byte AF_UNIX limit.
    monkeypatch.chdir(tmp_path)
    with socket.socket(socket.AF_UNIX) as gate:
        gate.bind("gate")
        gate.settimeout(5)
        gate.listen()
        send(worker, leaf("source", {}, {"": schema(value="Int")}, "Source"), shared=shared)
        conn, _ = gate.accept()
        with conn:
            conn.settimeout(5)
            for i in range(3):
                assert conn.recv(1) == b"?"
                if i == 0:
                    # The first item must be sent before advancing the generator.
                    assert select.select([worker], [], [], 0)[0]
                assert response(worker, shared)[1].column(0).to_pylist() == [i]
                conn.sendall(b"!")
    assert response(worker, shared) is None


@pytest.mark.parametrize("prefix", ["", "async "])
def test_snapshot_reused_record_and_list_at_each_yield(worker, tmp_path, prefix):
    (tmp_path / "ops/test.py").write_text(f"""
from dataclasses import dataclass

@dataclass(slots=True)
class Entry:
    value: int
    numbers: list[int]

{prefix}def source():
    entry = Entry(0, [0])
    for i in range(3000):
        entry.value = entry.numbers[0] = i
        yield entry
    entry.numbers.clear()
""")
    fields = schema(value="Int", numbers={"List": "Int"})
    send(worker, leaf("source", {}, {"": fields}, "Source"))
    batches = []
    while (frame := response(worker)) is not None:
        batches.append(frame[1])
    assert batches[0].num_rows == 1
    assert max(b.num_rows for b in batches) > 1
    assert [row for b in batches for row in b.to_pylist()] == [
        {"value": i, "numbers": [i]} for i in range(3000)
    ]


def test_yielded_path_is_published_before_overwrite(worker, tmp_path):
    (tmp_path / "ops/test.py").write_text("""
from pathlib import Path

def source():
    path = Path("out.bin")
    for value in (b"one", b"two", b"three"):
        path.write_bytes(value)
        yield path
    path.unlink()
""")
    send(worker, leaf("source", {}, {"": schema(value="Blob")}, "Source"))
    descriptors = []
    actual = []
    while True:
        if worker.recv(1, socket.MSG_PEEK) == b"W":
            worker.recv(1)
            data = payload(worker)
            assert data == [b"one", b"two", b"three"][len(descriptors)]
            descriptors.append(data.ljust(52, b"\x00"))
            worker.sendall(descriptors[-1])
        elif (frame := response(worker)) is not None:
            actual.extend(frame[1].column(0).to_pylist())
        else:
            break
    assert len(descriptors) == 3 and actual == descriptors


def test_vector_children_capture_before_parent_changes(worker, tmp_path):
    (tmp_path / "ops/test.py").write_text("""
from dataclasses import dataclass

@dataclass
class Entry:
    value: int

def split(rows):
    record = Entry(0)
    for i, index in enumerate([1, 0, 1, 0]):
        record.value = rows[index] + i
        yield index, record
""")
    args = {"pos:0": {"Input": {"domain": "row", "delivery": "Batch", "value": {"Slot": "pos:0"}}}}
    op = leaf("split", args, {"": schema(value="Int")}, "Expand1ToN")
    op["hints"]["batch"] = "2"
    op["kind"]["Compute"]["call"]["key"] = ["value"]
    send(worker, op, {"pos:0": [10, 20]})
    children = [[], []]
    while (frame := response(worker)) is not None:
        _, batch = frame
        children[int(batch.schema.metadata[b"tl.parent"])].extend(batch.column(0).to_pylist())
    assert children == [[11, 13], [20, 22]]


def test_input_can_be_pulled_before_returning_iterator(worker, tmp_path):
    op = global_call(tmp_path, "late", ["Iterator"], [0])
    (tmp_path / "ops/invoke.py").write_text("""
from typing import Iterator
def late(values: Iterator[int]) -> Iterator[int]:
    return iter([sum(values)])
""")
    send(worker, op, {"pos:0": [3]}, metadata={b"tl.more": b'["pos:0"]'})
    assert worker.recv(1) == b"I" and payload(worker) == b"pos:0"
    send_batch(worker, {"pos:0": [4]})
    assert response(worker)[1].column(0).to_pylist() == [7]
    assert response(worker) is None


def test_timed_writer_error_reaches_producer():
    import asyncio
    from threading import Event
    from tensorlane._stream import Stream

    from tensorlane._values import output_plan

    writer = output_plan(None, {"": schema(value="Int")}, None, 0, []).writer((), {})
    failed = Event()

    def write(pending):
        if [v for frame in pending.take() for v in frame.arrow().column(0).to_pylist()] == [2]:
            failed.set()
            raise ValueError("invalid tail")

    def source():
        yield 1
        yield 2
        assert failed.wait(5)

    stream = Stream(write)
    with pytest.raises(ValueError, match="invalid tail"):
        try:
            asyncio.run(stream.drain(source(), writer))
        finally:
            stream.close()
