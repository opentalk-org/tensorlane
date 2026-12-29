"""Success counts logical parents and actual rows, independently of Arrow drains."""

import fcntl
import json
import os
import socket
import subprocess
import sys

import pyarrow as pa
import pytest

from test_invocations import argument, operation
from test_native import writer
from test_routing import operation as routed
from test_worker import leaf, pack, response, row_input, schema, send, stream_batch, worker  # noqa: F401


@pytest.fixture(params=[True, False], ids=["sealed", "socket"])
def shared(request):
    return request.param


def finish(worker, shared, scopes, rows, *, last=True):
    if last:
        worker.shutdown(socket.SHUT_WR)
    expected = {"scopes": scopes, "rows": rows}
    assert response(worker, shared, terminal=expected) is None
    if last:
        assert worker.recv(1) == b""


@pytest.mark.parametrize("shape,count", [("Source", 0), ("Source", 1025), ("Once", 1)])
def test_source_and_once(worker, tmp_path, shared, shape, count):
    if shape == "Once":
        op = leaf("next_value", {"pos:0": {"Literal": "4"}}, {"": schema(value="Int")}, shape)
    elif not count:
        op = operation(tmp_path, "tokens", [{"Literal": "0"}], shape, "Once", output="List")
    else:
        args = {"pos:0": {"Literal": '"item"'}}
        op = leaf("source", args, {"": schema(word="Str", i="Int")}, shape)
    send(worker, op, shared=shared)
    if count:
        table = stream_batch(worker, count, shared)
        expected = [5] if shape == "Once" else list(range(count))
        assert table.column(-1).to_pylist() == expected
    finish(worker, shared, 1, {"": count})


@pytest.mark.parametrize("vector", [False, True])
@pytest.mark.parametrize("values", [[], [11, 3, 7]])
def test_logical_rows(worker, tmp_path, shared, vector, values):
    if vector:
        op = operation(tmp_path, "vector", [argument(0, "Batch")])
        op["hints"]["batch"] = "2"
    else:
        op = leaf("next_value", {"pos:0": row_input()}, {"": schema(value="Int")})
    send(worker, op, {"pos:0": pa.array(values, pa.int64())}, shared)
    if values:
        table = stream_batch(worker, len(values), shared)
        assert table.column(0).to_pylist() == [2 * x if vector else x + 1 for x in values]
    finish(worker, shared, len(values), {"": len(values)})


@pytest.mark.parametrize("name,output", [("tokens", "List"), ("iter_tokens", "Iterator")])
def test_expand_counts_empty_parent(worker, tmp_path, shared, name, output):
    op = operation(tmp_path, name, [argument(0, "Row")], "Expand1ToN", key="value", output=output)
    send(worker, op, {"pos:0": [3, 0, 1]}, shared)
    for i, children in enumerate([[0, 1, 2], [], [0]]):
        table = stream_batch(worker, len(children), shared)
        assert table.schema.metadata[b"tl.parent"] == str(i).encode()
        assert table.column(0).to_pylist() == children
        if not children:
            assert table.schema.metadata[b"tl.done"] == b"1"
    finish(worker, shared, 3, {"": 4})


def test_reduce_counts_empty_rank(worker, tmp_path, shared):
    args = [argument(0, "List", "group:0"), argument(1, "Iterator", "group:0")]
    scope = {"Ranks": {"count": 3, "assignment": "RoundRobinV1"}}
    op = operation(tmp_path, "summarize", args, "Reduce", scope)
    send(worker, op, {"pos:0": [10, 20], "pos:1": [1, 2]}, shared)
    for rank, expected in enumerate([9, 18, 0]):
        _, batch = response(worker, shared)
        assert batch.schema.metadata[b"tl.rank"] == str(rank).encode()
        assert batch.column(0).to_pylist() == [expected]
    finish(worker, shared, 3, {"": 3})


def test_empty_global_group(worker, tmp_path, shared):
    args = [argument(0, "List", "group:0"), argument(1, "Iterator", "group:1")]
    op = operation(tmp_path, "record_lengths", args, "ManyToMany", "Global", output="List")
    send(worker, op, {"pos:0": [], "pos:1": []}, shared)
    assert response(worker, shared)[1].column(0).to_pylist() == [0, 0]
    finish(worker, shared, 1, {"": 2})


def test_unused_alternative(worker, tmp_path, shared):
    op = routed(tmp_path, "choose", "Single", {p: schema(id="Int") for p in "AB"}, "Map1To1")
    send(worker, op, {"pos:0": [5, 7]}, shared)
    for i in [5, 7]:
        port, batch = response(worker, shared)
        assert port == "B" and batch.column(0).to_pylist() == [i]
    finish(worker, shared, 2, {"A": 0, "B": 2})


def test_state_frame_is_metadata(worker, shared):
    args = {k: {"Input": {"value": {"Slot": k}, "domain": k, "delivery": "Iterator"}} for k in ("pos:0", "kw:b")}
    op = leaf("Accumulator", args, {"": schema(value="Int")}, "Reduce")
    send(worker, op, {"pos:0": [1, 2], "kw:b": [3, 4]}, shared, {b"tl.resume": b"1"})
    assert response(worker, shared)[1].column(0).to_pylist() == [10]
    _, state = response(worker, shared)
    assert not state.num_rows and json.loads(state.schema.metadata[b"tl.state"]) == {"sum": 10}
    finish(worker, shared, 1, {"": 1})


def test_empty_leg(worker, tmp_path, shared):
    (tmp_path / "ops/test.py").write_text("def pair() -> tuple[list[int], list[int]]: return [11,12], []")
    op = leaf("pair", {}, {p: schema(value="Int") for p in "01"}, "Source")
    op["kind"]["Compute"]["call"]["output"] = "Independent"
    send(worker, op, shared=shared)
    for expected_port, values in [("0", [11, 12]), ("1", [])]:
        port, batch = response(worker, shared)
        assert port == expected_port and batch.column(0).type == pa.int64()
        assert batch.column(0).to_pylist() == values
    finish(worker, shared, 1, {"0": 2, "1": 0})


def test_late_error_has_no_success(worker, shared):
    op = leaf("invalid", {"pos:0": {"Literal": "7"}}, {"": schema(value="Int")}, "Source")
    send(worker, op, shared=shared)
    worker.shutdown(socket.SHUT_WR)
    assert stream_batch(worker, 1024, shared).column(0).to_pylist() == [*range(1023), 7]
    assert "expected int64" in response(worker, shared)
    assert worker.recv(1) == b""


def test_reused_process_clears_counts(worker, shared):
    op = leaf("next_value", {"pos:0": row_input()}, {"": schema(value="Int")})
    send(worker, op, {"pos:0": [10, 11]}, shared)
    assert response(worker, shared)[1].column(0).to_pylist() == [11, 12]
    finish(worker, shared, 2, {"": 2}, last=False)
    op = leaf("next_value", {"pos:0": {"Literal": "5"}}, {"": schema(value="Int")}, "Once")
    send(worker, op, shared=shared)
    assert response(worker, shared)[1].column(0).to_pylist() == [6]
    finish(worker, shared, 1, {"": 1})


@pytest.mark.parametrize("shared", [True, False])
@pytest.mark.parametrize("fault", ["truncated", "trailing", "extra"])
def test_worker_requires_exactly_one_complete_batch(worker, shared, fault):
    op = leaf("next_value", {"pos:0": row_input()}, {"": schema(value="Int")})
    batch = pa.record_batch({"pos:0": [10, 20]})
    with pa.BufferOutputStream() as stream:
        with pa.ipc.new_stream(stream, batch.schema) as out:
            out.write_batch(batch)
            if fault == "extra":
                out.write_batch(batch)
        data = stream.getvalue().to_pybytes()
    if fault == "truncated":
        data = data[:-8]
    if fault == "trailing":
        data += b"garbage" + data[-8:]
    worker.sendall(pack(json.dumps(op).encode()))
    if shared:
        fd = os.memfd_create("input", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
        with os.fdopen(fd, "wb", buffering=0) as backing:
            assert backing.write(data) == len(data)
            fcntl.fcntl(fd, 1033, 15)
            assert socket.send_fds(worker, [b"F"], [fd]) == 1
    else:
        worker.sendall(b"B" + pack(data))
    worker.shutdown(socket.SHUT_WR)
    reply = response(worker, shared)
    trailing = worker.recv(1024)
    assert isinstance(reply, str) and "single batch" in reply, reply
    assert not trailing


def test_negotiated_descriptor_never_changes_transport(tmp_path):
    trial = """
import errno
import resource
import pyarrow as pa
from tensorlane_native import Output
schema = pa.schema([pa.field('value', pa.int64(), False)], metadata={b'tl.port':b''})
out = Output({'':schema}, 0, [], None).writer((), {})
out.push(42)
frame = next(out.take())
sent = []
resource.setrlimit(resource.RLIMIT_NOFILE, (0,0))
try:
    frame.transfer(True, sent.append)
except OSError as error:
    assert error.errno == errno.EMFILE, error
else:
    raise AssertionError(f'expected failed F, sent {[type(v).__name__ for v in sent]}')
assert not sent
"""
    result = subprocess.run([sys.executable, "-IB", "-c", trial], cwd=tmp_path,
                            capture_output=True, timeout=10)
    assert result.returncode == 0, result.stderr.decode()


@pytest.mark.parametrize("shared", [True, False])
def test_native_transfer_counts_only_after_success(shared):
    out = writer()
    out.push(11)
    out.push(12)
    frame = next(out.take())

    def failure(payload):
        raise OSError("receiver disconnected")

    with pytest.raises(OSError, match="receiver disconnected"):
        frame.transfer(shared, failure)
    messages = []

    def sent(payload):
        if shared:
            assert fcntl.fcntl(payload, 1034) & 15 == 15
            messages.append(os.fstat(payload).st_size)
        else:
            assert isinstance(payload, bytes)
            messages.append(len(payload))

    result = frame.transfer(shared, sent)
    assert len(messages) == 1 and messages[0] > 0
    assert result == ("", 2)
