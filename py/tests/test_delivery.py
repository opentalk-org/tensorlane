"""Finite iterator dispatch and replay through the real Arrow socket."""
import pytest

from test_invocations import argument, operation
from test_worker import leaf, open_worker, payload, response, schema, send, send_batch, stream_batch, worker  # noqa: F401


def global_call(tmp_path, name, modes, domains):
    args = [argument(i, mode, f"group:{d}") for i, (mode, d) in enumerate(zip(modes, domains, strict=True))]
    op = operation(tmp_path, name, args, "ManyToMany", "Global", output="Iterator")
    op["kind"]["Compute"]["call"]["order"] = "Ready"
    return op


def test_output_before_end_of_finite_input(worker, tmp_path):
    op = global_call(tmp_path, "echo", ["Iterator"], [0])
    send(worker, op, {"pos:0": list(range(1024))}, metadata={b"tl.more": b'["pos:0"]'})
    assert stream_batch(worker, 1024).column("value").to_pylist() == list(range(1024))
    assert worker.recv(1) == b"I" and payload(worker) == b"pos:0"
    send_batch(worker, {"pos:0": [1024, 1025]}, shared=False)
    assert stream_batch(worker, 2).column("value").to_pylist() == [1024, 1025]
    assert response(worker) is None


def test_independent_iterator_cursors_request_only_consumed_pages(worker, tmp_path):
    op = global_call(tmp_path, "reverse", ["Iterator", "Iterator"], [0, 1])
    (tmp_path / "ops/invoke.py").write_text("""
from typing import Iterator
def reverse(a: Iterator[int], b: Iterator[int]) -> Iterator[int]:
    yield from b
    yield next(a)
""")
    send(worker, op, {"pos:0": [1], "pos:1": [2]}, metadata={b"tl.more": b'["pos:0","pos:1"]'})
    assert response(worker)[1].column("value").to_pylist() == [2]
    assert worker.recv(1) == b"I" and payload(worker) == b"pos:1"
    send_batch(worker, {"pos:1": [3, 4]})
    assert stream_batch(worker, 3).column("value").to_pylist() == [3, 4, 1]
    assert response(worker) is None


def test_ready_order_moves_both_projections(worker, tmp_path):
    op = global_call(tmp_path, "pairs", ["Iterator", "List"], [0, 0])
    (tmp_path / "ops/invoke.py").write_text("""
from typing import Iterator
def pairs(a: Iterator[int], b: list[int]) -> Iterator[int]:
    for x, y in zip(a, b, strict=True):
        yield x + y
""")
    data = {"pos:0": [1, 2, 3], "pos:1": [10, 20, 30]}
    replay = {b"tl.order": b'{"group:0":[1,2,0]}'}
    send(worker, op, data, metadata=replay)
    assert stream_batch(worker, 3).column("value").to_pylist() == [22, 33, 11]
    assert response(worker) is None
    send(worker, op, data, metadata={b"tl.order": b'{"group:0":[1,1,0]}'})
    assert "invalid delivery order" in response(worker)
    op["kind"]["Compute"]["call"]["order"] = "Input"
    send(worker, op, data, metadata=replay)
    assert "invalid delivery order" in response(worker)


@pytest.mark.parametrize("kind", ["List", "Broadcast", "Row"])
def test_only_incremental_arguments_can_request_more_pages(worker, tmp_path, kind):
    op = global_call(tmp_path, "echo", [kind], [0])
    send(worker, op, {"pos:0": [1]}, metadata={b"tl.more": b'["pos:0"]'})
    assert "only global iterator" in response(worker)


def test_mixed_delivery_checks_alignment_after_the_final_page(worker, tmp_path):
    op = global_call(tmp_path, "combine", ["Iterator", "List"], [0, 0])
    (tmp_path / "ops/invoke.py").write_text("""
from typing import Iterator
def combine(a: Iterator[int], b: list[int]) -> Iterator[int]:
    yield sum(a) + sum(b)
""")
    metadata = {b"tl.more": b'["pos:0"]', b"tl.lengths": b'{"pos:0":1,"group:0":3}'}
    for tail in ([2, 3], [2]):
        send(worker, op, {"pos:0": [1, None, None], "pos:1": [10, 20, 30]}, metadata=metadata)
        assert worker.recv(1) == b"I" and payload(worker) == b"pos:0"
        send_batch(worker, {"pos:0": tail})
        if len(tail) == 1:
            assert "misaligned input columns" in response(worker)
        else:
            assert response(worker)[1].column("value").to_pylist() == [66]
            assert response(worker) is None


@pytest.mark.parametrize("shared", [False, True])
def test_iterator_to_iterator_before_producer_completion(worker, tmp_path, shared):
    """The test host forwards Arrow pages. The consumer releases the producer."""
    import socket

    root = tmp_path / "source"
    root.mkdir()
    with open_worker(root) as source, socket.socket(socket.AF_UNIX) as gate:
        gate.settimeout(5)
        gate.bind(str(tmp_path / "gate"))
        gate.listen()
        (root / "ops/test.py").write_text("""
import socket

def produce():
    with socket.socket(socket.AF_UNIX) as control:
        control.settimeout(5)
        control.connect("../gate")
        for i in [11, 12, 13]:
            yield i
            assert control.recv(1) == b"!"
""")
        consumer = global_call(tmp_path, "consume", ["Iterator"], [0])
        (tmp_path / "ops/invoke.py").write_text("""
from typing import Iterator

def consume(rows: Iterator[int]) -> Iterator[int]:
    for row in rows:
        yield 2 * row
""")
        send(source, leaf("produce", {}, {"": schema(value="Int")}, "Source"), shared=shared)
        conn, _ = gate.accept()
        with conn:
            for i in (11, 12, 13):
                page = response(source, shared)[1]
                data = {"pos:0": page.column(0)}
                more = {b"tl.more": b'["pos:0"]'}
                if i == 11:
                    send(worker, consumer, data, shared, more)
                else:
                    send_batch(worker, data, shared, more)
                assert response(worker, shared)[1].column(0).to_pylist() == [2 * i]
                assert worker.recv(1) == b"I" and payload(worker) == b"pos:0"
                conn.sendall(b"!")
        assert response(source, shared) is None
        send_batch(worker, {"pos:0": []}, shared)
        assert response(worker, shared) is None


def test_keyed_iterator_pulls_only_the_assigned_members(worker, tmp_path):
    args = [argument(0, "Iterator", "group:0")]
    op = operation(tmp_path, "echo", args, "ManyToMany", {"Keyed": {"keys": 1}}, output="Iterator")
    op["outputs"][""] = schema(user="Int", value="Int")
    more = {b"tl.more": b'["pos:0"]'}
    header = {**more, b"tl.lengths": b'{"pos:0":0}'}
    send(worker, op, {"group:0.by:0": [7], "pos:0": [None]}, metadata=header)
    for x in [11, 12]:
        assert worker.recv(1) == b"I" and payload(worker) == b"pos:0"
        send_batch(worker, {"pos:0": [x]}, metadata=more)
        assert response(worker)[1].to_pydict() == {"user": [7], "value": [x]}
    assert worker.recv(1) == b"I" and payload(worker) == b"pos:0"
    send_batch(worker, {"pos:0": []})
    assert response(worker, terminal={"scopes": 1, "rows": {"": 2}}) is None
    send(worker, op, {"group:0.by:0": [7, 8], "pos:0": [None, None]}, metadata=header)
    assert "expected one key" in response(worker)
