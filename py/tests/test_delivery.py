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


@pytest.mark.parametrize("iterator_first", [True, False])
def test_mixed_delivery_checks_alignment_after_the_final_page(worker, tmp_path, iterator_first):
    import json

    modes = ["Iterator", "List"] if iterator_first else ["List", "Iterator"]
    op = global_call(tmp_path, "combine", modes, [0, 0])
    args = "a: Iterator[int], b: list[int]" if iterator_first else "b: list[int], a: Iterator[int]"
    (tmp_path / "ops/invoke.py").write_text(f"""
from typing import Iterator
def combine({args}) -> Iterator[int]:
    yield sum(a) + sum(b)
""")
    cursor, closed = ("pos:0", "pos:1") if iterator_first else ("pos:1", "pos:0")
    for start in (0, 1):
        metadata = {b"tl.more": json.dumps([cursor]).encode(),
                    b"tl.lengths": json.dumps({cursor: start, "group:0": 3}).encode()}
        for n in (3, 2, 4):
            rows = {cursor: [1] * start + [None] * (3 - start), closed: [10, 20, 30]}
            send(worker, op, rows, metadata=metadata)
            assert worker.recv(1) == b"I" and payload(worker) == cursor.encode()
            send_batch(worker, {cursor: list(range(start + 1, n + 1))})
            if n != 3:
                assert "misaligned input columns" in response(worker)
            else:
                assert response(worker)[1].column("value").to_pylist() == [66]
                assert response(worker) is None


@pytest.mark.parametrize("shared", [False, True])
def test_iterator_to_iterator_before_producer_completion(worker, tmp_path, shared):
    """The test host forwards Arrow pages. The consumer releases the producer."""
    import socket
    from tempfile import TemporaryDirectory

    root = tmp_path / "source"
    root.mkdir()
    # pytest's base directory can exceed sun_path even before the test name.
    with (
        TemporaryDirectory(dir="/tmp", prefix="tl-") as directory,
        open_worker(root) as source,
        socket.socket(socket.AF_UNIX) as gate,
    ):
        address = f"{directory}/gate"
        gate.settimeout(5)
        gate.bind(address)
        gate.listen()
        (root / "ops/test.py").write_text(f"""
import socket

def produce():
    with socket.socket(socket.AF_UNIX) as control:
        control.settimeout(5)
        control.connect({address!r})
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


@pytest.mark.parametrize("scope, expected", [
    ({"Ranks": {"count": 3, "assignment": "RoundRobinV1"}}, [(714,), (52,), (63,)]),
    ({"Window": {"keys": 0, "count": 2}}, [(21,), (34,), (56,), (7,)]),
    ({"Window": {"keys": 1, "count": 2}}, [(2, 21), (2, 64), (1, 53), (1, 7)]),
    ({"Keyed": {"keys": 1}}, [(2, 6214), (1, 753)]),
])
def test_ready_replay_after_membership(worker, tmp_path, scope, expected):
    args = [argument(0, "Iterator", "group:0"), argument(1, "List", "group:0")]
    op = operation(tmp_path, "combine", args, "Reduce", scope)
    op["kind"]["Compute"]["call"]["order"] = "Ready"
    (tmp_path / "ops/invoke.py").write_text("""
from typing import Iterator
def combine(a: Iterator[int], b: list[int]) -> int:
    result = 0
    for i, j in zip(a, b, strict=True):
        assert i * 10 == j
        result = result * 10 + i
    return result
""")
    data = {"pos:0": list(range(1, 8)), "pos:1": list(range(10, 80, 10))}
    if next(iter(scope.values())).get("keys"):
        data["group:0.by:0"] = [2, 2, 1, 2, 1, 2, 1]
        op["outputs"][""] = schema(group_id="Int", value="Int")
    send(worker, op, data, metadata={b"tl.order": b'{"group:0":[6,4,5,1,2,0,3]}'})
    rows = []
    for _ in expected:
        _, batch = response(worker)
        rows.append(tuple(col[0].as_py() for col in batch.columns))
    assert response(worker) is None
    assert rows == expected


def test_keyed_iterator_header_has_exactly_one_origin(worker, tmp_path):
    args = [argument(i, "Iterator", f"group:{i}") for i in range(2)]
    op = operation(tmp_path, "combine", args, "Reduce", {"Keyed": {"keys": 1}})
    op["outputs"][""] = schema(k="Int", value="Int")
    (tmp_path / "ops/invoke.py").write_text("""
from typing import Iterator
def combine(a: Iterator[int], b: Iterator[int]) -> int:
    return sum(b) - sum(a)
""")
    keys = {"group:0.by:0": [8], "group:1.by:0": [8], "pos:0": [None], "pos:1": [None]}
    header = {b"tl.more": b'["pos:0","pos:1"]'}
    for lengths in (b'{"pos:0":0,"pos:1":0}', b'{"group:0":0,"group:1":0,"pos:0":0,"pos:1":0}'):
        send(worker, op, keys, metadata={**header, b"tl.lengths": lengths})
        assert "expected one key" in response(worker)
    header[b"tl.lengths"] = b'{"group:0":0,"pos:0":0,"pos:1":0}'
    send(worker, op, keys, metadata=header)
    for slot, data in [("pos:1", [6, 9]), ("pos:0", [2, 1, 5])]:
        assert worker.recv(1) == b"I" and payload(worker) == slot.encode()
        send_batch(worker, {slot: data})
    assert response(worker)[1].to_pydict() == {"k": [8], "value": [7]}
    assert response(worker, terminal={"scopes": 1, "rows": {"": 1}}) is None


def test_keyed_domain_order_is_a_permutation(worker, tmp_path):
    args = [argument(i, "Iterator", f"group:{i}") for i in range(2)]
    op = operation(tmp_path, "combine", args, "Reduce", {"Keyed": {"keys": 1}})
    op["outputs"][""] = schema(k="Int", value="Int")
    (tmp_path / "ops/invoke.py").write_text("""
from typing import Iterator
def combine(a: Iterator[int], b: Iterator[int]) -> int:
    return sum(b) - sum(a)
""")
    data = {"group:0.by:0": [8], "group:1.by:0": [9], "pos:0": [12], "pos:1": [21]}
    for order in (b'{"group:0":0,"group:1":1}', b'["group:1"]', b'["group:1","group:1"]',
                  b'["group:0","group:2"]', b'["group:0",[]]'):
        send(worker, op, data, metadata={b"tl.domains": order})
        assert "invalid collection domain order" in response(worker)
    send(worker, op, data, metadata={b"tl.domains": b'["group:1","group:0"]'})
    assert response(worker)[1].to_pydict() == {"k": [9], "value": [21]}
    assert response(worker)[1].to_pydict() == {"k": [8], "value": [-12]}
    assert response(worker, terminal={"scopes": 2, "rows": {"": 2}}) is None


def test_keyed_iterator_can_only_share_its_key_with_a_closed_list(worker, tmp_path):
    args = [argument(0, "Iterator", "group:0"), argument(1, "List", "group:1")]
    op = operation(tmp_path, "combine", args, "Reduce", {"Keyed": {"keys": 1}})
    op["outputs"][""] = schema(k="Int", value="Int")
    (tmp_path / "ops/invoke.py").write_text("""
from typing import Iterator
def combine(a: Iterator[int], b: list[int]) -> int:
    return sum(a) - sum(b)
""")
    data = {"group:0.by:0": [8, None], "group:1.by:0": [8, 7], "pos:0": [None, None], "pos:1": [2, 1]}
    header = {b"tl.more": b'["pos:0"]', b"tl.lengths": b'{"group:0":1,"pos:0":0}'}
    send(worker, op, data, metadata=header)
    assert "expected one key" in response(worker)
    data["group:1.by:0"] = [8, 8]
    send(worker, op, data, metadata=header)
    assert worker.recv(1) == b"I" and payload(worker) == b"pos:0"
    send_batch(worker, {"pos:0": [9, 3]})
    assert response(worker)[1].to_pydict() == {"k": [8], "value": [9]}
    assert response(worker, terminal={"scopes": 1, "rows": {"": 1}}) is None


def test_keyed_iterator_preserves_first_signed_zero(worker, tmp_path):
    import math

    args = [argument(0, "Iterator", "group:0"), argument(1, "List", "group:1")]
    op = operation(tmp_path, "combine", args, "Reduce", {"Keyed": {"keys": 1}})
    op["outputs"][""] = schema(k="Float", value="Int")
    (tmp_path / "ops/invoke.py").write_text("""
from typing import Iterator
def combine(a: Iterator[int], b: list[int]) -> int:
    return sum(a) - sum(b)
""")
    keys = {"group:0.by:0": [-0.0], "group:1.by:0": [0.0], "pos:1": [2]}
    signs = []
    for live, reverse in [(False, False), (True, False), (True, True)]:
        header = {b"tl.more": b'["pos:0"]', b"tl.lengths": b'{"pos:0":0}'} if live else {}
        if reverse:
            header[b"tl.domains"] = b'["group:1","group:0"]'
        send(worker, op, {**keys, "pos:0": [None if live else 9]}, metadata=header)
        if live:
            assert worker.recv(1) == b"I" and payload(worker) == b"pos:0"
            send_batch(worker, {"pos:0": [9]})
        row, = response(worker)[1].to_pylist()
        assert row["value"] == 7 and row["k"] == 0.0
        signs.append(math.copysign(1, row["k"]))
        assert response(worker, terminal={"scopes": 1, "rows": {"": 1}}) is None
    assert signs == [-1, -1, 1]
