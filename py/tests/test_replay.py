"""Automatic attempts replay opaque iterators without publishing duplicate prefixes."""
from concurrent.futures import ThreadPoolExecutor
import socket

import pytest

from sdk_project import kill_isolated_host, pipeline, repo
from sdk_retry import invoke


@pytest.mark.parametrize("change", ["none", "prefix", "cursor"])
def test_verify_partial_output_and_consumption(repo, change):
    target = "flow.tlane:answer"
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        witness.settimeout(0.1)
        pipeline(repo, """
from "leaf.py" import merge
let source = [1,2,3,4,5,6,7,8,9,10,11,12]
let answer = merge(source.value, source.value group all)
tune answer { retries=2 }
""", f"""
from collections.abc import Iterator
import socket

def merge(x: Iterator[int], y: Iterator[int]) -> Iterator[int]:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(6)
        gate.sendto(b"attempt", {witness.getsockname()!r})
        action = gate.recv(32)
        a = [next(x) for _ in range(8 if action == b"cursor" else 9)]
        b = next(y)
        yield 5 if action == b"prefix" else 4
        if action == b"fail":
            raise ValueError("after first output")
        if action != b"cursor":
            yield sum(a) + b
            yield sum(x) + sum(y)
""")
        seen = 0
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(invoke, repo, "run", target, status=int(change != "none"))
            while not result.done():
                try:
                    data, addr = witness.recvfrom(32)
                except TimeoutError:
                    continue
                assert data == b"attempt"
                witness.sendto(b"fail" if not seen else change.encode(), addr)
                seen += 1
        run = result.result()
        assert seen == 2, run
        if change != "none":
            assert run["status"] == "failed"
            assert ("emitted prefix" if change == "prefix" else "iterator position") in run["error"]
            assert invoke(repo, "branch") == []
            return
        assert run["status"] == "succeeded"
        output = invoke(repo, "sql", f'SELECT value FROM "{target}" ORDER BY _pos')
        assert output == [{"value": i} for i in [4, 46, 110]]
        assert invoke(repo, "run", target)["leases"] == 0


@pytest.mark.parametrize("concurrency", [1, 3])
def test_select_different_messages_inside_fully_failed_map(repo, concurrency):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as blocked:
        blocked.bind(("127.0.0.1", 0))
        pipeline(repo, f"""
from "leaf.py" import probe
let data = [1,2,3]
let answer = probe(data.value)
tune answer {{ concurrency={concurrency} }}
""", f"""
import socket

{'async ' if concurrency == 3 else ''}def probe(x: int) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        try:
            gate.bind({blocked.getsockname()!r})
        except OSError:
            raise RuntimeError(f"unavailable_{{x}}") from None
    return x * 3
""")
        target = "flow.tlane:answer"
        failed = invoke(repo, "run", target, status=1)
        assert failed["failed_rows"] == 3
        assert invoke(repo, "branch") == []
    partial = invoke(repo, "retry", "--filter", "message LIKE '%unavailable_2%'", status=3)
    assert partial["failed_rows"] == 2 and partial["completed_rows"] == 1
    assert invoke(repo, "branch") == []
    messages = invoke(repo, "sql", f"SELECT message FROM errors WHERE job = '{partial['run_id']}'")
    assert len(messages) == 2
    for i in [1, 3]:
        assert any(f"unavailable_{i}" in row["message"] for row in messages)
    assert invoke(repo, "retry", "--only-errors")["status"] == "succeeded"
    rows = invoke(repo, "sql", f'SELECT value FROM "{target}" ORDER BY _pos')
    assert rows == [{"value": i} for i in (3, 6, 9)]


@pytest.mark.parametrize("scope", ["row", "expand", "window", "rank", "key"])
def test_process_replicas_publish_in_parent_order(repo, scope):
    expand = scope == "expand"
    clause = {"window": ", @batch=2", "rank": ", @ranks=2", "key": " group by data.k"}.get(scope)
    signal = [3, 7] if scope == "window" else [4, 6] if clause else [1, 3]
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        witness.settimeout(8)
        pipeline(repo, f"""
from "leaf.py" import probe
let data = [{{x:1,k:1}},{{x:2,k:2}},{{x:3,k:1}},{{x:4,k:2}}]
let answer = probe(data.x{clause or ""})
tune answer {{ replicas=2 }}
""", f"""
import os
import socket

def probe(xs: {"list[int]" if clause else "int"}) -> {"list[int]" if expand else "int"}:
    n = {"sum(xs)" if clause else "xs"}
    if n in {signal!r}:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
            gate.settimeout(8)
            gate.sendto(f"{{os.getpid()}} {{n}}".encode(), {witness.getsockname()!r})
            if gate.recv(1) != b"y":
                raise ValueError("missing peer")
    return {"[n, -n]" if expand else "n"}
""")
        target = "flow.tlane:answer"
        invoke(repo, "run", "flow.tlane:data")
        run = invoke(repo, "run", target, "--detach")
        peers = {}
        for _ in range(2):
            data, addr = witness.recvfrom(128)
            pid, n = map(int, data.split())
            peers[n] = (pid, addr)
        assert set(peers) == set(signal) and len({pid for pid, _ in peers.values()}) == 2
        for n in reversed(signal):
            witness.sendto(b"y", peers[n][1])
        assert invoke(repo, "wait", run["run_id"])["status"] == "succeeded"
        output = invoke(repo, "sql", f'SELECT value FROM "{target}" ORDER BY _pos')
        expected = signal if clause else [n for i in range(1, 5) for n in ((i, -i) if expand else (i,))]
        assert output == [{"value": i} for i in expected]
        assert invoke(repo, "run", target)["leases"] == 0


def test_retry_selects_rows_across_stored_blocks(repo):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        witness.settimeout(4)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as blocked:
            blocked.bind(("127.0.0.1", 0))
            pipeline(repo, """
from "leaf.py" import numbers, probe
let data = numbers()
let answer = probe(data.value)
""", f"""
from collections.abc import Iterator
import socket

def numbers() -> Iterator[int]:
    yield from range(5000)

def probe(x: int) -> int:
    if x in (0, 511, 2047, 2048, 4097, 4999):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as conn:
            conn.sendto(str(x).encode(), {witness.getsockname()!r})
        if x in (0, 2048, 4999):
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
                gate.bind({blocked.getsockname()!r})
    return x + 1
""")
            invoke(repo, "run", "flow.tlane:data")
            target = "flow.tlane:answer"
            failed = invoke(repo, "run", target, status=3)
            assert failed["failed_rows"] == 3 and failed["completed_rows"] == 4997
            assert [int(witness.recv(8)) for _ in range(6)] == [0, 511, 2047, 2048, 4097, 4999]
        assert invoke(repo, "retry", "--only-errors")["status"] == "succeeded"
        assert [int(witness.recv(8)) for _ in range(3)] == [0, 2048, 4999]
        query = f'SELECT count(*) AS bad FROM "{target}" WHERE value != _pos + 1'
        assert invoke(repo, "sql", query) == [{"bad": 0}]


@pytest.mark.parametrize(("options", "expected"), [
    (", @batch=2", [3, 7, 11]),
    (", @ranks=3", [5, 7, 9]),
    (" group by data.k", [5, 7, 9]),
])
def test_collection_attempt_preserves_completed_siblings(repo, options, expected):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        witness.settimeout(8)
        pipeline(repo, f"""
from "leaf.py" import total
let data = [{{k:1,x:1}},{{k:2,x:2}},{{k:3,x:3}},{{k:1,x:4}},{{k:2,x:5}},{{k:3,x:6}}]
let answer = total(data.x{options})
tune answer {{ retries=2 }}
""", f"""
import socket

def total(xs: list[int]) -> int:
    result = sum(xs)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(6)
        gate.sendto(bytes([result]), {witness.getsockname()!r})
        if gate.recv(1) != b"y":
            raise ValueError("temporary failure")
    return result
""")
        target = "flow.tlane:answer"
        run = invoke(repo, "run", target, "--detach")
        for i, count in enumerate([expected[0], 7, 7, expected[2]]):
            data, addr = witness.recvfrom(4)
            assert data == bytes([count])
            witness.sendto(b"n" if i == 1 else b"y", addr)
        assert invoke(repo, "wait", run["run_id"])["status"] == "succeeded"
        output = invoke(repo, "sql", f'SELECT value FROM "{target}" ORDER BY _pos')
        assert output == [{"value": i} for i in expected]


def test_split_failed_vector_and_retry_only_one_position(repo):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        witness.settimeout(4)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as block:
            block.bind(("127.0.0.1", 0))
            pipeline(repo, """
from "leaf.py" import apply
let data = [1,2,3,4,5,6]
let answer = apply(data.value, @batch<=6)
""", f"""
import socket

def apply(xs: list[int]) -> list[int]:
    if len(xs) > 3:
        raise MemoryError("reduce width")
    if 3 in xs:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
            gate.bind({block.getsockname()!r})
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as report:
        report.sendto(bytes(xs), {witness.getsockname()!r})
    return [2*x for x in xs]
""")
            target = "flow.tlane:answer"
            failed = invoke(repo, "run", target, status=3)
            assert failed["failed_rows"] == 1 and failed["completed_rows"] >= 5
            assert b"".join(witness.recv(8) for _ in range(3)) == bytes([1, 2, 4, 5, 6])
        assert invoke(repo, "retry", "--only-errors")["status"] == "succeeded"
        assert witness.recv(8) == bytes([3])
        rows = invoke(repo, "sql", f'SELECT value FROM "{target}" ORDER BY _pos')
        assert rows == [{"value": i * 2} for i in range(1, 7)]


@pytest.mark.parametrize("scope", ["expand", "rank", "vector"])
def test_concurrent_closed_scopes_keep_order(repo, scope):
    expand = scope == "expand"
    vector = scope == "vector"
    clause = {"expand": "", "rank": ", @ranks=3", "vector": ", @batch<=2"}[scope]
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        witness.settimeout(8)
        pipeline(repo, f"""
from "leaf.py" import probe
let data = [1,2,3,4,5,6]
let answer = probe(data.value{clause})
tune answer {{ concurrency=2 }}
""", f"""
import socket

def probe(xs: {"int" if expand else "list[int]"}) -> {"list[int]" if expand or vector else "int"}:
    value = {"xs" if expand else "sum(xs)"}
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(6)
        gate.sendto(bytes([value]), {witness.getsockname()!r})
        gate.recv(1)
    return {"[value]" if expand else "xs" if vector else "value"}
""")
        target = "flow.tlane:answer"
        invoke(repo, "run", "flow.tlane:data")
        run = invoke(repo, "run", target, "--detach")
        expected = [5, 7, 9] if scope == "rank" else [1, 2, 3, 4, 5, 6]
        notices = [3, 7, 11] if vector else expected
        seen = dict(witness.recvfrom(4) for _ in range(2))
        for value in (notices[1], notices[0]):
            witness.sendto(b"y", seen[bytes([value])])
        for _ in notices[2:]:
            _, address = witness.recvfrom(4)
            witness.sendto(b"y", address)
        assert invoke(repo, "wait", run["run_id"])["status"] == "succeeded"
        output = invoke(repo, "sql", f'SELECT value FROM "{target}" ORDER BY _pos')
        assert output == [{"value": i} for i in expected]


@pytest.mark.parametrize("source", [False, True])
def test_linked_retry_verifies_durable_iterator_prefix_after_restart(repo, source):
    target = "flow.tlane:answer"
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        witness.settimeout(8)
        pipeline(repo, f"""
from "leaf.py" import produce
let data = [1,2,3,4,5]
let answer = produce({"" if source else "data.value, data.value group all"})
""", f"""
from collections.abc import Iterator
import socket

def produce({"" if source else "x: Iterator[int], y: Iterator[int]"}) -> Iterator[int]:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(6)
        gate.sendto(b"attempt", {witness.getsockname()!r})
        action = gate.recv(32)
    {"x = iter(range(1,6)); y = iter(range(1,6))" if source else ""}
    left = [next(x) for _ in range(2 if action == b"cursor" else 3)]
    right = next(y)
    yield 11 if action == b"prefix" else 10
    if action == b"fail":
        raise RuntimeError("interrupted output")
    if action != b"cursor":
        yield sum(left) + right
        yield sum(x) + sum(y)
""")
        if not source:
            invoke(repo, "run", "flow.tlane:data")
        branch = invoke(repo, "branch")
        actions = ["fail", "prefix", "ok"] if source else ["fail", "cursor", "prefix", "ok"]
        with ThreadPoolExecutor(max_workers=1) as pool:
            for action in actions:
                args = ["run", target] if action == "fail" else ["retry", "--only-errors"]
                run = pool.submit(invoke, repo, *args, status=int(action != "ok"))
                data, address = witness.recvfrom(32)
                assert data == b"attempt"
                witness.sendto(action.encode(), address)
                status = run.result()
                if action == "ok":
                    assert status["status"] == "succeeded"
                    break
                error = {"fail": "interrupted output", "cursor": "iterator position",
                         "prefix": "emitted prefix"}[action]
                assert error in status["error"]
                assert invoke(repo, "branch") == branch
                kill_isolated_host(repo)
        rows = invoke(repo, "sql", f'SELECT value FROM "{target}" ORDER BY _pos')
        assert rows == [{"value": i} for i in [10, 7, 23]]
        assert invoke(repo, "run", target)["leases"] == 0


def test_closed_window_and_keyed_iterators_cross_storage_pages(repo):
    (repo / "ops").mkdir()
    (repo / "ops/leaf.py").write_text("""
from collections.abc import Iterator
from ._types import Item

def source() -> Iterator[Item]:
    for i in range(4101):
        yield Item(k=i%3, x=i)

def total(xs: Iterator[int]) -> int:
    return sum(xs)
""")
    pipeline(repo, """
from "ops/leaf.py" import source, total
type Item { k:int, x:int }
let data = source()
let windows = total(data.x, @batch=997)
let keyed = total(data.x group by data.k)
let both = total(data.x group by data.k, @batch=997)
""")
    invoke(repo, "run", "flow.tlane:data")
    all_rows = range(4101)
    groups = [all_rows[i::3] for i in range(3)]

    def windows(group):
        return [sum(group[i:i+997]) for i in range(0, len(group), 997)]

    for table, totals in [
        ("windows", windows(all_rows)),
        ("keyed", list(map(sum, groups))),
        ("both", [n for group in groups for n in windows(group)]),
    ]:
        target = f"flow.tlane:{table}"
        assert invoke(repo, "run", target)["status"] == "succeeded"
        output = invoke(repo, "sql", f'SELECT value FROM "{target}" ORDER BY _pos')
        assert output == [{"value": i} for i in totals]
        assert invoke(repo, "run", target)["leases"] == 0
