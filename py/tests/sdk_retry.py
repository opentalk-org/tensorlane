"""Linked retries through the installed worker and real CLI."""
import json
import os
import socket
import subprocess

import pytest

from sdk_project import pipeline, repo


def invoke(repo, *args, status=0, stdin=None):
    proc = subprocess.run([os.environ["TL_BIN"], "--json", *args], cwd=repo,
                          capture_output=True, timeout=30, text=True, input=stdin)
    assert proc.returncode == status, (args, proc.stdout, proc.stderr)
    return json.loads(proc.stdout)


def tree(repo, revision):
    return subprocess.check_output(["git", "rev-parse", revision + "^{tree}"], cwd=repo)


@pytest.mark.parametrize("options", [
    (),
    ("--only-errors",),
    ("--filter", "TRUE"),
    ("--only-errors", "--filter", "2 + 3 = 5"),
    ("--filter", "job IS NOT NULL"),
    ("--only-errors", "--filter", "message LIKE '%OSError%' AND op IS NOT NULL")
])
def test_retry_reopens_failed_tree_and_reuses_completed_stages(repo, options):
    log = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    log.bind(("127.0.0.1", 0))
    log.settimeout(3)
    block = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    block.bind(("127.0.0.1", 0))
    pipeline(repo, """
from "leaf.py" import first, second
let data = [2, 4, 6]
let a = first(data.value)
let answer = second(a.value)
""", f"""
import socket

def first(x: int) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as out:
        out.sendto(bytes([x]), {log.getsockname()!r})
    return x * 2

def second(x: int) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.bind({block.getsockname()!r})
    return x + 7
""")
    failed = invoke(repo, "run", "flow.tlane:answer", status=1)
    assert failed["status"] == "failed" and failed["completed_rows"] == 6, failed
    assert [log.recv(1)[0] for _ in range(3)] == [2, 4, 6]
    old = invoke(repo, "status", failed["run_id"])
    for predicate in (() if options else ("FALSE", "1 > 2", "(", "TRUE) LIMIT 1 --")):
        rejected(repo, "retry", "--only-errors", "--filter", predicate)
    if not options:
        rejected(repo, "retry", "--filter", "message LIKE '%other failure%'")
        rejected(repo, "retry", "--filter", "job = 'unrelated'")
        rejected(repo, "retry", "--filter", "job")
    block.close()
    (repo / "leaf.py").write_text("raise Exception('checkout used')\n")
    fresh = invoke(repo, "retry", "--workers", "1", *options)
    assert fresh["status"] == "succeeded"
    assert fresh["retry_of"] == failed["run_id"] != fresh["run_id"]
    assert fresh["git_sha"] != failed["git_sha"]
    assert invoke(repo, "log")[0]["retry_of"] == failed["run_id"]
    assert tree(repo, fresh["git_sha"]) == tree(repo, failed["git_sha"])
    assert fresh["leases"] == 1 and fresh["completed_rows"] == 3, fresh
    log.setblocking(False)
    with pytest.raises(BlockingIOError):
        log.recv(1)
    log.close()
    assert invoke(repo, "status", failed["run_id"]) == old
    assert invoke(repo, "sql", 'select value from "flow.tlane:answer" order by _pos') == [
        {"value": 11}, {"value": 15}, {"value": 19}
    ]


def rejected(repo, *args):
    before = subprocess.check_output(["git", "for-each-ref", "refs/tl/runs"], cwd=repo)
    result = subprocess.run([os.environ["TL_BIN"], "--json", *args], cwd=repo,
                            capture_output=True, timeout=30, text=True)
    assert result.returncode != 0, (args, result)
    after = subprocess.check_output(["git", "for-each-ref", "refs/tl/runs"], cwd=repo)
    assert before == after, f"{args} unexpectedly captured a new Git revision"
    return result.stderr


def test_reject_retry_without_a_failed_run(repo):
    pipeline(repo, "let data = [1,2,3]\n")
    rejected(repo, "retry")
    done = invoke(repo, "run", "flow.tlane:data")
    for args in ([], [done["run_id"]], ["missing"], ["--workers", "0"], ["--from", "main"]):
        rejected(repo, "retry", *args)
    assert invoke(repo, "status", done["run_id"]) == done


def test_retry_conflict_is_denied_before_capture(repo):
    import tensorlane as tl

    pipeline(repo, """
from "leaf.py" import stop
external records: { key id: int, x: int }
let answer = stop(records.x)
""", """
def stop(x: int) -> int:
    raise RuntimeError("interrupted")
""")
    records = tl.connect(repo).table("flow.tlane:records")
    records.append([dict(id=i, x=i+2) for i in range(3)])
    failed = invoke(repo, "run", "flow.tlane:answer", status=1)
    records.upsert(dict(id=1, x=1024))
    rejected(repo, "retry", failed["run_id"])
    assert invoke(repo, "sql", 'select x from "flow.tlane:records" order by _pos') == [
        {"x": 2}, {"x": 1024}, {"x": 4}
    ]


@pytest.mark.parametrize("fail", ["producer", "subscriber"])
def test_retry_recomputes_ephemeral_parent(repo, fail):
    from concurrent.futures import ThreadPoolExecutor
    from time import monotonic

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.bind(("127.0.0.1", 0))
        gate.settimeout(4)
        pipeline(repo, """
from "leaf.py" import source, consume
temp let raw = source()
let answer = consume(raw.value group all)
""", f"""
from collections.abc import Iterator
import socket

def signal(msg: str) -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as channel:
        channel.settimeout(6)
        channel.sendto(msg.encode(), {gate.getsockname()!r})
        if channel.recvfrom(4)[0] != b"ok":
            raise RuntimeError("controlled failure in " + msg)

def source() -> Iterator[int]:
    yield 11
    signal("producer")
    yield 12

def consume(rows: Iterator[int]) -> int:
    assert next(rows) == 11
    signal("first")
    tail = list(rows)
    assert tail == [12]
    signal("subscriber")
    return 11 + tail[0]
""")
        admitted = invoke(repo, "run", "flow.tlane:answer", "--detach")
        uid = admitted["run_id"]
        signals = dict(gate.recvfrom(32) for _ in range(2))
        assert set(signals) == {b"producer", b"first"}
        gate.sendto(b"ok", signals[b"first"])
        gate.sendto(b"no" if fail == "producer" else b"ok", signals[b"producer"])
        if fail == "subscriber":
            msg, peer = gate.recvfrom(32)
            assert msg == b"subscriber"
            deadline = monotonic() + 4
            while invoke(repo, "status", uid)["completed_rows"] != 2:
                assert monotonic() < deadline
            gate.sendto(b"no", peer)
        failure = invoke(repo, "wait", uid, status=1)
        assert failure["status"] == "failed" and invoke(repo, "branch") == []
        with ThreadPoolExecutor(1) as pool:
            retry = pool.submit(invoke, repo, "retry")
            try:
                signals = dict(gate.recvfrom(32) for _ in range(2))
            except TimeoutError:
                retry.result()
                raise
            assert set(signals) == {b"producer", b"first"}
            for peer in signals.values():
                gate.sendto(b"ok", peer)
            msg, peer = gate.recvfrom(32)
            assert msg == b"subscriber"
            gate.sendto(b"ok", peer)
            result = retry.result()
        assert result["retry_of"] == uid and result["status"] == "succeeded"
        assert result["leases"] == 2 and result["completed_rows"] == 3
        assert invoke(repo, "sql", 'SELECT * FROM "flow.tlane:answer"') == [{"value": 23}]
        assert invoke(repo, "run", "flow.tlane:answer")["leases"] == 0


def test_retry_retains_sealed_descendant_of_temporary_output(repo):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as blocked:
        blocked.bind(("127.0.0.1", 0))
        pipeline(repo, """
from "leaf.py" import source, total, finish
temp let a = source()
let b = total(a.value group all)
let answer = finish(b.value)
""", f"""
from collections.abc import Iterator
import socket

def source() -> Iterator[int]:
    yield 11
    yield 12

def total(xs: Iterator[int]) -> int:
    return sum(xs)

def finish(n: int) -> int:
    assert n == 23
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        try:
            sock.bind({blocked.getsockname()!r})
        except OSError:
            raise RuntimeError("controlled failure after seal") from None
    return n + 1
""")
        first = invoke(repo, "run", "flow.tlane:answer", status=1)
        assert first["status"] == "failed" and first["completed_rows"] == 3
        assert "controlled failure after seal" in first["error"]
        again = invoke(repo, "retry", first["run_id"], status=1)
        assert "status" in again, again
        assert again["status"] == "failed" and again["retry_of"] == first["run_id"]
        assert again["leases"] == 1 and again["completed_rows"] == 0
        assert "controlled failure after seal" in again["error"]
        assert invoke(repo, "branch") == []
    done = invoke(repo, "retry", again["run_id"])
    assert done["retry_of"] == again["run_id"] and done["status"] == "succeeded"
    assert done["leases"] == 1 and done["completed_rows"] == 1
    assert invoke(repo, "sql", 'SELECT * FROM "flow.tlane:answer"') == [{"value": 24}]
    assert invoke(repo, "run", "flow.tlane:answer")["leases"] == 0



@pytest.mark.parametrize("kind", ["closed_map", "multiple_sources"])
def test_one_worker_replays_temporary_data(repo, kind):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as blocked:
        blocked.bind(("127.0.0.1", 0))
        graph = """
let base = [1,2,1]
let first = triple(base.value)
temp let wide = expand(first.value)
let answer = collapse(wide.value)
""" if kind == "closed_map" else """
temp let a = left()
temp let b = right()
let answer = combine(a.value,b.value cogroup all)
"""
        symbols = "triple, expand, collapse" if kind == "closed_map" else "left, right, combine"
        pipeline(repo, f'from "leaf.py" import {symbols}\n' + graph, f"""
from collections.abc import Iterator
import socket

def check():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        try:
            sock.bind({blocked.getsockname()!r})
        except OSError:
            raise RuntimeError("intentional final step failure") from None

def left() -> Iterator[str]:
    for row in [2,3]:
        yield str(row) * (5 << 20)

def right() -> Iterator[int]:
    yield 11
    yield 12

def combine(a: Iterator[str], b: Iterator[int]) -> int:
    check()
    assert list(b) == [11,12]
    assert list(a) == ["2" * (5 << 20), "3" * (5 << 20)]
    return 23

def triple(x: int) -> int:
    return x * 3

def expand(x: int) -> str:
    return str(x) * (3 << 20)

def collapse(x: str) -> int:
    check()
    assert x == x[0] * (3 << 20)
    return int(x[0]) + 1
""")
        failed = invoke(repo, "run", "flow.tlane:answer", status=1)
        assert failed["status"] == "failed" and invoke(repo, "branch") == []
        assert "intentional final step failure" in failed["error"], failed
    reply = invoke(repo, "retry", "--workers", "1")
    assert reply["status"] == "succeeded" and reply["retry_of"] == failed["run_id"]
    assert reply["leases"] == (2 if kind == "closed_map" else 3), reply
    def rows(name):
        return invoke(repo, "sql", f'select _id, _pos, value from "flow.tlane:{name}" order by _pos')
    if kind == "closed_map":
        assert rows("answer") == [{**row, "value": row["value"] + 1} for row in rows("first")]
    else:
        assert [row["value"] for row in rows("answer")] == [23]
    objects = repo / ".tensorlane/objects"
    assert all(f.stat().st_size < 4096 for f in objects.rglob("*") if f.is_file())
    assert invoke(repo, "run", "flow.tlane:answer")["leases"] == 0


@pytest.mark.parametrize("options", [
    (), ("--only-errors",), ("--filter", "value = 2 AND message LIKE '%OSError%'")
])
def test_retry_carries_sibling_across_blocked_descendants(repo, options):
    from sdk_project import kill_isolated_host

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        witness.settimeout(4)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
            gate.bind(("127.0.0.1", 0))
            pipeline(repo, """
from "leaf.py" import apply, reduce_all, twice, sibling
let source = [1,2,3,4]
let mapped = apply(source.value)
let total = reduce_all(mapped.value group all)
let answer = twice(total.value)
let other = sibling()
""", f"""
import socket
import time

def signal(value: int) -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as log:
        log.sendto(bytes([value]), {witness.getsockname()!r})

def apply(value: int) -> int:
    signal(value)
    if value == 2:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as check:
            check.bind({gate.getsockname()!r})
    return 3 * value

def reduce_all(values: list[int]) -> int:
    signal(8)
    return sum(values)

def twice(value: int) -> int:
    return value * 2

def sibling() -> int:
    time.sleep(0.25)
    signal(9)
    return 9
""")
            invoke(repo, "run", "flow.tlane:source")
            before = invoke(repo, "branch")
            result = invoke(repo, "run", "flow.tlane", "answer", "other", status=3)
            assert result["failed_rows"] == 1
            assert sorted(witness.recv(1)[0] for _ in range(5)) == [1, 2, 3, 4, 9]
            assert invoke(repo, "branch") == before
        kill_isolated_host(repo)
        run = invoke(repo, "retry", *options)
        assert run["status"] == "succeeded"
        assert [witness.recv(1)[0] for _ in range(2)] == [2, 8]
        assert invoke(repo, "sql", 'select value from "flow.tlane:answer"') == [{"value": 60}]
        assert invoke(repo, "sql", 'select value from "flow.tlane:other"') == [{"value": 9}]


def test_retry_filtered_root_keeps_its_subtree_pending(repo):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.bind(("127.0.0.1", 0))
        pipeline(repo, """
from "leaf.py" import gated, total
let one = gated(1)
let two = gated(2)
let a = total(one.value group all)
let b = total(two.value group all)
""", f"""
import socket

def gated(number: int) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
        try:
            probe.bind({gate.getsockname()!r})
        except OSError:
            raise RuntimeError(f"unavailable-{{number}}")
    return number

def total(numbers: list[int]) -> int:
    return sum(numbers)
""")
        failed = invoke(repo, "run", "flow.tlane", "a", "b", status=1)
        assert failed["failed_rows"] == 2
    partial = invoke(repo, "retry", "--filter", "message LIKE '%unavailable-1%'", status=3)
    assert partial["leases"] == 2 and partial["failed_rows"] == 1
    assert invoke(repo, "branch") == []
    done = invoke(repo, "retry", "--only-errors")
    assert done["leases"] == 2 and done["status"] == "succeeded"
    for table, expected in (("a", 1), ("b", 2)):
        assert invoke(repo, "sql", f'select value from "flow.tlane:{table}"') == [{"value": expected}]
