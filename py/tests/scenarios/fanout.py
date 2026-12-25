"""One producer feeds independent consumers through scoped assignments."""
import socket

import pytest

from sdk_project import pipeline, repo
from sdk_retry import invoke


@pytest.mark.parametrize("mode", ["both", "early", "late"])
def test_slow_sibling_and_fast_iterator(repo, mode):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as receiver:
        receiver.bind(("127.0.0.1", 0))
        receiver.settimeout(6)
        pipeline(repo, """
from "leaf.py" import numbers, held, total
temp let a = numbers()
let slow = held(a.value group all)
let fast = total(a.value group all)
""", f"""
from collections.abc import Iterator
import socket

def signal(label, wait=False):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
        link.settimeout(15)
        link.sendto(label, {receiver.getsockname()!r})
        if wait and link.recv(8) != b"go":
            raise RuntimeError("unapproved release")

def numbers() -> Iterator[str]:
    yield "1"
    signal(b"first", True)
    yield "2" * (5 << 20)
    yield "3" * (5 << 20)
    signal(b"tail", True)
    if {mode == 'late'}:
        raise RuntimeError("late after both subscribers")
    yield "4"

def held(xs: Iterator[str]) -> int:
    assert next(xs) == "1"
    signal(b"slow", True)
    if {mode == 'early'}:
        return 1
    assert next(xs) == "2" * (5 << 20)
    assert next(xs) == "3" * (5 << 20)
    signal(b"caught")
    assert list(xs) == ["4"]
    return 1234

def total(xs: Iterator[str]) -> int:
    value = 0
    for s in xs:
        value += int(s[0])
        if value == 6:
            signal(b"fast")
    return value
""")
        run = ("run", "flow.tlane", "slow", "fast")
        rid = invoke(repo, *run, "--detach")["run_id"]
        waiting = {}

        def expect(*labels):
            remaining = set(labels)
            while remaining:
                try:
                    event, peer = receiver.recvfrom(8)
                except TimeoutError:
                    pytest.fail(str((remaining, invoke(repo, "status", rid, "--workers"))))
                assert event in remaining
                remaining.remove(event)
                if event in (b"first", b"tail", b"slow"):
                    waiting[event] = peer
                status = invoke(repo, "status", rid, "--workers")
                assert status["status"] == "running" and status["leases"] == 3, status

        def release(label):
            receiver.sendto(b"go", waiting.pop(label))

        try:
            expect(b"first", b"slow")
            release(b"first")
            expect(b"tail", b"fast")
            release(b"slow")
            if mode != "early":
                expect(b"caught")
            release(b"tail")
        finally:
            for label in list(waiting):
                release(label)
        done = invoke(repo, "wait", rid, status=int(mode == "late"))
        if mode == "late":
            assert done["status"] == "failed"
            assert invoke(repo, "branch") == []
            return
        assert done["status"] == "succeeded" and done["completed_rows"] == 6
        for name, value in (("slow", 1 if mode == "early" else 1234), ("fast", 10)):
            assert invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}"') == [{"value": value}]
        assert all(f.stat().st_size < 4096 for f in (repo / ".tensorlane/objects").rglob("*") if f.is_file())
        hit = invoke(repo, *run)
        assert hit["leases"] == hit["completed_rows"] == 0


@pytest.mark.parametrize("mode", ["maps", "retry", "cancel"])
def test_parallel_map_subscribers(repo, mode):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as receiver:
        receiver.bind(("127.0.0.1", 0))
        receiver.settimeout(6)
        pipeline(repo, """
from "leaf.py" import numbers, double, negate
temp let parent = numbers()
let a = double(parent.value)
let b = negate(parent.value)
""", f"""
from collections.abc import Iterator
import socket

ADDRESS = {receiver.getsockname()!r}

def numbers() -> Iterator[int]:
    yield 11
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        try:
            gate.bind(ADDRESS)
        except OSError:
            gate.settimeout(12)
            gate.sendto(b"hold", ADDRESS)
            if gate.recv(8) != b"go":
                raise RuntimeError("controlled failure on initial run")
    yield 12
    yield 11

def double(x: int) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
        link.sendto(b"twice", ADDRESS)
    return 2 * x

def negate(x: int) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
        link.sendto(b"negate", ADDRESS)
    return -x
""")
        run = ("run", "flow.tlane", "a", "b")
        rid = invoke(repo, *run, "--detach")["run_id"]
        signals = dict(receiver.recvfrom(8) for _ in range(3))
        assert set(signals) == {b"hold", b"twice", b"negate"}
        status = invoke(repo, "status", rid, "--workers")
        assert status["leases"] == sum(status["workers"].values()) == 3
        if mode == "cancel":
            assert invoke(repo, "cancel", rid)["cancelled"]
        else:
            receiver.sendto(b"go" if mode == "maps" else b"fail", signals[b"hold"])
        done = invoke(repo, "wait", rid, status=int(mode != "maps"))
        if mode != "maps":
            assert invoke(repo, "branch") == []
            if mode == "cancel":
                assert done["status"] == "cancelled" and done["completed_rows"] == 0
                return
            assert done["status"] == "failed"
    if mode == "retry":
        done = invoke(repo, "retry", "--workers", "1")
        assert done["retry_of"] == rid
    assert (done["status"], done["leases"], done["completed_rows"]) == ("succeeded", 3, 9)
    def rows(name):
        return invoke(repo, "sql", f'SELECT _pos, _id, value FROM "flow.tlane:{name}" ORDER BY _pos')
    a, b = rows("a"), rows("b")
    assert [r["value"] for r in a] == [22, 24, 22]
    assert [r["value"] for r in b] == [-11, -12, -11]
    assert [r["_pos"] for r in a] == [r["_pos"] for r in b] == [0, 1, 2]
    assert [r["_id"] for r in a] == [r["_id"] for r in b]
    assert len({r["_id"] for r in a}) == 3
    hit = invoke(repo, *run)
    assert hit["leases"] == hit["completed_rows"] == 0
    assert (rows("a"), rows("b")) == (a, b)


@pytest.mark.parametrize(
    ("kind", "release"),
    [("cross", None), ("early", None), ("ordinary", None), ("cross", b"a"), ("cross", b"b")],
    ids=["cross", "early", "ordinary", "left-first", "right-first"],
)
def test_shared_sample_fanout(repo, kind, release):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as receiver:
        receiver.bind(("127.0.0.1", 0))
        receiver.settimeout(4)
        sampled = "b" if kind == "cross" else "a"
        suffix = "combine(b.value,latest(a.value) group all)" if kind == "cross" else "fold(a.value group all)"
        pipeline(repo, f"""
from "leaf.py" import left, right, combine, fold
let a = left()
let b = right()
let first = combine(a.value,latest({sampled}.value) group all)
let other = {suffix}
""", f"""
from collections.abc import Iterator
import socket

def signal(label, hold=False):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as channel:
        channel.settimeout(12)
        channel.sendto(label, {receiver.getsockname()!r})
        if hold and channel.recv(8) != b"go":
            raise RuntimeError("unapproved release")

def left() -> Iterator[int]:
    yield 11
    signal(b"a", True)
    yield from (12, 13, 14)

def right() -> Iterator[int]:
    yield 1
    signal(b"b", True)
    yield from (2, 3)

def combine(xs: Iterator[int], side: int) -> int:
    first = next(xs)
    signal(bytes([side]))
    return first + sum(xs) + 100 * side

def fold(xs: Iterator[int]) -> int:
    first = next(xs)
    signal(str(first).encode())
    return first if {kind == 'early'} else first + sum(xs)
""")
        run = ("run", "flow.tlane", "first", "other")
        rid = invoke(repo, *run, "--detach")["run_id"]
        signals = {}
        complete = set()
        try:
            signals.update(receiver.recvfrom(8) for _ in range(2))
            assert set(signals) == ({b"a", b"b"} if kind == "cross" else {b"a", b"11"}), signals
            status = invoke(repo, "status", rid, "--workers")
            # Only the two producers or the producer and its ordinary reader can run.
            assert (status["leases"], status["completed_rows"]) == (2, 0), status
            assert invoke(repo, "branch") == []
            if release:
                # The newly sampled reader must consume the other producer's held prefix.
                receiver.sendto(b"go", signals.pop(release))
                complete.add(receiver.recv(8))
                sample, rows = (14, 4) if release == b"a" else (3, 3)
                assert complete == {bytes([sample])}
                status = invoke(repo, "status", rid, "--workers")
                assert (status["leases"], status["completed_rows"]) == (3, rows), status
                assert invoke(repo, "branch") == []
            for label, peer in signals.items():
                if label != b"11":
                    receiver.sendto(b"go", peer)
            expected = {bytes([3]), bytes([14])} if kind == "cross" else {bytes([14])}
            for _ in range(len(expected - complete)):
                complete.add(receiver.recv(8))
            assert complete == expected
        except TimeoutError:
            status = invoke(repo, "status", rid, "--workers")
            if status["status"] == "running":
                assert invoke(repo, "cancel", rid)["cancelled"]
            pytest.fail(f"sampled producer cannot finish with waiting readers, {signals}, {complete}, {status}")
        done = invoke(repo, "wait", rid, "--timeout", "8s")
        assert done["status"] == "succeeded", done
        assert done["leases"] == (4 if kind == "cross" else 3), done
        assert done["completed_rows"] == (9 if kind == "cross" else 6), done
        first = 350 if kind == "cross" else 1450
        other = {"cross": 1406, "early": 11, "ordinary": 50}[kind]
        for name, value in (("first", first), ("other", other)):
            assert invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}"') == [{"value": value}]
        hit = invoke(repo, *run)
        assert hit["leases"] == hit["completed_rows"] == 0


def test_retained_fanout_before_producer_exit(repo):
    """Known input length must not force fresh mapped siblings to reread a sealed table."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(5)
        pipeline(repo, """
from "leaf.py" import prepare, double, negate
let raw = [3, 5, 7]
let kept = prepare(raw.value)
let a = double(kept.value)
let b = negate(kept.value)
""", f"""
import atexit, os, socket

def signal(tag, hold=False):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
        link.settimeout(12)
        link.sendto(tag, {control.getsockname()!r})
        if hold and link.recv(8) != b"go":
            os._exit(17)

def prepare(x: int) -> int:
    if x == 7:
        atexit.register(signal, b"held", True)
    return x + 1

def double(x: int) -> int:
    if x == 4:
        signal(b"a")
    return 2 * x

def negate(x: int) -> int:
    if x == 4:
        signal(b"b")
    return -x
""")
        run = ("run", "flow.tlane", "a", "b")
        uid = invoke(repo, *run, "--detach")["run_id"]
        signals = {}
        try:
            signals.update(control.recvfrom(8) for _ in range(3))
            assert signals.keys() == {b"held", b"a", b"b"}
            status = invoke(repo, "status", uid, "--workers")
            assert (status["leases"], status["completed_rows"]) == (4, 3), status
            assert invoke(repo, "branch") == []
        except TimeoutError:
            pytest.fail(str((signals, invoke(repo, "status", uid, "--workers"))))
        finally:
            if b"held" in signals:
                control.sendto(b"go", signals[b"held"])
        done = invoke(repo, "wait", uid, "--timeout", "8s")
        assert (done["leases"], done["completed_rows"]) == (4, 12), done
    raw = invoke(repo, "sql", 'SELECT _id, _pos FROM "flow.tlane:raw" ORDER BY _pos')
    assert len(raw) == 3
    for name, values in [("kept", [4, 6, 8]), ("a", [8, 12, 16]), ("b", [-4, -6, -8])]:
        rows = invoke(repo, "sql", f'SELECT _id, _pos, value FROM "flow.tlane:{name}" ORDER BY _pos')
        assert rows == [dict(row, value=v) for row, v in zip(raw, values)]
    hit = invoke(repo, *run)
    assert hit["leases"] == hit["completed_rows"] == 0
