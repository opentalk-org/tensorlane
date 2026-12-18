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
