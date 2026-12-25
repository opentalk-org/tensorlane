"""One logical driving domain can supply several aligned arguments."""
import socket

import pytest

from sdk_project import pipeline, repo, finish
from sdk_retry import invoke


@pytest.mark.parametrize("kind", ["window", "ready", "ranks", "list_ranks", "keyed"])
def test_partitioned_side_inputs(repo, kind):
    rows = [(8, 11), (4, 12), (8, 13), (4, 14), (8, 15)]
    options = {
        "window": ", @batch=2",
        "ready": ', @batch=2, @order="ready"',
        "ranks": ", @ranks=7",
        "list_ranks": ", @ranks=7",
        "keyed": " group by data.k, @batch=2",
    }
    held = kind in ("window", "ready")
    temporary = kind != "window"
    (repo / "ops").mkdir()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(4)
        (repo / "ops/leaf.py").write_text(f"""
from ._types import Item
from collections.abc import Iterator
import socket

def signal(value, hold=False):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.settimeout(12)
        s.sendto(str(value).encode(), {control.getsockname()!r})
        if hold:
            assert s.recv(2) == b"go"

def source() -> Iterator[Item]:
    for i, (k, v) in enumerate({rows!r}):
        yield Item(k=k, v=v)
        if i == 1 and {held}:
            signal("source", True)

def supply() -> Iterator[int]:
    yield from (3, 5, 7)

def total(keys: {"list" if kind == "list_ranks" else "Iterator"}[int], values: list[int], side: list[int], last: int) -> int:
    pairs = zip(keys, values, strict=True)
    value = sum(side) + last + sum(i * (100*k + v) for i, (k, v) in enumerate(pairs, 1))
    signal(value)
    return value
""")
        pipeline(repo, f"""
from "ops/leaf.py" import source, supply, total
type Item {{ k:int, v:int }}
{"temp " if temporary else ""}let data = source()
let lookup = supply()
let out = total(data.k, data.v, broadcast(lookup.value), latest(lookup.value){options[kind]})
""")
        run = ("run", "flow.tlane:out")
        uid = invoke(repo, *run, "--detach")["run_id"]
        if held:
            signals = {}
            try:
                for _ in range(2):
                    label, peer = control.recvfrom(32)
                    signals[label] = peer
                assert set(signals) == {b"source", b"1657"}
                assert invoke(repo, "branch") == []
                assert invoke(repo, "status", uid)["status"] == "running"
            except TimeoutError:
                status = invoke(repo, "status", uid, "--workers")
                if status["status"] == "running":
                    assert invoke(repo, "cancel", uid)["cancelled"]
                pytest.fail(f"aligned window stalled at {signals}, {status}")
            finally:
                if b"source" in signals:
                    control.sendto(b"go", signals[b"source"])
        assert invoke(repo, "wait", uid, "--timeout", "8s")["status"] == "succeeded"

    if kind in {"ranks", "list_ranks"}:
        groups = [rows[i::7] for i in range(7)]
    else:
        domains = [[r for r in rows if r[0] == k] for k in (8, 4)] if kind == "keyed" else [rows]
        groups = [keys[i:i+2] for keys in domains for i in range(0, len(keys), 2)]
    expected = [22 + sum(i * (100*k + v) for i, (k, v) in enumerate(group, 1)) for group in groups]
    actual = invoke(repo, "sql", 'SELECT * FROM "flow.tlane:out" ORDER BY _pos')
    assert [r["value"] for r in actual] == expected
    if kind == "keyed":
        assert [r["k"] for r in actual] == [8, 8, 4]
    assert invoke(repo, *run)["leases"] == 0


@pytest.mark.parametrize("kind", ["temporary", "sampled", "stored"])
def test_first_key_window(repo, kind):
    from concurrent.futures import ThreadPoolExecutor
    from math import copysign
    from sdk_project import kill_isolated_host

    # B fills its window before A. Publication order still starts with every
    # window of A, whose grouping column retains the first signed zero.
    keys = [-0.0, 7.0, 7.0, +0.0, +0.0, 2.0, +0.0, 7.0, +0.0]
    temporary = kind != "stored"
    sampled = kind != "temporary"
    params = ", side: list[int], last: int" if sampled else ""
    arguments = ", broadcast(side.value), latest(side.value)" if sampled else ""
    order = ', @order="ready"' if kind == "temporary" else ""
    (repo / "ops").mkdir()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(4)
        (repo / "ops/leaf.py").write_text(f"""
from ._types import Item
from collections.abc import Iterator
from math import copysign
import socket

def signal(value, hold=False):
    gate = {control.getsockname()!r}
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        try:
            s.bind(gate)
        except OSError:
            s.settimeout(12)
            s.sendto(str(value).encode(), gate)
            if hold and s.recv(4) != b"go":
                raise ValueError("late keyed failure")

def source() -> Iterator[Item]:
    for v, key in enumerate({keys!r}, 1):
        yield Item(k=key, v=v)
        if v in (4, 7):
            signal("hold", True)

def total(keys: Iterator[float], values: list[int]{params}) -> int:
    {"assert side == [3,5,7] and last == 7" if sampled else ""}
    value = 0
    for k, v in zip(keys, values, strict=True):
        assert (copysign(1, k) < 0) == (v == 1)
        value = value * 10 + v
    signal(value)
    return value
""")
        pipeline(repo, f"""
from "ops/leaf.py" import source, total
type Item {{ k:float, v:int }}
{"temp " if temporary else ""}let data = source()
let side = [3,5,7]
let out = total(data.k, data.v{arguments} group by data.k, @batch=2{order})
""")
        run = ("run", "flow.tlane:out")
        uid = invoke(repo, *run, "--detach")["run_id"]

        def first(expected, release):
            signals = {}
            try:
                for _ in range(2):
                    event, peer = control.recvfrom(32)
                    signals[event] = peer
                assert set(signals) == {b"hold", expected}
                assert invoke(repo, "branch") == []
            except TimeoutError:
                live = invoke(repo, "status", "--workers")
                pytest.fail(f"keyed window stalled at {signals}, {live}")
            finally:
                if b"hold" in signals:
                    control.sendto(release, signals[b"hold"])

        first(b"14", b"fail")
        failed = invoke(repo, "wait", uid, "--timeout", "8s", status=1)
        assert failed["status"] == "failed" and "late keyed failure" in failed["error"]
        assert invoke(repo, "branch") == []
        kill_isolated_host(repo)
        with ThreadPoolExecutor(1) as pool:
            retry = pool.submit(invoke, repo, "retry", uid)
            first(b"14", b"go")
            first(b"57", b"go")
            done = retry.result()
            assert done["retry_of"] == uid and done["status"] == "succeeded", done
        assert [control.recv(32) for _ in range(4)] == [b"9", b"23", b"8", b"6"]

    query = 'SELECT _id, _pos, k, value FROM "flow.tlane:out" ORDER BY _pos'
    rows = invoke(repo, "sql", query)
    assert [r["value"] for r in rows] == [14, 57, 9, 23, 8, 6]
    assert [r["k"] for r in rows] == [0, 0, 0, 7, 7, 2]
    assert [copysign(1, r["k"]) for r in rows[:3]] == [-1] * 3
    assert len({r["_id"] for r in rows}) == 6
    assert [r["_pos"] for r in rows] == list(range(6))
    kill_isolated_host(repo)
    assert invoke(repo, *run)["leases"] == 0
    fresh = ("--store", str(repo.parent / "fresh"))
    if not temporary:
        for name in ("data", "side"):
            invoke(repo, *fresh, "run", f"flow.tlane:{name}")
    clean = invoke(repo, *fresh, *run)
    assert clean["status"] == "succeeded" and (temporary or clean["leases"] == 1)
    assert invoke(repo, *fresh, "sql", query) == rows


@pytest.mark.parametrize("kind", ["list", "Iterator"])
def test_group_replay_after_key_move(repo, kind):
    import tensorlane as tl

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(4)
        (repo / "leaf.py").write_text(f"""
from collections.abc import Iterator
import socket

def total(values: {kind}[int]) -> int:
    result = sum(values)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.sendto(str(result).encode(), {control.getsockname()!r})
    return result
""")
        pipeline(repo, """
from "leaf.py" import total
external items: { key id:int, grp:int, value:int }
let out = total(items.value group by items.grp)
""")
        db = tl.connect(repo)
        items = db.table("flow.tlane:items")
        items.append([dict(id=i, grp=k, value=2**i) for i, k in enumerate([9, 2, 5, 9, 8])])

        def check(groups, calls):
            job = finish(db.run("flow.tlane:out"))["run"]
            rows = db.sql('SELECT grp,value FROM "flow.tlane:out" ORDER BY _pos').all()
            assert [(r["grp"], r["value"]) for r in rows] == groups
            metrics = db.sql(f"SELECT sum(rows_cached) AS n FROM calls WHERE job='{job}'").all()
            assert metrics == [{"n": len(groups) - len(calls)}]
            assert sorted(int(control.recv(32)) for _ in calls) == sorted(calls)

        check([(9, 9), (2, 2), (5, 4), (8, 16)], [9, 2, 4, 16])
        items.upsert(dict(id=0, grp=5, value=1))
        check([(5, 5), (2, 2), (9, 8), (8, 16)], [5, 8])
        items.upsert(dict(id=3, grp=5, value=8))
        check([(5, 13), (2, 2), (8, 16)], [13])
        items.upsert(dict(id=1, grp=2, value=20))
        check([(5, 13), (2, 20), (8, 16)], [20])
        items.append(dict(id=5, grp=8, value=32))
        check([(5, 13), (2, 20), (8, 48)], [48])
        items.delete([dict(id=0)])
        check([(2, 20), (5, 12), (8, 48)], [12])
        items.upsert([dict(id=1, grp=2, value=21), dict(id=6, grp=6, value=64)])
        check([(2, 21), (5, 12), (8, 48), (6, 64)], [21, 64])
        assert finish(db.run("flow.tlane:out"))["leases"] == 0


def test_rank_zero_streams_and_later_ranks_keep_unread_rows(repo):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(8)
        pipeline(repo, """
from "leaf.py" import source, consume
temp let xs = source()
let out = consume(xs.value, xs.value, @ranks=3)
""", f"""
from collections.abc import Iterator
import socket

def signal(packet, wait):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(12)
        gate.sendto(packet, {control.getsockname()!r})
        if wait:
            gate.recv(1)

def source() -> Iterator[int]:
    yield 1
    signal(b'held', True)
    yield from range(2, 4103)

def consume(left: Iterator[int], right: Iterator[int]) -> int:
    first = next(right)
    if first == 1:
        signal(b'first', False)
        return first
    rows = [first, *right]
    assert list(left) == rows
    return sum(rows)
""")
        run = invoke(repo, "run", "flow.tlane:out", "--detach")
        peers = dict(control.recvfrom(8) for _ in range(2))
        assert set(peers) == {b"held", b"first"}
        control.sendto(b"!", peers[b"held"])
        assert invoke(repo, "wait", run["run_id"])["status"] == "succeeded"
        output = invoke(repo, "sql", 'select value from "flow.tlane:out" order by _pos')
        assert [row["value"] for row in output] == [1, sum(range(2, 4103, 3)), sum(range(3, 4103, 3))]


def test_rank_zero_ready_map_uses_first_completion_of_its_own_rank(repo):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(8)
        pipeline(repo, """
from "leaf.py" import arrive, consume
let xs = [1,2,3,4]
let mapped = arrive(xs.value)
tune mapped { concurrency=4 }
let result = consume(mapped.value, @ranks=2, @order="ready")
""", f"""
from collections.abc import Iterator
import socket
import asyncio

async def arrive(value: int) -> int:
    loop = asyncio.get_running_loop()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.setblocking(False)
        await loop.sock_sendto(gate, bytes([value]), {control.getsockname()!r})
        await asyncio.wait_for(loop.sock_recv(gate, 4), 16)
    return value

def consume(rows: Iterator[int]) -> int:
    first = next(rows)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.sendto(bytes([first]), {control.getsockname()!r})
    return 10 * first + next(rows)
""")
        target = "flow.tlane:result"
        invoke(repo, "run", "flow.tlane:xs")
        job = invoke(repo, "run", target, "--detach")
        peers = dict(control.recvfrom(4) for _ in range(4))
        try:
            control.sendto(b"go", peers.pop(bytes([3])))
            # Rank zero sees parent ordinal 2 even before ordinal 0.
            assert control.recv(4) == bytes([3])
        finally:
            for peer in peers.values():
                control.sendto(b"go", peer)
        assert invoke(repo, "wait", job["run_id"])["status"] == "succeeded"
        query = 'select _id, value from "flow.tlane:result" order by _pos'
        before = invoke(repo, "sql", query)
        assert [r["value"] for r in before] in ([31, 24], [31, 42])
        assert invoke(repo, "run", target, "--cache", f"REFRESH {target}")["leases"] == 1
        assert invoke(repo, "sql", query) == before


def test_cogroup_replay_rebinds_every_domain(repo):
    import tensorlane as tl

    pipeline(repo, """
from "leaf.py" import net
external a: { key id:int, grp:int, amount:int }
external b: { key id:int, grp:int, cost:int }
external labels: { key id:int, amount:int }
let out = net(a.amount, b.cost, broadcast(labels.amount) cogroup by a.grp == b.grp)
""", """
def net(amounts: list[int], costs: list[int], labels: list[int]) -> int:
    return sum(amounts) - sum(costs) + sum(labels)
""")
    db = tl.connect(repo)
    a, b, labels = [db.table(f"flow.tlane:{name}") for name in ("a", "b", "labels")]
    a.append([dict(id=i, grp=k, amount=i + 4) for i, k in enumerate([9, 2, 5])])
    b.append([dict(id=i, grp=k, cost=i + 1) for i, k in enumerate([9, 8])])
    labels.append(dict(id=0, amount=10))

    def check(groups, hits):
        job = finish(db.run("flow.tlane:out"))["run"]
        rows = db.sql('SELECT grp,value FROM "flow.tlane:out" ORDER BY _pos').all()
        assert [(row["grp"], row["value"]) for row in rows] == groups
        assert db.sql(f"SELECT sum(rows_cached) AS n FROM calls WHERE job='{job}'").all() == [{"n": hits}]

    check([(9, 13), (2, 15), (5, 16), (8, 8)], 0)
    b.upsert(dict(id=1, grp=2, cost=2))
    check([(9, 13), (2, 13), (5, 16)], 2)
    a.upsert(dict(id=0, grp=5, amount=4))
    check([(5, 20), (2, 13), (9, 9)], 1)
    b.append(dict(id=2, grp=8, cost=3))
    check([(5, 20), (2, 13), (9, 9), (8, 7)], 3)
    a.upsert(dict(id=0, grp=5, amount=8))
    b.upsert(dict(id=2, grp=8, cost=6))
    check([(5, 24), (2, 13), (9, 9), (8, 4)], 2)
    labels.upsert(dict(id=0, amount=7))
    check([(5, 21), (2, 10), (9, 6), (8, 1)], 0)
