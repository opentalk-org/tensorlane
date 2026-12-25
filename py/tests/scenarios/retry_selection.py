"""A retry reruns only the selected failed rows and assignments: successful siblings and rows
stay published, and a fatal assignment cannot be skipped."""
import threading
import socket

import pytest

from sdk_project import kill_isolated_host, pipeline, repo
from sdk_retry import invoke, rejected
from scenarios.workers.waits import service


def test_retry_selects_one_failed_assignment_without_promoting_its_sibling(repo):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.bind(("127.0.0.1", 0))
        pipeline(repo, """
from "leaf.py" import left, right
let seed = [5]
let a = left()
let b = right()
""", f"""
import socket

def check(name: str) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        try:
            sock.bind({gate.getsockname()!r})
        except OSError:
            raise RuntimeError(name)
    return 17

def left() -> int:
    return check("bad_left")

def right() -> int:
    return check("bad_right")
""")
        invoke(repo, "run", "flow.tlane:seed")
        branch = invoke(repo, "branch")
        failed = invoke(repo, "run", "flow.tlane", "a", "b", status=1)
        assert failed["failed_rows"] == 2
        query = f"SELECT op FROM errors WHERE job = '{failed['run_id']}' ORDER BY op"
        ops = invoke(repo, "sql", query)
        assert len(ops) == 2 and ops[0] != ops[1]
        status = invoke(repo, "status", failed["run_id"], "--group-by", "op", "--errors")
        assert status["groups"] == {row["op"]: 1 for row in ops}
        assert len(status["errors"]) == 2
    kill_isolated_host(repo)
    partial = invoke(repo, "retry", "--only-errors", "--filter", "message LIKE '%bad_left%'", status=3)
    assert partial["status"] == "partial" and partial["leases"] == 1
    assert partial["failed_rows"] == partial["completed_rows"] == 1
    assert "bad_right" in partial["error"]
    assert invoke(repo, "branch") == branch
    kill_isolated_host(repo)
    rejected(repo, "retry", "--filter", "message LIKE '%bad_left%'")
    success = invoke(repo, "retry", "--only-errors")
    assert success["status"] == "succeeded" and success["leases"] == 1
    assert success["retry_of"] == partial["run_id"]
    for name in ("a", "b"):
        assert invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}"') == [{"value": 17}]


def test_retry_cannot_skip_a_fatal_assignment(repo):
    pipeline(repo, """
from "leaf.py" import left, right
let a = left()
let b = right()
""", """
import time

def left() -> int:
    raise ValueError("recoverable")

def right() -> int:
    time.sleep(0.3)
    return "bad output"
""")
    failed = invoke(repo, "run", "flow.tlane", "a", "b", status=1)
    assert failed["failed_rows"] == 1
    rejected(repo, "retry", "--filter", "message LIKE '%recoverable%'")
    assert invoke(repo, "branch") == []


@pytest.mark.parametrize("selected,side", [(False, False), (True, False), (True, True), ("sql", True)])
def test_retry_retains_successful_rows_inside_failed_map(repo, selected, side):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        witness.settimeout(2)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as second:
            second.bind(("127.0.0.1", 0))
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as fourth:
                fourth.bind(("127.0.0.1", 0))
                inputs = ", broadcast(side.value), latest(side.value)" if side else ""
                pipeline(repo, f"""
from "leaf.py" import probe
let data = [1, 2, 3, 4, 5]
{'let side = [1,3,7]' if side else ''}
let result = probe(data.value{inputs})
""", f"""
import socket

def probe(n: int{", ys: list[int], z: int" if side else ""}) -> int:
    {"assert ys == [1,3,7] and z == 7" if side else ""}
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as report:
        report.sendto(bytes([n]), {witness.getsockname()!r})
    blocked = {{2: {second.getsockname()!r}, 4: {fourth.getsockname()!r}}}
    if n in blocked:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
            gate.bind(blocked[n])
    return n + 10
""")
                target = "flow.tlane:result"
                invoke(repo, "run", "flow.tlane:data")
                if side:
                    invoke(repo, "run", "flow.tlane:side")
                branch = invoke(repo, "branch")
                first = invoke(repo, "run", target, status=3)
                assert first["failed_rows"] == 2 and first["completed_rows"] == 3
                assert [witness.recv(1)[0] for _ in range(5)] == [1, 2, 3, 4, 5]
                assert invoke(repo, "branch") == branch
            kill_isolated_host(repo)
            assert invoke(repo, "status", first["run_id"]) == first
            options = []
            if selected:
                ids = invoke(repo, "sql", 'SELECT _id FROM "flow.tlane:data" ORDER BY _pos')
                failed = invoke(repo, "sql", f"SELECT _id FROM errors WHERE job = '{first['run_id']}'")
                assert {r["_id"] for r in failed} == {ids[i]["_id"] for i in [1, 3]}
                options = ["--filter", f"_id = '{ids[3]['_id']}'"]
                if selected == "sql":
                    rejected(repo, "retry", "--filter", "unknown_col = 2")
                    options = ["--filter", "value > 3 AND message LIKE '%OSError%'"]
            partial = invoke(repo, "retry", "--only-errors", *options, status=3)
            assert partial["failed_rows"] == 1
            expected = [4] if selected else [2, 4]
            assert [witness.recv(1)[0] for _ in expected] == expected
            assert invoke(repo, "branch") == branch
        kill_isolated_host(repo)
        done = invoke(repo, "retry", "--only-errors")
        assert done["leases"] == 1 and done["status"] == "succeeded"
        assert witness.recv(1) == bytes([2])
        rows = invoke(repo, "sql", f'SELECT value FROM "{target}" ORDER BY _pos')
        assert rows == [{"value": i} for i in range(11, 16)]
        assert invoke(repo, "run", target)["leases"] == 0
        witness.setblocking(False)
        with pytest.raises(BlockingIOError):
            witness.recv(1)


def test_retry_after_one_replica_timed_out(repo, tmp_path):
    # The other replica's row was both returned and counted as failed. With
    # reused values in the page the retry then put values on the wrong rows.
    stall = tmp_path / "stall"

    def program(values):
        pipeline(repo, f"""
from "leaf.py" import f
let a = {values}
let b = f(a.value)
tune f {{ timeout = 2s, replicas = 2 }}
""", f"""
import os, time

def f(v: int) -> int:
    time.sleep(0.02)
    if v % 100 == 3 and os.path.exists({str(stall)!r}):
        time.sleep(6)
    return v * 10
""")

    program(list(range(100, 103)) + list(range(104, 120)))
    invoke(repo, "run", "flow.tlane")
    stall.touch()
    for values in ([0, 1, 2, 3, 4, 5, 100, 101, 6, 7], [200, 201, 202, 203, 204, 205]):
        program(values)
        assert invoke(repo, "run", "flow.tlane", status=3)["failed_rows"] == 1
        stall.unlink()
        invoke(repo, "retry")
        rows = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:b" ORDER BY _pos')
        assert [row["value"] for row in rows] == [value * 10 for value in values]
        stall.touch()


def test_replicas_share_a_concurrent_map(repo, tmp_path):
    # One replica got every row, and the time a row waited there for a free
    # slot counted against its deadline.
    broken = tmp_path / "broken"
    pipeline(repo, f"""
from "leaf.py" import slow, mixed
let a = [1, 2, 3, 4]
let b = slow(a.value)
let n = {list(range(12))}
let m = mixed(n.value)
tune slow {{ timeout = 3s, concurrency = 2, replicas = 3 }}
tune mixed {{ timeout = 2s, concurrency = 2, replicas = 3 }}
""", f"""
import os, time

def slow(x: int) -> int:
    time.sleep(1.6)
    return x * 10

def mixed(x: int) -> int:
    if os.path.exists({str(broken)!r}):
        if x == 4:
            raise ValueError("four")
        if x == 7:
            time.sleep(5)
    time.sleep(0.01 * (12 - x))
    return x * 10
""")
    invoke(repo, "run", "flow.tlane:b")
    broken.touch()
    assert invoke(repo, "run", "flow.tlane:m", status=3)["failed_rows"] == 2
    failed = invoke(repo, "sql", "SELECT message FROM errors")
    assert sorted("four" in row["message"] for row in failed) == [False, True]
    broken.unlink()
    invoke(repo, "retry")
    for name, count in (("b", range(1, 5)), ("m", range(12))):
        rows = invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}" ORDER BY _pos')
        assert [row["value"] for row in rows] == [x * 10 for x in count]


def test_a_vector_holds_its_rows_until_every_piece_ends(repo, tmp_path):
    # One row raised, so the vector was split. The good piece was sent, then
    # another row stalled, and the timeout ended the run without its rows.
    broken = tmp_path / "broken"
    server = socket.create_server(("127.0.0.1", 0))

    def mend():
        # The first stall ends the fault, so a second attempt is clean.
        server.accept()[0].close()
        broken.unlink()

    pipeline(repo, f"""
from "leaf.py" import scaled, twice
let numbers = {list(range(8))}
let once = scaled(numbers.value, @batch<=4)
let again = twice(numbers.value, @batch<=4)
tune scaled {{ timeout = 3s }}
tune twice {{ timeout = 3s, retries = 2 }}
""", f"""
import pathlib, socket, time

BROKEN = pathlib.Path({str(broken)!r})
OUT = []

def fault(xs, broken):
    if broken and 4 in xs:
        raise ValueError("four")
    if broken and 7 in xs:
        socket.create_connection(("127.0.0.1", {server.getsockname()[1]})).close()
        time.sleep(30)

def scaled(xs: list[int]) -> list[int]:
    fault(xs, BROKEN.exists() and BROKEN)
    # The same list again on every call.
    OUT[:] = [x * 10 for x in xs]
    return OUT

def twice(xs: list[int]) -> list[int]:
    return scaled(xs)
""")
    for name, status in (("again", 0), ("once", 3)):
        broken.touch()
        mending = threading.Thread(target=mend, daemon=True)
        mending.start()
        run = invoke(repo, "run", f"flow.tlane:{name}", status=status)
        mending.join(5)
        assert run["failed_rows"] == (4 if status else 0), run
    invoke(repo, "retry")
    for name in ("once", "again"):
        rows = invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}" ORDER BY _pos')
        assert [row["value"] for row in rows] == [x * 10 for x in range(8)]


@pytest.mark.parametrize("draw", ["0", "random.SystemRandom().randrange(10**9)"])
def test_a_retry_keeps_rows_below_a_repeated_temporary_table(repo, tmp_path, draw):
    # `live` runs again for `last`, so the inputs of `out` are not known yet
    # when the retry is planned. It was refused.
    ready = tmp_path / "ready"
    pipeline(repo, """
from "leaf.py" import base, double, share, late
let numbers = [1, 2, 3, 4]
temp let live = base(numbers.value)
let mid = double(live.value group all)
let out = share(mid.value)
let last = late(live.value group all)
""", f"""
import os, random, time

def base(x: int) -> int:
    return x + 10 * {draw}

def double(xs: list[int]) -> list[int]:
    return [x * 2 for x in xs]

def share(x: int) -> int:
    if x % 20 == 4 and not os.path.exists({str(ready)!r}):
        raise ValueError("not yet")
    return x + 1

def late(xs: list[int]) -> int:
    if not os.path.exists({str(ready)!r}):
        time.sleep(2)
        raise ValueError("not yet")
    return sum(xs)
""")
    invoke(repo, "run", "flow.tlane", status=1)
    ready.touch()
    run = invoke(repo, "retry")
    assert run["status"] == "succeeded", run
    # New random numbers never mix with rows of the earlier ones.
    mid, out = [[row["value"] for row in invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}" ORDER BY _pos')]
                for name in ("mid", "out")]
    assert out == [x + 1 for x in mid] and [x % 20 for x in mid] == [2, 4, 6, 8]
    assert invoke(repo, "sql", 'SELECT value FROM "flow.tlane:last"') == [{"value": sum(mid) // 2}]


def test_a_retry_of_large_results_keeps_what_earlier_attempts_finished(repo):
    # New rows of a retry were collected in memory. Past a quarter of `disk`
    # the retry failed, and the next one ran every row again.
    down, calls = {"rows": range(40)}, []

    def answer(x):
        calls.append(int(x))
        return "down" if int(x) in down["rows"] else "up"

    pipeline(repo, f"""
from "leaf.py" import fetch
let ids = {list(range(60))}
let page = fetch(ids.value)
tune fetch {{ disk = 128MB }}
""", service(answer) + """
def fetch(x: int) -> str:
    if ask(str(x)) == "down":
        raise RuntimeError("service down")
    return chr(97 + x % 26) * (1_000_000 if x < 40 else 1)
""")

    def attempt(*args, status):
        calls.clear()
        done = invoke(repo, *args, status=status)
        return done["completed_rows"], done["failed_rows"], len(calls)

    # The literal's 60 rows count as completed once.
    assert attempt("run", "flow.tlane:page", status=3) == (80, 40, 60)
    # One row fails again, after more output than an attempt keeps.
    down["rows"] = [39]
    assert attempt("retry", "--only-errors", status=3) == (20, 40, 40)
    down["rows"] = []
    assert attempt("retry", "--only-errors", status=0) == (60, 0, 40)
    query = """SELECT substr(value, 1, 1) AS c, length(value) AS n FROM "flow.tlane:page" ORDER BY _pos"""
    expected = [{"c": chr(97 + x % 26), "n": 1_000_000 if x < 40 else 1} for x in range(60)]
    assert invoke(repo, "sql", query) == expected


def test_a_filtered_retry_may_leave_an_earlier_row_failed(repo):
    # The row left out counted as a kept one, and the retry ended in PlanStale.
    down, calls = {"4", "5"}, []

    def answer(x):
        calls.append(x)
        return "down" if x in down else "up"

    pipeline(repo, """
from "leaf.py" import fetch
let ids = [0, 1, 2, 3, 4, 5]
let page = fetch(ids.value)
""", service(answer) + """
def fetch(x: int) -> int:
    if ask(str(x)) == "down":
        raise OSError(f"down {x}")
    return x * 10
""")
    invoke(repo, "run", "flow.tlane:page", status=3)
    down.clear()
    calls.clear()
    invoke(repo, "retry", "--filter", "message LIKE '%down 5%'", status=3)
    assert calls == ["5"]
    invoke(repo, "retry")
    assert calls == ["5", "4"]
    found = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:page" ORDER BY _pos')
    assert [row["value"] for row in found] == [0, 10, 20, 30, 40, 50]
