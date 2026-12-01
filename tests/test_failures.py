"""Retries, timeouts, failed rows and OOM splits (contract errors.md "Attempts and row failures")."""

import itertools
import logging
import os
import re
import signal
import subprocess
import sys
import time

import pytest
import robust_shapes
from conftest import wait_until, within
from robust_shapes import SHAPES, Calls, load
from test_jobs import gated_table

import fieldgraph as fg

pytestmark = pytest.mark.mvp(3)


def note(log: str, line: str) -> None:
    with open(log, "a") as f:
        f.write(line + "\n")


def lines(log: str) -> list[str]:
    return open(log).read().split() if os.path.exists(log) else []


def rows(n: int) -> list[dict]:
    return [{"id": str(i), "x": i} for i in range(n)]


def odd_fails(x: int) -> int:
    if x % 2:
        raise ValueError(f"odd {x}")
    return 10 * x


def always_fails(x: int) -> int:
    raise RuntimeError("nothing works")


def counted(x: int, log: str, slow: int) -> int:
    """Logs each attempt; row 3 always fails, row `slow` sleeps past any timeout."""
    note(log, f"{x}")
    if x == 3:
        raise ValueError("three")
    if x == slow:
        time.sleep(60)
    return x


def plus_one(y: int) -> int:
    return y + 1


def triple(x: int) -> int:
    return 3 * x


def oom_batch(xs: list[int], log: str) -> list[int]:
    """Any batch over 2 rows that holds row 5 is out of memory; row 5 is out of memory even alone."""
    note(log, ",".join(map(str, xs)))
    if 5 in xs:
        raise MemoryError("batch too large")
    return [x * 2 for x in xs]


def dies_once(x: int, log: str, holder: str) -> int:
    """At row 7 the first time: optionally start a child that keeps the worker's sockets, then die."""
    if x == 7 and not os.path.exists(log + ".died"):
        note(log + ".died", "x")
        if holder:
            child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"], close_fds=False)
            note(holder, str(child.pid))
        os._exit(9)
    note(log, f"{x}")
    return x + 100


def hangs_at_three(x: int, gate: str) -> int:
    if x == 3:
        while not os.path.exists(gate):
            time.sleep(0.01)
    return x


def backs_off(x: int, log: str) -> int:
    note(log, f"{x}")
    raise ConnectionError("flaky")


def blocks_in_c(x: int, log: str) -> int:
    note(log, str(os.getpid()))
    r, _ = os.pipe()
    os.read(r, 1)  # a blocking C call no Python signal handler interrupts
    return x


def same_failure(x: int) -> int:
    raise KeyError("missing thing")


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def errors(p, op: str) -> list[dict]:
    q = f"SELECT _id, attempts, error_type, message, traceback FROM fg.errors WHERE op = '{op}' ORDER BY _id"
    return p.sql(q).to_pylist()


def test_partial_result_keeps_successful_rows(p):
    t = p.table("t", rows(10))
    t["y"] = fg.op(odd_fails, retries=1)(t.x)
    t["z"] = fg.op(plus_one)(t.y)
    job = p.run(t).wait(30)
    assert job.status == "partial"
    got = p.sql("SELECT _id, y, z FROM t ORDER BY _pos").to_pylist()
    assert [(r["y"], r["z"]) for r in got if int(r["_id"]) % 2 == 0] == [
        (10 * i, 10 * i + 1) for i in range(0, 10, 2)
    ]
    assert all(r["y"] is None and r["z"] is None for r in got if int(r["_id"]) % 2)
    assert [(e["_id"], e["error_type"]) for e in errors(p, "odd_fails")] == [
        (str(i), "ValueError") for i in (1, 3, 5, 7, 9)
    ]
    assert all("odd" in e["message"] for e in errors(p, "odd_fails"))


def test_all_failed_op_fails_the_job(p):
    t = p.table("t", rows(5))
    t["y"] = fg.op(always_fails, retries=1)(t.x)
    assert p.run(t.y).wait(30).status == "failed"
    assert len(errors(p, "always_fails")) == 5
    assert p.sql("SELECT count(y) AS n FROM t").to_pylist() == [{"n": 0}]


def test_a_job_failure_outside_rows_leaves_an_error_row_naming_it(p):
    p.table("t", rows(3))
    job = p.run(p.view("dup", "SELECT 'same' AS _id, x FROM t")).wait(60)  # fails at commit
    assert job.status == "failed"
    got = p.sql("SELECT message FROM fg.errors WHERE job = ?", [job.id]).to_pylist()
    assert got and all("same" in r["message"] for r in got), (
        f"a failed job names its cause in fg.errors: {got}"
    )


def test_retries_count_attempts_and_timeouts_fail_attempts(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", rows(6))
    t["y"] = fg.op(counted, retries=3, timeout=1.0)(t.x, log, 4)
    job = within(lambda: p.run(t.y).wait(60), deadline=60)
    assert job.status == "partial"
    assert lines(log).count("3") == 3, "retries=3 is three attempts in all"
    assert lines(log).count("4") == 3, "a timeout is a failed attempt"
    assert all(lines(log).count(str(i)) == 1 for i in (0, 1, 2, 5))
    failed = errors(p, "counted")
    assert [(e["_id"], e["attempts"]) for e in failed] == [("3", 3), ("4", 3)], "one row per failed cell"
    assert failed[0]["error_type"] == "ValueError" and "three" in failed[0]["message"]
    assert "imeout" in failed[1]["error_type"] + failed[1]["message"]
    assert p.get(t.y) == [0, 1, 2, None, None, 5]


def test_failed_cell_drops_its_row_only_for_its_readers(p):
    t = p.table("t", rows(6))
    t["y"] = fg.op(odd_fails, retries=1)(t.x)
    t["z"] = fg.op(plus_one)(t.y)
    t["w"] = fg.op(triple)(t.x)
    job = within(lambda: p.run(t.y, t.z, t.w).wait(30), deadline=30)
    assert job.status == "partial", "nothing waits on the failed cells"
    got = p.sql("SELECT _id, z, w FROM t ORDER BY _pos").to_pylist()
    assert [r["z"] for r in got] == [1, None, 21, None, 41, None], "readers of y skip its failed rows"
    assert [r["w"] for r in got] == [0, 3, 6, 9, 12, 15], "readers of other columns do not"
    assert errors(p, "plus_one") == [], "a skipped row is not a failure of its reader"
    assert p.sql("SELECT count(*) AS n FROM fg.errors WHERE op = 'odd_fails'").to_pylist() == [{"n": 3}]


def test_oom_splits_a_batch_and_keeps_its_siblings(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", rows(8))
    t["y"] = fg.op(oom_batch, batch=fg.Batch(max_items=8, max_wait_ms=500))(t.x, log)
    assert p.run(t.y).wait(30).status == "partial"
    assert p.get(t.y) == [0, 2, 4, 6, 8, None, 12, 14], "successful siblings commit"
    calls = [list(map(int, c.split(","))) for c in lines(log)]
    assert max(map(len, calls)) > 1 and [5] in calls, "the OOM batch was split down to the lone row"
    computed = list(itertools.chain.from_iterable(c for c in calls if 5 not in c))
    assert sorted(computed) == [0, 1, 2, 3, 4, 6, 7], "no sibling is computed twice after it succeeded"
    [e] = errors(p, "oom_batch")
    assert (e["_id"], e["error_type"]) == ("5", "MemoryError"), "a row that cannot fit alone is an error"


@pytest.mark.parametrize("holder", [False, True], ids=["plain", "child_holds_socket"])
def test_killed_worker_restarts_and_rows_commit_once(p, tmp_path, holder):
    log, hold = str(tmp_path / "log"), str(tmp_path / "holder")
    t = p.table("t", rows(20))
    t["y"] = fg.op(dies_once)(t.x, log, hold if holder else "")
    try:
        job = within(lambda: p.run(t.y).wait(60), deadline=60)
        assert job.status == "succeeded"
        assert p.get(t.y) == [i + 100 for i in range(20)]
        q = "SELECT count(*) AS n, count(DISTINCT _id) AS ids FROM t"
        assert p.sql(q).to_pylist() == [{"n": 20, "ids": 20}], "every row committed once"
        assert lines(log).count("7") == 1, "the row the worker died on ran again once"
    finally:
        for pid in lines(hold):
            if alive(int(pid)):
                os.kill(int(pid), signal.SIGKILL)


def test_hanging_row_holds_up_no_other_row(p, tmp_path):
    gate = tmp_path / "gate"
    t = p.table("t", rows(40))
    op = fg.op(hangs_at_three, timeout=30)
    t["y"] = op(t.x, str(gate))
    p.worker("w", ops=[op], count=4)
    job = p.run(t.y)
    try:
        q = "SELECT count(y) AS n FROM t WHERE x > 3"
        wait_until(lambda: p.sql(q).to_pylist() == [{"n": 36}], deadline=20)
        assert job.status == "running", "row 3 still hangs"
    finally:
        gate.touch()
    assert job.wait(30).status == "succeeded"
    assert p.get(t.y) == list(range(40))


def test_cancel_stops_retry_waits_and_blocked_user_code(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", rows(1))
    t["y"] = fg.op(backs_off, retries=50)(t.x, log)
    job = p.run(t.y)
    wait_until(lambda: len(lines(log)) >= 2, deadline=20)
    job.cancel()
    assert within(lambda: job.wait(5).status, deadline=5) == "cancelled", "cancel ends a backoff wait"
    attempts = len(lines(log))
    assert attempts < 50
    blocked = str(tmp_path / "blocked")
    t["b"] = fg.op(blocks_in_c, timeout=600)(t.x, blocked)
    job = p.run(t.b)
    [pid] = wait_until(lambda: lines(blocked), deadline=20)
    job.cancel()
    assert within(lambda: job.wait(5).status, deadline=5) == "cancelled", "cancel ends blocked user code"
    wait_until(lambda: not alive(int(pid)), deadline=5)
    assert len(lines(log)) == attempts, "no retry runs after the cancel"


def test_each_distinct_traceback_is_stored_once(p, capfd):
    t = p.table("t", rows(1000))
    t["y"] = fg.op(same_failure, retries=1)(t.x)
    job = p.run(t.y).wait(60)
    assert job.status == "failed"
    q = "SELECT count(*) AS n, count(DISTINCT traceback) AS tb, min(message) AS m, max(message) AS mx FROM fg.errors"
    [row] = p.sql(q + " WHERE op = 'same_failure'").to_pylist()
    assert (row["n"], row["tb"]) == (1000, 1), "one stored traceback for 1,000 equal failures"
    assert row["m"] == row["mx"] and "missing thing" in row["m"], "each row shows the message inline"
    assert "same_failure" in errors(p, "same_failure")[0]["traceback"]
    err = capfd.readouterr().err
    assert err.count("missing thing") == 1, "wait prints the failure summary once"
    job.wait(1)
    assert "missing thing" not in capfd.readouterr().err, "once per handle"


def chatty(x: int) -> int:
    print(f"out {x}")
    print(f"err {x}", file=sys.stderr)
    logging.getLogger("fgtest").warning(f"log {x}")
    os.write(1, f"fd {x}\n".encode())
    return x


def quiet(x: int) -> int:
    print(f"other {x}")
    return x


def test_logs_capture_stdout_stderr_and_logging_per_op(p, tmp_path):
    t, gate, _ = gated_table(p, tmp_path)
    quiet_op = fg.op(quiet)
    t["c"] = fg.op(chatty)(t.x)
    t["q"] = quiet_op(t.x)
    job = p.run(t.c, t.q).wait(10)
    assert job.status == "succeeded"
    chatty_lines = "\n".join(job.logs(op="chatty"))
    assert all(s in chatty_lines for s in ("out 7", "err 7", "log 7", "fd 7")) and "other" not in chatty_lines
    assert any("other 7" in line for line in job.logs(op=quiet_op))
    following = p.run(t.y).logs(follow=True)
    assert "waiting" in within(next, following)
    gate.touch()
    assert any("released" in line for line in within(list, following))


LOUD = 'print("imported", flush=True)  # at import: outside any call\n\ndef g(x):\n    print(f"g {x}", flush=True)\n    return x\n'


@pytest.mark.parametrize("shape", SHAPES)
def test_logs_cover_every_driver_and_lines_outside_calls(p, shape, tmp_path):
    out = load(tmp_path, shape, LOUD).build(p, p.table("t", robust_shapes.rows()))
    job = out.run()
    assert job.status == "succeeded", getattr(out, "error", None)

    def lines():
        got = p.sql("SELECT op, worker, line FROM fg.logs WHERE line LIKE 'g %' OR line = 'imported'")
        return [(r["op"], bool(r["worker"]), r["line"]) for r in got.to_pylist()]

    wait_until(lambda: {"g", "imported"} <= {line.split()[0] for _, _, line in lines()})
    assert {op for op, _, line in lines() if line.startswith("g ")} <= {"o", "o_w"}, lines()
    assert {(op, worker) for op, worker, line in lines() if line == "imported"} == {(None, True)}, lines()
    if not isinstance(out, Calls):
        name = "o_w" if "view" in shape or "join" in shape else "o"
        assert any(line.startswith("g ") for line in job.logs(op=name)), shape


def short(xs: list[int]) -> list[int]:
    return []


def lazy(xs: list[int]):
    return (x for x in xs)


@pytest.mark.parametrize(
    ("fn", "says"),
    [(short, r"short returned 0 values for \d+ rows"), (lazy, r"lazy returned a generator for \d+ rows")],
)
def test_a_batch_op_with_the_wrong_reply_names_the_op_and_the_counts(p, fn, says):
    t = p.table("t", [{"id": i, "x": i} for i in range(4)])
    t["y"] = fg.op(fn, batch=fg.Batch(max_items=4))(t.x)
    assert p.run(t.y).wait(30).status == "failed"
    messages = [r["message"] for r in p.sql("SELECT message FROM fg.errors").to_pylist()]
    assert any(re.search(says, m) for m in messages), messages


def scaled(x: int, k: int = 2) -> int:
    return x * k


def test_fg_calls_record_each_calls_op_and_args(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(scaled)(t.x, k=3)
    assert p.run(t.y).wait(10).status == "succeeded"
    [op] = p.sql("SELECT op_key FROM fg.ops WHERE name = 'scaled'").to_pylist()
    calls = p.sql("SELECT op_key, args['k'] AS k FROM fg.calls WHERE op = 'scaled'").to_pylist()
    assert calls and all(c == {"op_key": op["op_key"], "k": "3"} for c in calls)
