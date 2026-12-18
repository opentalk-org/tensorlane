"""Finite feedback, conditional termination and sealed recovery through the CLI."""
import socket

import pytest

from sdk_project import pipeline, repo
from sdk_retry import invoke, tree


def history(repo, stop, *, seed=1, keep=1, python="def total(xs: list[int]) -> int: return sum(xs)"):
    pipeline(repo, f"""
from "leaf.py" import total
let seed = [{seed}]
let series = loop{stop} {{
    let history = [...seed, ...next_value]
    let next_value = total(history.value group all)
    return history
}}
tune series {{ keep_checkpoints = {keep} }}
""", python)


def results(repo):
    rows = invoke(repo, "sql", 'select value from "flow.tlane:series" order by _pos')
    return [r["value"] for r in rows]


def test_loop_feedback_and_changed_stop(repo):
    target = "flow.tlane:series"
    for stop, seed, expected in [
        ("(max_iters = 3)", 1, [1, 3]),
        ("(max_iters = 8) until next_value.value >= 2", 1, [1, 2]),
        (" until (next_value.value + 1) * 2 > 9", 1, [1, 4]),
        ("(max_iters = 5) until next_value.value > 3", 2, [2, 4]),
    ]:
        history(repo, stop, seed=seed)
        cold = invoke(repo, "run", target)
        assert cold["leases"] > 0
        assert results(repo) == expected
        hot = invoke(repo, "run", target)
        assert hot["leases"] == hot["completed_rows"] == 0
        assert hot["git_sha"] != cold["git_sha"]
        assert results(repo) == expected


def test_loop_retry_last_sealed_snapshot(repo):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as log:
        log.bind(("127.0.0.1", 0))
        log.settimeout(3)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as block:
            block.bind(("127.0.0.1", 0))
            history(repo, "(max_iters=4)", python=f"""
import socket

def total(xs: list[int]) -> int:
    result = sum(xs)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as out:
        out.sendto(bytes([result]), {log.getsockname()!r})
        if result == 3:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
                gate.bind({block.getsockname()!r})
    return result
""")
            failed = invoke(repo, "run", "flow.tlane:series", status=1)
            assert failed["status"] == "failed"
            assert [log.recv(1)[0] for _ in range(3)] == [1, 2, 3]
        assert retained(repo, failed)==[2]
        (repo / "leaf.py").write_text("raise Exception('dirty project read')")
        retried = invoke(repo, "retry", "--workers", "1")
        assert retried["retry_of"] == failed["run_id"]
        assert [log.recv(1)[0] for _ in range(2)] == [3, 4]
        log.setblocking(False)
        assert tree(repo, retried["git_sha"]) == tree(repo, failed["git_sha"])
        assert results(repo) == [1, 4]
        with pytest.raises(BlockingIOError):
            log.recv(1)


def test_loop_stop_requires_exact_boolean_even_at_bound(repo):
    pipeline(repo, """
from "leaf.py" import positive
let seed = [1, 2]
let series = loop(max_iters=1) until flags.value {
    let flags = positive(seed.value)
    return flags
}
""", "def positive(x:int) -> bool: return x > 0")
    failed = invoke(repo, "run", "flow.tlane:series", status=1)
    assert "until" in str(failed)


def retained(repo, run):
    """Read live checkpoint links through the run record, independently of planner or resume."""
    from contextlib import closing
    import json
    import sqlite3

    path = repo / ".tensorlane/catalog/catalog.sqlite"
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        def read(table, key):
            (body,) = db.execute(f"SELECT body FROM {table} WHERE id=?", [key]).fetchone()
            return json.loads(body)

        record = read("runs", run["run_id"])
        ((unit, root),) = read("pages", record["loops"])["Leaf"].items()
        ring = read("pages", root)
        seals = [read("pages", key) for key in read("pages", ring["slots"])["Leaf"].values()]
        for seal in seals:
            assert seal["unit"] == unit
            assert set(seal["roots"]) == {"0", "1"}
            assert seal["roots"]["0"]["rows"] == 2 and seal["roots"]["1"]["rows"] == 1
        iterations = sorted(seal["iteration"] for seal in seals)
        assert ring["sealed"] == iterations[-1]
        return iterations


def test_loop_checkpoint_limit_and_exports(repo):
    history(repo, "(max_iters=5)", keep=2)
    cold = invoke(repo, "run", "flow.tlane:series")
    assert results(repo) == [1, 5]
    assert retained(repo, cold) == [3, 4]
    hot = invoke(repo, "run", "flow.tlane:series")
    assert hot["leases"] == 0
    assert retained(repo, cold) == [3, 4]


def test_loop_inline_and_tuple(repo):
    pipeline(repo, """
let run = loop(max_iters=4) until (x.value == 7 && ok.value) {
    let x = [7]
    let ok = [true]
    return (x, ok)
}
""")
    cold = invoke(repo, "run", "flow.tlane", "run.x", "run.ok")
    assert cold["leases"] == 1
    assert invoke(repo, "sql", 'select value from "flow.tlane:run.x"') == [{"value": 7}]
    assert invoke(repo, "sql", 'select value from "flow.tlane:run.ok"') == [{"value": True}]
    assert invoke(repo, "run", "flow.tlane", "run.x", "run.ok")["leases"] == 0
