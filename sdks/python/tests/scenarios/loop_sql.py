"""SQL inside a closed, finite feedback graph uses the pinned iteration."""
from contextlib import closing
import json
import socket
import sqlite3

import pytest
import tensorlane as tl

from sdk_project import pipeline, repo
from sdk_retry import invoke, tree


def values(repo):
    query = 'SELECT value FROM "flow.tlane:series" ORDER BY _pos'
    return [r["value"] for r in invoke(repo, "sql", query)]


def test_sql_feedback_pin_and_stop(repo):
    for step, stop in [(1, 6), (2, 6), (2, 8), (3, 10)]:
        pipeline(repo, f"""
let seed = [2]
let series = loop(max_iters=7) until advance.value >= {stop} {{
    let history = [...seed, ...advance]
    let advance = sql`SELECT value + {step} AS value FROM ${{history}} ORDER BY value DESC LIMIT 1`
    return history
}}
tune series {{ keep_checkpoints = 2 }}
""")
        run = ("run", "flow.tlane:series")
        current = [2]
        for _ in range(7):
            x = max(current) + step
            current = [2, x]
            if x >= stop:
                break
        cold = invoke(repo, *run)
        assert cold["leases"] > 0
        assert values(repo) == current
        hot = invoke(repo, *run)
        assert hot["leases"] == hot["completed_rows"] == 0
        assert hot["git_sha"] != cold["git_sha"]
        assert values(repo) == current


def test_sql_loop_tuple_aggregate(repo):
    pipeline(repo, """
let run = loop(max_iters=2) until stop.ok {
    let source = [7, 29, 1, 29, 3]
    let filtered = sql`SELECT value * 7 AS x FROM ${source} WHERE value > 3`
    let stop = sql`SELECT count(*) = 3 AS ok FROM ${filtered}`
    let totals = sql`SELECT x, count(*) AS n FROM ${filtered} GROUP BY x ORDER BY x`
    return (totals, stop)
}
""")
    run = ("run", "flow.tlane", "run.totals", "run.stop")
    cold = invoke(repo, *run)
    assert cold["leases"] == 1
    assert invoke(repo, "sql", 'SELECT x,n FROM "flow.tlane:run.totals" ORDER BY x') == [
        {"x": 49, "n": 1}, {"x": 203, "n": 2}
    ]
    assert invoke(repo, "sql", 'SELECT ok FROM "flow.tlane:run.stop"') == [{"ok": True}]
    assert invoke(repo, *run)["leases"] == 0


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("captured", [False, True])
def test_sql_loop_masked_ancestor_after_edit(repo, reverse, captured):
    first = "let active = sql`SELECT x AS v FROM ${rows} WHERE x % 2 = 1`"
    args = "picked.y, rows.x" if reverse else "rows.x, picked.y"
    pipeline(repo, f"""
from "leaf.py" import combine
external rows: {{ key id: int, x: int }}
{first if captured else ""}
let series = loop(max_iters=2) {{
    {"" if captured else first}
    let picked = sql`SELECT v * 3 AS y FROM ${{active}} WHERE v > 1`
    let out = combine({args})
    return out
}}
""", "def combine(a:int,b:int) -> int: return 100*a+b")
    source = tl.connect(repo).table("flow.tlane:rows")
    samples = [(i * 13 + 19) % 31 for i in range(4107 if captured else 1029)]
    source.append([{"id": i, "x": x} for i, x in enumerate(samples)])
    run = ("run", "flow.tlane:series")
    for modify in ["initial", "delete", "replace"]:
        if modify == "delete":
            source.delete([{"id": i} for i in (0, 511, 1026)])
            for i in (0, 511, 1026):
                samples[i] = None
        elif modify == "replace":
            source.upsert([{"id": 1024, "x": 199}])
            samples[1024] = 199
        assert invoke(repo, *run)["leases"] > 0
        expected = [x * (301 if reverse else 103) for x in samples if x and x % 2 and x > 1]
        assert values(repo) == expected
        assert invoke(repo, *run)["leases"] == 0


@pytest.mark.parametrize("condition", ["value < 0", "value > 0"])
def test_sql_loop_until_cardinality(repo, condition):
    pipeline(repo, f"""
let seed = [1, 2]
let series = loop(max_iters=1) until flags.ok {{
    let flags = sql`SELECT value > 0 AS ok FROM ${{seed}} WHERE {condition}`
    return flags
}}
""")
    result = invoke(repo, "run", "flow.tlane:series", status=1)
    assert result["status"] == "failed" and "until" in result["error"]
    assert invoke(repo, "branch") == []


def test_sql_loop_retry_sealed_previous(repo):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as seen:
        seen.bind(("127.0.0.1", 0))
        seen.settimeout(3)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as blocker:
            blocker.bind(("127.0.0.1", 0))
            pipeline(repo, """
from "leaf.py" import probe
let seed = [1]
let series = loop(max_iters=4) {
    let history = [...seed, ...checked]
    let high = sql`SELECT value + 1 AS value FROM ${history} ORDER BY value DESC LIMIT 1`
    let checked = probe(high.value)
    return history
}
""", f"""
import socket

def probe(x: int) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as out:
        out.sendto(bytes([x]), {seen.getsockname()!r})
        if x == 4:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
                gate.bind({blocker.getsockname()!r})
    return x
""")
            failed = invoke(repo, "run", "flow.tlane:series", status=1)
            assert failed["status"] == "failed"
            assert [seen.recv(1)[0] for _ in range(3)] == [2, 3, 4]
            assert invoke(repo, "branch") == []
        (repo / "flow.tlane").write_text("let series = [77]")
        retry = invoke(repo, "retry", failed["run_id"])
        assert [seen.recv(1)[0] for _ in range(2)] == [4, 5]
        assert retry["retry_of"] == failed["run_id"]
        assert tree(repo, retry["git_sha"]) == tree(repo, failed["git_sha"])
        assert values(repo) == [1, 5]
        seen.setblocking(False)
        with pytest.raises(BlockingIOError):
            seen.recv(1)


def test_sql_history_both_captures(repo, monkeypatch):
    monkeypatch.setenv("TL_WORKER_PYTHON", "/python-must-not-be-invoked")
    fields = "external rows: { key id: int, x: int }"
    pipeline(repo, fields)
    source = tl.connect(repo).table("flow.tlane:rows")
    source.append([{"id": 8, "x": 44}, {"id": 2, "x": 100}, {"id": 10, "x": 11}])
    version = invoke(repo, "branch")[0]["commit"]
    source.upsert([{"id": 2, "x": 130}])
    pipeline(repo, f"""
{fields}
let old = rows@"{version}"
let series = loop(max_iters=2) {{
    let changed = sql`SELECT new.x - prior.x AS value FROM ${{rows}} new JOIN ${{old}} prior ON prior.id = new.id ORDER BY prior.id`
    return changed
}}
""")
    run = ("run", "flow.tlane:series")
    for x in [130, 120]:
        if x == 120:
            source.upsert([{"id": 2, "x": 120}])
        assert invoke(repo, *run)["leases"] == 1
        assert values(repo) == [x - 100, 0, 0]
        assert invoke(repo, *run)["leases"] == 0


@pytest.mark.parametrize("cut", [9, 0, -1])
def test_sql_multiple_aliases_and_masks(repo, cut):
    pipeline(repo, f"""
from "leaf.py" import doubled, pair
let seed = [7, 9, 2, 0, 9, -1]
let series = loop(max_iters=1) {{
    let tapped = sql`SELECT value AS x FROM ${{seed}}`
    let head = sql`SELECT x + 3 AS y FROM ${{tapped}} WHERE x > {cut}`
    let middle = doubled(head.y)
    let tail = sql`SELECT value AS z FROM ${{middle}} WHERE value > 10`
    let result = pair(seed.value, tail.z)
    return result
}}
""", """
def doubled(x: int) -> int:
    return x * 2

def pair(x: int, z:int) -> int:
    return 17*x-z
""")
    run = ("run", "flow.tlane:series")
    assert invoke(repo, *run)["leases"] > 0
    assert values(repo) == [17 * x - 2 * (x + 3) for x in [7, 9, 2, 0, 9, -1] if x > cut and 2 * (x + 3) > 10]
    assert invoke(repo, *run)["leases"] == 0


def test_sql_late_error_keeps_prior_seal(repo):
    pipeline(repo, """
let seed = [1]
let series = loop(max_iters=4) {
    let history = [...seed, ...advance]
    let advance = sql`SELECT value+1 AS value FROM ${history} ORDER BY value DESC LIMIT 1`
    let checked = sql`SELECT 15 / (3-value) AS result FROM ${history}`
    return history
}
tune series { keep_checkpoints = 1 }
""")
    for command in [("run", "flow.tlane:series"), ("retry",)]:
        failed = invoke(repo, *command, status=1)
        assert failed["status"] == "failed"
        assert "zero" in failed["error"].lower()
        assert invoke(repo, "branch") == []
        path = repo / ".tensorlane/catalog/catalog.sqlite"
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            def read(table, key):
                ((body,),) = db.execute(f"SELECT body FROM {table} WHERE id=?", [key]).fetchall()
                return json.loads(body)
            record = read("runs", failed["run_id"])
            ((unit, root),) = read("pages", record["loops"])["Leaf"].items()
            ring = read("pages", root)
            assert ring["sealed"] == 2
            (key,) = read("pages", ring["slots"])["Leaf"].values()
            seal = read("pages", key)
            assert seal["iteration"] == 2 and seal["unit"] == unit
            assert set(seal["roots"]) == {"0", "1", "2"}


@pytest.mark.parametrize("outer", ["masked", "mapped", "inner"])
def test_sql_loop_captured_ancestor(repo, outer):
    mapped = 'let mapped = double(raw.value)'
    active = 'let picked = sql`SELECT value AS y FROM ${mapped} WHERE value > 6`'
    pipeline(repo, f"""
from "leaf.py" import double, combine
let raw = [3, 5, 6, 8, 2, 8]
{mapped if outer in ('masked','mapped') else ''}
{active if outer=='masked' else ''}
let answer = loop(max_iters=1) {{
    {mapped if outer=='inner' else ''}
    {active if outer!='masked' else ''}
    let result = combine(raw.value, picked.y)
    return result
}}
""","""
def double(x:int)->int:
    return x*2

def combine(x:int,y:int)->int:
    return 100*x+y
""")
    assert invoke(repo,'run','flow.tlane:answer')['status']=='succeeded'
    actual = invoke(repo, 'sql', 'SELECT value FROM "flow.tlane:answer" ORDER BY _pos')
    assert actual == [{'value': 102 * x} for x in [5, 6, 8, 8]]


def test_sql_loop_owner_loss_after_seal(repo):
    from concurrent.futures import ThreadPoolExecutor
    from sdk_project import kill_isolated_host

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as seen:
        seen.bind(("127.0.0.1", 0))
        seen.settimeout(10)
        pipeline(repo, """
from "leaf.py" import probe
let seed = [2]
let series = loop(max_iters=5) {
    let history = [...seed, ...checked]
    let high = sql`SELECT MAX(value) * 2 AS value FROM ${history}`
    let checked = probe(high.value)
    return history
}
""", f"""
import socket

def probe(x: int | None) -> int:
    assert x is not None
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as out:
        out.settimeout(15)
        out.sendto(bytes([x]), {seen.getsockname()!r})
        if x == 16:
            assert out.recv(1) == b"y"
    return x
""")
        run = invoke(repo, "run", "flow.tlane:series", "--detach")["run_id"]
        assert [seen.recv(1)[0] for _ in range(3)] == [4, 8, 16]
        assert invoke(repo, "status", run)["status"] == "running"
        kill_isolated_host(repo)
        failed = invoke(repo, "status", run)
        assert failed["status"] == "failed"
        assert invoke(repo, "branch") == []
        (repo / "leaf.py").write_text("raise Exception('dirty project read')")
        with ThreadPoolExecutor(max_workers=1) as pool:
            retry = pool.submit(invoke, repo, "retry", run)
            frame, sender = seen.recvfrom(1)
            assert frame == bytes([16])
            seen.sendto(b"y", sender)
            done = retry.result(timeout=12)
        assert done["retry_of"] == run and done["status"] == "succeeded"
        assert [seen.recv(1)[0] for _ in range(2)] == [32, 64]
        assert tree(repo, done["git_sha"]) == tree(repo, failed["git_sha"])
        current = [2]
        for _ in range(5):
            current = [2, max(current)*2]
        got = values(repo)
        assert got == current, (got, current)
        assert invoke(repo, "status", run) == failed
        seen.setblocking(False)
        with pytest.raises(BlockingIOError):
            seen.recv(1)


def test_a_loop_state_has_the_type_of_its_spread(repo):
    pipeline(repo, """
from "leaf.py" import half, less, inc
external rows: { key id: int }
let start = [3, 5]
let keyed = loop(max_iters = 2) {
    let state = [...rows pick { id }, ...next pick { value as id }]
    let next = inc(state.id)
    let seen = state extend { up = inc(seen.id) }
    return seen
}
let pair = loop(max_iters = 2) {
    let left = [...start, ...low]
    let right = [...start, ...up]
    let low = half(right.value)
    let up = less(left.value)
    let seen = sql`SELECT value / 2 AS value FROM ${left} ORDER BY _pos`
    return (seen, right)
}
fn divide(seed) {
    let quarters = loop(max_iters = 1) {
        let state = [...seed, ...next]
        let next = half(state.value)
        let seen = sql`SELECT value / 2 AS value FROM ${state} ORDER BY _pos`
        return seen
    }
    return quarters
}
let called = divide(start)
""", """
def half(x: float | None) -> float:
    return (x or 0.0) / 2

def less(x: float) -> float | None:
    return x - 4 if x >= 4 else None

def inc(x: int) -> int:
    return x + 1
""")
    tl.connect(repo).table("flow.tlane:rows").append([{"id": 1}, {"id": 2}])
    # The body read its state with the type of the seed: as keyed, as whole
    # numbers and never null. That failed, or divided whole numbers.
    run = invoke(repo, "run", "flow.tlane")
    assert run["status"] == "succeeded", run
    assert invoke(repo, "run", "flow.tlane")["leases"] == 0
    for name, column, expected in [
        ("keyed", "up", [2, 3, 3, 4]),
        ("pair.seen", "value", [1.5, 2.5, 0.75, 1.25]),
        ("pair.right", "value", [3.0, 5.0, None, 1.0, None, None]),
        ("called", "value", [1.5, 2.5]),
    ]:
        rows = invoke(repo, "sql", f'SELECT {column} FROM "flow.tlane:{name}" ORDER BY _pos')
        assert [row[column] for row in rows] == expected, name
