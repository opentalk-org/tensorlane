"""Real SDK parameter binding and failure recovery."""

import json

import pytest
import tensorlane as tl
from sdk_project import finish


def test_sql_nested_volatile_inputs_force_recomputation(repo):
    from sdk_project import pipeline

    pipeline(repo, """
let source = [1, 2]
let stamps = sql`WITH sampled AS (SELECT value, uuid() AS token FROM ${source})
                 SELECT token FROM sampled ORDER BY value`
let copies = sql`SELECT token FROM ${stamps}`
""")
    db = tl.connect(repo)
    finish(db.run("flow.tlane:copies"))
    query = 'SELECT token FROM "flow.tlane:copies" ORDER BY _pos'
    first = db.sql(query).all()
    assert len(first) == 2
    assert finish(db.run("flow.tlane:copies"))["leases"] == 2
    assert first != db.sql(query).all()


def test_sql_historical_spread_writers(repo):
    from sdk_project import kill_isolated_host, pipeline

    program = """
let first = [1, 2]
let other = [3]
let pair = [...first, ...other]
let result = [...pair, ...first]
"""
    pipeline(repo, program)
    db = tl.connect(repo)
    initial = finish(db.run("flow.tlane:result"))

    def verify(label, revision=""):
        rows = db.sql(f"""
            SELECT t.*, t._source FROM "flow.tlane:result" {revision} AS t(n) ORDER BY t._pos
        """).all()
        assert rows == [
            {"n": n, "_source": "flow.tlane:" + ("other" if n == 3 else label)}
            for n in (1, 2, 3, 1, 2)
        ]

    verify("first")
    pipeline(repo, program.replace("first", "renamed"))
    assert finish(db.run("flow.tlane:result"))["leases"] == 0
    kill_isolated_host(repo)
    (repo / "flow.tlane").write_text("broken checkout")
    verify("renamed")
    verify("first", f"FOR VERSION AS OF '{initial['commit']}'")


def test_sql_parent_and_emission_proof(repo):
    from sdk_project import pipeline, kill_isolated_host

    pipeline(repo, """
from "leaf.py" import expand, increment
let parents = [2, 0, 3]
let children = expand(parents.value)
let copy = increment(children.value)
let spread = [...parents, ...parents]
let origin = sql`SELECT x.*, x._job AS j, x._call AS c, x._source AS src,
    x._parent AS p, x._cursor AS i FROM ${children} x(n) WHERE x._pos > 0`
tune parents { persist = "store" }
tune children { persist = "store" }
""", """
from collections.abc import Iterator

def expand(n: int) -> Iterator[int]:
    yield from range(n)

def increment(n: int) -> int:
    return n + 1
""")
    db = tl.connect(repo)
    finish(db.run("flow.tlane:copy"))
    finish(db.run("flow.tlane:spread"))
    finish(db.run("flow.tlane:origin"))
    kill_isolated_host(repo)
    ids = [row["_id"] for row in db.sql(
        'SELECT _id FROM "flow.tlane:parents" ORDER BY _pos'
    ).all()]
    children = db.sql('SELECT _parent, _cursor, _id FROM "flow.tlane:children" ORDER BY _pos').all()
    assert [(r["_parent"], r["_cursor"]) for r in children] == [
        (ids[0], "0"), (ids[0], "1"), (ids[2], "0"), (ids[2], "1"), (ids[2], "2"),
    ]
    assert db.sql('SELECT * FROM "flow.tlane:origin" ORDER BY _pos').all() == db.sql("""
        SELECT x.*, x._job AS j, x._call AS c, x._source AS src, x._parent AS p, x._cursor AS i
        FROM "flow.tlane:children" x(n) WHERE x._pos>0 ORDER BY x._pos
    """).all()
    assert db.sql('SELECT _parent FROM "flow.tlane:copy" ORDER BY _pos').all() == [
        dict(_parent=row["_id"]) for row in children
    ]
    assert db.sql('SELECT _parent FROM "flow.tlane:spread" ORDER BY _pos').all() == [
        dict(_parent=parent) for parent in ids + ids
    ]


def test_sql_stored_row_metadata(repo):
    from sdk_project import pipeline

    pipeline(repo, """
external items: { key id:int, score:int }
let answers = sql`SELECT t.*, t._pos AS idx, t._id AS ident
    FROM ${items} t(k, x) WHERE t._pos > 0`
""")
    db = tl.connect(repo)
    items = db.table("flow.tlane:items")
    items.append([dict(id=i, score=i * i) for i in range(5)])

    def verify():
        finish(db.run("flow.tlane:answers"))
        assert db.sql('SELECT DISTINCT _job FROM "flow.tlane:items"').all() == [dict(_job=None)]
        expected = db.sql("""
            SELECT id AS k, score AS x, _pos AS idx, _id AS ident
            FROM "flow.tlane:items" WHERE _pos > 0 ORDER BY _pos
        """).all()
        actual = db.sql('SELECT * FROM "flow.tlane:answers" ORDER BY _pos').all()
        assert actual == expected
        assert finish(db.run("flow.tlane:answers"))["leases"] == 0
        return {r["k"]: r["ident"] for r in actual}

    before = verify()
    items.delete([dict(id=0)])
    # _pos is a permanent base position, independent of the live ordinal.
    assert verify() == before
    items.delete([dict(id=1)])
    after = verify()
    assert after == {k: v for k, v in before.items() if k != 1}


def test_sql_stream_with_positional_and_named_parameters(repo):
    from sdk_retry import invoke

    def sql(query, params=None):
        args = [] if params is None else ["--params", json.dumps(params)]
        return invoke(repo, "--store", ".tensorlane", "--branch", "main", "sql", query, *args)

    unsafe = "don't break'; drop table test; --"
    db = tl.connect(repo, branch="main")
    for read in (sql, lambda *given: db.sql(*given).all()):
        assert read("select $1 + 1 as n", [4]) == [{"n": 5}]
        assert read("select :key as value", {"key": unsafe}) == [{"value": unsafe}]
        assert read("select 1 as n where false") == []


def test_query_failure_is_observable_and_client_recovers(repo, monkeypatch):
    from sdk_retry import invoke

    monkeypatch.chdir(repo)
    db = tl.connect()
    rows = iter(db.sql('SELECT n AS "error" FROM generate_series(1, 150000) AS t(n)'))
    assert next(rows) == {"error": 1}
    rows.close()
    assert db.sql("SELECT * FROM range(1, $1) AS t(n)", [3]).all() == [{"n": 1}, {"n": 2}]
    with pytest.raises(tl.TensorlaneError):
        db.sql("SELECT * FROM read_parquet('other')").all()
    with pytest.raises(tl.NotFound) as missing:
        db.runs.get("0" * 32)
    assert missing.value.code == "NotFound"
    assert invoke(repo, "status", "0" * 32, "--watch", status=1)["code"] == "NotFound"
    with pytest.raises(tl.DefinitionError, match="SELECT") as err:
        db.sql("drop table t").all()
    assert err.value.code == "Definition"
    refused = invoke(repo, "sql", "drop table t", status=1)
    assert refused["code"] == "Definition" and "SELECT" in refused["error"]
    assert db.sql("SELECT 'bad' AS error, 'VersionGone' AS code").all() == [{"error": "bad", "code": "VersionGone"}]
    assert db.sql("select 40+2 as answer").all() == [{"answer": 42}]


def test_uninitialized_editable_sources(repo):
    from sdk_retry import invoke
    from sdk_project import kill_isolated_host, pipeline

    pipeline(repo, """
external a: { key id:int, value:int }
external b: { key id:int, value:int }
let out = [...a, ...b]
""")
    target = "flow.tlane:out"
    args = ("run", target)
    before = invoke(repo, "plan", target)
    assert not before["destination"]
    # A spread copies nothing, so the coordinator seals it without a lease.
    # `cached` counts the two sources, plus the spread when its seal is reused.
    def run(cached):
        state = invoke(repo, *args)
        assert (state["leases"], state["completed_rows"], state["cached"]) == (0, 0, cached), state

    run(0)
    assert invoke(repo, "sql", 'SELECT * FROM "flow.tlane:out"') == []
    kill_isolated_host(repo)
    run(3)
    table = tl.connect(repo).table("flow.tlane:b")
    table.append([{"id": 5, "value": 21}])
    run(2)
    assert invoke(repo, "sql", 'SELECT id,value FROM "flow.tlane:out"') == [{"id": 5, "value": 21}]
    run(3)
    table.delete({"id": 5})
    run(2)
    assert invoke(repo, "sql", 'SELECT * FROM "flow.tlane:out"') == []
    run(3)


def test_seed_cannot_replace_newer_editable_input(repo):
    from sdk_retry import invoke
    from sdk_project import pipeline

    pipeline(repo, """
external raw: { key id:int, value:int }
let seed = [88,77]
""")
    raw = "flow.tlane:raw"
    first = invoke(repo, "run", "flow.tlane:seed")
    args = (raw, "--from", first["commit"])
    assert invoke(repo, "run", *args)["leases"] == 0
    # The same empty input also exists at the destination now.
    assert invoke(repo, "run", *args)["leases"] == 0
    table = tl.connect(repo).table(raw)
    row = {"id": 6, "value": 44}
    table.append([row])
    before = invoke(repo, "branch")
    for action in ("plan", "run"):
        assert invoke(repo, action, *args, status=1)["error"] == "PlanStale"
    assert invoke(repo, "branch") == before
    assert invoke(repo, "sql", 'SELECT * FROM "flow.tlane:raw"') == [row]


def test_retry_sealed_result_over_empty_input_after_sibling_edit(repo):
    import socket
    from sdk_retry import invoke
    from sdk_project import kill_isolated_host, pipeline

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(8)
        pipeline(repo, """
from "leaf.py" import total
external raw: { key id:int, value:int }
external other: { key id:int, value:int }
let out = total(raw.value group all)
""", f"""
import socket
def total(items: list[int]) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(12)
        gate.sendto(str(len(items)).encode(), {control.getsockname()!r})
        if gate.recv(8) != b"release":
            raise ValueError("unexpected reply")
    return sum(items) + 17
""")
        run = invoke(repo, "run", "flow.tlane:out", "--detach")["run_id"]
        count, address = control.recvfrom(8)
        assert count == b"0"
        entry = {"id": 6, "value": 44}
        try:
            tl.connect(repo).table("flow.tlane:other").append([entry])
        finally:
            control.sendto(b"release", address)
        failed = invoke(repo, "wait", run, "--timeout", "8s", status=1)
        assert (failed["status"], failed["error"]) == ("failed", "PlanStale")
    kill_isolated_host(repo)
    done = invoke(repo, "retry", run)
    assert done["leases"] == 0
    assert invoke(repo, "sql", 'SELECT * FROM "flow.tlane:raw"') == []
    assert invoke(repo, "sql", 'SELECT * FROM "flow.tlane:other"') == [entry]
    assert invoke(repo, "sql", 'SELECT * FROM "flow.tlane:out"') == [{"value": 17}]


@pytest.mark.parametrize("kind,cell", [
    ("bool", [False, True]),
    ("f16", [1.25, -0.5]), ("f32", [1.5, -12.75]), ("f64", [-4.25, 2.5]),
    *((f"i{b}", [-(2**(b-1)), 2**(b-1)-1]) for b in (8, 16, 32, 64)),
    *((f"u{b}", [0, 2**b-1]) for b in (8, 16, 32, 64)),
])
def test_shaped_tensor(repo, kind, cell):
    """Check boundary values through generated records, worker input, storage and SQL."""
    import json
    from sdk_retry import invoke
    from sdk_project import kill_isolated_host, pipeline

    direct = cell if kind != "u64" else [0, 2**63 - 1]
    pipeline(repo, f"""
type Frame {{ ordinal: int, data: tensor[{kind}, 2] }}
from "leaf.py" import frame, reverse
let raw = [0, 1]
let frames = frame(raw.value)
let copy = reverse(frames)
let direct = reverse({{ordinal: 2, data: {json.dumps(direct)}}})
let projected = sql`SELECT ordinal, data FROM ${{copy}}`
let kept = sql`SELECT data FROM ${{projected}} WHERE ordinal = 1`
""", f"""
from ops._types import Frame

def frame(i: int) -> Frame:
    a = {cell!r}
    return Frame(i, a if i else a[::-1])

def reverse(row: Frame) -> Frame:
    return Frame(row.ordinal, row.data[::-1])
""")
    db = tl.connect(repo)
    finish(db.run("flow.tlane:kept"))
    assert invoke(repo, "run", "flow.tlane:direct")["status"] == "succeeded"
    assert db.sql('SELECT data FROM "flow.tlane:direct"').all() == [{"data": direct[::-1]}]
    for table, rows in (("frames", [cell[::-1], cell]), ("copy", [cell, cell[::-1]]),
                        ("projected", [cell, cell[::-1]]), ("kept", [cell[::-1]])):
        got = db.sql(f'SELECT data FROM "flow.tlane:{table}" ORDER BY _pos').all()
        assert got == [{"data": row} for row in rows]
        for item, row in zip(got, rows, strict=True):
            for actual, expected in zip(item["data"], row, strict=True):
                assert type(actual) is type(expected)
    kill_isolated_host(repo)
    warm = finish(db.run("flow.tlane:kept"))
    assert (warm["leases"], warm["completed_rows"]) == (0, 0)


def test_dynamic_tensor_worker_language_bridge(repo):
    from sdk_project import kill_isolated_host, pipeline
    from sdk_retry import invoke

    (repo / "dims.rs").write_text("""
use rs_worker::Tensor;
pub fn create(x:i64)->Tensor {
    Tensor::new(vec![2,x as usize],(0..x*2).map(|i|i as f64).collect()).unwrap()
}
pub fn measure(data:Tensor)->i64 {
    assert_eq!(data.shape()[1],2);
    data.values().len() as i64
}
""")
    pipeline(repo, """
from "dims.rs" import create, measure
from "leaf.py" import reshape, fixed, fixed_size
external raw: { key id:int, value:int }
let made = create(raw.value)
let projected = sql`SELECT source.v AS value FROM ${made} AS source(v)`
let swapped = reshape(projected.value)
let count = measure(swapped.value)
let dense = fixed(raw.value)
let first = fixed_size(dense.value)
""", """
from tensorlane import Tensor

def reshape(data: Tensor) -> Tensor:
    assert data.shape[0] == 2
    return Tensor(data.shape[::-1], data.values[::-1])

def fixed(x: int) -> 'Tensor[f32,2,2]':
    return [x,1,2,3]

def fixed_size(v: 'Tensor[f32,2,2]') -> int:
    return int(v[0])
""")
    raw = tl.connect(repo).table("flow.tlane:raw")
    values = [1, 3, 2]
    raw.append([dict(id=i, value=x) for i, x in enumerate(values)])
    for phase in ("cold", "restart", "edit", "hit"):
        if phase == "restart":
            kill_isolated_host(repo)
        if phase == "edit":
            values[1] = 4
            raw.upsert([dict(id=1, value=values[1])])
        run = invoke(repo, "run", "flow.tlane", "count", "first")
        assert (run["leases"] == 0) == (phase in ("restart", "hit"))
        assert run["completed_rows"] == {"cold": 18, "restart": 0, "edit": 6, "hit": 0}[phase], run
        for table, expected in (("count", [2*n for n in values]), ("first", values)):
            rows = invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{table}" ORDER BY _pos')
            assert [r["value"] for r in rows] == expected
        rows = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:swapped" ORDER BY _pos')
        assert [r["value"] for r in rows] == [
            dict(shape=[n, 2], values=list(reversed(range(2*n)))) for n in values
        ]
