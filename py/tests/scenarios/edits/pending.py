"""Several edits of one table between two runs, and edits that change its layout."""
import tensorlane as tl

from scenarios.streaming.replays import fail_once
from sdk_project import pipeline, finish
from sdk_retry import invoke


def test_edits_between_runs_run_only_their_groups(repo):
    # An append followed by a value edit forgot the keys of the append, so
    # every group ran again.
    pipeline(repo, """
from "leaf.py" import total
external t: { key id: int, k: str, v: int }
let sums = total(t.v group by t.k)
""", """
def total(v: list[int]) -> int:
    return sum(v)
""")
    model = {i: {"id": i, "k": f"k{i % 50}", "v": i} for i in range(200)}
    db = tl.connect(repo)
    table = db.table("flow.tlane:t")

    def check(groups):
        result = finish(db.run("flow.tlane:sums"))
        calls = db.sql(f"SELECT rows_out, rows_cached FROM calls WHERE job = '{result['run']}'").all()
        assert sum(call["rows_out"] - call["rows_cached"] for call in calls) == groups
        expected = {}
        for row in model.values():
            expected[row["k"]] = expected.get(row["k"], 0) + row["v"]
        found = db.sql('SELECT k, value FROM "flow.tlane:sums"').all()
        assert {row["k"]: row["value"] for row in found} == expected

    def append(i, k):
        model[i] = {"id": i, "k": k, "v": i}
        table.append([model[i]])

    def edit(i, v):
        model[i] = {**model[i], "v": v}
        table.upsert([model[i]])

    table.append(list(model.values()))
    check(50)
    append(200, "k3")
    edit(1, 1000)
    check(2)
    edit(2, 1000)
    append(201, "k4")
    edit(5, 1000)
    edit(5, 1001)
    check(3)
    assert finish(db.run("flow.tlane:sums"))["leases"] == 0


def test_a_filter_accepts_rows_with_another_byte_layout(repo):
    # A row above 64 KiB is stored outside its block. The filter could not
    # join it to rows stored inside.
    pipeline(repo, """
from "leaf.py" import make, size
external files: { key id: int, n: int }
let made = files extend { data = make(files.n) }
let kept = sql`SELECT id, data FROM ${made} WHERE id > 0`
let sizes = size(kept.data)
""", """
def make(n: int) -> bytes:
    return b"a" * n

def size(data: bytes) -> int:
    return len(data)
""")
    db = tl.connect(repo)
    table = db.table("flow.tlane:files")
    model = {}

    def check(**row):
        model[row["id"]] = row["n"]
        table.upsert([row])
        finish(db.run("flow.tlane:sizes"))
        found = db.sql('SELECT value FROM "flow.tlane:sizes" ORDER BY _pos').all()
        assert [row["value"] for row in found] == [model[i] for i in sorted(model) if i > 0]

    for i, n in enumerate([10, 65_537, 20, 70_000], 1):
        check(id=i, n=n)
    # Edit a row in place, then drop and restore the large ones.
    check(id=1, n=80_000)
    check(id=2, n=5)
    check(id=1, n=6)
    check(id=4, n=7)
    check(id=5, n=65_538)
    assert finish(db.run("flow.tlane:sizes"))["leases"] == 0


def test_a_retry_after_an_edit_finishes_and_runs_only_the_changed_rows(repo):
    # The failed attempt kept its finished rows. After an upsert no retry could
    # use them, and after an append every stored row ran again.
    with fail_once() as fails:
        pipeline(repo, """
from "leaf.py" import clean, score
external t: { key id: int, v: int }
let cleaned = clean(t.v)
let scored = score(t.v, cleaned.value)
""", fails + """
def clean(v: int) -> int:
    return v + 1

def score(v: int, c: int) -> int:
    print(v, flush=True)
    if v >= 1000 and fails(str(v)):
        raise ValueError("boom")
    return v * 1000 + c
""")
        model = {i: i for i in range(300)}
        db = tl.connect(repo)
        table = db.table("flow.tlane:t")
        table.append([{"id": i, "v": v} for i, v in model.items()])
        finish(db.run("flow.tlane:scored"))
        for action, rows in (("upsert", {7: 1000}), ("append", {300: 1001, 301: 6, 302: 5})):
            model.update(rows)
            getattr(table, action)([{"id": i, "v": v} for i, v in rows.items()])
            assert "boom" in invoke(repo, "run", "flow.tlane:scored", status=3)["error"]
            result = finish(db.runs.latest().retry())
            ran = db.sql(f"SELECT line FROM logs WHERE job = '{result['run']}'").all()
            assert {int(row["line"]) for row in ran} <= set(rows.values())
            found = db.sql('SELECT value FROM "flow.tlane:scored" ORDER BY _pos').all()
            assert [row["value"] for row in found] == [v * 1001 + 1 for v in model.values()]
        assert finish(db.run("flow.tlane:scored"))["leases"] == 0
