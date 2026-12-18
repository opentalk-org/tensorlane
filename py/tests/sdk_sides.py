import pytest
import tensorlane as tl
from sdk_project import repo, pipeline
from sdk_retry import invoke


def sql(repo, columns, name="out"):
    return invoke(repo, "sql", f'select {columns} from "flow.tlane:{name}" order by _pos')


def run(repo, name="out"):
    result = invoke(repo, "run", f"flow.tlane:{name}")
    assert result["status"] == "succeeded", result
    return result


def test_expansion_identity_after_earlier_parent_changed_and_deleted(repo):
    pipeline(
        repo,
        """
from "leaf.py" import spread, double
external records: { key id:int, x:int }
let expanded = spread(records.x)
let transformed = double(expanded.value)
let out = sql`select value from ${transformed} where value > 10`
""",
        """
def spread(x:int)->list[int]:
    return [x*10+i for i in range(x)]

def double(x:int)->int:
    return 2*x
""",
    )
    records = tl.open(f"{repo}:flow.tlane:records")
    records.append([{"id": 1, "x": 1}, {"id": 2, "x": 2}, {"id": 3, "x": 2}])

    def check(values):
        run(repo)
        rows = sql(repo, "value,_id")
        ids = [r["_id"] for r in rows]
        assert [r["value"] for r in rows] == values
        assert len(set(ids)) == len(ids)
        for name in ("expanded", "transformed"):
            assert [r["_id"] for r in sql(repo, "_id", name)] == ids
        assert run(repo)["leases"] == 0
        return ids

    a = check([20, 40, 42, 40, 42])
    records.upsert({"id": 1, "x": 3})
    b = check([60, 62, 64, 40, 42, 40, 42])
    assert b[0] == a[0]
    assert b[3:] == a[1:]
    records.delete({"id": 1})
    assert check([40, 42, 40, 42]) == a[1:]


@pytest.mark.parametrize(
    "kind",
    ["broadcast", "latest", "broadcast_empty", "latest_empty", "broadcast_group", "latest_group"],
)
def test_side_inputs(repo, kind):
    fn = kind.split("_")[0]
    empty = kind.endswith("empty")
    group = kind.endswith("group")
    lookup = "[]" if empty else "[7,9,10]"
    if fn == "broadcast":
        ty, expr = "list[int]", "sum(ys)"
        expected = 0 if empty else 26
    else:
        ty, expr = "int", "ys"
        expected = 10
    xarg = "list[int]" if group else "int"
    xexpr = "sum(x)" if group else "x"
    suffix = " group all" if group else ""
    pipeline(
        repo,
        f"""
from "leaf.py" import combine
let original = [1,2,3,4]
let lookup:int = {lookup}
let out = combine(original.value,{fn}(lookup.value){suffix})
""",
        f"""
def combine(x:{xarg},ys:{ty})->int:
    return {xexpr}+{expr}
""",
    )
    if kind == "latest_empty":
        failed = invoke(repo, "run", "flow.tlane:out", status=1)
        assert failed["status"] == "failed", failed
        assert not invoke(repo, "log")
        return
    run(repo)
    assert sql(repo, "value") == [
        dict(value=i + expected) for i in ([10] if group else [1, 2, 3, 4])
    ]
    assert run(repo)["leases"] == 0
