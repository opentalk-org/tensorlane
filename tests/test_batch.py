"""`Batch`: lists in, lists out, packed by items and cost (contract workers.md "Batch")."""

import os

import pytest

import fieldgraph as fg

pytestmark = pytest.mark.mvp(3)


def note(log: str, line: str) -> None:
    with open(log, "a") as f:
        f.write(line + "\n")


def ints(call: str) -> list[int]:
    return [int(v) for v in call.split(",")]


def calls(log: str) -> list[list[int]]:
    return list(map(ints, open(log).read().split())) if os.path.exists(log) else []


def sizes(xs: list[int], log: str) -> list[int]:
    assert isinstance(xs, list), f"a batched op gets lists, not {type(xs)}"
    note(log, ",".join(map(str, xs)))
    return [len(xs)] * len(xs)


def weights(x: list[int], w: list, log: str) -> list[int]:
    note(log, ",".join(str(v or 0) for v in w))
    return [2 * v for v in x]


def weight(w: int, **row) -> float:
    return float(w)


def rows(n: int, w=lambda i: i % 4 + 1) -> list[dict]:
    return [{"id": str(i), "x": i, "w": w(i), "name": f"n{i}"} for i in range(n)]


def test_batch_receives_lists_and_never_runs_one_by_one(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", rows(50))
    t["n"] = fg.op(sizes, batch=fg.Batch(max_items=8, max_wait_ms=500))(t.x, log)
    assert p.run(t.n).wait(30).status == "succeeded"
    got, size = calls(log), {}
    for c in got:
        size.update(dict.fromkeys(c, len(c)))
    assert sorted(size) == list(range(50)) and sum(map(len, got)) == 50, "each row is called once"
    assert all(1 <= len(c) <= 8 for c in got) and max(map(len, got)) > 1
    assert len(got) < 50, "rows are packed, not called one by one"
    assert p.get(t.n) == [size[x] for x in range(50)], "each row gets its own result"


@pytest.mark.parametrize("cost", ["w", weight], ids=["column", "callable"])
def test_cost_packs_by_max_cost(p, tmp_path, cost):
    log = str(tmp_path / "log")
    t = p.table("t", rows(40))
    batch = fg.Batch(max_items=40, max_cost=6, cost=cost, max_wait_ms=500)
    t["y"] = fg.op(weights, batch=batch)(t.x, t.w, log)
    assert p.run(t.y).wait(30).status == "succeeded"
    got = calls(log)
    assert sum(len(c) for c in got) == 40
    assert all(sum(c) <= 6 for c in got), f"every call fits max_cost: {got}"
    assert max(map(len, got)) > 1, "calls are packed up to the budget"
    assert p.get(t.y) == [2 * i for i in range(40)]


def test_cost_column_is_checked_against_schemas(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", rows(10))
    for bad in ("name", "missing"):
        t["y"] = fg.op(weights, batch=fg.Batch(max_cost=5, cost=bad))(t.x, t.w, log)
        with pytest.raises(ValueError, match=bad):
            p.run(t.y)
    assert calls(log) == [], "no op ran"
    u = p.table("u", rows(10, w=lambda i: None))
    u["y"] = fg.op(weights, batch=fg.Batch(max_items=4, max_cost=5, cost="w"))(u.x, u.w, log)
    assert p.run(u.y).wait(30).status == "succeeded", "a cost column that is None so far runs"
    assert p.get(u.y) == [2 * i for i in range(10)]


def plus_one(x: int) -> int:
    return x + 1


def test_a_plain_row_op_grows_its_calls_to_1024_rows(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(10_000)])
    t["y"] = fg.op(plus_one)(t.x)
    assert p.run(t.y).wait(60).status == "succeeded"
    [c] = p.sql("SELECT count(*) AS n, max(rows_in) AS most FROM fg.calls WHERE op = 'plus_one'").to_pylist()
    # Calls grow to 1024 rows and past it toward the 25 ms target: about log2(1024) growing ones
    # and the first already in flight at one row, then full ones.
    assert c["most"] >= 1024 and c["n"] <= 10_000 // 1024 + 10 + 16, c
    assert p.get(t.y)[-3:] == [9_998, 9_999, 10_000]
