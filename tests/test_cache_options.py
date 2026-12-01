"""`keep=`, `refresh=` and `limit=` (contract cache.md "keep", "refresh", "Samples")."""

import dataclasses
import os
from collections.abc import Iterator

import pytest

import fieldgraph as fg

pytestmark = pytest.mark.mvp(3)


@dataclasses.dataclass
class Seen:
    n: int = 0


FRESH = Seen()


def note(log: str, line: str) -> None:
    with open(log, "a") as f:
        f.write(line + "\n")


def lines(log: str) -> list[str]:
    return open(log).read().split() if os.path.exists(log) else []


def v1(x: int, log: str) -> int:
    note(log, f"v1:{x}")
    return 2 * x


def v2(x: int, log: str) -> int:
    note(log, f"v2:{x}")
    return x + x


def v3(x: int, log: str) -> int:
    note(log, f"v3:{x}")
    return x * 2


def drawn(x: int, log: str) -> float:
    """A value no earlier call gave: the calls made so far (a seeded draw would repeat)."""
    note(log, f"{x}")
    return float(len(lines(log)))


def plus_one(y: float) -> float:
    return y + 1


def total(xs: Iterator[int]) -> int:
    return sum(xs)


def double(x: int) -> int:
    return 2 * x


def _ten(x: int) -> int:
    return 10 * x


# Each shape before (`*_old`) and after a refactor that renames it and splits out a helper.
def scale_old(x: int, log: str) -> int:
    note(log, f"old:{x}")
    return 10 * x


def scale_new(x: int, log: str) -> int:
    note(log, f"new:{x}")
    return _ten(x)


def kids_old(x: int, log: str) -> Iterator[dict]:
    note(log, f"old:{x}")
    for i in range(2):
        yield {"v": 10 * x + i}


def kids_new(x: int, log: str) -> Iterator[dict]:
    note(log, f"new:{x}")
    for i in range(2):
        yield {"v": _ten(x) + i}


def running_old(xs: Iterator[dict], log: str, seen: Seen = FRESH) -> Iterator[dict | Seen]:
    note(log, f"old:{seen.n}")
    for r in xs:
        seen = Seen(seen.n + 1)
        yield {"id": f"y{r['id']}", "k": r["k"], "s": 10 * seen.n}
        yield seen


def running_new(xs: Iterator[dict], log: str, seen: Seen = FRESH) -> Iterator[dict | Seen]:
    note(log, f"new:{seen.n}")
    for r in xs:
        seen = Seen(seen.n + 1)
        yield {"id": f"y{r['id']}", "k": r["k"], "s": _ten(seen.n)}
        yield seen


def ranked_old(xs: Iterator[dict], log: str) -> Iterator[dict]:
    note(log, f"old:{os.environ['RANK']}")
    for r in xs:
        yield {"id": f"{os.environ['RANK']}-{r['id']}", "s": 10 * r["x"]}


def ranked_new(xs: Iterator[dict], log: str) -> Iterator[dict]:
    note(log, f"new:{os.environ['RANK']}")
    for r in xs:
        yield {"id": f"{os.environ['RANK']}-{r['id']}", "s": _ten(r["x"])}


def trainer_old(samples: Iterator[dict], log: str, w: Seen = FRESH) -> Iterator[dict | Seen]:
    note(log, f"old:{w.n}")
    yield {"id": f"p{w.n}", "w": w.n}
    for i, _ in enumerate(samples, 1):
        if i == 2:
            w = Seen(w.n + 1)
            yield {"id": f"p{w.n}", "w": w.n}
            yield w
            return w.n


def trainer_new(samples: Iterator[dict], log: str, w: Seen = FRESH) -> Iterator[dict | Seen]:
    note(log, f"new:{w.n}")
    yield {"id": f"p{w.n}", "w": w.n}
    for i, _ in enumerate(samples, 1):
        if i == 2:
            w = Seen(w.n + 1)
            yield {"id": f"p{w.n}", "w": w.n}
            yield w
            return w.n


def sampler(policy: Iterator[dict]) -> Iterator[dict]:
    for pol in policy:
        for j in range(2):
            yield {"id": f"s{pol['w']}-{j}", "w": pol["w"]}


def rows(n: int, start: int = 0) -> list[dict]:
    return [{"id": str(i), "x": i, "k": "ab"[i % 2]} for i in range(start, n)]


def ok(job):
    assert job.wait(60).status == "succeeded", job.status
    return job


def out(p, table: str, column: str) -> list:
    return [r[column] for r in p.sql(f"SELECT {column} FROM {table} ORDER BY _pos").to_pylist()]


def test_keep_maps_new_code_to_old_cells(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", rows(5))
    t["y"] = fg.op(v1, name="f")(t.x, log)
    ok(p.run(t.y))
    op2 = fg.op(v2, name="f")
    t["y"] = op2(t.x, log)
    ok(p.run(t.y, keep=[op2]))
    assert sorted(lines(log)) == [f"v1:{i}" for i in range(5)], "kept cells run no code"
    ok(p.run(t.y))
    assert len(lines(log)) == 5, "the kept mapping persists into later runs"
    t["y"] = (op3 := fg.op(v3, name="f"))(t.x, log)
    ok(p.run(t.y, keep=[op3]))
    assert len(lines(log)) == 5, "and survives a second change"
    t.append(rows(7, 5))
    ok(p.run(t.y))
    assert sorted(lines(log)[5:]) == ["v3:5", "v3:6"], "new rows run the newest code"
    assert p.get(t.y) == [2 * i for i in range(7)]
    q = "SELECT name FROM fg.ops WHERE current AND name = 'f'"
    assert len(p.sql(q).to_pylist()) == 1


def refactor_row(p, log, op, extra):
    t = p.table("t", rows(4 + extra))
    t["y"] = op(t.x, log)
    return t.y, ("t", "y")


def refactor_expand(p, log, op, extra):
    t = p.table("t", rows(4 + extra))
    return p.table("o", op(t.x, log)), ("o", "v")


def refactor_stream(p, log, op, extra):
    return p.table("o", op(p.table("t", rows(4 + extra)), log)), ("o", "s")


def refactor_by(p, log, op, extra):
    return p.table("o", op(p.table("t", rows(4 + extra)), log)), ("o", "s")


def refactor_ranks(p, log, op, extra):
    p.worker("w", ops=[op], count=2)
    return p.table("o", op(p.table("t", rows(4 + extra)), log)), ("o", "s")


def refactor_loop(p, log, op, extra):
    samples = p.table("samples")
    policy = p.table("policy", op(samples, log))
    p.table("samples", fg.op(sampler)(policy))
    return policy, ("policy", "w")


SHAPES = {  # shape: (wiring, old op, new op)
    "per_row": (refactor_row, fg.op(scale_old), fg.op(scale_new)),
    "expand": (refactor_expand, fg.op(kids_old), fg.op(kids_new)),
    "stream": (refactor_stream, fg.op(running_old, resume="seen"), fg.op(running_new, resume="seen")),
    "by": (refactor_by, fg.op(running_old, by="k", resume="seen"), fg.op(running_new, by="k", resume="seen")),
    "rank_group": (refactor_ranks, fg.op(ranked_old), fg.op(ranked_new)),
    "loop": (refactor_loop, fg.op(trainer_old, resume="w"), fg.op(trainer_new, resume="w")),
}
MVP4 = pytest.mark.mvp(4)  # by=, rank groups and loops land with MVP 4 (docs/plan.md)


@pytest.mark.parametrize(
    "shape",
    ["per_row", "expand", "stream", *(pytest.param(s, marks=MVP4) for s in ("by", "rank_group", "loop"))],
)
def test_keep_works_for_every_shape_after_a_refactor(p, tmp_path, shape):
    log = str(tmp_path / "log")
    wire, old, new = SHAPES[shape]
    target, (table, column) = wire(p, log, old, 0)
    ok(p.run(target))
    before, ran = out(p, table, column), len(lines(log))
    target, _ = wire(p, log, new, 0)
    ok(p.run(target, keep=[new]))
    assert len(lines(log)) == ran, "every cell, link and checkpoint is reused"
    assert out(p, table, column) == before
    if shape == "loop":
        return  # a loop's input is its own output: there is no new input to append
    target, _ = wire(p, log, new, 2)
    ok(p.run(target))
    assert lines(log)[ran:] and all(x.startswith("new:") for x in lines(log)[ran:]), "new input runs new code"
    if shape in ("stream", "by"):
        assert "new:0" not in lines(log)[ran:], "from the kept state"
    after = out(p, table, column)
    if shape == "rank_group":  # each rank's chain continues in its own block (core-model, Blocks)
        after = [v for v in after if v in before]
    assert after[: len(before)] == before


def test_refresh_recomputes_and_replaces_entries(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", rows(4))
    op = fg.op(drawn)
    t["y"] = op(t.x, log)
    ok(p.run(t.y))
    first = p.get(t.y)
    ok(p.run(t.y, refresh=[op]))
    assert len(lines(log)) == 8, "refresh calls every row again"
    second = p.get(t.y)
    assert all(a != b for a, b in zip(first, second))
    u = p.table("u", rows(4))
    u["y"] = op(u.x, log)
    ok(p.run(u.y))
    assert len(lines(log)) == 8 and p.get(u.y) == second, "the old entries no longer hit"


def test_sliced_refresh_recomputes_only_its_rows_and_their_readers(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", rows(6))
    op = fg.op(drawn)
    t["y"] = op(t.x, log)
    t["z"] = fg.op(plus_one)(t.y)
    ok(p.run(t.y, t.z))
    y0, z0 = p.get(t.y), p.get(t.z)
    some = p.view("some", "SELECT _id FROM t WHERE x IN (1, 4)")
    ok(p.run(t.y, t.z, refresh={op: some}))
    assert sorted(lines(log)[6:]) == ["1", "4"], "only the selected rows recompute"
    y1, z1 = p.get(t.y), p.get(t.z)
    assert [i for i in range(6) if y1[i] != y0[i]] == [1, 4]
    assert [i for i in range(6) if z1[i] != z0[i]] == [1, 4], "and their readers"
    assert z1 == [y + 1 for y in y1]


def test_sample_isolation_refuses_limited_input(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", rows(10))
    t["y"] = fg.op(v1, name="f")(t.x, log)
    t["z"] = fg.op(double)(t.y)
    ok(p.run(t.y, limit=3))
    with pytest.raises(ValueError, match="limit|sample|incomplete"):
        p.run(t.z)
    assert len(lines(log)) == 3


def test_limited_rerun_keeps_its_columns_and_a_full_run_reuses_hits(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", rows(10))
    t["y"] = fg.op(v1, name="f")(t.x, log)
    v = fg.op(total)(t.x)
    ok(p.run(t.y, v, limit=4))
    assert len(lines(log)) == 4 and p.get(v) == 6
    ok(p.run(t.y, v, limit=4))
    assert len(lines(log)) == 4 and p.get(t.y)[:4] == [0, 2, 4, 6], "a limited rerun keeps its columns"
    ok(p.run(t.y, v))
    assert sorted(lines(log)[4:], key=lambda s: int(s[3:])) == [f"v1:{i}" for i in range(4, 10)]
    assert p.get(t.y) == [2 * i for i in range(10)]
    assert p.get(v) == 45, "a whole-sample call is not a hit for the full input"


def test_cell_computed_on_a_slice_hits_for_the_full_table(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", rows(10))
    op = fg.op(v1, name="f")
    low = p.view("low", "SELECT _id, x FROM t WHERE x < 3")
    low["y"] = op(low.x, log)
    ok(p.run(low))
    t["y"] = op(t.x, log)
    ok(p.run(t.y, limit=6))
    assert sorted(lines(log)) == sorted([f"v1:{i}" for i in range(6)]), "the view's cells hit"
    ok(p.run(t.y))
    assert sorted(lines(log)) == sorted([f"v1:{i}" for i in range(10)]), "and the limit's cells too"
    assert p.get(t.y) == [2 * i for i in range(10)]
