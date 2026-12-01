"""Every stateful call is a chain of links (core-model §2): sources, N→1 and N→M streams."""

import dataclasses
import os
import random
from collections.abc import Iterable, Iterator

import pytest

import fieldgraph as fg

pytestmark = pytest.mark.mvp(3)


@dataclasses.dataclass
class Seen:
    n: int = 0
    total: int = 0


@dataclasses.dataclass
class Metric:
    step: int
    loss: float


FRESH = Seen()


def note(log: str, line: str) -> None:
    with open(log, "a") as f:
        f.write(line + "\n")


def lines(log) -> list[str]:
    return open(log).read().split() if os.path.exists(log) else []


def running(xs: Iterator[dict], log: str, die: str = "", seen: Seen = FRESH) -> Iterator[dict | Seen]:
    """Yields 10x per row and checkpoints every 2 rows; logs `start:<n>` and each row read."""
    note(log, f"start:{seen.n}")
    for r in xs:
        note(log, r["id"])
        if die and r["id"] == die and not os.path.exists(log + ".died"):
            note(log + ".died", "x")
            os._exit(9)
        seen = Seen(seen.n + 1, seen.total + r["x"])
        yield {"id": f"y{r['id']}", "y": 10 * r["x"]}
        if seen.n % 2 == 0:
            yield seen
    return seen.total


def total(xs: Iterator[int]) -> int:
    return sum(xs)


def pairs(xs: Iterator[dict]) -> Iterator[dict]:
    for r in xs:
        yield {"id": r["id"] + "a", "v": r["x"]}
        yield {"id": r["id"] + "b", "v": -r["x"]}


def two_passes(xs: Iterable[int], log: str, seen: Seen = FRESH) -> Iterator[dict | Seen]:
    note(log, f"start:{seen.n}")
    for p in range(2):
        for x in xs:
            seen = Seen(seen.n + 1, seen.total + x)
            yield {"id": f"{p}-{x}", "v": x}
        yield seen


def counted(xs: Iterator[dict], log: str, seen: Seen = FRESH) -> Iterator[dict | Seen]:
    note(log, f"start:{seen.n}")
    for r in xs:
        seen = Seen(seen.n + 1)
        yield {"id": f"y{r['id']}", "n": seen.n}
        yield seen


def first3(xs: Iterator[int], log: str) -> int:
    note(log, "start")
    return sum(x for _, x in zip(range(3), xs))


def draws(xs: Iterator[dict], log: str, seen: Seen = FRESH) -> Iterator[dict | Seen]:
    for r in xs:
        if r["id"] == "e" and not os.path.exists(log):
            note(log, "x")
            os._exit(9)
        seen = Seen(seen.n + 1)
        yield {"id": r["id"], "d": random.random()}
        yield seen


def oom(xs: Iterator[dict], log: str, times: int, seen: Seen = FRESH) -> Iterator[dict | Seen]:
    for r in xs:
        if r["id"] == "c" and len(lines(log)) < times:
            note(log, "oom")
            raise MemoryError("too big")
        seen = Seen(seen.n + 1)
        yield {"id": r["id"], "y": r["x"]}
        yield seen


def trainer(steps: int, state: Seen = FRESH) -> Iterator[Metric | Seen]:
    for step in range(state.n, steps):
        yield Metric(step, 1.0 / (step + 1))
        state = Seen(step + 1)
        yield state
    return {"final": state.n}


def add(x: int, v: int) -> int:
    return x + v


def count_le(x: int, ys: Iterator[int]) -> int:
    return sum(1 for y in ys if y <= x)


def each_le(x: int, ys: Iterator[int]) -> Iterator[dict]:
    yield from ({"y": y} for y in ys if y <= x)


def twice_le(x: int, us: Iterator[dict]) -> int:
    first = sum(u["y"] <= x for u in us)
    for u in us:
        u["y"] = 99  # a row's edits of what it read reach no other pass or row
    return first + sum(u["y"] <= x for u in us)


def loss_of(m: dict) -> float:
    return m["loss"] * 2


def table(p, n=6):
    return p.table("t", [{"id": c, "x": i + 1} for i, c in enumerate("abcdefgh"[:n])])


def vals(p, q, *params):
    return [next(iter(r.values())) for r in p.sql(q, list(params) or None).to_pylist()]


def col(p, name, column):
    return vals(p, f"SELECT {column} FROM {name} WHERE {column} IS NOT NULL ORDER BY _pos")


def ok(job):
    assert job.wait(30).status == "succeeded", job.status
    return job


def test_n_to_1_gives_a_value_and_n_to_m_a_table(p):
    t = table(p)
    v, o = fg.op(total)(t.x), p.table("o", fg.op(pairs)(t))  # an unnamed table has no SQL name
    ok(p.run(v, o))
    assert p.get(v) == 21
    assert col(p, "o", "v")[:4] == [1, -1, 2, -2]


def test_each_iter_is_a_new_pass_in_table_order(p, tmp_path):
    o = p.table("o", fg.op(two_passes, resume="seen")(table(p).x, str(tmp_path / "log")))
    ok(p.run(o))
    assert col(p, "o", "v") == [1, 2, 3, 4, 5, 6] * 2


def test_rerun_hits_every_link(p, tmp_path):
    log = str(tmp_path / "log")
    o = p.table("o", fg.op(running, resume="seen")(table(p), log))
    ok(p.run(o))
    before = p.sql("SELECT _id, _pos FROM o ORDER BY _pos").to_pylist()
    job = ok(p.run(o))
    assert lines(log).count("start:0") == 1, "no user code ran again"
    assert p.sql("SELECT _id, _pos FROM o ORDER BY _pos").to_pylist() == before
    statuses = set(vals(p, "SELECT status FROM fg.calls WHERE job = ?", job.id))
    assert statuses <= {"hit", "cached"}, statuses


def test_append_continues_from_the_last_link(p, tmp_path):
    log = str(tmp_path / "log")
    t = table(p, 5)
    o = p.table("o", fg.op(running, resume="seen")(t, log))
    ok(p.run(o))
    t.append([{"id": "f", "x": 6}, {"id": "g", "x": 7}])
    ok(p.run(o))
    assert lines(log)[-4:] == ["start:4", "e", "f", "g"], "restarts at its last link, reads only new rows"
    assert col(p, "o", "y") == [10, 20, 30, 40, 50, 60, 70]


def test_edit_restarts_from_the_link_before_it(p, tmp_path):
    log = str(tmp_path / "log")
    t = table(p)
    o = p.table("o", fg.op(running, resume="seen")(t, log))
    ok(p.run(o))
    t.update("d", x=40)
    ok(p.run(o))
    assert lines(log)[-5:] == ["start:2", "c", "d", "e", "f"]
    assert col(p, "o", "y") == [10, 20, 30, 400, 50, 60]
    assert p.get(o.result) == 1 + 2 + 3 + 40 + 5 + 6


def test_checkpoints_are_state_not_output_rows(p, tmp_path):
    o = p.table("o", fg.op(running, resume="seen")(table(p), str(tmp_path / "log")))
    ok(p.run(o))
    assert vals(p, "SELECT count(*) FROM o") == [6], "only the dict yields are rows"


def test_a_delete_recomputes_the_later_links_in_one_call(p, tmp_path):
    log, t = str(tmp_path / "log"), p.table("t", [{"id": f"k{i:02}", "x": i} for i in range(20)])
    o = p.table("o", fg.op(counted, resume="seen")(t, log))
    ok(p.run(o))
    t.delete("k03")
    ok(p.run(o))
    assert lines(log) == ["start:0", "start:3"], (
        "each later link ends at the next one's state yet reads new rows"
    )
    assert col(p, "o", "n") == list(range(1, 20))


def test_grown_multi_pass_input_continues_from_its_last_link(p, tmp_path):
    log = str(tmp_path / "log")
    t = table(p, 3)
    o = p.table("o", fg.op(two_passes, resume="seen")(t.x, log))
    ok(p.run(o))
    t.append([{"id": "d", "x": 4}])
    ok(p.run(o))
    assert lines(log)[-1] == "start:0", "pass 1 ended before its first link, so the call starts again"
    assert col(p, "o", "v") == [1, 2, 3, 4] * 2


def test_early_stopped_stream_hits_after_an_append(p, tmp_path):
    log = str(tmp_path / "log")
    t = table(p)
    v = fg.op(first3)(t.x, log)
    ok(p.run(v))
    t.append([{"id": "z", "x": 100}])
    ok(p.run(v))
    assert (lines(log), p.get(v)) == (["start"], 6)


def test_n_to_1_that_read_to_the_end_reads_an_append(p):
    t = table(p, 1)
    v = fg.op(total)(t.x)
    ok(p.run(v))
    t.append([{"id": "z", "x": 100}])
    ok(p.run(v))
    assert p.get(v) == 101, "a call that read to the end would have read the new row"


def test_crash_restarts_from_the_last_link(p, tmp_path):
    with_resume, without = str(tmp_path / "a"), str(tmp_path / "b")
    o = p.table("o", fg.op(running, resume="seen")(table(p), with_resume, "d"))
    ok(p.run(o))
    assert lines(with_resume) == ["start:0", "a", "b", "c", "d", "start:2", "c", "d", "e", "f"]
    assert col(p, "o", "y") == [10, 20, 30, 40, 50, 60], "rows after the last link are voided"
    o2 = p.table("o2", fg.op(running, name="plain")(p.table("t"), without, "d"))
    ok(p.run(o2))
    assert lines(without).count("start:0") == 2 and col(p, "o2", "y") == [10, 20, 30, 40, 50, 60]


def test_restart_draws_what_a_fresh_run_drew(p, tmp_path, store):
    died = str(tmp_path / "died")
    ok(p.run(p.table("o", fg.op(draws, resume="seen")(table(p), died))))
    q2 = fg.project(p.name + "x", store=str(store) + "x")
    ok(q2.run(q2.table("o", fg.op(draws, resume="seen")(table(q2), died))))
    assert col(p, "o", "d") == col(q2, "o", "d"), "the killed run draws what an unkilled one drew"
    ok(p.run(p.table("other", fg.op(draws, name="draws2", resume="seen")(p.table("t"), died))))
    assert col(p, "o", "d") != col(p, "other", "d"), "two stream calls draw independently"


def test_stream_oom_twice_in_one_link_fails_the_call(p, tmp_path):
    ok(p.run(p.table("once", fg.op(oom, resume="seen")(table(p), str(tmp_path / "1"), 1))))
    assert len(col(p, "once", "y")) == 6
    twice = p.table("twice", fg.op(oom, name="oom2", resume="seen")(p.table("t"), str(tmp_path / "2"), 2))
    assert p.run(twice).wait(30).status in ("failed", "partial")
    assert vals(p, "SELECT error_type FROM fg.errors") == ["MemoryError"]


def test_source_yields_of_and_result(p):
    log = p.table("log", fg.op(trainer, resume="state")(4))
    metrics = p.table("metrics", log.of(Metric))
    ok(p.run(log, metrics))
    assert col(p, metrics.name, "step") == col(p, log.of(Metric).name, "step") == [0, 1, 2, 3]
    assert p.get(log.result) == {"final": 4}


@dataclasses.dataclass
class Weights:
    step: int
    weight: float


def fit(steps: int) -> Iterator[Metric | Weights]:
    for step in range(steps):
        yield Metric(step, 1.0 / (step + 1))
        if step % 3 == 2:
            yield Weights(step, step * 0.5)


def test_of_has_exactly_its_types_columns(p):
    names = lambda t: p.sql(f"SELECT * FROM {t.name}").to_arrow().schema.names
    for steps, weights in ((2, []), (4, [1.0])):  # no Weights row yet; then one, beside the metrics
        run = p.table(f"fit{steps}", fg.op(fit)(steps))
        ok(p.run(run))
        assert names(run.of(Weights)) == ["_id", "step", "weight"], "planned from its source"
        ok(p.run(run.of(Metric), run.of(Weights)))
        assert names(run.of(Metric)) == ["_id", "step", "loss"], steps
        assert names(run.of(Weights)) == ["_id", "step", "weight"], steps
        assert col(p, run.of(Metric).name, "step") == list(range(steps))
        assert col(p, run.of(Weights).name, "weight") == weights
    typo = p.view("typo", f"SELECT _id, wieght FROM {run.name}")
    with pytest.raises(ValueError, match="wieght"):
        p.run(typo)  # only a `.of(T)` view reads a field no yield brought yet as NULL


def test_value_arguments_resolve_live_or_committed(p):
    t = table(p)
    v = fg.op(total)(t.x)
    t["z"] = fg.op(add)(t.x, v)
    src = p.table("src", fg.op(trainer, resume="state")(v))
    ok(p.run(t.z, src))
    assert p.get(t.z) == [x + 21 for x in range(1, 7)], "consumers in the same job wait for the value"
    assert len(col(p, src.of(Metric).name, "step")) == 21


def test_limit_caps_root_reads(p, tmp_path):
    log = str(tmp_path / "log")
    o = p.table("o", fg.op(running, resume="seen")(table(p), log))
    ok(p.run(o, limit=3))
    assert col(p, "o", "y") == [10, 20, 30]
    ok(p.run(o))
    assert col(p, "o", "y") == [10, 20, 30, 40, 50, 60]
    assert lines(log).count("start:0") == 2, "limit enters the stream call's key"


def test_row_plus_stream_reads_the_stream_per_row(p):
    t = table(p, 3)
    u = p.table("u", [{"id": str(i), "y": i} for i in range(5)])
    t["n"] = fg.op(count_le)(t.x, u.y)
    ok(p.run(t.n))
    assert p.get(t.n) == [2, 3, 4]
    assert ok(p.run(t.n)).progress().to_pylist() == [], "unchanged: no op runs, so no lease (56: cached 3)"
    u.append([{"id": "9", "y": 0}])  # each row read all of u: its coverage holds u's version (K19)
    ok(p.run(t.n))
    assert p.get(t.n) == [3, 4, 5], "a change of the stream recomputes the rows that read it"


def test_each_row_and_pass_of_a_call_reads_the_stream_afresh(p):
    t, u = table(p, 8), p.table("u", [{"id": str(i), "y": i} for i in range(5)])
    t["n"] = fg.op(twice_le)(t.x, u)  # calls of several rows replay their first pass
    ok(p.run(t.n))
    assert p.get(t.n) == [2 * min(x + 1, 5) for x in range(1, 9)]


def test_one_to_n_plus_stream_calls_each_parent_again_when_the_stream_changes(p):
    t, u = table(p, 2), p.table("u", [{"id": str(i), "y": i} for i in range(3)])
    e = p.table("e", fg.op(each_le)(t.x, u.y))
    children = lambda: [
        (r["_parent"], r["y"]) for r in p.sql("SELECT _parent, y FROM e ORDER BY _pos").to_pylist()
    ]
    ok(p.run(e))
    assert children() == [("a", 0), ("a", 1), ("b", 0), ("b", 1), ("b", 2)]
    assert ok(p.run(e)).progress().to_pylist() == [], "unchanged: no op runs, so no lease"
    u.append([{"id": "9", "y": -1}])  # each parent read all of u: its coverage holds u's version (K19)
    ok(p.run(e))
    assert children() == [("a", 0), ("a", 1), ("a", -1), ("b", 0), ("b", 1), ("b", 2), ("b", -1)], (
        "no old child"
    )


def test_yields_of_a_class_the_worker_cannot_import_rebuild(p):
    metrics = p.table("log", fg.op(trainer, resume="state")(2)).of(Metric)
    metrics["double"] = fg.op(loss_of)(metrics)
    ok(p.run(metrics.double))
    assert p.get(metrics.double) == [2.0, 1.0], "the reader gets the record rebuilt from the stored struct"


def test_version_as_of_a_call_is_what_it_read(p):
    t = table(p, 3)
    v = fg.op(total)(t.x)
    job = ok(p.run(v))
    t.append([{"id": "z", "x": 100}])
    [call] = vals(p, "SELECT id FROM fg.calls WHERE job = ? AND op = 'total'", job.id)
    assert vals(p, f"SELECT x FROM t FOR VERSION AS OF '{call}' ORDER BY _pos") == [1, 2, 3]
