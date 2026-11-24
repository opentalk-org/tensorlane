"""Streaming calls (design 3.1, 3.5, 5): N→M, N→1 and value calls, passes, call keys, and
continue / rewind / new call."""

import dataclasses
import json
import time
from collections.abc import Generator, Iterable, Iterator

import pytest

import fieldgraph as fg
from conftest import Cluster, fg_cli, progress, rows


@dataclasses.dataclass
class Metric:
    step: int
    loss: float


@dataclasses.dataclass
class State:
    seen: list
    count: int


def collate(rows: Iterable[dict], size: int) -> Iterator[list]:
    batch = []
    for row in rows:
        batch.append(row["x"])
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


def total(xs: Iterable[dict]) -> int:
    return sum(r["x"] for r in xs)


def passes(xs: Iterable[dict]) -> Iterator[dict]:
    for p in range(3):
        yield {"pass": p, "n": len(list(xs)), "order": [r["x"] for r in xs][:3]}


def train(batches: Iterable[list], steps: int) -> Generator[Metric, None, dict]:
    for step, batch in zip(range(steps), batches, strict=False):
        yield Metric(step, loss=1 / (1 + step + len(batch)))
    return {"steps": steps}


def train_untyped(batches, steps):
    for step, batch in zip(range(steps), batches, strict=False):
        yield Metric(step, loss=1 / (1 + step + len(batch)))
    return {"steps": steps}


def numbered(p, name, n, start=0):
    return p.table(name, [{"id": f"r{i:03d}", "x": i} for i in range(start, start + n)])


def test_n_to_m_gives_a_table(p):
    t = numbered(p, "t", 70)
    out = p.table("batches", fg.op(collate)(t, size=32))
    p.run(out).wait()
    got = rows(p, "SELECT _id, _pos, _call, value FROM batches ORDER BY _pos")
    assert [len(r["value"]) for r in got] == [32, 32, 6]
    call = got[0]["_call"]
    assert call.startswith("call-")
    assert [r["_id"] for r in got] == [f"t:{call}:0", f"t:{call}:1", f"t:{call}:2"]
    assert len(rows(p, "SELECT id FROM fg.calls WHERE op = 'collate'")) == 1


def test_n_to_1_gives_a_value(p):
    t = numbered(p, "t", 10)
    s = fg.op(total)(t)
    job = p.run(s).wait()
    assert job.status == "succeeded", job._error
    assert p.get(s) == 45


def test_each_iter_is_a_new_pass_in_table_order(p):
    t = p.table("t", [{"id": f"r{i}", "x": x} for i, x in enumerate([5, 3, 9, 1])])
    out = p.table("passes", fg.op(passes)(t))
    p.run(out).wait()
    got = rows(p, "SELECT * FROM passes ORDER BY _pos")
    assert [r["n"] for r in got] == [4, 4, 4]
    assert all(r["order"] == [5, 3, 9] for r in got)


@pytest.mark.parametrize("fn,kw", [(train, {}), (train_untyped, {"stream": ["batches"]})])
def test_trainer_yields_metrics_and_returns(p, fn, kw):
    t = numbered(p, "t", 300)
    batches = fg.op(collate)(t, size=3)
    run = fg.op(fn, **kw)(batches, steps=100)
    metrics = p.table("metrics", run.of(Metric))
    job = p.run(run, metrics).wait()
    assert job.status == "succeeded", job._error
    got = rows(p, "SELECT step, loss FROM metrics ORDER BY _pos")
    assert [r["step"] for r in got] == list(range(100))
    assert p.get(run.result) == {"steps": 100}


def test_an_unnamed_stream_does_not_run_when_its_reader_hits(p):
    t = numbered(p, "t", 30)
    batches = fg.op(collate)(t, size=3)
    run = p.table("run", fg.op(train)(batches, steps=5))
    first = p.run(batches, run).wait()
    assert first.status == "succeeded", first._error
    again = progress(p.run(batches, run).wait())
    assert again["train"]["done"] == 0
    assert again.get("collate", {"done": 0})["done"] == 0, "it runs only inside a reader that computes"


def count_steps(ms: Iterable[dict]) -> int:
    return sum(1 for _ in ms)


def test_a_restarted_trainer_keeps_only_its_last_attempts_yields(p, tmp_path):
    fails = tmp_path / "fails"

    def flaky(rows: Iterable[dict]) -> Generator[Metric, None, int]:
        for step in range(200):
            if step == 60 and fails.exists():
                n = int(fails.read_text())
                fails.write_text(str(n - 1)) if n > 1 else fails.unlink()
                raise RuntimeError("killed")
            yield Metric(step, loss=1 / (1 + step))
        return 200

    t = numbered(p, "t", 10)
    trainer = fg.op(flaky, retries=2)
    run = trainer(t)
    metrics = p.table("metrics", run.of(Metric))
    total_steps = fg.op(count_steps)(metrics)

    # Naming its yields stores the call: a rerun hits.
    job = p.run(metrics, total_steps).wait()
    assert job.status == "succeeded", job._error
    assert p.get(total_steps) == 200
    again = progress(p.run(metrics, total_steps).wait())
    assert again.get("flaky", {"done": 0})["done"] == 0

    # A failed attempt restarts from step 0 within the job.
    fails.write_text("1")
    job = p.run(metrics, total_steps, refresh=[trainer]).wait()
    assert job.status == "succeeded", job._error
    assert not fails.exists()
    assert [r["step"] for r in rows(p, "SELECT step FROM metrics ORDER BY _pos")] == list(range(200))
    assert p.get(total_steps) == 200

    # A run that failed left its yields; the next run replaces them.
    p.table("t").append([{"id": "new", "x": 0}])
    fails.write_text("2")
    assert p.run(metrics).wait().status == "failed"
    assert rows(p, "SELECT count(*) AS n FROM metrics")[0]["n"] > 0
    job = p.run(metrics).wait()
    assert job.status == "succeeded", job._error
    assert [r["step"] for r in rows(p, "SELECT step FROM metrics ORDER BY _pos")] == list(range(200))


def test_a_first_run_whose_trainer_restarts_keeps_only_the_last_attempts_yields(p, tmp_path):
    fails = tmp_path / "fails"
    fails.write_text("1")

    def flaky(rows: Iterable[dict]) -> Generator[Metric, None, int]:
        for step in range(200):
            if step == 60 and fails.exists():
                fails.unlink()
                raise RuntimeError("killed")
            yield Metric(step, loss=1 / (1 + step))
        return 200

    run = fg.op(flaky, retries=2)(numbered(p, "t", 10))
    metrics = p.table("metrics", run.of(Metric))
    job = p.run(metrics).wait()
    assert job.status == "succeeded", job._error
    assert not fails.exists()
    assert [r["step"] for r in rows(p, "SELECT step FROM metrics ORDER BY _pos")] == list(range(200))


def test_a_store_false_trainer_hits_through_its_stored_yields(p, tmp_path):
    log = tmp_path / "runs"

    def fit(rows: Iterable[dict]) -> Iterator[Metric]:
        with open(log, "a") as f:
            f.write("run\n")
        for step, r in enumerate(rows):
            yield Metric(step, loss=1 / (1 + r["x"]))

    t = numbered(p, "t", 5)
    run = fg.op(fit)(t)
    metrics = p.table("metrics", run.of(Metric))
    assert p.run(metrics).wait().status == "succeeded"
    before = rows(p, "SELECT _id, step, _job FROM metrics ORDER BY _pos")
    assert len(before) == 5 and log.read_text() == "run\n"

    # Nothing changed: the call is a hit, and a new reader in the job gets the yields.
    total_steps = fg.op(count_steps)(metrics)
    job = p.run(metrics, total_steps).wait()
    assert job.status == "succeeded", job._error
    assert log.read_text() == "run\n", "the trainer does not run again"
    assert p.get(total_steps) == 5
    assert rows(p, "SELECT _id, step, _job FROM metrics ORDER BY _pos") == before, "metrics are not rewritten"

    t.append([{"id": "new", "x": 9}])
    assert p.run(metrics).wait().status == "succeeded"
    assert log.read_text() == "run\nrun\n", "a changed input runs it again"
    assert len(rows(p, "SELECT _id FROM metrics")) == 6


def test_stream_marked_by_name_or_per_row(p):
    def count_rows(examples):
        return len(list(examples))

    t = numbered(p, "t", 7)
    n = fg.op(count_rows, stream=["examples"])(t)
    p.run(n).wait()
    assert p.get(n) == 7
    t["n"] = fg.op(count_rows, name="per_row")(t.x)
    with pytest.raises(Exception):  # noqa: B017 - len() of an int row value
        p.run(t["n"]).wait()
        raise_if_failed(p)


def raise_if_failed(p):
    errs = rows(p, "SELECT error_type FROM fg.errors")
    if errs:
        raise RuntimeError(errs)


def test_column_to_a_stream_parameter(p):
    def mean(xs: Iterable[float]) -> float:
        xs = list(xs)
        return sum(xs) / len(xs)

    t = numbered(p, "t", 4)
    m = fg.op(mean)(t.x)
    p.run(m).wait()
    assert p.get(m) == 1.5


def test_rerun_is_a_hit_and_a_new_row_is_a_new_call(p, tmp_path):
    log = tmp_path / "calls.txt"

    def count(xs: Iterable[dict]) -> Iterator[dict]:
        with open(log, "a") as f:
            f.write("call\n")
        yield {"n": len(list(xs))}

    t = numbered(p, "t", 5)
    out = p.table("counts", fg.op(count)(t))
    p.run(out).wait()
    p.run(out).wait()
    assert log.read_text().count("call") == 1
    t.append([{"id": "new", "x": 1}])
    p.run(out).wait()
    assert log.read_text().count("call") == 2
    assert rows(p, "SELECT n FROM counts") == [{"n": 6}]


def count_rows(xs: Iterable[dict]) -> int:
    return len(list(xs))


def test_calling_an_op_again_on_the_same_unnamed_input_hits(p):
    t = numbered(p, "t", 6)
    batches = p.table("batches", fg.op(collate)(t, size=2))
    trainer = fg.op(train)
    named = p.table("run", trainer(batches, steps=2))
    assert p.run(batches, named).wait().status == "succeeded"
    again = progress(p.run(trainer(batches, steps=2)).wait())
    assert (again["train"]["done"], again["train"]["cached"]) == (0, 2)
    metrics = trainer(batches, steps=2).of(Metric)
    summed = fg.op(count_rows, name="total_loss")
    assert p.run(summed(metrics)).wait().status == "succeeded"
    again = progress(p.run(summed(metrics)).wait())
    assert again["total_loss"]["done"] == 0


def size(value: list) -> int:
    return len(value)


def test_an_input_hits_listed_or_unlisted(p, tmp_path):
    log = tmp_path / "calls.txt"

    def count(xs: Iterable[dict]) -> Iterator[dict]:
        with open(log, "a") as f:
            f.write("call\n")
        yield {"n": len(list(xs))}

    def calls():
        return log.read_text().count("call")

    t = numbered(p, "t", 5)
    batches = p.table("batches", fg.op(collate)(t, size=2))
    out = p.table("counts", fg.op(count)(batches))
    assert p.run(batches, out).wait().status == "succeeded"
    assert p.run(out).wait().status == "succeeded"
    assert p.run(batches, out).wait().status == "succeeded"
    assert calls() == 1, "batches is the same input whether listed or not"
    t.append([{"id": "new", "x": 1}])
    p.run(out).wait()
    assert calls() == 1, "unlisted batches did not change"
    p.run(batches, out).wait()
    p.run(out).wait()
    assert calls() == 2
    batches["size"] = fg.op(size)(batches.value)
    p.run(batches["size"]).wait()
    p.run(out).wait()
    assert calls() == 3, "a column committed since is new input"
    assert rows(p, "SELECT n FROM counts") == [{"n": 3}]


def sample(xs: Iterable[dict]) -> Iterator[dict]:
    import random

    import numpy as np
    import torch

    for r in xs:
        yield {"x": r["x"], "r": random.random(), "n": float(np.random.rand()), "t": torch.rand(1).item()}


def jitter(x: int) -> float:
    import random

    import numpy as np

    return x + random.random() + float(np.random.rand())


def draw(x: int) -> float:
    import random

    import numpy as np
    import torch

    return random.random() + float(np.random.rand()) + torch.rand(1).item()


def test_results_do_not_depend_on_draws_of_other_ops(p):
    t = numbered(p, "t", 6)
    sample_op, jitter_op = fg.op(sample), fg.op(jitter)
    samples = p.table("samples", sample_op(t))
    u = numbered(p, "u", 6)
    u["j"] = jitter_op(u.x)

    def run():
        for target, op in ((samples, sample_op), (u.j, jitter_op)):
            job = p.run(target, refresh=[op]).wait()
            assert job.status == "succeeded", job._error
        return rows(p, "SELECT x, r, n, t FROM samples ORDER BY _pos"), rows(
            p, "SELECT j FROM u ORDER BY _pos"
        )

    first = run()
    other = numbered(p, "other", 3)
    other["d"] = fg.op(draw)(other.x)
    assert p.run(other.d).wait().status == "succeeded"
    import random

    random.random()
    assert run() == first
    assert len({r["r"] for r in first[0]}) == 6, "each draw within a call differs"
    # Seeding costs a per-row op nothing unless its code reaches `random` or a package.
    assert jitter_op._draws and fg.op(draw)._draws and not fg.op(size)._draws


def slow_draw(x: int) -> float:
    import random
    import time

    a = random.random()
    time.sleep(0.002)
    return x + a + random.random()


def other_draws(x: int) -> float:
    import random
    import time

    s = 0.0
    for _ in range(5):
        s += random.random()
        time.sleep(0.001)
    return s


def test_per_row_ops_drawing_at_the_same_time_keep_their_results(p):
    t = numbered(p, "t", 20)
    a, b = fg.op(slow_draw), fg.op(other_draws)
    t["a"], t["b"] = a(t.x), b(t.x)

    def run(*targets):
        job = p.run(*targets, refresh=[a, b][: len(targets)]).wait()
        assert job.status == "succeeded", job._error
        assert progress(job)["slow_draw"]["done"] == 20
        return [r["a"] for r in rows(p, "SELECT a FROM t ORDER BY _pos")]

    alone = run(t.a)
    for i in range(20):
        assert run(t.a, t.b) == alone, f"run {i}"


def test_value_arguments_live_and_committed(p, tmp_path):
    log = tmp_path / "base.txt"

    def base_model(xs: Iterable[dict]) -> int:
        with open(log, "a") as f:
            f.write("base\n")
        return sum(r["x"] for r in xs)

    def finetune(xs: Iterable[dict], initial: int) -> int:
        return initial * 1000 + len(list(xs))

    t = numbered(p, "t", 4)
    base = fg.op(base_model)(t)
    tuned = fg.op(finetune)(t, initial=base)
    p.run(base, tuned).wait()
    assert p.get(tuned) == 6004
    # base unlisted: its committed value is used, it does not run again
    tuned2 = fg.op(finetune, name="finetune2")(t, initial=base)
    job = p.run(tuned2).wait()
    assert job.status == "succeeded", job._error
    assert p.get(tuned2) == 6004
    assert log.read_text().count("base") == 1


def test_value_call_from_a_result(p):
    def fit(xs: Iterable[dict]) -> Generator[Metric, None, Metric]:
        n = 0
        for r in xs:
            n += r["x"]
            yield Metric(n, 0.0)
        return Metric(n, 1.0)

    t = numbered(p, "t", 3)
    run = fg.op(fit)(t)
    fresh = fg.op(dataclasses.replace)(run.result, loss=0.5)
    p.run(run, fresh).wait()
    assert p.get(fresh) == Metric(3, 0.5)


def test_value_arguments_of_per_row_ops_and_sources(p, tmp_path):
    log = tmp_path / "scale.txt"

    def scale(x: int, factor: Metric) -> int:
        with open(log, "a") as f:
            f.write("row\n")
        return x * factor.step

    def offsets(x: int, by: int) -> Iterator[dict]:
        yield {"y": x + by}

    def counter(upto: int) -> Iterator[dict]:
        for i in range(upto):
            yield {"id": f"c{i}", "i": i}

    def fit(xs: Iterable[dict]) -> Generator[Metric, None, Metric]:
        n = sum(r["x"] for r in xs)
        yield Metric(n, 0.0)
        return Metric(n, 1.0)

    run = fg.op(fit)(numbered(p, "train", 3))  # x = 0, 1, 2: returns Metric(3, ...)
    t = numbered(p, "t", 3)
    t["scaled"] = fg.op(scale)(t.x, factor=run.result)
    shifted = p.table("shifted", fg.op(offsets)(t.x, by=run.result.step))
    src = p.table("counted", fg.op(counter)(upto=run.result.step))
    job = p.run(run, t.scaled, shifted, src).wait()  # live: waits for the trainer's return
    assert job.status == "succeeded", job._error
    assert rows(p, "SELECT scaled FROM t ORDER BY _pos") == [{"scaled": 0}, {"scaled": 3}, {"scaled": 6}]
    assert rows(p, "SELECT y FROM shifted ORDER BY _pos") == [{"y": 3}, {"y": 4}, {"y": 5}]
    assert rows(p, "SELECT i FROM counted ORDER BY _pos") == [{"i": 0}, {"i": 1}, {"i": 2}]
    assert log.read_text().count("row") == 3

    # unlisted trainer: its committed value is read; nothing recomputes
    job = p.run(t.scaled, shifted, src).wait()
    assert job.status == "succeeded", job._error
    assert log.read_text().count("row") == 3

    # a new value recomputes every cell that read it
    p.table("train").append([{"id": "r003", "x": 3}])
    job = p.run(run, t.scaled).wait()
    assert job.status == "succeeded", job._error
    assert rows(p, "SELECT scaled FROM t ORDER BY _pos") == [{"scaled": 6 * i} for i in range(3)]
    assert log.read_text().count("row") == 6


def test_value_argument_of_a_batched_op_is_one_value(p):
    def fit(xs: Iterable[dict]) -> int:
        return len(list(xs))

    def add(x: list[int], n: int) -> list[int]:
        assert isinstance(n, int)
        return [v + n for v in x]

    n = fg.op(fit)(numbered(p, "train", 3))
    t = numbered(p, "t", 3)
    t["plus"] = fg.op(add, batch=fg.Batch(max_items=8))(t.x, n=n)
    job = p.run(n, t.plus).wait()
    assert job.status == "succeeded", job._error
    assert rows(p, "SELECT plus FROM t ORDER BY _pos") == [{"plus": 3}, {"plus": 4}, {"plus": 5}]


def test_call_sites_of_one_batched_op_each_get_their_own_value_field(p):
    def bounds(xs: Iterable[dict]) -> dict:
        xs = [r["x"] for r in xs]
        return {"lo": min(xs), "hi": max(xs)}

    def add(x: list[int], n: int) -> list[int]:
        return [v + n for v in x]

    stats = fg.op(bounds)(numbered(p, "train", 3, start=10))  # lo 10, hi 12
    t = numbered(p, "t", 3)
    add = fg.op(add, batch=fg.Batch(max_items=8))
    t["plus_lo"] = add(t.x, n=stats.lo)
    t["plus_hi"] = add(t.x, n=stats.hi)
    job = p.run(stats, t.plus_lo, t.plus_hi).wait()
    assert job.status == "succeeded", job._error
    got = rows(p, "SELECT plus_lo, plus_hi FROM t ORDER BY _pos")
    assert got == [{"plus_lo": 10 + i, "plus_hi": 12 + i} for i in range(3)]


def test_calls_taking_different_values_are_different_call_sites(p):
    def fit(xs: Iterable[dict]) -> int:
        return sum(r["x"] for r in xs)

    def plus(v: int, k: int) -> int:
        return v + k

    a = fg.op(fit, name="fit_a")(numbered(p, "a", 2))  # 0 + 1
    b = fg.op(fit, name="fit_b")(numbered(p, "b", 4))  # 0 + 1 + 2 + 3
    add = fg.op(plus)
    from_a, from_b = add(a, k=10), add(b, k=10)
    assert p.run(a, b, from_a).wait().status == "succeeded"
    assert p.get(from_a) == 11
    # from_b was never computed: its committed value does not exist, it is not from_a's
    with pytest.raises(LookupError):
        p.get(from_b)
    assert p.run(from_b).wait().status == "succeeded"
    assert p.get(from_b) == 16


@dataclasses.dataclass
class Seen:
    keys: list


def make_dedup(log):
    def dedup(rows: Iterable[dict], seen: Seen | None = None) -> Iterator:
        seen = seen or Seen([])
        n = 0
        for r in rows:
            with open(log, "a") as f:
                f.write(f"{r['x']}\n")
            if r["key"] not in seen.keys:
                seen.keys.append(r["key"])
                yield {"id": r["key"], "x": r["x"]}
            n += 1
            if n % 10 == 0:
                yield Seen(list(seen.keys))

    return dedup


def keyed(p, n):
    return p.table("events", [{"id": f"r{i:03d}", "x": i, "key": f"k{i // 2}"} for i in range(n)])


def reads(log):
    return [int(x) for x in log.read_text().split()] if log.exists() else []


def test_continue_reads_only_new_rows(p, tmp_path):
    log = tmp_path / "reads.txt"
    t = keyed(p, 100)
    run = fg.op(make_dedup(log), name="dedup", resume="seen")(t)
    unique = p.table("unique", run.of(dict))
    p.run(run, unique).wait()
    assert len(reads(log)) == 100
    log.unlink()
    t.append([{"id": f"r{i:03d}", "x": i, "key": f"k{i // 2}"} for i in range(100, 120)])
    job = p.run(run, unique).wait()
    assert job.status == "succeeded", job._error
    assert reads(log) == list(range(100, 120))
    assert len(rows(p, "SELECT _id FROM unique")) == 60


@dataclasses.dataclass
class Read:
    n: int


def mark(rows: Iterator[dict], tag: str, read: Read = None) -> Iterator:
    for r in rows:
        time.sleep(0.002)
        yield {"id": f"{tag}{r['x']}", "x": r["x"]}
        yield Read(r["x"])


def ids_read(rows: Iterator[dict], seen: Seen = None) -> Iterator:
    ids = list(seen.keys) if seen else []
    for r in rows:
        ids.append(r["id"])
        if len(ids) % 7 == 0:
            yield Seen(list(ids))
    yield {"id": "all", "ids": ",".join(ids)}


def test_a_stream_over_writers_produced_in_its_job_continues_over_every_row_once(p):
    # The first run reads the two writers' rows as they arrive, interleaved; the next one
    # cannot continue at an offset into that order, so it reads the table again.
    a = p.table("a_in", [{"id": str(i), "x": i} for i in range(40)])
    b = p.table("b_in", [{"id": str(i), "x": i} for i in range(40)])
    mark_a = fg.op(mark, name="mark_a", resume="read")(a, tag="a")
    mark_b = fg.op(mark, name="mark_b", resume="read")(b, tag="b")
    p.table("samples", p.table("a_rows", mark_a.of(dict)))
    s = p.table("samples", p.table("b_rows", mark_b.of(dict)))
    run = fg.op(ids_read, name="ids_read", resume="seen")(s)
    out = p.table("out", run.of(dict))
    for n in (40, 45):
        if n > 40:
            b.append([{"id": str(i), "x": i} for i in range(40, n)])
        job = p.run(mark_a, mark_b, s, run, out).wait()
        assert job.status == "succeeded", job._error
        ids = rows(p, "SELECT ids FROM out WHERE _id = 'samples:all'")[0]["ids"].split(",")
        assert sorted(ids) == sorted([f"a{i}" for i in range(40)] + [f"b{i}" for i in range(n)])


def count(rows: Iterator[dict]) -> Iterator[dict]:
    yield {"id": "n", "n": sum(1 for _ in rows)}


def test_readers_of_a_call_that_continues_get_the_yields_it_keeps(p):
    t = p.table("t_in", [{"id": str(i), "x": i} for i in range(40)])
    marked = fg.op(mark, name="mark", resume="read")(t, tag="r")
    kept = p.table("kept", marked.of(dict))
    n = fg.op(count, name="count")(kept)
    out = p.table("out", n.of(dict))
    for total in (40, 45):
        if total > 40:
            t.append([{"id": str(i), "x": i} for i in range(40, total)])
        job = p.run(marked, kept, n, out).wait()
        assert job.status == "succeeded", job._error
        assert rows(p, "SELECT n FROM out") == [{"n": total}]


def tag_slowly(rows: Iterable[dict]) -> Iterator[dict]:
    for r in rows:
        if r["x"] % 25 == 0:
            time.sleep(0.01)
        yield {"id": r["id"], "x": r["x"]}


def double_x(x: int) -> int:
    return 2 * x


def xs_read(rows: Iterable[dict]) -> Iterator[dict]:
    yield {"id": "all", "xs": json.dumps([r["x"] for r in rows])}


def xs_listed(rows: Iterable[dict]) -> Iterator[dict]:
    yield {"id": "all", "xs": json.dumps([r["x"] for r in rows])}


def xs_of(p, table):
    return json.loads(rows(p, f"SELECT xs FROM {table}")[0]["xs"])


def overlapping_ranges(p, table) -> int:
    """How many of `table`'s fragments overlap the one before in `_pos` range; each holds its
    rows in `_pos` order."""
    import lance

    ds = lance.dataset(f"{p._runtime.store_uri}/tables/{table}.lance")
    spans = []
    for f in ds.get_fragments():
        pos = f.to_table(columns=["_pos"]).column("_pos").to_pylist()
        assert pos == sorted(pos), f"fragment {f.fragment_id} of {table} is out of order"
        if pos:
            spans.append((pos[0], pos[-1]))
    spans.sort()
    return sum(1 for a, b in zip(spans, spans[1:], strict=False) if b[0] <= a[1])


def by_output(tmp_path, monkeypatch):
    """A `by=` output committed many times, each commit spanning every bucket; its `x`s in
    table order."""
    monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", "10")
    p = fg.project("byorder", store=str(tmp_path / "store"))
    t = p.table("events", [{"id": f"r{i:05d}", "x": i, "key": f"k{i % 50}"} for i in range(3000)])
    run = fg.op(tag_slowly, by="key", name="tag")(t)
    tagged = p.table("tagged", run.of(dict))
    job = p.run(run, tagged).wait()
    assert job.status == "succeeded", job._error
    assert overlapping_ranges(p, "tagged") > 0
    return p, tagged, [r["x"] for r in rows(p, "SELECT x FROM tagged ORDER BY _pos")]


def read_in_a_job(p, tagged):
    """Read `tagged` through a per-row op and a row-local view, each into a stream."""
    tagged["d"] = fg.op(double_x)(tagged.x)
    v = p.view("tagged_v", "SELECT _id, x FROM tagged")
    read_t = fg.op(xs_read, name="read_t")(tagged)
    read_v = fg.op(xs_read, name="read_v")(v)
    out_t, out_v = p.table("out_t", read_t.of(dict)), p.table("out_v", read_v.of(dict))
    job = p.run(tagged.d, v, read_t, out_t, read_v, out_v).wait()
    assert job.status == "succeeded", job._error
    return xs_of(p, "out_t"), xs_of(p, "out_v")


def test_readers_of_a_by_output_read_it_in_table_order(tmp_path, monkeypatch):
    p, tagged, want = by_output(tmp_path, monkeypatch)
    assert want != sorted(want)
    assert read_in_a_job(p, tagged) == (want, want)
    # A streaming call over the stored table reads it in table order too.
    later = fg.op(xs_listed, name="read_later")(tagged)
    job = p.run(later, p.table("out_later", later.of(dict))).wait()
    assert job.status == "succeeded", job._error
    assert xs_of(p, "out_later") == want


def test_a_compacted_by_output_reads_in_table_order(tmp_path, monkeypatch):
    p, tagged, want = by_output(tmp_path, monkeypatch)
    before = overlapping_ranges(p, "tagged")
    fg_cli(p, "gc", FG_RETENTION="0")
    assert overlapping_ranges(p, "tagged") < before
    assert [r["x"] for r in rows(p, "SELECT x FROM tagged ORDER BY _pos")] == want
    assert read_in_a_job(p, tagged) == (want, want)


def test_a_stored_view_over_a_by_output_reads_in_table_order(tmp_path, monkeypatch):
    p, tagged, want = by_output(tmp_path, monkeypatch)
    # Its query reads `tagged` in no particular order; the view keeps `tagged`'s positions.
    v = p.view("tagged_v", "SELECT _id, x + 0 AS x FROM tagged")
    job = p.run(v).wait()
    assert job.status == "succeeded", job._error
    assert overlapping_ranges(p, "tagged_v") == 0
    assert [r["x"] for r in rows(p, "SELECT x FROM tagged_v ORDER BY _pos")] == want
    v["d"] = fg.op(double_x)(v.x)
    read = fg.op(xs_read, name="read_v")(v)
    job = p.run(v.d, read, p.table("out_v", read.of(dict))).wait()
    assert job.status == "succeeded", job._error
    assert xs_of(p, "out_v") == want


def test_rows_a_writer_replaced_read_in_table_order(p):
    a = p.table("a_rows", [{"id": f"a{i}", "x": i} for i in range(40)])
    b = p.table("b_rows", [{"id": f"b{i}", "x": 100 + i} for i in range(40)])
    p.table("samples", a)
    s = p.table("samples", b)
    assert p.run(s).wait().status == "succeeded"
    # The changed row is written again at its `_pos`, in a fragment of its own.
    a.update("a5", x=5000)
    assert p.run(s).wait().status == "succeeded"
    want = [r["x"] for r in rows(p, "SELECT x FROM samples ORDER BY _pos")]
    assert want[5] == 5000
    s["d"] = fg.op(double_x)(s.x)
    read = fg.op(xs_read, name="read_s")(s)
    job = p.run(s.d, read, p.table("out_s", read.of(dict))).wait()
    assert job.status == "succeeded", job._error
    assert xs_of(p, "out_s") == want


def count_new(rows: Iterable[dict], seen: Seen | None = None) -> Iterator:
    seen = seen or Seen([])
    for r in rows:
        seen.keys.append(r["x"])
        yield Seen(list(seen.keys))
    yield {"id": "all", "xs": json.dumps(seen.keys)}


def test_a_resumed_stream_over_a_grown_by_output_reads_every_row_once(tmp_path, monkeypatch):
    p, tagged, want = by_output(tmp_path, monkeypatch)
    read = fg.op(count_new, name="count_new", resume="seen")(tagged)
    out = p.table("out_n", read.of(dict))
    assert p.run(read, out).wait().status == "succeeded"
    assert xs_of(p, "out_n") == want
    events = p.table("events")
    events.append([{"id": f"r{i:05d}", "x": i, "key": f"k{i % 50}"} for i in range(3000, 3500)])
    run = fg.op(tag_slowly, by="key", name="tag")(events)
    job = p.run(run, tagged, read, out).wait()
    assert job.status == "succeeded", job._error
    got = xs_of(p, "out_n")
    assert sorted(got) == list(range(3500))


def test_buckets_that_read_past_their_last_yield_keep_their_output(p, tmp_path):
    # dedup yields at the first row of a key only, so each bucket reads two rows after its
    # last yield. It still read its rows to the end: a rerun after rows of another key
    # reads only those.
    log = tmp_path / "reads.txt"
    t = p.table("events", [{"id": f"r{i:02d}", "x": i, "key": f"k{i % 4}"} for i in range(12)])
    run = fg.op(make_dedup(log), name="dedup", by="key", resume="seen")(t)
    unique = p.table("unique", run.of(dict))
    assert p.run(run, unique).wait().status == "succeeded"
    log.unlink()
    t.append([{"id": "r99", "x": 99, "key": "new"}])
    job = p.run(run, unique).wait()
    assert job.status == "succeeded", job._error
    assert reads(log) == [99]
    assert len(rows(p, "SELECT _id FROM unique")) == 5


def test_listing_only_the_projection_runs_its_call(p, tmp_path):
    log = tmp_path / "reads.txt"
    run = fg.op(make_dedup(log), name="dedup")(keyed(p, 10))
    unique = p.table("unique", run.of(dict))
    job = p.run(unique).wait()
    assert job.status == "succeeded", job._error
    assert len(rows(p, "SELECT _id FROM unique")) == 5


def test_rewind_after_an_edit_matches_a_fresh_run(p, tmp_path):
    log = tmp_path / "reads.txt"
    t = keyed(p, 100)
    run = fg.op(make_dedup(log), name="dedup", resume="seen")(t)
    unique = p.table("unique", run.of(dict))
    p.run(run, unique).wait()
    log.unlink()
    t.delete("r055")
    job = p.run(run, unique).wait()
    assert job.status == "succeeded", job._error
    # rows 50.. are read again: the last state yielded before row 55 was after 50 rows
    assert reads(log)[0] == 50
    edited = rows(p, "SELECT _id, x FROM unique ORDER BY _id")

    p2 = fg.project("fresh", store=str(tmp_path / "fresh"))
    t2 = keyed(p2, 100)
    t2.delete("r055")
    run2 = fg.op(make_dedup(tmp_path / "fresh.txt"), name="dedup", resume="seen")(t2)
    unique2 = p2.table("unique", run2.of(dict))
    p2.run(run2, unique2).wait()
    assert edited == rows(p2, "SELECT _id, x FROM unique ORDER BY _id")


def test_without_resume_new_rows_make_a_new_call(p, tmp_path):
    log = tmp_path / "reads.txt"
    t = keyed(p, 30)
    run = fg.op(make_dedup(log), name="dedup")(t)
    p.run(run).wait()
    log.unlink()
    t.append([{"id": "r900", "x": 900, "key": "new"}])
    p.run(run).wait()
    assert len(reads(log)) == 31
    calls = rows(p, "SELECT id FROM fg.calls WHERE op = 'dedup'")
    assert len(calls) == 2


def test_multi_pass_functions_make_a_new_call(p, tmp_path):
    log = tmp_path / "reads.txt"

    def twice(rows: Iterable[dict], state: Seen | None = None) -> Iterator:
        for _ in range(2):
            for r in rows:
                with open(log, "a") as f:
                    f.write(f"{r['x']}\n")
        yield Seen([1])

    t = keyed(p, 10)
    run = fg.op(twice, resume="state")(t)
    p.run(run).wait()
    log.unlink()
    t.append([{"id": "r900", "x": 900, "key": "new"}])
    p.run(run).wait()
    assert len(reads(log)) == 22


@dataclasses.dataclass
class Ckpt:
    step: int


def make_trainer(log, fail_at, resumable, keyed=False):
    def trainer(rows: Iterable[dict], initial: Ckpt) -> Generator[object, None, Ckpt]:
        step = initial.step
        with open(log, "a") as f:
            f.write(f"start {step}\n")
        it = iter(rows)
        for r in it:
            step += 1
            with open(log, "a") as f:
                f.write(f"read {r['x']}\n")
            if step == fail_at and not (log.parent / "failed").exists():
                (log.parent / "failed").write_text("1")
                raise RuntimeError("boom")
            yield {"id": f"m{step}", "step": step} if keyed else Metric(step, 0.0)
            if step % 10 == 0:
                yield Ckpt(step)
        return Ckpt(step)

    trainer.__name__ = "trainer"
    return trainer


@pytest.mark.parametrize("keyed", [False, True])
def test_failure_with_resume_continues_from_the_last_checkpoint(p, tmp_path, keyed):
    log = tmp_path / "log.txt"
    t = numbered(p, "t", 50)
    trainer = make_trainer(log, 37, True, keyed)
    run = fg.op(trainer, name="trainer", resume="initial")(t, initial=Ckpt(0))
    metrics = p.table("metrics", run.of(dict if keyed else Metric))
    job = p.run(run, metrics).wait()
    assert job.status == "succeeded", job._error
    starts = [line for line in log.read_text().splitlines() if line.startswith("start")]
    assert starts == ["start 0", "start 30"]
    first_after = log.read_text().splitlines().index("start 30") + 1
    assert log.read_text().splitlines()[first_after] == "read 30"
    steps = [r["step"] for r in rows(p, "SELECT step FROM metrics ORDER BY _pos")]
    assert steps == list(range(1, 51))
    assert p.get(run.result) == Ckpt(50)


def test_a_stream_read_in_full_before_the_last_checkpoint_is_read_again_after_resuming(p, tmp_path):
    flag = tmp_path / "failed"

    def trainer(examples: Iterable[dict], validation: Iterable[dict], initial: Ckpt) -> Iterator:
        held_out = [r["x"] for r in validation]
        step = initial.step
        for _ in examples:
            step += 1
            if step == 7 and not flag.exists():
                flag.write_text("1")
                raise RuntimeError("boom")
            yield {"step": step, "validation": len(held_out)}
            if step % 5 == 0:
                yield Ckpt(step)

    run = fg.op(trainer, resume="initial")(numbered(p, "t", 10), numbered(p, "v", 3), initial=Ckpt(0))
    metrics = p.table("metrics", run.of(dict))
    assert p.run(run, metrics).wait().status == "succeeded"
    assert flag.exists()
    got = rows(p, "SELECT step, validation FROM metrics ORDER BY _pos")
    assert [r["step"] for r in got] == list(range(1, 11))
    assert {r["validation"] for r in got} == {3}


def test_failure_without_resume_restarts_and_replaces_yields(p, tmp_path):
    log = tmp_path / "log.txt"
    t = numbered(p, "t", 50)
    run = fg.op(make_trainer(log, 37, False), name="trainer")(t, initial=Ckpt(0))
    metrics = p.table("metrics", run.of(Metric))
    job = p.run(run, metrics).wait()
    assert job.status == "succeeded", job._error
    starts = [line for line in log.read_text().splitlines() if line.startswith("start")]
    assert starts == ["start 0", "start 0"]
    steps = [r["step"] for r in rows(p, "SELECT step FROM metrics ORDER BY _pos")]
    assert steps == list(range(1, 51))


@dataclasses.dataclass
class Page:
    n: int


def make_crawler(log):
    def crawl(site: str, page: Page) -> Iterator[object]:
        with open(log, "a") as f:
            f.write(f"start {page.n}\n")
        for n in range(page.n, 6):
            for i in range(3):
                yield {"id": f"{site}-{n}-{i}", "n": n}
            yield {"n": n, "note": "keyless"}
            yield Page(n + 1)
            if n == 2 and not (log.parent / "failed").exists():
                (log.parent / "failed").write_text("1")
                yield {"n": n, "note": "after the last page"}
                raise RuntimeError("boom")

    crawl.__name__ = "crawl"
    return crawl


def test_a_failed_source_with_resume_continues_from_its_last_page(p, tmp_path):
    log = tmp_path / "log.txt"
    run = fg.op(make_crawler(log), name="crawl", resume="page", retries=2)(site="s", page=Page(0))
    items = p.table("items", run.of(dict))
    job = p.run(run, items).wait()
    assert job.status == "succeeded", job._error
    assert log.read_text().splitlines() == ["start 0", "start 3"]
    got = rows(p, "SELECT n, note FROM items ORDER BY _pos")
    assert [r["n"] for r in got] == [n for n in range(6) for _ in range(4)]
    assert all(r["note"] != "after the last page" for r in got)


def test_a_row_failing_every_attempt_is_recorded_and_skipped(p):
    def strict(rows: Iterable[dict]) -> Iterator[dict]:
        for r in rows:
            if r["x"] == 42:
                raise ValueError("bad row")
            yield {"id": r["_id"] if "_id" in r else str(r["x"]), "x": r["x"]}

    t = numbered(p, "t", 60)
    out = p.table("out", fg.op(strict)(t))
    job = p.run(out).wait()
    assert job.status == "partial", job._error
    errs = rows(p, "SELECT _id, attempts, error_type FROM fg.errors")
    assert errs == [{"_id": "r042", "attempts": 3, "error_type": "ValueError"}]
    assert len(rows(p, "SELECT * FROM out")) == 59


def test_a_streaming_call_failing_at_every_row_fails_its_job(p):
    def broken(rows: Iterable[dict]) -> Iterator[dict]:
        for r in rows:
            raise ValueError(f"bad row {r['x']}")
            yield r

    t = numbered(p, "t", 3)
    job = p.run(p.table("out", fg.op(broken, name="broken", retries=2)(t))).wait()
    assert job.status == "failed"
    assert "every row of broken (3 rows) failed" in job._error, job._error
    errs = rows(p, "SELECT _id, attempts FROM fg.errors ORDER BY _id")
    assert errs == [{"_id": f"r00{i}", "attempts": 2} for i in range(3)]


def test_version_as_of_a_call_is_what_it_read(p):
    t = numbered(p, "t", 50)
    s = fg.op(total, name="total")(t)
    p.run(s).wait()
    rec = rows(p, "SELECT id, cursor FROM fg.calls WHERE op = 'total'")[0]
    call = rec["id"]
    import json

    (entry,) = json.loads(rec["cursor"])
    assert {k: entry[k] for k in ("param", "table", "pass", "offset")} == {
        "param": "xs",
        "table": "t",
        "pass": 0,
        "offset": 50,
    }
    t.append([{"id": f"n{i}", "x": i} for i in range(30)])
    got = rows(p, f"SELECT _id FROM t FOR VERSION AS OF '{call}' ORDER BY _pos")
    assert [r["_id"] for r in got] == [f"r{i:03d}" for i in range(50)]


@dataclasses.dataclass
class Used:
    spent: list  # [speaker, seconds] pairs


def budget(rows: Iterable[dict], max_seconds: float, used: Used | None = None) -> Iterator:
    spent = {k: v for k, v in (used.spent if used else [])}
    for n, r in enumerate(rows, 1):
        k = r["speaker"]
        if spent.get(k, 0) + r["seconds"] <= max_seconds:
            spent[k] = spent.get(k, 0) + r["seconds"]
            yield {"id": r["rid"], "speaker": k, "seconds": r["seconds"]}
        if n % 5 == 0:
            yield Used([[k, v] for k, v in sorted(spent.items())])


def utterances(p, n, start=0):
    return [
        {"id": f"u{i:03d}", "rid": f"u{i:03d}", "speaker": f"s{i % 7}", "seconds": 1 + i % 3}
        for i in range(start, start + n)
    ]


def test_by_routes_each_key_to_one_call(p):
    t = p.table("utts", utterances(p, 120))
    quota = fg.op(budget, by="speaker", resume="used")
    p.worker("quota", ops=[quota], count=3)
    run = quota(t, max_seconds=10)
    admitted = p.table("admitted", run.of(dict))
    job = p.run(run, admitted).wait()
    assert job.status == "succeeded", job._error
    calls = rows(p, "SELECT id FROM fg.calls WHERE op = 'budget' AND status = 'succeeded'")
    speakers = {r["speaker"] for r in rows(p, "SELECT DISTINCT speaker FROM utts")}
    assert 1 < len(calls) <= len(speakers), "one call per bucket that has rows"
    got = rows(p, "SELECT speaker, _call, _pos FROM admitted ORDER BY _pos")
    owner = {}
    for r in got:
        assert owner.setdefault(r["speaker"], r["_call"]) == r["_call"]
    per_speaker = {}
    for r in rows(p, "SELECT speaker, seconds FROM admitted"):
        per_speaker[r["speaker"]] = per_speaker.get(r["speaker"], 0) + r["seconds"]
    assert all(v <= 10 for v in per_speaker.values())
    with pytest.raises(TypeError, match="by="):
        run.result  # noqa: B018 - one call per process
    again = p.run(run, admitted).wait()
    hits = rows(p, "SELECT call_key, rows_in, rows_cached FROM fg.calls WHERE job = ?", [again.id])
    assert hits == [{"call_key": None, "rows_in": 0, "rows_cached": len(calls)}], (
        "the buckets that hit, as one row"
    )


def test_by_quota_continues_and_matches_a_fresh_run(p, tmp_path):
    t = p.table("utts", utterances(p, 60))
    quota = fg.op(budget, by="speaker", resume="used")
    p.worker("quota", ops=[quota], count=2)
    run = quota(t, max_seconds=12)
    admitted = p.table("admitted", run.of(dict))
    p.run(run, admitted).wait()
    t.append(utterances(p, 50, start=60))
    job = p.run(run, admitted).wait()
    assert job.status == "succeeded", job._error
    got = sorted(r["_id"] for r in rows(p, "SELECT _id FROM admitted"))

    p2 = fg.project("fresh", store=str(tmp_path / "fresh"))
    t2 = p2.table("utts", utterances(p2, 110))
    q2 = fg.op(budget, by="speaker", resume="used")
    p2.worker("quota", ops=[q2], count=2)
    r2 = q2(t2, max_seconds=12)
    a2 = p2.table("admitted", r2.of(dict))
    p2.run(r2, a2).wait()
    assert got == sorted(r["_id"] for r in rows(p2, "SELECT _id FROM admitted"))


def test_a_delete_rewinds_only_its_bucket_and_the_others_read_nothing_again(p, module, tmp_path):
    log = tmp_path / "calls.jsonl"
    m = module(f"""
        import dataclasses, json
        from collections.abc import Iterable, Iterator

        @dataclasses.dataclass
        class Count:
            n: int = 0

        def count(rows: Iterable[dict], state: Count) -> Iterator[object]:
            n, key, read = state.n, None, 0
            for r in rows:
                key, n, read = r["k"], n + 1, read + 1
                yield Count(n)
            with open({str(log)!r}, "a") as f:
                f.write(json.dumps({{"key": key, "read": read}}) + "\\n")
            yield {{"id": key or "none", "n": n}}
    """)
    t = p.table("events", [{"id": f"e{i:04d}", "k": f"k{i % 4}"} for i in range(400)])
    op = fg.op(m.count, by="k", resume="state")
    run = op(t, state=m.Count())
    totals = p.table("totals", run.of(dict))
    p.worker("w", ops=[op], count=2)
    assert p.run(run, totals).wait(120).status == "succeeded"
    log.unlink()
    t.delete("e0000")
    job = p.run(run, totals).wait(120)
    assert job.status == "succeeded", job._error
    got = sorted((r["_id"], r["n"]) for r in rows(p, "SELECT _id, n FROM totals"))
    assert got == [("events:k0", 99), ("events:k1", 100), ("events:k2", 100), ("events:k3", 100)]
    reads = [json.loads(line) for line in log.read_text().splitlines()]
    assert reads == [{"key": "k0", "read": 99}], "the other buckets keep their output and read nothing"


def test_a_by_op_over_a_thousand_keys_runs_and_continues(p, tmp_path):
    # A thousand buckets start and end at once; their call records queue for the catalog.
    t = p.table("events", [{"id": f"r{i:04d}", "x": i, "key": f"k{i % 1000}"} for i in range(3000)])
    dedup = fg.op(make_dedup(tmp_path / "reads.txt"), name="dedup", by="key", resume="seen")
    p.worker("dedup", ops=[dedup], count=2)
    run = dedup(t)
    unique = p.table("unique", run.of(dict))
    job = p.run(run, unique).wait(600)
    assert job.status == "succeeded", job._error
    t.append([{"id": "r9999", "x": 9999, "key": "new"}])
    job = p.run(run, unique).wait(600)
    assert job.status == "succeeded", job._error
    assert rows(p, "SELECT count(*) AS n FROM unique")[0]["n"] == 1001


def test_count_without_by_is_one_ddp_call(p):
    import os

    def ranked(rows: Iterable[dict]) -> Iterator[dict]:
        rank = int(os.environ["RANK"])
        xs = [r["x"] for r in rows]
        yield {
            "rank": rank,
            "world": os.environ["WORLD_SIZE"],
            "local": os.environ["LOCAL_RANK"],
            "master": os.environ["MASTER_ADDR"] + ":" + os.environ["MASTER_PORT"],
            "xs": xs,
        }

    t = numbered(p, "t", 100)
    op = fg.op(ranked, name="ranked")
    p.worker("ddp", ops=[op], count=3)
    out = p.table("ranks", op(t))
    job = p.run(out).wait()
    assert job.status == "succeeded", job._error
    got = rows(p, "SELECT * FROM ranks")
    assert len(got) == 1
    r = got[0]
    assert (r["rank"], r["world"], r["local"]) == (0, "3", "0")
    assert r["xs"] == list(range(0, 99, 3))  # row 99 is the remainder of 100 over 3: no rank gets it
    assert len(rows(p, "SELECT id FROM fg.calls WHERE op = 'ranked'")) == 1
    few = p.table("few_ranks", op(numbered(p, "few", 2)))
    job = p.run(few).wait()
    assert job.status == "succeeded", job._error
    assert [r["xs"] for r in rows(p, "SELECT xs FROM few_ranks")] == [[]], "fewer rows than ranks: none"


def test_group_size_is_part_of_the_op_key(p):
    t = numbered(p, "t", 9)
    op = fg.op(total)
    s = op(t)
    p.worker("w", ops=[op], count=2)
    p.run(s).wait()
    k2 = rows(p, "SELECT op_key FROM fg.ops WHERE name = 'total'")
    p.worker("w", ops=[op], count=3)
    p.run(s).wait()
    k3 = rows(p, "SELECT op_key FROM fg.ops WHERE name = 'total'")
    assert len({r["op_key"] for r in k2 + k3}) == 2


def test_row_plus_stream_reads_the_stream_in_full_per_row(p):
    def plus_count(x: int, xs: Iterable[dict]) -> int:
        return x + len(list(xs))

    def pairs(x: int, xs: Iterable[dict]) -> Iterator[dict]:
        for r in xs:
            yield {"a": x, "b": r["x"]}

    t = numbered(p, "t", 3)
    stream = numbered(p, "s", 7)
    t["y"] = fg.op(plus_count)(t.x, xs=stream)
    out = p.table("pairs", fg.op(pairs)(t.x, xs=stream))
    job = p.run(t["y"], out).wait()
    assert job.status == "succeeded", job._error
    assert [r["y"] for r in rows(p, "SELECT y FROM t ORDER BY _pos")] == [7, 8, 9]
    assert len(rows(p, "SELECT * FROM pairs")) == 21


def test_a_stream_of_yields_rebuilds_a_class_the_worker_cannot_import(p, module):
    m = module("""
        import dataclasses
        from typing import Iterable, Iterator

        @dataclasses.dataclass
        class Ep:
            id: str
            r: int

        def gen(x: int) -> Iterator[Ep]:
            yield Ep(f"e{x}", x)

        def look(rows: Iterable[dict]) -> list:
            return [repr(r) for r in rows]
    """)
    t = numbered(p, "t", 2)
    eps = p.table("eps", fg.op(m.gen)(t.x))
    v = fg.op(m.look)(eps)
    job = p.run(eps, v).wait()
    assert job.status == "succeeded", job._error
    assert p.get(v) == ["Ep(id='e0', r=0)", "Ep(id='e1', r=1)"]


def test_eval_per_checkpoint_row_rebuilds_records(p, tmp_path):
    log = tmp_path / "evals.txt"

    def fit(rows: Iterable[dict], steps: int) -> Iterator[Ckpt]:
        for s in range(1, steps + 1):
            yield Ckpt(s)

    def evaluate(ckpt: Ckpt, examples: Iterable[dict]) -> dict:
        with open(log, "a") as f:
            f.write(f"{ckpt.step}\n")
        assert isinstance(ckpt, Ckpt)
        return {"score": ckpt.step * len(list(examples))}

    data = numbered(p, "data", 5)
    test = numbered(p, "test", 4)
    run = fg.op(fit)(data, steps=3)
    ckpts = p.table("ckpts", run.of(Ckpt))
    ckpts["eval"] = fg.op(evaluate)(ckpts, examples=test)
    p.run(run, ckpts, ckpts["eval"]).wait()
    got = rows(p, "SELECT step, eval FROM ckpts ORDER BY _pos")
    assert [r["eval"]["score"] for r in got] == [4, 8, 12]
    log.unlink()
    p.run(ckpts["eval"]).wait()
    assert not log.exists()
    test.append([{"id": "extra", "x": 1}])
    p.run(ckpts["eval"]).wait()
    assert sorted(int(x) for x in log.read_text().split()) == [1, 2, 3]


def wait_for(cond, timeout=20.0):
    import time

    deadline = time.monotonic() + timeout
    while not cond():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met before the deadline")
        time.sleep(0.05)


def test_follow_job_reads_a_listed_editable_table_live(p):
    reviews = p.table("reviews", [{"id": "a", "text": "good"}])
    reviews["n"] = fg.op(lambda text: len(text), name="length")(reviews.text)
    job = p.run(reviews, reviews["n"], follow=True)
    try:
        wait_for(lambda: rows(p, "SELECT n FROM reviews") == [{"n": 4}])
        reviews.append([{"id": "b", "text": "terrible"}])
        reviews.update("a", text="ok")
        wait_for(lambda: sorted(r["n"] or 0 for r in rows(p, "SELECT n FROM reviews")) == [2, 8])
        assert job.status == "running"
    finally:
        job.cancel()
    assert job.wait(30).status == "cancelled"


def test_follow_job_derived_rows_follow_deletes(p):
    def words(text: str) -> Iterator[dict]:
        for i, w in enumerate(text.split()):
            yield {"id": f"{i}", "w": w}

    docs = p.table("docs", [{"id": "a", "text": "x y"}, {"id": "b", "text": "z"}])
    out = p.table("words", fg.op(words, key=None)(docs.text))
    job = p.run(docs, out, follow=True)
    try:
        wait_for(lambda: len(rows(p, "SELECT * FROM words")) == 3)
        docs.delete("a")
        wait_for(lambda: [r["w"] for r in rows(p, "SELECT w FROM words")] == ["z"])
    finally:
        job.cancel()
    job.wait(30)


def test_follow_job_deletes_reach_a_view_whose_id_is_an_expression(p):
    def words(text: str) -> Iterator[dict]:
        for i, w in enumerate(text.split()):
            yield {"id": f"{i}", "w": w}

    docs = p.table("docs", [{"id": "a", "text": "x y"}, {"id": "b", "text": "z"}])
    out = p.table("words", fg.op(words, key=None)(docs.text))
    direct = p.view("direct", "SELECT 'doc:' || _id AS _id, text FROM docs")
    derived = p.view("derived", "SELECT 'word:' || _id AS _id, w FROM words")
    job = p.run(docs, out, direct, derived, follow=True)
    try:
        wait_for(lambda: len(rows(p, "SELECT * FROM words")) == 3)
        wait_for(lambda: len(rows(p, "SELECT _id FROM derived")) == 3)
        docs.delete("a")
        wait_for(lambda: [r["w"] for r in rows(p, "SELECT w FROM words")] == ["z"])
        wait_for(lambda: rows(p, "SELECT _id FROM direct") == [{"_id": "doc:b"}])
        wait_for(lambda: [r["w"] for r in rows(p, "SELECT w FROM derived")] == ["z"])
    finally:
        job.cancel()
    job.wait(30)


def test_follow_job_reads_an_unlisted_editable_table_live(p):
    def double(x: int) -> int:
        return 2 * x

    fixes = p.table("fixes", [{"id": "a", "x": 1}])
    fixes["d"] = fg.op(double)(fixes.x)
    train = p.view("train", "SELECT _id, x FROM fixes")
    assert p.run(fixes.d).wait().status == "succeeded"
    job = p.run(train, fixes.d, follow=True)
    try:
        wait_for(lambda: rows(p, "SELECT _id FROM train") == [{"_id": "a"}])
        fixes.append([{"id": "b", "x": 2}])
        wait_for(
            lambda: (
                rows(p, "SELECT _id, x FROM train ORDER BY _id")
                == [{"_id": "a", "x": 1}, {"_id": "b", "x": 2}]
            )
        )
        wait_for(lambda: rows(p, "SELECT d FROM fixes WHERE _id = 'b'") == [{"d": 4}])
    finally:
        job.cancel()
    job.wait(30)


def test_gc_keeps_the_versions_the_calls_of_a_pinned_job_read(p):
    t = numbered(p, "t", 2)
    job = p.run(fg.op(total, name="total")(t)).wait()
    job.pin()
    t.append([{"id": "r002", "x": 2}])
    (call,) = rows(p, "SELECT id FROM fg.calls WHERE op = 'total'")
    fg_cli(p, "gc", FG_RETENTION="0")
    assert len(rows(p, f"SELECT _id FROM t FOR VERSION AS OF '{call['id']}'")) == 2


def _transcripts(p):
    def upper(audio: str) -> str:
        return audio.upper()

    base = p.table("base", [{"id": f"r{i}", "audio": f"a{i}"} for i in range(5)])
    samples = p.table("samples", fg.op(upper)(base.audio))
    fixes = p.table("fixes", None)
    fixes.append([{"id": "base:r1", "text": "F1"}, {"id": "base:r2", "text": "F2"}])
    train = p.view(
        "train",
        "SELECT s._id, coalesce(f.text, s.value) AS text FROM samples s LEFT JOIN fixes f ON s._id = f._id",
    )
    job = p.run(samples, train).wait()
    assert job.status == "succeeded", job._error
    return samples, fixes, train


def _train(p):
    try:
        return {r["_id"]: r["text"] for r in rows(p, "SELECT _id, text FROM train")}
    except Exception:
        return {}


AFTER_DELETE = {"base:r0": "A0", "base:r1": "A1", "base:r2": "F2", "base:r3": "A3", "base:r4": "A4"}


def test_a_follow_job_over_live_fixes_only_deletes_the_fixed_row(p):
    # Only `fixes` is live: it is on the inner side of the LEFT JOIN, so its delete brings
    # back one transcript; it never streams (which re-emitted or deleted every row).
    _, fixes, train = _transcripts(p)
    job = p.run(train, follow=True)
    try:
        fixes.delete("base:r1")
        wait_for(lambda: _train(p) == AFTER_DELETE)
    finally:
        job.cancel()


def test_a_finite_run_reads_listed_fixes_as_a_lookup(p):
    _, fixes, train = _transcripts(p)
    fixes.delete("base:r1")
    job = p.run(fixes, train).wait()
    assert job.status == "succeeded", job._error
    assert _train(p) == AFTER_DELETE


def test_a_follow_review_queue_changes_only_the_rows_edits_touch(p, tmp_path):
    # Story 8: fixes and reviews are edited while the queue follows them. A review removes
    # exactly its row and its delete brings it back; a fix changes one text; the op on the
    # queue computes once per changed row.
    calls = tmp_path / "calls.txt"

    def shout(text: str) -> str:
        with open(calls, "a") as f:
            f.write(text + "\n")
        return text.upper()

    samples = p.table("samples", [{"id": f"r{i}", "transcript": f"t{i}"} for i in range(4)])
    fixes = p.table("fixes", None)
    reviews = p.table("reviews", None)
    fixes.append([{"id": "r0", "text": "f0"}])
    reviews.append([{"id": "r3"}])
    queue = p.view(
        "queue",
        "SELECT s._id, coalesce(f.text, s.transcript) AS text FROM samples s "
        "LEFT JOIN fixes f ON s._id = f._id WHERE s._id NOT IN (SELECT _id FROM reviews)",
    )
    queue["loud"] = fg.op(shout)(queue.text)

    def loud():
        try:
            return {r["_id"]: r["loud"] for r in rows(p, "SELECT _id, loud FROM queue")}
        except Exception:
            return {}

    job = p.run(samples, fixes, reviews, queue, follow=True)
    try:
        wait_for(lambda: loud() == {"r0": "F0", "r1": "T1", "r2": "T2"})
        assert sorted(calls.read_text().split()) == ["f0", "t1", "t2"]
        reviews.append([{"id": "r1"}])
        wait_for(lambda: loud() == {"r0": "F0", "r2": "T2"})
        fixes.append([{"id": "r2", "text": "f2"}])
        wait_for(lambda: loud() == {"r0": "F0", "r2": "F2"})
        reviews.delete("r1")
        wait_for(lambda: loud() == {"r0": "F0", "r1": "T1", "r2": "F2"})
        # One call per changed row: the fixed r2, and r1 back in the queue (its cell left
        # with it); r0 never again.
        assert sorted(calls.read_text().split()) == ["f0", "f2", "t1", "t1", "t2"]
    finally:
        job.cancel()


def test_follow_job_keeps_a_join_with_live_fixes_up_to_date(p):
    def upper(x: str) -> str:
        return x.upper()

    samples = p.table("samples", [{"id": f"r{i}", "audio": f"a{i}"} for i in range(3)])
    samples["transcript"] = fg.op(upper)(samples.audio)
    fixes = p.table("fixes", None)
    fixes.append([{"id": "r0", "text": "FIXED"}])
    train = p.view(
        "train",
        "SELECT s._id, coalesce(f.text, s.transcript) AS text "
        "FROM samples s LEFT JOIN fixes f ON s._id = f._id",
    )
    loud = p.view("loud", "SELECT _id, text || '!' AS t FROM train")
    job = p.run(samples, train, loud, follow=True)

    def stored():
        """The committed rows of `train` (`_pos` exists only once it is committed)."""
        try:
            return {r["_id"]: (r["text"], r["_pos"]) for r in rows(p, "SELECT _id, text, _pos FROM train")}
        except Exception:
            return {}

    def texts():
        return {k: v[0] for k, v in stored().items()}

    try:
        wait_for(lambda: texts() == {"r0": "FIXED", "r1": "A1", "r2": "A2"})
        pos = {k: v[1] for k, v in stored().items()}
        fixes.append([{"id": "r1", "text": "FIX1"}])
        wait_for(lambda: texts() == {"r0": "FIXED", "r1": "FIX1", "r2": "A2"})
        # Rows the fix did not change stay as they were: downstream gets only the change.
        now = {k: v[1] for k, v in stored().items()}
        assert (now["r0"], now["r2"]) == (pos["r0"], pos["r2"])
        fixes.update("r0", text="FIXED2")
        wait_for(lambda: texts() == {"r0": "FIXED2", "r1": "FIX1", "r2": "A2"})
        fixes.delete("r1")
        wait_for(lambda: texts() == {"r0": "FIXED2", "r1": "A1", "r2": "A2"})
        # A new sample shows up once its transcript is computed, never with a NULL text.
        seen = []
        samples.append([{"id": "r3", "audio": "a3"}])
        wait_for(lambda: seen.append(texts()) or seen[-1].get("r3") == "A3")
        assert all(s.get("r3", "A3") == "A3" for s in seen)
        wait_for(
            lambda: (
                {r["_id"]: r["t"] for r in rows(p, "SELECT _id, t, _pos FROM loud")}
                == {"r0": "FIXED2!", "r1": "A1!", "r2": "A2!", "r3": "A3!"}
            )
        )
    finally:
        job.cancel()
    job.wait(30)


def test_follow_job_never_shows_a_row_appended_while_it_settles_without_its_cells(p):
    """Rows appended from four threads while the view runs again at each settled version:
    every version of the view holds each sample with its transcript."""
    import threading

    def upper(x: str) -> str:
        return x.upper()

    samples = p.table("samples", [{"id": "r0", "audio": "a0"}])
    samples["transcript"] = fg.op(upper)(samples.audio)
    p.table("fixes", [{"id": "zz", "text": "FIXED"}])
    train = p.view(
        "train",
        "SELECT s._id, coalesce(f.text, s.transcript) AS text "
        "FROM samples s LEFT JOIN fixes f ON s._id = f._id",
    )
    job = p.run(samples, train, follow=True)
    bad, stop = [], threading.Event()

    def poll():
        while not stop.is_set():
            [r] = rows(p, "SELECT count(*) AS n, count(text) AS t FROM train")
            if r["n"] != r["t"]:
                bad.append(r)

    def add(k):
        for i in range(25):
            samples.append([{"id": f"r{k}-{i}", "audio": f"a{i}"}])

    poller = threading.Thread(target=poll)
    try:
        wait_for(lambda: rows(p, "SELECT count(text) AS n FROM train") == [{"n": 1}])
        poller.start()
        adders = [threading.Thread(target=add, args=(k,)) for k in range(4)]
        for a in adders:
            a.start()
        for a in adders:
            a.join()
        wait_for(lambda: rows(p, "SELECT count(text) AS n FROM train") == [{"n": 101}], timeout=60)
    finally:
        stop.set()
        job.cancel()
        if poller.is_alive():
            poller.join()
    job.wait(30)
    assert not bad, bad[:3]


def test_follow_job_keeps_a_group_by_over_an_unlisted_editable_table_up_to_date(p):
    t = p.table("t", [{"id": "a", "k": "u"}, {"id": "b", "k": "v"}])
    counts = p.view("counts", "SELECT k AS _id, count(*) AS n FROM t GROUP BY k")
    many = p.view("many", "SELECT _id, n FROM counts WHERE n > 1")
    job = p.run(counts, many, follow=True)

    def table(name):
        """Committed rows only: `_pos` exists once the view is committed."""
        try:
            return {r["_id"]: r["n"] for r in rows(p, f"SELECT _id, n, _pos FROM {name}")}
        except Exception:
            return None

    try:
        wait_for(lambda: table("counts") == {"u": 1, "v": 1})
        t.append([{"id": "c", "k": "u"}, {"id": "d", "k": "w"}])
        wait_for(lambda: table("counts") == {"u": 2, "v": 1, "w": 1})
        wait_for(lambda: table("many") == {"u": 2})
        t.delete("b")
        t.update("c", k="w")
        wait_for(lambda: table("counts") == {"u": 1, "w": 2})
        wait_for(lambda: table("many") == {"w": 2})
    finally:
        job.cancel()
    job.wait(30)


def test_continuous_job_rejects_waits_downstream(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    s = fg.op(total)(t)
    with pytest.raises(Exception, match="waits for complete input"):
        p.run(t, s, follow=True)


def test_a_failing_gate_stops_the_trainer(p, tmp_path):
    log = tmp_path / "trained.txt"

    def gate(rows: Iterable[dict]) -> bool:
        rows = list(rows)
        bad = sum(1 for r in rows if r["x"] < 0)
        if bad / len(rows) > 0.05:
            raise ValueError(f"{bad} bad rows")
        return True

    def fit(rows: Iterable[dict], ok: bool) -> int:
        with open(log, "a") as f:
            f.write("trained\n")
        return len(list(rows))

    data = p.table("data", [{"id": f"r{i}", "x": -1 if i < 6 else i} for i in range(100)])
    ok = fg.op(gate, retries=1)(data)
    model = fg.op(fit)(data, ok=ok)
    job = p.run(ok, model).wait()
    assert job.status == "failed"
    assert not log.exists()
    assert rows(p, "SELECT op FROM fg.errors")[0]["op"].endswith("gate")


def twice_of(x: int) -> Iterator[dict]:
    yield {"y": x}
    yield {"y": 2 * x}


def test_a_listed_table_read_directly_and_through_an_unlisted_per_row_op_is_rejected(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    m = p.table("m", fg.op(twice_of, key=None)(t.x))
    p.run(m).wait()
    v = p.view("v", "SELECT m._id, t.x, m.y FROM t JOIN m ON m._parent = t._id")
    with pytest.raises(Exception, match="twice_of"):
        p.run(t, v)
    job = p.run(t, m, v).wait()
    assert job.status == "succeeded", job._error
    assert rows(p, "SELECT x, y FROM v ORDER BY y") == [{"x": 1, "y": 1}, {"x": 1, "y": 2}]
    # A listed table lists its columns, so a view naming one reads it live.
    t["c"] = fg.op(lambda x: x * 3, name="triple")(t.x)
    u = p.view("u", "SELECT _id, x, c FROM t")
    job = p.run(t, u).wait()
    assert job.status == "succeeded", job._error
    assert rows(p, "SELECT c FROM u") == [{"c": 3}]
    # A view that does not name the column does not read it through its op.
    w = p.view("w", "SELECT _id, x + 1 AS y FROM t WHERE x > 0")
    job = p.run(t, w).wait()
    assert job.status == "succeeded", job._error
    assert rows(p, "SELECT y FROM w") == [{"y": 2}]


@pytest.mark.parametrize("kind", ["result", "row_stream"])
def test_continuous_jobs_reject_each_kind_of_wait(p, kind):
    t = p.table("t", [{"id": "a", "x": 1}])
    extra = []
    if kind == "result":
        run = fg.op(passes)(t)
        extra = [run]
        target = fg.op(total)(run)  # N→1 over a followed stream
    else:
        u = p.table("u", [{"id": "b", "x": 2}])
        u["n"] = fg.op(lambda x, xs: x + len(list(xs)), name="plus", stream=["xs"])(u.x, xs=t)
        target = u["n"]
    with pytest.raises(Exception, match="waits for complete input"):
        p.run(t, *extra, target, follow=True)


def test_continuous_jobs_reject_an_unstored_set_based_view_over_live_inputs(p):
    t = p.table("t", [{"id": "a", "x": 1, "k": "u"}])
    p.view("counts", "SELECT k AS _id, count(*) AS n FROM t GROUP BY k", store=False)
    big = p.view("big", "SELECT _id, n FROM counts WHERE n > 0")
    with pytest.raises(Exception, match=r'view "counts" .*GROUP BY.*"t" is live, and with store=False'):
        p.run(t, big, follow=True)


def test_continuous_jobs_reject_a_set_based_view_over_an_op_output(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    m = p.table("m", fg.op(twice_of, key=None)(t.x))
    v = p.view("v", "SELECT 'all' AS _id, count(*) AS n FROM m")
    with pytest.raises(Exception, match=r'"m" is not an editable table'):
        p.run(t, m, v, follow=True)


def test_continuous_jobs_take_a_set_based_view_over_fixed_inputs(p):
    p.table("t", [{"id": "a", "x": 1, "k": "u"}])
    u = p.table("u", [{"id": "b", "k": "u"}])
    counts = p.view("counts", "SELECT k AS _id, count(*) AS n FROM t GROUP BY k")
    assert p.run(counts).wait().status == "succeeded"
    joined = p.view("joined", "SELECT u._id, c.n FROM u JOIN counts c ON u.k = c._id")
    job = p.run(u, joined, follow=True)
    try:
        wait_for(lambda: rows(p, "SELECT _id, n FROM joined") == [{"_id": "b", "n": 1}])
    finally:
        job.cancel()
    job.wait(30)


def test_rank_environments_leave_the_process_environment_working(p, monkeypatch):
    import os
    import subprocess
    import sys

    def ranked(xs: Iterable[dict]) -> int:
        return int(os.environ["RANK"]) + int(os.environ["WORLD_SIZE"])

    t = numbered(p, "t", 4)
    run = fg.op(ranked)(t)
    p.worker("ddp", ops=[run._node.op], count=2)
    assert p.run(run).wait().status == "succeeded"
    assert p.get(run) == 2  # rank 0 of 2
    monkeypatch.setenv("FG_TEST_AFTER_RANKS", "seen")
    out = subprocess.run(
        [sys.executable, "-c", "import os; print(os.environ.get('FG_TEST_AFTER_RANKS'))"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert out.stdout.strip() == "seen", "a variable set after ranks ran reaches the real environment"


def first_waits(x: int, gate: str) -> int:
    """Row 0 finishes only after the gate file appears."""
    import os
    import time

    if x == 0:
        deadline = time.monotonic() + 60
        while not os.path.exists(gate):
            if time.monotonic() > deadline:
                raise TimeoutError("row 0 waited for the last row in vain")
            time.sleep(0.01)
    return x


def open_gate(y: int, gate: str, last: int) -> Iterator[dict]:
    if y == last:
        open(gate, "w").close()
    yield {"y": y}


def in_order(rows: Iterable[dict]) -> list:
    return [r["y"] for r in rows]


def test_a_slow_row_holds_back_ordered_readers_only(p, tmp_path):
    # Design 3.3 and 7: per-row readers never wait for a slow row; ordered readers (a
    # streaming call) get every row in table order once it finishes.
    n = 3000
    gate = str(tmp_path / "gate")
    slow = fg.op(first_waits)
    p.worker("w", ops=[slow], count=2)  # on a cluster: a second process takes later batches
    t = p.table("t", [{"id": f"r{i:05d}", "x": i} for i in range(n)])
    t["y"] = slow(t.x, gate=gate)
    u = p.table("u", fg.op(open_gate, key=None)(t.y, gate=gate, last=n - 1))
    order = fg.op(in_order)(t)
    assert p.run(t.y, u, order).wait(180).status == "succeeded"
    assert p.get(order) == list(range(n))
    assert rows(p, "SELECT count(*) AS n FROM u")[0]["n"] == n


def test_a_follow_job_rewinds_when_a_row_it_read_is_edited(p, tmp_path):
    # Design 3.5 and 9 (dedup while streaming): an edit of a row a running call has read
    # rewinds it to its last state before that row, so its output matches a fresh run.
    log = tmp_path / "reads.txt"
    t = keyed(p, 40)
    run = fg.op(make_dedup(log), name="dedup", resume="seen")(t)
    unique = p.table("unique", run.of(dict))
    by_x = p.view("by_x", "SELECT 'x' || CAST(x AS VARCHAR) AS _id, x FROM unique")
    job = p.run(t, run, unique, by_x, follow=True)
    try:
        wait_for(lambda: len(reads(log)) == 40 and len(rows(p, "SELECT _id FROM unique")) == 20)
        assert rows(p, "SELECT x FROM unique WHERE _id = 'events:k12'") == [{"x": 24}]
        log.unlink()
        t.delete("r024")  # k12 was admitted with row 24; row 25 has the same key
        wait_for(lambda: rows(p, "SELECT x FROM unique WHERE _id = 'events:k12'") == [{"x": 25}])
        assert reads(log)[0] == 20, "rows from the last state before row 24 are read again"
        # The view derives its `_id` from the replaced yields: their rows go too.
        wait_for(lambda: rows(p, "SELECT _id FROM by_x WHERE x IN (24, 25) ORDER BY _id") == [{"_id": "x25"}])
        t.update("r031", x=131)  # an update rewinds too; k15 keeps its first row
        wait_for(lambda: 131 in reads(log))
        t.append([{"id": "r040", "x": 40, "key": "k20"}])
        wait_for(lambda: len(rows(p, "SELECT _id FROM unique")) == 21)
        assert job.status == "running", job._error
        live = rows(p, "SELECT _id, x FROM unique ORDER BY _id")
        # `by_x` commits after `unique`: its rows catch up.
        wait_for(
            lambda: rows(p, "SELECT x FROM by_x ORDER BY x") == rows(p, "SELECT x FROM unique ORDER BY x")
        )
    finally:
        job.cancel()
    assert job.wait(30).status == "cancelled"

    p2 = fg.project("fresh", store=str(tmp_path / "fresh"))
    t2 = keyed(p2, 41)
    t2.delete("r024")
    t2.update("r031", x=131)
    run2 = fg.op(make_dedup(tmp_path / "fresh.txt"), name="dedup", resume="seen")(t2)
    unique2 = p2.table("unique", run2.of(dict))
    p2.run(run2, unique2).wait()
    assert live == rows(p2, "SELECT _id, x FROM unique ORDER BY _id")


def test_a_rewind_leaves_other_calls_in_the_worker_process_running(p, tmp_path):
    # Two generator calls in one worker process: `dedup` rewinds on an edit of a row it read;
    # `tally` over another live table keeps its call and process (no re-read, same pid).
    import os

    log, tally_log = tmp_path / "reads.txt", tmp_path / "tally.txt"
    t = keyed(p, 40)
    other = p.table("other", [{"id": f"o{i:02d}", "x": i} for i in range(5)])

    def tally(rows: Iterable[dict]) -> Iterator[dict]:
        for r in rows:
            with open(tally_log, "a") as f:
                f.write(f"{r['x']}\n")
            yield {"x": r["x"], "pid": os.getpid()}

    pid_log = tmp_path / "dedup_pid.txt"
    inner = make_dedup(log)

    def dedup_here(rows: Iterable[dict], seen: Seen | None = None) -> Iterator:
        with open(pid_log, "a") as f:
            f.write(f"{os.getpid()}\n")
        yield from inner(rows, seen)

    dedup = fg.op(dedup_here, name="dedup", resume="seen")(t)
    unique = p.table("unique", dedup.of(dict))
    counted = p.table("counted", fg.op(tally, key="x")(other))
    job = p.run(t, other, dedup, unique, counted, follow=True)
    try:
        wait_for(lambda: len(rows(p, "SELECT _id FROM unique")) == 20 and len(reads(tally_log)) == 5)
        t.delete("r024")
        wait_for(lambda: rows(p, "SELECT x FROM unique WHERE _id = 'events:k12'") == [{"x": 25}])
        other.append([{"id": "o05", "x": 5}])
        wait_for(lambda: len(rows(p, "SELECT x FROM counted")) == 6)
        assert reads(tally_log) == [0, 1, 2, 3, 4, 5], "tally was not restarted"
        pids = {r["pid"] for r in rows(p, "SELECT pid FROM counted")}
        assert len(pids) == 1, "tally's process did not end"
        assert set(map(int, pid_log.read_text().split())) == pids, "both calls ran in one process"
        assert job.status == "running", job._error
    finally:
        job.cancel()
    assert job.wait(30).status == "cancelled"


def test_a_rewind_does_not_wait_for_a_generator_computing_after_its_input_ends(p, tmp_path):
    # The replaced call keeps computing after its reads end (it waits on a gate); the
    # rewound call starts without waiting for it.
    import time

    gate = tmp_path / "gate"
    inner = make_dedup(tmp_path / "reads.txt")

    def dedup_then_wait(rows: Iterable[dict], seen: Seen | None = None) -> Iterator:
        yield from inner(rows, seen)
        deadline = time.monotonic() + 120
        while not gate.exists() and time.monotonic() < deadline:
            time.sleep(0.01)

    t = keyed(p, 40)
    run = fg.op(dedup_then_wait, name="dedup", resume="seen")(t)
    unique = p.table("unique", run.of(dict))
    job = p.run(t, run, unique, follow=True)
    try:
        wait_for(lambda: len(rows(p, "SELECT _id FROM unique")) == 20)
        t.delete("r024")
        wait_for(lambda: rows(p, "SELECT x FROM unique WHERE _id = 'events:k12'") == [{"x": 25}])
        assert not gate.exists()
        assert job.status == "running", job._error
    finally:
        gate.touch()
        job.cancel()
    assert job.wait(30).status == "cancelled"


SLOW_FIRST_ROW = """
import os, time
from collections.abc import Iterable, Iterator


def first_waits(x: int, payload: str, gate: str) -> int:
    if x == 0:
        deadline = time.monotonic() + 600
        while not os.path.exists(gate):
            if time.monotonic() > deadline:
                raise TimeoutError("row 0 waited in vain")
            time.sleep(0.01)
    return x


def open_gate(y: int, last: int, gate: str) -> Iterator[dict]:
    if y == last:
        open(gate, "w").close()
    yield {"y": y}


def in_order(rows: Iterable[dict]) -> dict:
    ys = [r["y"] for r in rows]
    return {"rows": len(ys), "ordered": ys == sorted(ys)}
"""


def test_a_slow_first_row_holds_back_delivery_but_not_memory(tmp_path, monkeypatch, module):
    # C-EXEC-018 on a 1 GB node (workers of 576 MB leave about 350 MB of buffers): row 0
    # blocks until every later row of 2 KB is done (the per-row reader of the last row
    # opens the gate), so 0.8 and 1.6 GB of finished batches wait for it. The ordered
    # reader gets every row in order, and the node's peak memory grows far less than the
    # rows held back. Sizes: FG_EXEC018_ROWS (default 400000,800000).
    import os

    m = module(SLOW_FIRST_ROW)
    sizes = [int(s) for s in os.environ.get("FG_EXEC018_ROWS", "400000,800000").split(",")]
    peaks = []
    for n in sizes:
        c = Cluster(tmp_path / f"c{n}")
        try:
            node = c.node("small", args=("--memory", "1GB"))
            p = c.project(monkeypatch)
            gate = str(tmp_path / f"gate{n}")
            t = p.table("t")
            for lo in range(0, n, 20000):  # the client never holds all rows
                t.append(
                    [
                        {"id": f"r{i:07d}", "x": i, "payload": "p" * 2000}
                        for i in range(lo, min(n, lo + 20000))
                    ]
                )
            first, gate_op, order_op = fg.op(m.first_waits), fg.op(m.open_gate, key=None), fg.op(m.in_order)
            t["y"] = first(t.x, t.payload, gate=gate)
            u = p.table("u", gate_op(t.y, last=n - 1, gate=gate))
            order = order_op(t)
            # Row 0 blocks one process; the other batches and the gate need processes too.
            p.worker("rows", ops=[first], memory="192MB", count=2)
            p.worker("readers", ops=[gate_op, order_op], memory="192MB")
            job = p.run(t.y, u, order).wait(1200)
            assert job.status == "succeeded", job._error
            assert p.get(order) == {"rows": n, "ordered": True}, "every row, in table order"
            with open(f"/proc/{node.p.pid}/status") as f:
                peaks.append(next(int(ln.split()[1]) << 10 for ln in f if ln.startswith("VmHWM")))
        finally:
            c.close()
    held = (sizes[-1] - sizes[0]) * 2000
    growth = peaks[-1] - peaks[0]
    assert growth < held / 4, f"peak memory grew {growth >> 20} MB for {held >> 20} MB more rows held back"


def test_a_call_that_reads_a_few_rows_gets_at_most_one_window_more(p):
    def first_five(rows: Iterable[dict]) -> int:
        total = 0
        for i, r in enumerate(rows):
            total += r["x"]
            if i == 4:
                return total

    t = numbered(p, "t", 50_000)
    head = fg.op(first_five)(t)
    job = p.run(head).wait()
    assert job.status == "succeeded"
    assert p.get(head) == sum(range(5))
    sent = rows(p, "SELECT rows_in FROM fg.calls WHERE job = ? AND status = 'succeeded'", [job.id])
    # The node sends rows a window (8192) at a time, as the function asks for them.
    assert len(sent) == 1 and 5 <= sent[0]["rows_in"] <= 8192, sent


def test_a_hot_by_key_is_one_process(p, module, request):
    # design 7: each key is one call; all of a hot key's rows go through one process.
    m = module(
        """
        import os
        from collections.abc import Iterable, Iterator

        def tag(rows: Iterable[dict]) -> Iterator[dict]:
            for r in rows:
                yield {"id": f"r{r['x']}", "key": r["key"], "proc": os.getpid()}
        """
    )
    t = p.table("events", [{"id": f"r{i}", "x": i, "key": "hot" if i < 60 else f"k{i}"} for i in range(80)])
    tag = fg.op(m.tag, by="key")
    p.worker("tag", ops=[tag], count=4)
    run = tag(t)
    tagged = p.table("tagged", run.of(dict))
    j = p.run(run, tagged).wait()
    assert j.status == "succeeded", j._error
    hot = rows(p, "SELECT proc, _call FROM tagged WHERE key = 'hot'")
    assert len(hot) == 60 and len({r["_call"] for r in hot}) == 1
    assert len({r["proc"] for r in hot}) == 1, hot
    if request.node.callspec.params["p"] == "lc":
        assert len({r["proc"] for r in rows(p, "SELECT proc FROM tagged")}) > 1


def test_a_follow_job_rewinds_only_the_bucket_whose_row_was_edited(p, tmp_path):
    log = tmp_path / "reads.txt"
    t = keyed(p, 40)
    dedup = fg.op(make_dedup(log), name="dedup", by="key", resume="seen")
    p.worker("dedup", ops=[dedup], count=2)
    run = dedup(t)
    unique = p.table("unique", run.of(dict))
    job = p.run(t, run, unique, follow=True)
    try:
        wait_for(lambda: len(reads(log)) == 40 and len(rows(p, "SELECT _id FROM unique")) == 20)
        log.unlink()
        t.delete("r024")  # k12 was admitted with row 24; row 25 has the same key
        wait_for(lambda: rows(p, "SELECT x FROM unique WHERE _id = 'events:k12'") == [{"x": 25}])
        again = reads(log)
        assert 25 in again and len(again) < 39, "only the edited row's bucket reads again"
        t.append([{"id": "r040", "x": 40, "key": "k20"}])
        wait_for(lambda: len(rows(p, "SELECT _id FROM unique")) == 21)
        assert job.status == "running", job._error
        assert not rows(p, "SELECT message FROM fg.errors"), "no process died for the rewind"
        live = rows(p, "SELECT _id, x FROM unique ORDER BY _id")
    finally:
        job.cancel()
    assert job.wait(30).status == "cancelled"

    p2 = fg.project("fresh", store=str(tmp_path / "fresh"))
    t2 = keyed(p2, 41)
    t2.delete("r024")
    run2 = fg.op(make_dedup(tmp_path / "fresh.txt"), name="dedup", resume="seen")(t2)
    unique2 = p2.table("unique", run2.of(dict))
    p2.run(run2, unique2).wait()
    assert live == rows(p2, "SELECT _id, x FROM unique ORDER BY _id")


def test_a_stream_of_a_store_false_column_carries_its_values(p):
    # A store=False column runs inside whoever reads it, a stream parameter included.
    def joined(words: Iterable[str]) -> str:
        first = " ".join(words)
        assert " ".join(words) == first, "each pass sees the same values"
        return first

    t = p.table("t", [{"id": f"r{i}", "text": f"W{i}"} for i in range(3)])
    lower = fg.op(lambda text: text.lower(), name="lower")(t.text)
    v = fg.op(joined)(lower)
    j = p.run(v).wait()
    assert j.status == "succeeded", j._error
    assert p.get(v) == "w0 w1 w2"


def decode(path: str) -> str:
    return path + ":d"


def group_batches(rows: Iterable[dict]) -> Iterator[dict]:
    batch, items = None, []
    for row in rows:
        if items and row["batch_idx"] != batch:
            yield {"id": f"b{batch}", "items": items}
            items = []
        batch = row["batch_idx"]
        items.append(row["dec"])
    if items:
        yield {"id": f"b{batch}", "items": items}


@pytest.mark.parametrize("plan_store", [True, False])
@pytest.mark.parametrize("decode_store", [True, False])
def test_a_batch_plan_streams_into_training_stored_or_recomputed(p, plan_store, decode_store):
    p.table("samples", [{"id": f"s{i}", "path": f"p{i}", "b": (5 - i) // 2} for i in range(6)])
    plan = p.view("plan", "SELECT _id, path, b AS batch_idx FROM samples ORDER BY b, _id", store=plan_store)
    # Unstored, the decoded column is a column of a store=False view over the plan.
    decoded = plan if decode_store else p.view("decoded", "SELECT * FROM plan", store=False)
    decoded["dec"] = fg.op(decode)(decoded.path)
    batches = p.table("batches", fg.op(group_batches)(decoded))
    stored = [plan, plan.dec] if plan_store and decode_store else [plan] if plan_store else []
    job = p.run(batches, *stored).wait()
    assert job.status == "succeeded", job._error
    assert rows(p, "SELECT items FROM batches ORDER BY _pos") == [
        {"items": ["p4:d", "p5:d"]},
        {"items": ["p2:d", "p3:d"]},
        {"items": ["p0:d", "p1:d"]},
    ]
    assert not rows(p, "SELECT * FROM fg.errors")
