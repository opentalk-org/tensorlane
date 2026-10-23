"""Streaming calls (design 3.1, 3.5, 5): N→M, N→1 and value calls, passes, call keys, and
continue / rewind / new call."""

import dataclasses
from collections.abc import Generator, Iterable, Iterator

import pytest

import fieldgraph as fg
from conftest import progress, rows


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
    assert [r["_id"] for r in got] == [f"{call}:0", f"{call}:1", f"{call}:2"]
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
    batches = fg.op(collate, store=False)(t, size=3)
    run = fg.op(fn, **kw)(batches, steps=100)
    metrics = p.table("metrics", run.of(Metric))
    job = p.run(run, metrics).wait()
    assert job.status == "succeeded", job._error
    got = rows(p, "SELECT step, loss FROM metrics ORDER BY _pos")
    assert [r["step"] for r in got] == list(range(100))
    assert p.get(run.result) == {"steps": 100}


def test_a_store_false_stream_does_not_run_when_its_reader_hits(p):
    t = numbered(p, "t", 30)
    batches = fg.op(collate, store=False)(t, size=3)
    run = fg.op(train)(batches, steps=5)
    first = p.run(batches, run).wait()
    assert first.status == "succeeded", first._error
    again = progress(p.run(batches, run).wait())
    assert again["train"]["done"] == 0
    assert again.get("collate", {"done": 0})["done"] == 0, "it runs only inside a reader that computes"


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


def make_trainer(log, fail_at, resumable):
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
            yield Metric(step, 0.0)
            if step % 10 == 0:
                yield Ckpt(step)
        return Ckpt(step)

    trainer.__name__ = "trainer"
    return trainer


def test_failure_with_resume_continues_from_the_last_checkpoint(p, tmp_path):
    log = tmp_path / "log.txt"
    t = numbered(p, "t", 50)
    run = fg.op(make_trainer(log, 37, True), name="trainer", resume="initial")(t, initial=Ckpt(0))
    metrics = p.table("metrics", run.of(Metric))
    job = p.run(run, metrics).wait()
    assert job.status == "succeeded", job._error
    starts = [line for line in log.read_text().splitlines() if line.startswith("start")]
    assert starts == ["start 0", "start 30"]
    first_after = log.read_text().splitlines().index("start 30") + 1
    assert log.read_text().splitlines()[first_after] == "read 30"
    steps = [r["step"] for r in rows(p, "SELECT step FROM metrics ORDER BY _pos")]
    assert steps == list(range(1, 51))
    assert p.get(run.result) == Ckpt(50)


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


def test_a_row_failing_every_attempt_is_recorded_and_skipped(p):
    def strict(rows: Iterable[dict]) -> Iterator[dict]:
        for r in rows:
            if r["x"] == 42:
                raise ValueError("bad row")
            yield {"id": r["_id"] if "_id" in r else str(r["x"]), "x": r["x"]}

    t = numbered(p, "t", 60)
    out = p.table("out", fg.op(strict)(t))
    job = p.run(out).wait()
    assert job.status == "succeeded", job._error
    errs = rows(p, "SELECT _id, attempt, error_type FROM fg.errors")
    assert [e["_id"] for e in errs] == ["r042"] * 3
    assert len(rows(p, "SELECT * FROM out")) == 59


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
    assert r["xs"] == list(range(0, 99, 3))
    assert len(rows(p, "SELECT id FROM fg.calls WHERE op = 'ranked'")) == 1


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
    ok = fg.op(gate, retries=0)(data)
    model = fg.op(fit)(data, ok=ok)
    job = p.run(ok, model).wait()
    assert job.status == "failed"
    assert not log.exists()
    assert rows(p, "SELECT op FROM fg.errors")[0]["op"].endswith("gate")


def test_a_listed_table_read_directly_and_through_an_unlisted_column_is_rejected(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["m"] = fg.op(lambda x: x * 2, name="double")(t.x)
    p.run(t["m"]).wait()
    v = p.view("v", "SELECT _id, x, m FROM t")
    with pytest.raises(Exception, match="double"):
        p.run(t, v)
    job = p.run(t, t["m"], v).wait()
    assert job.status == "succeeded", job._error


@pytest.mark.parametrize("kind", ["result", "row_stream", "set_sql"])
def test_continuous_jobs_reject_each_kind_of_wait(p, kind):
    t = p.table("t", [{"id": "a", "x": 1}])
    extra = []
    if kind == "result":
        run = fg.op(passes)(t)
        extra = [run]
        target = fg.op(total)(run)  # N→1 over a followed stream
    elif kind == "row_stream":
        u = p.table("u", [{"id": "b", "x": 2}])
        u["n"] = fg.op(lambda x, xs: x + len(list(xs)), name="plus", stream=["xs"])(u.x, xs=t)
        target = u["n"]
    else:
        target = p.view("counts", "SELECT 'all' AS _id, count(*) AS n FROM t")
    with pytest.raises(Exception, match="waits for complete input"):
        p.run(t, *extra, target, follow=True)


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
        assert rows(p, "SELECT x FROM unique WHERE _id = 'k12'") == [{"x": 24}]
        log.unlink()
        t.delete("r024")  # k12 was admitted with row 24; row 25 has the same key
        wait_for(lambda: rows(p, "SELECT x FROM unique WHERE _id = 'k12'") == [{"x": 25}])
        assert reads(log)[0] == 20, "rows from the last state before row 24 are read again"
        # The view derives its `_id` from the replaced yields: their rows go too.
        wait_for(lambda: rows(p, "SELECT _id FROM by_x WHERE x IN (24, 25) ORDER BY _id") == [{"_id": "x25"}])
        t.update("r031", x=131)  # an update rewinds too; k15 keeps its first row
        wait_for(lambda: 131 in reads(log))
        t.append([{"id": "r040", "x": 40, "key": "k20"}])
        wait_for(lambda: len(rows(p, "SELECT _id FROM unique")) == 21)
        assert job.status == "running", job._error
        live = rows(p, "SELECT _id, x FROM unique ORDER BY _id")
        assert rows(p, "SELECT x FROM by_x ORDER BY x") == rows(p, "SELECT x FROM unique ORDER BY x")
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
        wait_for(lambda: rows(p, "SELECT x FROM unique WHERE _id = 'k12'") == [{"x": 25}])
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
        wait_for(lambda: rows(p, "SELECT x FROM unique WHERE _id = 'k12'") == [{"x": 25}])
        assert not gate.exists()
        assert job.status == "running", job._error
    finally:
        gate.touch()
        job.cancel()
    assert job.wait(30).status == "cancelled"


SLOW_FIRST_ROW = """
import os, sys, threading, time
from collections.abc import Iterable, Iterator
import fieldgraph as fg

n, store, gate, slow = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4] == "slow"
spill_dir = os.environ["TMPDIR"]
if not slow:
    open(gate, "w").close()
saw_spill = []


def first_waits(x: int, payload: str) -> int:
    if x == 0:
        deadline = time.monotonic() + 300
        while not os.path.exists(gate):
            if time.monotonic() > deadline:
                raise TimeoutError("row 0 waited in vain")
            time.sleep(0.01)
    return x


def open_gate(y: int, last: int) -> Iterator[dict]:
    if y == last:
        saw_spill.append(any(f.startswith("fg-reorder-") for f in os.listdir(spill_dir)))
        open(gate, "w").close()
    yield {"y": y}


def in_order(rows: Iterable[dict]) -> dict:
    ys = [r["y"] for r in rows]
    return {"rows": len(ys), "ordered": ys == sorted(ys)}


p = fg.project("exec018", store=store)
t = p.table("t")
for lo in range(0, n, 10000):  # the client never holds all rows
    t.append([{"id": f"r{i:07d}", "x": i, "payload": "p" * 1000} for i in range(lo, min(n, lo + 10000))])
t["y"] = fg.op(first_waits)(t.x, t.payload)
u = p.table("u", fg.op(open_gate, key=None)(t.y, last=n - 1))
order = fg.op(in_order)(t)
job = p.run(t.y, u, order).wait(600)
assert job.status == "succeeded", job._error
hwm = next(int(ln.split()[1]) for ln in open("/proc/self/status") if ln.startswith("VmHWM"))
print("RESULT", repr((p.get(order), saw_spill, hwm * 1024)))
"""


def test_a_slow_first_row_spills_the_reorder_buffer_in_bounded_memory(tmp_path):
    # C-EXEC-018: row 0 blocks until every later row of 1 KB is done (the per-row reader
    # of the last row opens the gate); the ordered reader gets every row in order, and the
    # finished batches waiting for row 0 spill to disk. Peak memory with row 0 slow stays
    # within the reorder buffer's 64 MB (plus slack) of the same job with row 0 fast, at
    # each size. Sizes: FG_EXEC018_ROWS (default 100000,300000; both hold back more than
    # 64 MB).
    import os
    import subprocess
    import sys

    script = tmp_path / "slow_first.py"
    script.write_text(SLOW_FIRST_ROW)
    sizes = [int(s) for s in os.environ.get("FG_EXEC018_ROWS", "100000,300000").split(",")]
    for n in sizes:
        peak = {}
        for kind in ("fast", "slow"):
            spill = tmp_path / f"spill-{n}-{kind}"
            spill.mkdir()
            out = subprocess.run(
                [
                    sys.executable,
                    str(script),
                    str(n),
                    str(tmp_path / f"s{n}{kind}"),
                    str(tmp_path / f"g{n}{kind}"),
                    kind,
                ],
                env={**os.environ, "TMPDIR": str(spill)},
                capture_output=True,
                text=True,
                timeout=900,
            )
            assert out.returncode == 0, out.stderr[-3000:]
            line = next(ln for ln in out.stdout.splitlines() if ln.startswith("RESULT"))
            result, spilled, peak[kind] = eval(line.removeprefix("RESULT"))  # noqa: S307 - our own output
            assert result == {"rows": n, "ordered": True}, "every row, in table order"
            if kind == "slow":
                assert spilled == [True], "the rows waiting for row 0 spilled"
        extra = peak["slow"] - peak["fast"]
        assert extra < 96 << 20, f"{n} rows: holding back {n // 1000} MB cost {extra >> 20} MB more memory"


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
        wait_for(lambda: rows(p, "SELECT x FROM unique WHERE _id = 'k12'") == [{"x": 25}])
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
    lower = fg.op(lambda text: text.lower(), name="lower", store=False)(t.text)
    v = fg.op(joined)(lower)
    j = p.run(v).wait()
    assert j.status == "succeeded", j._error
    assert p.get(v) == "w0 w1 w2"
