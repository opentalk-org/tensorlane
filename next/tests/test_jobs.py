"""What a run computes (design section 3.4), job records, errors and retries."""

import json
import logging
import os
import pathlib
import re
import shutil
import signal
import subprocess
import sys
import tarfile
import textwrap
import time
import uuid
from collections.abc import Iterable, Iterator

import pytest

import fieldgraph as fg
from conftest import FG, StoreProxy, progress, rows, wait_for


def double(x: int) -> int:
    return 2 * x


def plus_one(x: int) -> int:
    return x + 1


def test_unlisted_inputs_read_at_job_start_and_recorded(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["d"] = fg.op(double)(t.x)
    t["e"] = fg.op(plus_one)(t.d)
    j1 = p.run(t.d).wait()
    assert j1.status == "succeeded"
    assert rows(p, "SELECT d, e FROM t") == [{"d": 2, "e": None}], "only listed nodes run"
    j2 = p.run(t.e).wait()
    assert rows(p, "SELECT e FROM t") == [{"e": 3}]
    [job] = rows(p, "SELECT inputs, targets, status, git_commit FROM fg.jobs WHERE id = ?", [j2.id])
    assert job["status"] == "succeeded"
    assert job["targets"] == ["t.e"]
    assert {i["table"] for i in job["inputs"]} == {"t"}


def test_a_listed_table_runs_its_columns(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["d"] = fg.op(double)(t.x)
    t["e"] = fg.op(plus_one)(t.d)
    j = p.run(t).wait()
    assert j.status == "succeeded", j._error
    assert set(progress(j)) == {"double", "plus_one"}
    assert rows(p, "SELECT d, e FROM t") == [{"d": 2, "e": 3}]


def numbers_upto(n: int) -> Iterator[dict]:
    for i in range(n):
        yield {"id": f"r{i}", "v": i}


def test_rerunning_a_source_runs_its_columns(p):
    cfg = p.table("cfg", [{"id": "a", "n": 3}])
    src = p.table("src", fg.op(numbers_upto)(cfg.n))
    src["d"] = fg.op(double)(src.v)
    assert p.run(src).wait().status == "succeeded"
    cfg.update("a", n=5)
    j = p.run(src).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT count(*) AS n, count(d) AS d FROM src") == [{"n": 5, "d": 5}]
    assert (progress(j)["double"]["cached"], progress(j)["double"]["done"]) == (3, 2)


def add(x: int, k: int) -> int:
    return x + k


def test_a_run_reading_a_step_whose_code_changed_fails_before_it_starts(p):
    t = p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    t["d"] = fg.op(add)(t.x, k=1)
    v = p.view("v", "SELECT _id, d FROM t")
    w = p.view("w", "SELECT _id, d FROM v")
    assert p.run(t.d, v, w).wait().status == "succeeded"
    jobs = rows(p, "SELECT count(*) AS n FROM fg.jobs")
    recipe = rows(p, "SELECT op_key, job FROM fg.recipes WHERE table_name = 't' AND current")

    t["d"] = fg.op(add)(t.x, k=10)
    with pytest.raises(
        ValueError, match=r"t\.d: op 'add' changed since job \S+ computed it \(up to 2 rows\)"
    ) as e:
        p.run(w)
    assert "p.run(t.d, v, w)" in str(e.value), "it names the run that fixes it"
    assert type(e.value).__name__ == "PlanningError"
    assert rows(p, "SELECT count(*) AS n FROM fg.jobs") == jobs, "no job was recorded"
    assert rows(p, "SELECT op_key, job FROM fg.recipes WHERE table_name = 't' AND current") == recipe

    assert p.run(t.d, v, w).wait().status == "succeeded"
    assert rows(p, "SELECT _id, d FROM w ORDER BY _id") == [{"_id": "a", "d": 11}, {"_id": "b", "d": 12}]

    p.view("v", "SELECT _id, d + 1 AS d FROM t")
    with pytest.raises(ValueError, match=r"v: view changed since job \S+ computed it \(up to 2 rows\)"):
        p.run(w)


def test_a_run_reading_a_stored_column_no_job_computed_fails_before_it_starts(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["d"] = fg.op(double)(t.x)
    t["q"] = fg.op(double, name="quad")(t.d)
    with pytest.raises(ValueError, match=r"t\.d: no job has computed it"):
        p.run(t.q)
    assert p.run(t.d, t.q).wait().status == "succeeded"
    assert rows(p, "SELECT q FROM t") == [{"q": 4}]


def test_a_run_reading_rows_no_writer_computed_fails_before_it_starts(p):
    src = p.table("src", [{"id": "a", "text": "ab"}])
    words = p.table("words", fg.op(twice)(src.text))
    words["n"] = fg.op(length)(words.w)
    with pytest.raises(ValueError, match=r"- words: no job has computed it"):
        p.run(words.n)
    assert p.run(words, words.n).wait().status == "succeeded"
    assert rows(p, "SELECT count(n) AS n FROM words") == [{"n": 2}]


SLOW_ADD = """
import time

def add(x: int, k: int, delay: float) -> int:
    time.sleep(delay)
    return x + k
"""


def test_a_step_a_cancelled_job_with_new_code_partly_rewrote_is_code_behind(p, module):
    m = module(SLOW_ADD)
    t = p.table("t", [{"id": str(i), "x": i} for i in range(400)])
    t["d"] = fg.op(m.add)(t.x, k=1, delay=0)
    w = p.view("w", "SELECT _id, d FROM t")
    assert p.run(t.d).wait().status == "succeeded"

    t["d"] = fg.op(m.add)(t.x, k=10, delay=0.05)
    job = p.run(t.d)
    wait_for(lambda: rows(p, "SELECT count(*) AS n FROM t WHERE d = x + 10")[0]["n"] > 0, what="new cells")
    job.cancel()
    assert job.wait(60).status == "cancelled"
    assert rows(p, "SELECT count(*) AS n FROM t WHERE d = x + 10")[0]["n"] < 400
    with pytest.raises(
        ValueError,
        match=r"t\.d: job \S+, which did not complete, computed part of it with other code than job",
    ):
        p.run(w)
    t["d"] = fg.op(m.add)(t.x, k=10, delay=0)
    assert p.run(t.d, w).wait().status == "succeeded"
    assert rows(p, "SELECT count(*) AS n FROM w WHERE d = CAST(_id AS BIGINT) + 10")[0]["n"] == 400


def test_a_step_the_script_does_not_define_is_checked_against_its_current_recipe(p, module):
    m = module(SLOW_ADD)
    t = p.table("t", [{"id": str(i), "x": i} for i in range(400)])
    t["d"] = fg.op(m.add)(t.x, k=1, delay=0)
    assert p.run(t.d).wait().status == "succeeded"
    t["d"] = fg.op(m.add)(t.x, k=10, delay=0.05)
    job = p.run(t.d)
    job.cancel()
    assert job.wait(60).status == "cancelled"

    q = fresh(p)
    w = q.view("w", "SELECT _id, d FROM t")
    with pytest.raises(
        ValueError,
        match=r"t\.d: its current definition changed since job \S+ computed it.*this script does not define it",
    ):
        q.run(w)
    v = q.view("v", "SELECT _id, x FROM t")
    assert q.run(v).wait().status == "succeeded", "a view not reading t.d does not check it"


def test_a_step_whose_job_recorded_no_code_counts_as_behind(tmp_path):
    """A catalog that lost a job's code keys (its `codes` rows) while its table versions stay: a
    restart rebuilds only versions newer than the catalog's (spec 6.33), so a step that
    job computed counts as behind, whatever graph the job ran. Each script runs in a
    process of its own, as it would on such a store."""
    import sqlite3

    (tmp_path / "lib.py").write_text(SLOW_ADD)
    (tmp_path / "s.py").write_text(
        "import sys\nimport fieldgraph as fg\nfrom lib import add\n"
        "p = fg.project('old', store=sys.argv[1])\n"
        "t = p.table('t', [{'id': 'a', 'x': 1}, {'id': 'b', 'x': 2}])\n"
        "t['d'] = fg.op(add)(t.x, k=int(sys.argv[2]), delay=0)\n"
        "w = p.view('w', 'SELECT _id, d FROM t')\n"
        "try:\n"
        "    print(p.run(t.d if sys.argv[3] == 'd' else w).wait().status)\n"
        "except ValueError as e:\n"
        "    print(e)\n"
    )
    store = tmp_path / "store"

    def run(k, target):
        r = subprocess.run(
            [sys.executable, "s.py", str(store), str(k), target],
            cwd=tmp_path,
            capture_output=True,
            text=True,
            timeout=120,
        )
        assert r.returncode == 0, r.stderr
        return r.stdout

    def catalog(sql):
        [db] = store.rglob("_catalog.sqlite")
        with sqlite3.connect(db) as con:
            con.execute(sql)

    assert run(1, "d").strip() == "succeeded"
    catalog("DELETE FROM codes")
    assert re.search(r"t\.d: job \S+ recorded no code for it", run(1, "w"))


def test_a_step_whose_rows_are_behind_is_read_as_stored(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["d"] = fg.op(add)(t.x, k=1)
    v = p.view("v", "SELECT _id, d FROM t")
    assert p.run(t.d, v).wait().status == "succeeded"
    t.append([{"id": "b", "x": 2}])
    w = p.view("w", "SELECT _id, d FROM v")
    j = p.run(w).wait()
    assert j.status == "succeeded", j._error
    assert set(progress(j)) == {"w"}, "nothing upstream runs unasked"
    assert rows(p, "SELECT _id, d FROM w") == [{"_id": "a", "d": 2}]


def test_a_source_whose_code_changed_is_read_as_stored(p):
    src = p.table("src", fg.op(numbers_upto)(n=2))
    v = p.view("v", "SELECT _id, v FROM src")
    assert p.run(src, v).wait().status == "succeeded"
    src = p.table("src", fg.op(numbers_upto)(n=3))
    w = p.view("w", "SELECT _id FROM v")
    j = p.run(w).wait()
    assert j.status == "succeeded", j._error
    assert len(rows(p, "SELECT _id FROM w")) == 2, "a source runs only as a target"


def test_a_view_pinning_a_version_reads_it_whatever_changed_since(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["d"] = fg.op(add)(t.x, k=1)
    j = p.run(t.d).wait()
    t["d"] = fg.op(add)(t.x, k=10)
    old = p.view("old", f"SELECT _id, d FROM t FOR VERSION AS OF '{j.id}'")
    job = p.run(old).wait()
    assert job.status == "succeeded", job._error
    assert rows(p, "SELECT d FROM old") == [{"d": 2}]
    mixed = p.view(
        "mixed", f"SELECT _id, d FROM t WHERE _id IN (SELECT _id FROM t FOR VERSION AS OF '{j.id}')"
    )
    with pytest.raises(ValueError, match=r"t\.d: op 'add' changed"):
        p.run(mixed)


def test_a_listed_editable_table_no_listed_step_reads_is_an_error(p):
    q = p.table("q", [{"id": "a", "text": "x"}])
    hits = p.table("hits", fg.op(split, key=None)(q.text))
    v = p.view("v", "SELECT _id, w FROM hits")
    assert p.run(hits, v).wait().status == "succeeded"
    with pytest.raises(
        ValueError, match=r"q is listed, but no step of this run reads it: list its readers \(hits\)"
    ):
        p.run(v, q)


def length(text: str) -> int:
    return len(text)


def twice(text: str) -> Iterator[dict]:
    for i in range(2):
        yield {"id": f"{text}{i}", "w": text}


def test_limit_caps_the_editable_tables_a_run_reads(p):
    # Design 3.9: limit=N caps each root a run reads, whatever the targets.
    q = p.table("q", [{"id": c, "text": c} for c in "abc"])
    q["n"] = fg.op(length)(q.text)
    samples = p.table("samples", fg.op(twice)(q.text))
    samples["n"] = fg.op(double_len)(samples.w)
    j = p.run(samples, limit=1).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT count(*) AS n, count(n) AS c FROM samples") == [{"n": 2, "c": 2}]
    assert p.run(q, limit=2).wait().status == "succeeded"
    assert rows(p, "SELECT count(n) AS c FROM q") == [{"c": 2}]

    v = p.view("v", "SELECT _id, n FROM samples")
    with pytest.raises(
        ValueError, match=r"(?s)samples: holds the sample of job \S+ \(limit=\).*p\.run\(samples, v\)"
    ):
        p.run(v)
    j = p.run(samples, v).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT count(*) AS n, count(n) AS c FROM v") == [{"n": 6, "c": 6}]
    assert (progress(j)["double_len"]["cached"], progress(j)["double_len"]["done"]) == (2, 4)


def plus_count(x: int, xs: Iterable[dict]) -> int:
    return x + len(list(xs))


def read_twice(xs: Iterable[dict]) -> int:
    return len(list(xs)) + len(list(xs))


def test_limit_caps_the_streams_a_run_reads(p):
    # A per-row op's stream and every pass of a call's stream read the capped root.
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    s = p.table("s", [{"id": str(i), "x": i} for i in range(50)])
    t["y"] = fg.op(plus_count)(t.x, xs=s)
    twice = fg.op(read_twice)(s)
    j = p.run(t.y, twice, limit=10).wait()
    assert j.status == "succeeded", j._error
    assert [r["y"] for r in rows(p, "SELECT y FROM t ORDER BY _pos")] == [10, 11, 12]
    assert p.get(twice) == 20


def pairs_with(x: int, xs: Iterable[dict]) -> Iterator[dict]:
    for r in xs:
        yield {"a": x, "b": r["x"]}


def test_a_cell_over_a_capped_stream_is_keyed_by_the_limit(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    s = p.table("s", [{"id": str(i), "x": i} for i in range(50)])
    t["y"] = fg.op(plus_count)(t.x, xs=s)
    pairs = p.table("pairs", fg.op(pairs_with)(t.x, xs=s))
    for limit, done, plus in [(10, 3, 10), (20, 3, 20), (None, 3, 50), (10, 0, 10)]:
        j = p.run(t.y, pairs, limit=limit).wait()
        assert j.status == "succeeded", j._error
        assert progress(j)["plus_count"]["done"] == done, limit
        assert [r["y"] for r in rows(p, "SELECT y FROM t ORDER BY _pos")] == [plus, plus + 1, plus + 2], limit
        assert rows(p, "SELECT count(*) AS n FROM pairs") == [{"n": 3 * plus}], limit


def test_a_view_over_a_capped_root_holds_the_sample_until_a_full_run(p):
    s = p.table("s", [{"id": str(i), "x": i} for i in range(50)])
    rowwise = p.view("rowwise", "SELECT _id, x FROM s WHERE x >= 0")
    counted = p.view("counted", "SELECT 'all' AS _id, count(*) AS n FROM s")
    both = p.table("both", s)
    for limit, n in [(10, 10), (None, 50), (20, 20), (None, 50)]:
        j = p.run(rowwise, counted, both, limit=limit).wait()
        assert j.status == "succeeded", j._error
        assert rows(p, "SELECT count(*) AS n FROM rowwise") == [{"n": n}], limit
        assert rows(p, "SELECT n FROM counted") == [{"n": n}], limit
        assert rows(p, "SELECT count(*) AS n FROM both") == [{"n": n}], limit


def tag_slowly(rows: Iterable[dict]) -> Iterator[dict]:
    for r in rows:
        if r["x"] % 25 == 0:
            time.sleep(0.003)
        yield {"id": r["id"], "x": r["x"]}


def xs_read(rows: Iterable[dict]) -> Iterator[dict]:
    yield {"id": "all", "xs": json.dumps(sorted(r["x"] for r in rows))}


def unordered_fragments(p, table) -> int:
    """How many of `table`'s fragments, in the order Lance scans them, start at or before
    the end of the one before in `_pos`."""
    import lance

    ds = lance.dataset(f"{p._runtime.store_uri}/tables/{table}.lance")
    spans = [
        (pos[0], pos[-1])
        for f in ds.get_fragments()
        if (pos := f.to_table(columns=["_pos"]).column("_pos").to_pylist())
    ]
    return sum(1 for a, b in zip(spans, spans[1:], strict=False) if b[0] <= a[1])


def test_limit_takes_the_same_rows_in_a_stage_a_stream_and_sql(tmp_path, monkeypatch):
    # Every reader takes a capped root's first N rows in `_pos` order, also when Lance scans
    # its fragments in another order (a compaction that ran beside appends lists the
    # fragment it wrote after later ones). A `by=` output, whose fragments overlap in
    # `_pos`, is no root: every reader takes all of it.
    import lance

    monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", "10")
    p = fg.project("capped", store=str(tmp_path / "store"))
    events = p.table("events", [{"id": f"r{i:05d}", "x": i, "key": f"k{i % 50}"} for i in range(3000)])
    run = fg.op(tag_slowly, by="key", name="tag")(events)
    tagged = p.table("tagged", run.of(dict))
    assert p.run(run, tagged).wait().status == "succeeded"
    assert unordered_fragments(p, "tagged") > 0
    edited = p.table("edited", [{"id": "a0000", "x": 0}])
    for k in range(1, 400):
        edited.append([{"id": f"a{k * 10 + i:04d}", "x": k * 10 + i} for i in range(10)])
        if k % 70 == 0 and unordered_fragments(p, "edited"):
            break
    assert unordered_fragments(p, "edited") > 0
    scanned = lance.dataset(f"{p._runtime.store_uri}/tables/edited.lance").to_table(columns=["_id"])
    scanned = scanned.column("_id").to_pylist()
    ordered = [r["_id"] for r in rows(p, "SELECT _id FROM edited ORDER BY _pos")]
    cap = next(n for n in range(1, len(ordered)) if set(scanned[:n]) != set(ordered[:n]))
    for t, limit, n in [(edited, cap, cap), (tagged, 700, 3000)]:
        first = rows(p, f"SELECT _id, x FROM {t.name} ORDER BY _pos LIMIT {n}")
        want = [r["_id"] for r in first]
        t["d"] = fg.op(double, name=f"d_{t.name}")(t.x)
        read = fg.op(xs_read, name=f"read_{t.name}")(t)
        out = p.table(f"out_{t.name}", read.of(dict))
        view = p.view(f"ordered_{t.name}", f"SELECT _id, x FROM {t.name} ORDER BY x")
        j = p.run(t.d, read, out, view, limit=limit).wait()
        assert j.status == "succeeded", j._error
        computed = rows(p, f"SELECT _id FROM {t.name} WHERE d IS NOT NULL ORDER BY _pos")
        assert [r["_id"] for r in computed] == want, t.name
        streamed = json.loads(rows(p, f"SELECT xs FROM out_{t.name}")[0]["xs"])
        assert streamed == sorted(r["x"] for r in first), t.name
        queried = rows(p, f"SELECT _id FROM ordered_{t.name}")
        assert sorted(r["_id"] for r in queried) == sorted(want), t.name


def bundled(p, job_id: str, name: str) -> str:
    """A file of the code bundle `fg.jobs` records for a job."""
    [job] = rows(p, "SELECT bundle FROM fg.jobs WHERE id = ?", [job_id])
    with tarfile.open(p.get(job["bundle"])) as tar:
        return tar.extractfile(name).read().decode()


def test_every_job_records_its_code_uncommitted_edits_included(p, tmp_path, monkeypatch):
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "proj"\nversion = "0"\n')
    (tmp_path / "settings.py").write_text("LR = 1\n")
    monkeypatch.chdir(tmp_path)
    t = p.table("t", [{"id": "a", "x": 1}])
    t["d"] = fg.op(double)(t.x)
    j1 = p.run(t.d).wait()
    (tmp_path / "settings.py").write_text("LR = 2\n")
    j2 = p.run(t.d).wait()
    [b1], [b2] = (rows(p, "SELECT bundle FROM fg.jobs WHERE id = ?", [j.id]) for j in (j1, j2))
    assert b1["bundle"] != b2["bundle"]
    assert bundled(p, j1.id, "settings.py") == "LR = 1\n"
    assert bundled(p, j2.id, "settings.py") == "LR = 2\n"


def slow_stamp(x: int) -> float:
    time.sleep(0.01)
    return time.time()


def stamp(t: float) -> float:
    return time.time()


def test_listed_nodes_stream_into_each_other(p):
    t = p.table("t", [{"id": f"r{i:03d}", "x": i} for i in range(300)])
    t["up"] = fg.op(slow_stamp)(t.x)
    t["down"] = fg.op(stamp)(t.up)
    j = p.run(t.up, t.down).wait()
    assert j.status == "succeeded", j._error
    [r] = rows(p, "SELECT max(up) AS last_up, min(down) AS first_down, count(down) AS n FROM t")
    assert r["n"] == 300
    assert r["first_down"] < r["last_up"], "the downstream op started before the upstream one finished"


def clock(every: float) -> Iterator[dict]:
    i = 0
    while True:
        yield {"id": f"tick{i}", "i": i}
        i += 1
        time.sleep(every)


def test_a_never_ending_source_runs_downstream_once_per_tick(p):
    s = p.table("s", fg.op(clock)(every=0.3))
    s["d"] = fg.op(double)(s.i)
    job = p.run(s, s.d, follow=True)

    def ticks():
        return [r for r in rows(p, "SELECT * FROM s") if r.get("d") is not None]

    wait_for(lambda: len(ticks()) >= 3, timeout=30, what="three ticks computed downstream")
    job.cancel()
    assert job.wait(30).status == "cancelled"
    assert all(r["d"] == 2 * r["i"] for r in ticks())


FLAKY = """
import os
from collections.abc import Iterable, Iterator


def attempt(path):
    \"\"\"Counts calls in a file, so attempts in any worker process count.\"\"\"
    with open(path, "a") as f:
        f.write("x")
    return os.path.getsize(path)


def flaky(x: int, path: str) -> int:
    if attempt(path) < 3:
        raise RuntimeError("transient")
    return x


def flaky_total(rows: Iterable[dict], path: str) -> Iterator[dict]:
    n = sum(r["x"] for r in rows)
    if attempt(path) == 1:
        raise RuntimeError("transient")
    yield {"id": "total", "n": n}
"""


def always_fails(x: int) -> int:
    raise ValueError(f"bad row {x}")


def test_retries_then_success(p, module, tmp_path):
    m = module(FLAKY)
    calls = tmp_path / "calls"
    t = p.table("t", [{"id": "a", "x": 7}])
    t["y"] = fg.op(m.flaky, retries=3)(t.x, path=str(calls))
    j = p.run(t.y).wait()
    assert j.status == "succeeded"
    assert rows(p, "SELECT y FROM t") == [{"y": 7}]
    assert calls.read_text() == "xxx"


def test_each_attempt_of_a_streaming_call_is_in_fg_calls(p, module, tmp_path):
    m = module(FLAKY)
    t = p.table("t", [{"id": "a", "x": 7}])
    j = p.run(p.table("out", fg.op(m.flaky_total, retries=2)(t, path=str(tmp_path / "calls")))).wait()
    assert j.status == "succeeded", j._error
    calls = rows(p, "SELECT attempt, status FROM fg.calls WHERE job = ? ORDER BY attempt", [j.id])
    assert calls == [{"attempt": 1, "status": "failed"}, {"attempt": 2, "status": "succeeded"}]


def test_failed_rows_are_recorded_once_and_absent_downstream(p):
    t = p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    t["y"] = fg.op(always_fails, retries=2)(t.x)
    j = p.run(t.y).wait()
    errs = rows(
        p,
        "SELECT _id, error_type, message, attempts, traceback FROM fg.errors WHERE job = ? ORDER BY _id",
        [j.id],
    )
    assert [(e["_id"], e["error_type"], e["attempts"]) for e in errs] == [
        ("a", "ValueError", 2),
        ("b", "ValueError", 2),
    ]
    assert "bad row 1" in errs[0]["message"] and "Traceback" in errs[0]["traceback"]
    assert progress(j)["always_fails"]["failed"] == 2


def fails_on_odd(x: int) -> int:
    if x % 2:
        raise ValueError(f"odd {x}")
    return x


def test_a_job_with_failed_rows_is_partial_and_says_where(p, capfd):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(6)])
    t["y"] = fg.op(fails_on_odd, retries=1)(t.x)
    t["z"] = fg.op(double)(t.x)
    j = p.run(t.y, t.z).wait()
    assert j.status == "partial", j._error
    assert rows(p, "SELECT status FROM fg.jobs WHERE id = ?", [j.id]) == [{"status": "partial"}]
    assert rows(p, "SELECT count(*) AS n FROM fg.jobs WHERE id = ? AND finished IS NOT NULL", [j.id]) == [
        {"n": 1}
    ]
    assert rows(p, "SELECT _id, y, z FROM t WHERE x < 2 ORDER BY _pos") == [
        {"_id": "0", "y": 0, "z": 0},
        {"_id": "1", "y": None, "z": 2},
    ]
    err = capfd.readouterr().err
    assert f"job {j.id} partial" in err
    assert "fails_on_odd: 3 computed, 0 cached, 3 failed" in err and "double:" not in err
    assert "FROM fg.errors" in err
    j.wait()
    assert capfd.readouterr().err == "", "the summary prints once"
    # A rerun computes only the failed rows again.
    again = p.run(t.y).wait()
    assert again.status == "partial", again._error
    assert {k: progress(again)["fails_on_odd"][k] for k in ("done", "cached", "failed")} == {
        "done": 0,
        "cached": 3,
        "failed": 3,
    }


class Unloadable:
    def __init__(self, model: str):
        raise ModuleNotFoundError(f"No module named 'transformers' ({model})")

    def __call__(self, x: int) -> int:
        return x


def test_a_job_where_every_row_of_an_op_failed_has_failed(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    t["y"] = fg.op(Unloadable, init=dict(model="m"), retries=1)(t.x)
    t["z"] = fg.op(double)(t.x)
    j = p.run(t.y, t.z).wait()
    assert j.status == "failed"
    assert "every row of Unloadable (3 rows) failed" in j._error, j._error
    assert rows(p, "SELECT count(*) AS n FROM fg.errors WHERE job = ?", [j.id]) == [{"n": 3}]
    assert rows(p, "SELECT z FROM t ORDER BY _pos") == [{"z": 0}, {"z": 2}, {"z": 4}]


def two_children(x: int | None) -> Iterator[dict]:
    yield {"v": x}
    yield {"v": x}


def test_a_failed_cell_drops_its_row_only_for_its_readers(p):
    t = p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    t["f"] = fg.op(always_fails, retries=1)(t.x)
    of_x = p.table("of_x", fg.op(two_children)(t.x))
    of_f = p.table("of_f", fg.op(two_children, name="children_of_f")(t.f))
    j = p.run(t.f, of_x, of_f).wait()
    assert j.status == "failed" and "every row of always_fails" in j._error, j._error
    assert rows(p, "SELECT _id, f FROM t ORDER BY _pos") == [{"_id": "a", "f": None}, {"_id": "b", "f": None}]
    assert [r["v"] for r in rows(p, "SELECT v FROM of_x ORDER BY _pos")] == [1, 1, 2, 2]
    assert rows(p, "SELECT count(*) AS n FROM of_f") == [{"n": 0}]


def fails_from_1000(x: int) -> dict:
    if 1000 <= x < 2500:
        raise ValueError(f"bad clip {x}")
    return {"score": x % 7, "loud": x % 2 == 0}


def test_a_set_based_view_runs_after_many_failed_rows(p):
    # Many failed rows over many chunks, a column reading the failing one by field, and
    # set-based views over the table: they run once it is complete, and the job ends.
    t = p.table("t", [{"id": f"r{i:04d}", "x": i, "g": i % 3} for i in range(3000)])
    t["m"] = fg.op(fails_from_1000, retries=2)(t.x)
    t["s"] = fg.op(plus_one)(t.m.score)
    by_g = p.view("by_g", "SELECT g AS _id, count(*) AS n, count(m) AS ok FROM t GROUP BY g")
    loud = p.view("loud", "SELECT _id, s FROM t WHERE m['loud'] ORDER BY _id")
    j = p.run(t, by_g, loud).wait(300)
    assert j.status == "partial", j._error
    assert rows(p, "SELECT count(*) AS n FROM fg.errors WHERE job = ?", [j.id]) == [{"n": 1500}]
    assert rows(p, "SELECT sum(n) AS n, sum(ok) AS ok FROM by_g") == [{"n": 3000, "ok": 1500}]
    assert rows(p, "SELECT count(*) AS n, count(s) AS s FROM loud") == [{"n": 750, "s": 750}]
    assert {k: progress(j)["fails_from_1000"][k] for k in ("done", "failed")} == {
        "done": 1500,
        "failed": 1500,
    }


def slow_failure(x: int, started: str) -> int:
    with open(started, "a") as f:
        f.write(f"{x}\n")
    time.sleep(4)
    raise ValueError(f"slow failure {x}")


def test_cancel_takes_effect_while_failed_rows_wait_for_their_retries(p, tmp_path):
    # Each attempt takes 4 s, so a failed row waits at least 2 s before the next one: a
    # cancel must not wait for the attempts and backoffs left.
    started = tmp_path / "started"
    t = p.table("t", [{"id": f"r{i}", "x": i} for i in range(8)])
    t["y"] = fg.op(slow_failure, retries=5)(t.x, started=str(started))
    t["z"] = fg.op(double)(t.x)
    j = p.run(t.y, t.z)
    wait_for(lambda: started.exists() and started.read_text().count("\n") >= 2, 60, "attempts to start")
    asked = time.monotonic()
    j.cancel()
    assert j.wait(30).status == "cancelled"
    took = time.monotonic() - asked
    assert took < 3, f"cancel took {took:.1f} s"


def test_timeout_counts_as_a_failure(p):
    def slow(x: int) -> int:
        time.sleep(2)
        return x

    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(slow, timeout=0.1, retries=1)(t.x)
    j = p.run(t.y).wait()
    assert rows(p, "SELECT error_type FROM fg.errors WHERE job = ?", [j.id]) == [
        {"error_type": "TimeoutError"}
    ]


def hangs_on_5(x: int) -> int:
    if x == 5:
        time.sleep(30)
    return x


@pytest.mark.parametrize("count", [1, 2])
def test_a_hanging_row_holds_up_no_other_row(p, count):
    # Design 3.3: a retry waits its backoff without a worker process, so even one process
    # serves the other rows between the hanging row's attempts.
    t = p.table("t", [{"id": f"r{i:02d}", "x": i} for i in range(1, 11)])
    hang = fg.op(hangs_on_5, timeout=1, retries=2)
    t["y"] = hang(t.x)
    t["at"] = fg.op(stamp)(t.y)
    p.worker("w", ops=[hang], count=count)
    j = p.run(t.y, t.at).wait()
    assert j.status == "partial", j._error
    [failed] = rows(p, "SELECT attempts, time FROM fg.errors WHERE job = ? AND _id = 'r05'", [j.id])
    assert failed["attempts"] == 2
    got = rows(p, "SELECT x, at FROM t WHERE at IS NOT NULL ORDER BY x")
    assert [r["x"] for r in got] == [1, 2, 3, 4, 6, 7, 8, 9, 10]
    late = [r["x"] for r in got if r["at"] >= failed["time"].timestamp()]
    assert not late, f"rows {late} waited for the hanging row's attempts"


def expand_hangs_on_0(x: int) -> Iterator[dict]:
    if x == 0:
        time.sleep(30)
    yield {"val": x}


def test_slow_expand_parent_does_not_hold_back_other_parents(p):
    # Unordered 1->N expand splits per-parent pieces and drains ready ones out of order so a
    # slow/hanging parent never blocks other parents' downstream delivery or stalls Pace credits.
    t = p.table("parents", [{"id": f"p{i:02d}", "x": i} for i in range(10)])
    exp = fg.op(expand_hangs_on_0, timeout=1.5, retries=2)
    c = p.table("children", exp(t.x))
    c["at"] = fg.op(stamp)(c.val)
    p.worker("w", ops=[exp], count=2)
    j = p.run(c, c.at).wait()
    assert j.status == "partial", j._error
    [failed] = rows(p, "SELECT attempts, time FROM fg.errors WHERE job = ? AND _id = 'p00'", [j.id])
    assert failed["attempts"] == 2
    got = rows(p, "SELECT val, at FROM children WHERE at IS NOT NULL ORDER BY val")
    assert [r["val"] for r in got] == list(range(1, 10))
    late = [r["val"] for r in got if r["at"] >= failed["time"].timestamp()]
    assert not late, f"expand parents {late} waited behind slow parent p00"


def numbers(n: int) -> Iterator[dict]:
    for i in range(n):
        yield {"id": f"r{i}", "v": i}


def test_limit_caps_sources_and_full_run_reuses(p):
    src = p.table("src", fg.op(numbers)(n=50))
    src["d"] = fg.op(double)(src.v)
    j = p.run(src, src.d, limit=10).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT count(*) AS n FROM src") == [{"n": 10}]
    j2 = p.run(src, src.d).wait()
    assert rows(p, "SELECT count(*) AS n FROM src") == [{"n": 50}]
    assert progress(j2)["double"]["cached"] == 10
    assert progress(j2)["double"]["done"] == 40


def test_a_run_without_limit_never_reads_what_a_limited_run_left(p):
    # Design 3.9: the sample is never what a full run reads, and its cells are hits.
    src = p.table("src", fg.op(numbers)(n=50))
    src["d"] = fg.op(double)(src.v)
    train = p.view("train", "SELECT _id, d FROM src")
    assert p.run(src, src.d, limit=10).wait().status == "succeeded"
    with pytest.raises(ValueError, match=r"(?s)src: holds the sample of job .*p\.run\(src, train\)"):
        p.run(train)
    j = p.run(src, train).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT count(*) AS n, count(d) AS d FROM train") == [{"n": 50, "d": 50}]
    assert (progress(j)["double"]["cached"], progress(j)["double"]["done"]) == (10, 40)


def test_rerunning_a_limited_source_keeps_the_columns_it_computed(p):
    src = p.table("src", fg.op(numbers)(n=50))
    src["d"] = fg.op(double)(src.v)
    assert p.run(src, src.d, limit=10).wait().status == "succeeded"
    j = p.run(src).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT count(*) AS n, count(d) AS d FROM src") == [{"n": 50, "d": 50}]
    assert (progress(j)["double"]["cached"], progress(j)["double"]["done"]) == (10, 40)


def sum_of(d: Iterator[int]) -> int:
    return sum(d)


def test_a_call_reading_a_whole_sample_is_not_a_hit_of_the_full_run(p):
    src = p.table("src", fg.op(numbers)(n=50))
    src["d"] = fg.op(double)(src.v)
    s = fg.op(sum_of)(src.d)
    assert p.run(src, src.d, s, limit=10).wait().status == "succeeded"
    assert p.get(s) == sum(2 * i for i in range(10))
    assert p.run(src, src.d, s).wait().status == "succeeded"
    assert p.get(s) == sum(2 * i for i in range(50))


def test_reading_a_sample_a_script_does_not_define_is_an_error(p):
    src = p.table("src", fg.op(numbers)(n=50))
    src["d"] = fg.op(double)(src.v)
    assert p.run(src, src.d, limit=10).wait().status == "succeeded"
    q = fresh(p)
    train = q.view("train", "SELECT _id, d FROM src")
    with pytest.raises(
        Exception, match=r"src: holds the sample of job \S+ \(limit=\); this script does not define it"
    ):
        q.run(train)


def test_logs_are_captured_per_job(p):
    def talk(x: int) -> int:
        print(f"row {x}")
        return x

    t = p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    talk_op = fg.op(talk)
    t["y"] = talk_op(t.x)
    j = p.run(t.y).wait()
    assert sorted(j.logs()) == ["row 1", "row 2"]
    assert sorted(j.logs(op=talk_op)) == ["row 1", "row 2"]
    assert list(j.logs(op="other")) == []
    assert rows(p, "SELECT DISTINCT stream FROM fg.logs") == [{"stream": "stdout"}]


def warns(x: int) -> int:
    logging.getLogger("fg-test-lib").warning(f"warned {x}")
    return x


@pytest.mark.in_process("configures logging in this process")
def test_logging_output_is_captured_per_op(p):
    # Design 6 (`Log`): a handler set up before the run (`logging.basicConfig()`) writes to
    # the stream the worker wraps; its lines are the call's.
    handler = logging.StreamHandler(getattr(sys.stderr, "original", sys.stderr))
    logging.getLogger("fg-test-lib").addHandler(handler)
    try:
        t = p.table("t", [{"id": "a", "x": 1}])
        t["y"] = fg.op(warns)(t.x)
        j = p.run(t.y).wait()
        assert list(j.logs()) == ["warned 1"]
        assert rows(p, "SELECT stream FROM fg.logs WHERE job = ?", [j.id]) == [{"stream": "stderr"}]
    finally:
        logging.getLogger("fg-test-lib").removeHandler(handler)


def shout(x: int) -> int:
    print(f"shout {x}")
    return x


def echo(xs: Iterable[dict]) -> Iterator[dict]:
    for r in xs:
        print(f"echo {r['s']}")
        yield {"s": r["s"]}


def test_ops_sharing_a_process_keep_their_own_log_lines(p):
    # One process runs the per-row op's batches and, alongside, the generator call reading
    # their outputs: each fg.logs line carries the op that printed it.
    t = p.table("t", [{"id": f"r{i:03d}", "x": i} for i in range(300)])
    shout_op, echo_op = fg.op(shout), fg.op(echo)
    t["s"] = shout_op(t.x)
    out = p.table("echoed", echo_op(t))
    p.worker("one", ops=[shout_op, echo_op], count=1)
    j = p.run(t.s, out).wait()
    assert j.status == "succeeded", j._error
    got = rows(p, "SELECT op, line FROM fg.logs WHERE job = ?", [j.id])
    assert sorted(r["line"] for r in got) == sorted(
        [f"shout {i}" for i in range(300)] + [f"echo {i}" for i in range(300)]
    )
    assert [r for r in got if r["line"].split()[0] != r["op"]] == []


def test_a_process_worker_logs_what_is_written_to_its_file_descriptors(shared_cluster, monkeypatch):
    def raw(x: int) -> int:
        os.write(1, f"fd1 {x}\n".encode())
        os.write(2, f"fd2 {x}".encode())  # no newline: the call's end ends the line
        return x

    p = shared_cluster.project(monkeypatch)
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(raw)(t.x)
    j = p.run(t.y).wait()
    assert sorted(j.logs()) == ["fd1 1", "fd2 1"]
    assert rows(p, "SELECT stream FROM fg.logs ORDER BY line") == [{"stream": "stdout"}, {"stream": "stderr"}]


def test_fd_capture_marks_of_calls_at_once_arrive_in_any_order():
    # Two calls ending at once write their sync marks 2 then 1: the call waiting for mark 2
    # finds it seen, not overwritten by mark 1 (it would wait out its 5 s timeout).
    child = textwrap.dedent("""
        import os
        from fieldgraph.workers.worker import _FdCapture

        cap = _FdCapture()
        lines = []
        cap.push(lines)
        os.write(1, cap.MARK + b"2\\n" + cap.MARK + b"1\\nend\\n")
        with cap.cond:
            assert cap.cond.wait_for(lambda: ("stdout", "end") in lines, timeout=60)
            assert cap.seen[1] == 2, cap.seen
    """)
    subprocess.run([sys.executable, "-c", child], check=True, timeout=60)


def test_pin_and_attach(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    j = p.run(t.y).wait()
    j.pin()
    again = p.job(j.id)
    assert again.status == "succeeded"
    assert rows(p, "SELECT pinned FROM fg.jobs WHERE id = ?", [j.id]) == [{"pinned": True}]


def test_ops_and_recipes_are_recorded(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    j = p.run(t.y).wait()
    [op] = rows(
        p, "SELECT name, op_key, code_hash, reaches, defined_in_job FROM fg.ops WHERE name = 'double'"
    )
    assert op["defined_in_job"] == j.id
    assert [r.split("=")[0] for r in op["reaches"]] == [f"{__name__}.double"]
    assert rows(p, 'SELECT table_name, "column", op_key FROM fg.recipes') == [
        {"table_name": "t", "column": "y", "op_key": op["op_key"]}
    ]
    calls = rows(p, "SELECT op, status, rows_in FROM fg.calls WHERE job = ?", [j.id])
    assert calls == [{"op": "double", "status": "succeeded", "rows_in": 1}]


def shifted(x: int, seed: int) -> int:
    return x + seed


def test_ops_record_the_arguments_of_their_last_run(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    for seed in (1, 2):
        t["y"] = fg.op(shifted)(t.x, seed=seed)
        p.run(t.y).wait()
        assert rows(p, "SELECT args FROM fg.ops WHERE name = 'shifted'") == [{"args": f'["seed={seed}"]'}]


def count_rows(rows: Iterable[dict]) -> int:
    return sum(1 for _ in rows)


def plus(x: int, n: int) -> int:
    return x + n


def test_value_arguments_are_shown_as_references(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    u = p.table("u", [{"id": "b", "x": 2}])
    n = fg.op(count_rows)(t)
    u["y"] = fg.op(plus)(u.x, n)
    assert p.run(n, u.y).wait().status == "succeeded"
    [args] = rows(p, "SELECT args FROM fg.ops WHERE name = 'plus'")
    assert json.loads(args["args"]) == [f"n=Value({n._node.id})"]


def test_a_per_row_call_counts_its_rows_and_hits(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(10)])
    t["y"] = fg.op(double)(t.x)
    p.run(t.y).wait()
    u = p.table("u", [{"id": str(i), "x": i} for i in range(15)])
    u["y"] = fg.op(double)(u.x)
    j = p.run(u.y).wait()
    # One call per request to a worker; how rows are split into requests is speed only.
    calls = rows(
        p,
        "SELECT sum(rows_in) AS rows_in, sum(rows_out) AS rows_out, sum(rows_cached) AS rows_cached "
        "FROM fg.calls WHERE job = ?",
        [j.id],
    )
    assert calls == [{"rows_in": 15, "rows_out": 15, "rows_cached": 10}]


def split3(x: int) -> Iterator[dict]:
    for i in range(3):
        yield {"id": f"{x}-{i}", "v": i}


def test_a_1_to_n_op_has_one_call_per_parent_row(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(4)])
    kids = p.table("kids", fg.op(split3)(t.x))
    j = p.run(kids).wait()
    calls = rows(p, "SELECT status, rows_in, rows_out, partition FROM fg.calls WHERE job = ?", [j.id])
    assert len(calls) == 4 and {(c["status"], c["rows_in"], c["rows_out"]) for c in calls} == {
        ("succeeded", 1, 3)
    }
    assert len({c["partition"] for c in calls}) > 1, "each parent's call is in its row's partition"


def test_a_source_is_one_call(p):
    src = p.table("src", fg.op(numbers)(n=5))
    j = p.run(src).wait()
    calls = rows(p, "SELECT op, status, rows_out FROM fg.calls WHERE job = ?", [j.id])
    assert calls == [{"op": "numbers", "status": "succeeded", "rows_out": 5}]


def test_an_unchanged_rerun_adds_one_call_per_op_of_every_shape(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(4)])
    kids = p.table("kids", fg.op(split3)(t.x))
    src = p.table("src", fg.op(numbers)(n=5))
    out = p.table("out", fg.op(six_rows)(t))
    n = fg.op(count_rows)(t)
    targets = (kids, src, out, n)
    query = (
        "SELECT op, call_key, rows_in, rows_out, rows_cached FROM fg.calls "
        "WHERE job = ? AND op <> 'split3' ORDER BY op"
    )
    first = rows(p, query, [p.run(*targets).wait().id])
    j = p.run(*targets).wait()
    # A call that hits is one row with its call key.
    assert rows(p, query, [j.id]) == [{**c, "rows_in": 0, "rows_cached": 1} for c in first]
    assert [r["op"] for r in first] == ["count_rows", "numbers", "six_rows"]
    # A 1→N op whose parents are all covered reads none of them: it adds no call.
    hits = "SELECT call_key FROM fg.calls WHERE job = ? AND op = 'split3'"
    assert rows(p, hits, [j.id]) == []


def test_refreshing_an_op_the_job_does_not_run_is_an_error(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    other = fg.op(plus_one)
    t["z"] = other(t.x)
    with pytest.raises(Exception, match="plus_one"):
        p.run(t.y, refresh=[other])
    assert rows(p, "SELECT count(*) AS n FROM fg.jobs") == [{"n": 0}]


def test_refreshing_an_unstored_op_the_job_does_not_reach_is_an_error(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    unstored = fg.op(plus_one)
    t["w"] = fg.op(add)(unstored(t.x), k=10)  # an unnamed output is not stored
    with pytest.raises(Exception, match="plus_one"):
        p.run(t.y, refresh=[unstored])
    assert rows(p, "SELECT count(*) AS n FROM fg.jobs") == [{"n": 0}]
    assert p.run(t.w, refresh=[unstored]).wait().status == "succeeded", "t.w reads it"
    assert rows(p, "SELECT w FROM t") == [{"w": 12}]


def test_changing_a_recipe_hides_stale_cells(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    p.run(t.y).wait()
    t["y"] = fg.op(plus_one)(t.x)
    t["z"] = fg.op(double)(t.x)
    p.run(t.z).wait()
    assert rows(p, "SELECT y, z FROM t") == [{"y": None, "z": 2}], "y was computed under the old recipe"
    p.run(t.y).wait()
    assert rows(p, "SELECT y FROM t") == [{"y": 2}]


def test_deleting_a_recipe(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    p.run(t.y).wait()
    del t["y"]
    assert list(rows(p, "SELECT * FROM t")[0]) == ["_id", "id", "x"]


def test_definition_time_errors():
    def gen(x: int) -> Iterator[int]:
        yield x

    def stream(xs: Iterator[int]) -> int:
        return sum(xs)

    def unannotated(x, state):
        yield x

    with pytest.raises(ValueError, match="batch="):
        fg.op(gen, batch=fg.Batch())
    with pytest.raises(ValueError, match="batch="):
        fg.op(stream, batch=fg.Batch())
    with pytest.raises(ValueError, match="by="):
        fg.op(double, by="k")
    with pytest.raises(ValueError, match="annotation"):
        fg.op(unannotated, resume="state")
    a = fg.op(gen, name="dup")
    with pytest.raises(ValueError, match="distinct name"):
        fg.op(gen, name="dup", key=None)
    assert a.name == "dup"


def test_two_ops_with_one_name_in_a_run(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double, name="same")(t.x)
    t["z"] = fg.op(plus_one, name="same")(t.x)
    with pytest.raises(ValueError, match="distinct name"):
        p.run(t.y, t.z)


def test_recipe_conflict_between_running_jobs(p, module, tmp_path):
    m = module(
        """
        import os, time

        def wait_gate(x: int, gate: str) -> int:
            deadline = time.monotonic() + 60
            while not os.path.exists(gate) and time.monotonic() < deadline:
                time.sleep(0.01)
            return x
        """
    )
    gate = tmp_path / "gate"
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(m.wait_gate)(t.x, gate=str(gate))
    j = p.run(t.y)
    t["y"] = fg.op(double)(t.x)
    with pytest.raises(fg.RecipeConflict):
        p.run(t.y)
    gate.touch()
    assert j.wait(60).status == "succeeded"


def opened(x: int, gate: str) -> int:
    """Returns once the file `gate` exists, as a worker in any process sees it."""
    wait_for(lambda: pathlib.Path(gate).exists(), 60, "the gate file")
    return x


def test_cancel(p, tmp_path):
    gate = tmp_path / "gate"
    src = p.table("src", fg.op(numbers, name="nums")(n=3000))
    src["y"] = fg.op(opened)(src.v, gate=str(gate))
    j = p.run(src, src.y)
    j.cancel()
    wait_for(lambda: j.status != "running", 30, "the job to end")
    gate.touch()
    assert j.wait(30).status == "cancelled"


@pytest.mark.in_process("breaks the store of a test-mode project")
def test_a_job_whose_code_cannot_be_stored_is_not_left_running(tmp_path):
    store = tmp_path / "store"
    p = fg.project(f"t{uuid.uuid4().hex[:8]}", store=str(store))
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    # A file where the blob store goes: the job's code bundle cannot be stored.
    shutil.rmtree(store / "blobs.lance", ignore_errors=True)
    (store / "blobs.lance").write_text("in the way")
    with pytest.raises(Exception, match="blobs.lance"):
        p.run(t.y)
    assert rows(p, "SELECT id FROM fg.jobs WHERE status IN ('queued', 'running')") == []
    [err] = rows(p, "SELECT message FROM fg.errors")
    assert "storing the job's code" in err["message"]


@pytest.mark.in_process("breaks the store of a test-mode project")
def test_a_job_whose_end_cannot_be_recorded_fails_and_wait_says_so(tmp_path):
    store, gate = tmp_path / "store", tmp_path / "gate"
    p = fg.project(f"t{uuid.uuid4().hex[:8]}", store=str(store))
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(opened)(t.x, gate=str(gate))
    j = p.run(t.y)
    # A directory where the job's end tags its output `t` makes that tag fail.
    tag = store / "tables" / "t.lance" / "_refs" / "tags" / f"{j.id}.json"
    tag.unlink(missing_ok=True)
    (tag / "in-the-way").mkdir(parents=True)
    gate.touch()
    assert j.wait(60).status == "failed"
    [err] = rows(p, "SELECT message FROM fg.errors WHERE job = ?", [j.id])
    assert "recording the job's outputs" in err["message"]


def test_wait_on_a_finished_job_returns_at_once(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    j = p.run(t.y)
    deadline = time.monotonic() + 60
    while j.status in ("queued", "running"):
        assert time.monotonic() < deadline
        time.sleep(0.02)
    start = time.monotonic()
    assert j.wait(30).status == "succeeded"
    assert time.monotonic() - start < 5


def test_progress_reports_per_op(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(4)])
    t["y"] = fg.op(double)(t.x)
    j = p.run(t.y).wait()
    pr = progress(j)["double"]
    assert (pr["rows_in"], pr["done"], pr["cached"], pr["pending"], pr["failed"]) == (4, 4, 0, 0, 0)
    assert p._runtime.progress(j.id)


def endless() -> Iterator[dict]:
    i = 0
    while True:
        yield {"id": f"r{i}"}
        i += 1
        time.sleep(0.2)


def test_progress_of_a_running_source(p):
    j = p.run(p.table("src", fg.op(endless)()), follow=True)
    assert "endless" in progress(j), "every listed op has a row from the start"
    deadline = time.monotonic() + 60
    while not progress(j).get("endless", {}).get("done"):
        assert time.monotonic() < deadline and j.status in ("queued", "running"), j._error
        time.sleep(0.05)
    start = time.monotonic()
    assert j.wait(0.5).status == "running" and time.monotonic() - start < 1.5
    j.cancel()
    assert j.wait(30).status == "cancelled"


def fg_wait(p, job, *args):
    """`fg wait` for a job of `p`, in its mode: its exit code and JSON line."""
    where = ["--cluster", p._cluster] if p._cluster else ["--store", p._runtime.store_uri]
    cmd = [str(FG), "wait", job, *where, "--project", p.name, *args]
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
    return out.returncode, json.loads(out.stdout)


def test_fg_wait_waits_for_a_job_to_end_and_exits_with_its_outcome(p):
    j = p.run(p.table("src", fg.op(endless)()), follow=True)
    code, v = fg_wait(p, j.id, "--timeout", "0.3")
    assert (code, v["status"]) == (2, "running"), v
    j.cancel()
    code, v = fg_wait(p, j.id, "--timeout", "30")
    assert (code, v["job"], v["status"]) == (1, j.id, "cancelled"), v
    t = p.table("t", [{"id": "a", "x": 1}])
    t["d"] = fg.op(double)(t.x)
    ok = p.run(t.d)
    assert fg_wait(p, ok.id)[0] == 0
    assert ok.wait().status == "succeeded"
    t2 = p.table("t2", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    t2["y"] = fg.op(fails_on_odd, retries=1)(t2.x)
    code, v = fg_wait(p, p.run(t2.y).id)
    assert (code, v["status"]) == (3, "partial"), v


def slow(x: int) -> int:
    time.sleep(0.05)
    return x


def test_progress_shows_rows_pending_while_they_compute(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(60)])
    t["y"] = fg.op(slow)(t.x)
    j = p.run(t.y)
    deadline = time.monotonic() + 60
    while not progress(j).get("slow", {}).get("pending"):
        assert time.monotonic() < deadline and j.status in ("queued", "running"), j.status
        time.sleep(0.02)
    assert progress(j.wait())["slow"]["done"] == 60


def gated(x: int, gate: str) -> int:
    """Returns once the test releases its lock on `gate`."""
    import fcntl

    with open(gate) as f:
        fcntl.flock(f, fcntl.LOCK_SH)
    return x


def test_fg_edges_show_the_rows_an_op_has_queued_while_it_runs(p, tmp_path):
    import fcntl

    gate = tmp_path / "gate"
    gate.write_text("")
    t = p.table("t", [{"id": str(i), "x": i} for i in range(20)])
    t["y"] = fg.op(gated)(t.x, gate=str(gate))
    with open(gate) as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        j = p.run(t.y)
        query = "SELECT rows_in, queued FROM fg.edges WHERE job = ? AND op = 'gated'"
        [live] = wait_for(lambda: [r for r in rows(p, query, [j.id]) if r["queued"]], what="queued rows")
        assert 0 < live["queued"] <= live["rows_in"] <= 20 and j.status == "running"
        fcntl.flock(held, fcntl.LOCK_UN)
    assert j.wait(60).status == "succeeded", j._error
    assert rows(p, query, [j.id]) == [{"rows_in": 20, "queued": 0}]


def test_rows_whose_input_cell_failed_are_failed_downstream_not_queued(p):
    t = p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    t["y"] = fg.op(always_fails, retries=1)(t.x)
    t["z"] = fg.op(plus_one)(t.y)
    j = p.run(t.y, t.z).wait()
    assert counts_add_up(j)["plus_one"]["failed"] == 2
    query = "SELECT rows_in, queued FROM fg.edges WHERE job = ? AND op = 'plus_one'"
    assert rows(p, query, [j.id]) == [{"rows_in": 2, "queued": 0}]


def loud_failure(x: int) -> int:
    print(f"failing {x}")
    raise ValueError(f"bad row {x}")


def test_calls_errors_and_logs_show_while_nothing_commits(p, tmp_path):
    import fcntl

    gate = tmp_path / "gate"
    gate.write_text("")
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    t["y"] = fg.op(loud_failure, retries=1)(t.x)
    # Another table's stage holds the job open; a worker of its own leaves loud_failure one.
    u = p.table("u", [{"id": str(i), "x": i} for i in range(3)])
    held_op = fg.op(gated)
    p.worker("held", ops=[held_op])
    u["z"] = held_op(u.x, gate=str(gate))
    with open(gate) as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        j = p.run(t.y, u.z)
        for table in ("fg.calls", "fg.errors", "fg.logs"):
            n = "sum(rows_in)" if table == "fg.calls" else "count(*)"
            query = f"SELECT {n} AS n FROM {table} WHERE job = ? AND op = 'loud_failure'"
            wait_for(
                lambda q=query: (rows(p, q, [j.id])[0]["n"] or 0) >= 3, what=f"{table} of the running job"
            )
        assert j.status == "running"
        fcntl.flock(held, fcntl.LOCK_UN)
    assert j.wait(60).status == "failed", j._error


def six_rows(rows: Iterable[dict]) -> Iterator[dict]:
    for i in range(6):
        yield {"id": str(i)}


def test_progress_of_a_streaming_call_counts_rows_done_and_cached_alike(p):
    t = p.table("t", [{"id": "a"}])
    out = p.table("out", fg.op(six_rows)(t))
    first = progress(p.run(out).wait())["six_rows"]
    again = progress(p.run(out).wait())["six_rows"]
    assert (first["done"], first["cached"]) == (again["cached"], again["done"]) == (6, 0)


def total(xs: Iterable[dict]) -> Iterator[int]:
    s = 0
    for row in xs:
        s += row["d"]
        yield s


def counts_add_up(job):
    pr = progress(job)
    for op, r in pr.items():
        assert r["pending"] == 0, (op, r)
        assert r["rows_in"] == r["done"] + r["cached"] + r["failed"], (op, r)
    return pr


def test_progress_counts_add_up_for_views_and_calls(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(5)])
    t["d"] = fg.op(double)(t.x)
    big = p.view("big", "SELECT _id, d FROM t WHERE x > 1")
    run = fg.op(total)(big)
    targets = (t, t.d, big, run)
    counts_add_up(p.run(*targets).wait())
    pr = counts_add_up(p.run(*targets).wait())
    assert (pr["big"]["rows_in"], pr["big"]["cached"]) == (5, 5)
    t.append([{"id": "5", "x": 10}, {"id": "6", "x": 11}])
    pr = counts_add_up(p.run(*targets).wait())
    assert (pr["double"]["done"], pr["double"]["cached"]) == (2, 5)
    assert (pr["big"]["rows_in"], pr["big"]["done"], pr["big"]["cached"]) == (7, 2, 5)


def test_jobs_of_a_killed_test_mode_client_end_failed(tmp_path):
    store, started = tmp_path / "store", tmp_path / "started"
    client = textwrap.dedent(f"""
        import pathlib, time
        import fieldgraph as fg

        def hang(x: int) -> int:
            pathlib.Path({str(started)!r}).write_text("1")
            time.sleep(600)
            return x

        p = fg.project("killed", store={str(store)!r})
        t = p.table("t", [{{"id": "a", "x": 1}}])
        t["y"] = fg.op(hang)(t.x)
        p.run(t.y).wait()
    """)
    proc = subprocess.Popen([sys.executable, "-c", client])
    deadline = time.monotonic() + 120
    while not started.exists():
        assert proc.poll() is None and time.monotonic() < deadline, "the job never started"
        time.sleep(0.05)
    os.kill(proc.pid, signal.SIGKILL)
    proc.wait()
    p = fg.project("killed", store=str(store))
    [job] = rows(p, "SELECT id, status FROM fg.jobs")
    assert job["status"] == "failed"
    [err] = rows(p, "SELECT error_type, message FROM fg.errors WHERE job = ?", [job["id"]])
    assert err["error_type"] == "ClientDied"
    assert "exited" in err["message"]


def test_progress_of_a_job_reads_the_same_from_another_process(tmp_path):
    store = tmp_path / "store"
    client = textwrap.dedent(f"""
        import json
        import fieldgraph as fg

        def double(x: int) -> int:
            return 2 * x

        p = fg.project("other", store={str(store)!r})
        t = p.table("t", [{{"id": str(i), "x": i}} for i in range(4)])
        t["y"] = fg.op(double)(t.x)
        j = p.run(t.y).wait()
        print(json.dumps([j.id, j.progress().to_pylist()]))
    """)
    out = subprocess.run([sys.executable, "-c", client], capture_output=True, text=True, check=True)
    job_id, there = json.loads(out.stdout.strip().splitlines()[-1])
    p = fg.project("other", store=str(store))
    assert there and p.job(job_id).progress().to_pylist() == there


def _project_behind(monkeypatch, delay):
    """A test-mode project on S3 behind a proxy that delays each request by `delay` s."""
    proxy = StoreProxy(os.environ["AWS_ENDPOINT_URL"])
    monkeypatch.setenv("AWS_ENDPOINT_URL", proxy.url)
    name = f"t{uuid.uuid4().hex[:8]}"
    p = fg.project(name, store=f"s3://fgblobs/{name}")
    proxy.delay = delay
    return proxy, p


def test_a_job_tags_the_versions_of_its_inputs_all_at_once(monkeypatch, s3_store):
    proxy, p = _project_behind(monkeypatch, 0)
    p.table("a", [{"id": str(i), "x": i} for i in range(4)])
    p.table("b", [{"id": str(i), "y": i} for i in range(4)])
    v = p.view("v", "SELECT a._id, a.x + b.y AS s FROM a JOIN b ON a._id = b._id")
    proxy.delay = 0.05
    since = len(proxy.requests)
    job = p.run(v).wait(120)
    assert job.status == "succeeded", job._error
    wait_for(
        lambda: proxy.count("PUT", rf"/tables/[ab]\.lance/_refs/tags/{job.id}\.json", since) == 2,
        what="both input tags",
    )
    assert proxy.peak(r"/tables/[ab]\.lance/_refs/tags/") >= 2, "one input after another"
    proxy.close()


def test_a_job_commits_its_rows_with_their_cache_entries_and_tags_them_once(monkeypatch, s3_store):
    proxy, p = _project_behind(monkeypatch, 0)
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(8)])
    t["d"] = fg.op(double)(t.x)
    proxy.delay = 0.05
    since = len(proxy.requests)
    job = p.run(t.d).wait(120)
    assert job.status == "succeeded", job._error
    assert p.get(t.d) == [2 * i for i in range(8)]
    job_reqs = proxy.requests[since:]
    cache_done = min(
        b for m, path, a, b in job_reqs if m == "PUT" and "/cache/double.lance/_versions/" in path
    )
    rows_start = min(a for m, path, a, b in job_reqs if m == "PUT" and "/tables/nums.lance/data/" in path)
    assert rows_start < cache_done, "the rows waited for the cache entries' commit"
    tag = r"/tables/nums\.lance/_refs/tags/"
    asks = sum(proxy.count(m, tag, since) for m in ("HEAD", "GET"))
    assert asks <= 4, f"{asks} reads of the job's tag"
    proxy.close()


SHOUT = """
def shout(text: str) -> str:
    return text.upper() + "{bang}"
"""


def fresh(p):
    """Another `Project` of the same project, as a new script opens it."""
    if p._cluster is not None:
        return fg.project(p.name, cluster=p._cluster)
    return fg.project(p.name, store=p._runtime.store_uri)


def test_a_new_script_runs_a_stored_column_without_declaring_it(p, module):
    m = module(SHOUT.format(bang="!"))
    t = p.table("t", [{"id": "a", "text": "hi"}])
    t["loud"] = fg.op(m.shout)(t.text)
    assert p.run(t.loud).wait().status == "succeeded"

    q = fresh(p)
    clips = q.table("t")
    clips.append([{"id": "b", "text": "yo"}])
    j = q.run(clips.loud).wait()
    assert j.status == "succeeded", j._error
    assert rows(q, "SELECT _id, loud FROM t ORDER BY _pos") == [
        {"_id": "a", "loud": "HI!"},
        {"_id": "b", "loud": "YO!"},
    ]
    assert (progress(j)["shout"]["done"], progress(j)["shout"]["cached"]) == (1, 1)

    module(SHOUT.format(bang="?"))
    with pytest.raises(
        ValueError, match=r"t\.loud: op 'shout' changed since job \S+ computed it \(up to 2 rows\)"
    ):
        fresh(p).run(fresh(p).table("t").loud)
    with pytest.raises(ValueError, match="not a computed column"):
        fresh(p).run(fresh(p).table("t").text)


def test_a_new_script_runs_the_stored_columns_of_a_listed_table(p, module):
    m = module(SHOUT.format(bang="!"))
    t = p.table("t", [{"id": "a", "text": "hi"}])
    t["loud"] = fg.op(m.shout)(t.text)
    t["n"] = fg.op(double_len)(t.text)
    words = p.table("words", fg.op(split, key=None)(t.text))
    words["n"] = fg.op(double_len)(words.w)
    assert p.run(t, words).wait().status == "succeeded"

    q = fresh(p)
    clips = q.table("t")
    clips.append([{"id": "b", "text": "yo"}])
    j = q.run(clips).wait()
    assert j.status == "succeeded", j._error
    assert rows(q, "SELECT _id, loud, n FROM t ORDER BY _pos") == [
        {"_id": "a", "loud": "HI!", "n": 4},
        {"_id": "b", "loud": "YO!", "n": 4},
    ]
    assert (progress(j)["shout"]["done"], progress(j)["shout"]["cached"]) == (1, 1)
    j = q.run(q.table("words")).wait()
    assert j.status == "succeeded", j._error
    assert set(progress(j)) == {"double_len"}, "a reopened op output keeps its rows as committed"

    module(SHOUT.format(bang="?"))
    with pytest.raises(
        ValueError, match=r"t\.loud: op 'shout' changed since job \S+ computed it \(up to 2 rows\)"
    ):
        fresh(p).run(fresh(p).table("t"))


def test_a_new_script_runs_two_stored_columns_of_one_table(p, module):
    m = module(SHOUT.format(bang="!"))
    t = p.table("t", [{"id": "a", "text": "hi"}])
    t["loud"] = fg.op(m.shout)(t.text)
    assert p.run(t.loud).wait().status == "succeeded"
    t["n"] = fg.op(double_len)(t.text)
    assert p.run(t.n).wait().status == "succeeded"

    q = fresh(p)
    clips = q.table("t")
    clips.append([{"id": "b", "text": "yo!"}])
    j = q.run(clips.loud, clips.n).wait()
    assert j.status == "succeeded", j._error
    assert rows(q, "SELECT _id, loud, n FROM t ORDER BY _pos") == [
        {"_id": "a", "loud": "HI!", "n": 4},
        {"_id": "b", "loud": "YO!!", "n": 6},
    ]
    assert (progress(j)["shout"]["done"], progress(j)["double_len"]["done"]) == (1, 1)


COUNT_LE = """
def count_le(x: int, refs) -> int:
    return sum(1 for r in refs if r["v"] <= x)
"""


def test_an_editable_table_a_reopened_definition_reads_is_an_editable_root(p, module):
    """A stored recipe's argument that another script defined is read as the editable table
    it is: in full for each row, as where it is defined."""
    refs = p.table("refs", [{"id": str(i), "v": i} for i in range(3)])
    m = module(COUNT_LE)
    nums = p.table("nums", [{"id": "a", "x": 10}])
    nums["c"] = fg.op(m.count_le, stream=["refs"])(nums.x, refs)
    assert p.run(nums.c).wait().status == "succeeded"
    with pytest.raises(ValueError, match='op "count_le" waits for complete input'):
        p.run(nums.c, follow=True)

    q = fresh(p)
    with pytest.raises(ValueError, match='op "count_le" waits for complete input'):
        q.run(q.table("nums").c, follow=True)


def test_a_script_in_another_process_and_directory_runs_a_stored_column(tmp_path):
    proj, other, store = tmp_path / "proj", tmp_path / "other", tmp_path / "store"
    proj.mkdir()
    other.mkdir()
    (proj / "pyproject.toml").write_text('[project]\nname = "proj"\nversion = "0"\n')
    (proj / "lib.py").write_text(SHOUT.format(bang="!"))
    (proj / "a.py").write_text(
        "import sys\nimport fieldgraph as fg\nfrom lib import shout\n"
        "p = fg.project('demo', store=sys.argv[1])\n"
        "t = p.table('t', [{'id': 'a', 'text': 'hi'}])\n"
        "t['loud'] = fg.op(shout)(t.text)\n"
        "assert p.run(t.loud).wait().status == 'succeeded'\n"
    )
    (other / "b.py").write_text(
        "import sys\nimport fieldgraph as fg\n"
        "p = fg.project('demo', store=sys.argv[1])\n"
        "t = p.table('t')\n"
        "t.append([{'id': 'b', 'text': 'yo'}])\n"
        "j = p.run(t.loud).wait()\n"
        "assert j.status == 'succeeded', j._error\n"
        "print(p.sql('SELECT loud FROM t ORDER BY _pos').to_pylist())\n"
    )
    run = lambda d, script: subprocess.run(  # noqa: E731
        [sys.executable, script, str(store)], cwd=d, capture_output=True, text=True, timeout=120
    )
    a = run(proj, "a.py")
    assert a.returncode == 0, a.stderr
    b = run(other, "b.py")
    assert b.returncode == 0, b.stderr
    assert b.stdout.strip() == "[{'loud': 'HI!'}, {'loud': 'YO!'}]"


def split(text: str) -> Iterator[dict]:
    for w in text.split():
        yield {"w": w}


def double_len(text: str) -> int:
    return 2 * len(text)


def test_reopening_an_op_output_and_a_view_by_name_keeps_their_definitions(p):
    t = p.table("t", [{"id": "a", "text": "x y"}])
    words = p.table("words", fg.op(split, key=None)(t.text))
    v = p.view("big", "SELECT _id, text FROM t", doc="All texts.")
    assert p.run(words, v).wait().status == "succeeded"
    before = rows(p, "SELECT name, kind, op FROM fg.tables ORDER BY name")

    q = fresh(p)
    w, b = q.table("words"), q.table("big")
    w["n"] = fg.op(double_len)(w.w)
    b["m"] = fg.op(double_len)(b.text)
    j = q.run(w.n, b.m).wait()
    assert j.status == "succeeded", j._error
    assert rows(q, "SELECT name, kind, op FROM fg.tables ORDER BY name") == before
    assert {r["name"]: r["current"] for r in rows(q, "SELECT name, current FROM fg.ops")}["split"]


def slow_len(w: str) -> int:
    time.sleep(0.01)
    return len(w)


def test_calls_and_edges_say_where_a_job_spent_its_time(p):
    docs = p.table("docs", [{"id": str(i), "text": "a bb ccc dddd eeeee"} for i in range(20)])
    ws = p.table("words", fg.op(split, key=None)(docs.text))
    ws["n"] = fg.op(slow_len)(ws.w)
    j = p.run(ws, ws.n).wait()
    assert j.status == "succeeded", j._error
    query = (
        "SELECT sum(worker_s) AS worker, sum(wait_s) AS wait, sum(transfer_s) AS transfer, "
        "sum(blob_s) AS blob, min(bytes_in) AS bytes_in, min(bytes_out) AS bytes_out "
        "FROM fg.calls WHERE job = ? AND op = 'slow_len'"
    )
    [c] = rows(p, query, [j.id])
    assert c["worker"] >= 100 * 0.01, "the worker's seconds hold the function's"
    assert c["wait"] > 0, "chunks queue for the op's one worker process"
    assert c["blob"] >= 0 and c["bytes_in"] > 0 and c["bytes_out"] > 0
    assert c["transfer"] > 0 if p._cluster else c["transfer"] == 0, "test mode calls the worker directly"
    [split_calls] = rows(
        p, "SELECT count(worker_s) AS timed FROM fg.calls WHERE job = ? AND op = 'split'", [j.id]
    )
    assert split_calls == {"timed": 0}, "only per-row calls are split"
    waited = {
        r["op"]: r
        for r in rows(p, "SELECT op, starved_s, saturated_s, blocked_s FROM fg.edges WHERE job = ?", [j.id])
    }
    assert waited["slow_len"]["saturated_s"] > waited["slow_len"]["starved_s"], "its own worker limits it"
    assert waited["split"]["blocked_s"] >= 0 and waited["split"]["saturated_s"] == 0


def fit(rows: Iterable[dict], lr: float, optimizer: str, config: dict) -> Iterator[dict]:
    for r in rows:
        yield {"id": str(r["x"]), "loss": r["x"] * lr}
    return {"lr": lr}


def score(x: int, model: dict) -> float:
    return x * model["lr"]


def test_fg_calls_args_hold_each_calls_arguments(p):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(1, 4)])
    u = p.table("u", [{"id": "a", "x": 1}])
    runs = []
    for lr in (0.1, 0.01):
        run = fg.op(fit, name="fit")(t, lr=lr, optimizer="adam", config={"layers": 2, "lr": lr})
        runs.append(p.table(f"metrics_{lr}".replace(".", "_"), run))
        u[f"s_{lr}".replace(".", "_")] = fg.op(score)(u.x, model=run.result)
    j = p.run(*runs, u).wait()
    assert j.status == "succeeded", j._error
    best = rows(
        p,
        "SELECT c.args['lr'] AS lr, min(m.loss) AS best FROM metrics_0_1 m JOIN fg.calls c ON m._call = c.id "
        "GROUP BY c.args['lr']",
    )
    assert best == [{"lr": "0.1", "best": 0.1}]
    fits = rows(
        p,
        "SELECT id, args['lr'] AS lr, args['optimizer'] AS opt, args['config'] AS config, args['rows'] AS rows "
        "FROM fg.calls WHERE op = 'fit' ORDER BY args['lr']",
    )
    assert [(f["lr"], f["opt"], f["config"], f["rows"]) for f in fits] == [
        ("0.01", "adam", "{'layers': 2, 'lr': 0.01}", "t"),
        ("0.1", "adam", "{'layers': 2, 'lr': 0.1}", "t"),
    ]
    scored = rows(
        p,
        "SELECT s.args['x'] AS x, f.args['lr'] AS lr FROM fg.calls s JOIN fg.calls f ON s.args['model'] = f.id "
        "WHERE s.op = 'score' ORDER BY lr",
    )
    assert scored == [{"x": "u.x", "lr": "0.01"}, {"x": "u.x", "lr": "0.1"}]
