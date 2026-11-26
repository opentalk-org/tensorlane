"""New tests of spec §12 (known bugs and invariants → rules): view `_id` checks, retries,
follow jobs over system tables, `_id` checks across nodes and jobs, publish fencing and
draining, recovery after coordinator restarts and lost catalog rows, coverage, routing,
job tags, client uploads, commits and hit-only records."""

import json
import os
import pathlib
import re
import signal
import sqlite3
import threading
import time
from collections.abc import Iterator

import pytest

import fieldgraph as fg
from conftest import Cluster, fg_cli, progress, rows, stored_blobs, wait_for
from fieldgraph import _native

# ── helpers (copied from the cluster tests, which keep their own) ──────────────


@pytest.fixture
def counter(tmp_path):
    """Execution counter: user code appends one JSON line per real computation."""
    path = tmp_path / "ec.jsonl"
    path.touch()

    def read():
        return [json.loads(ln) for ln in path.read_text().splitlines()]

    read.path = str(path)
    return read


def root(c, p) -> pathlib.Path:
    """Project `p`'s store root on cluster `c`."""
    return pathlib.Path(c.store) / "local" / p.name


def catalog(c, p, sql, params=()):
    """Rows of project `p` in the coordinator's SQLite catalog; the query's first `?` is the
    project (as `tests/test_partitions.py` `catalog`)."""
    with sqlite3.connect(root(c, p) / "_catalog.sqlite") as conn:
        return conn.execute(sql, [f"local.{p.name}", *params]).fetchall()


def partition_of(row_id: str, count: int = 1024) -> int:
    """The partition of a root `_id` in row mode (spec 6.30)."""
    h = bytes.fromhex(_native.hash_bytes(row_id.encode()))
    return int.from_bytes(h[:8], "little") % 65536 % count


def node_ids(p) -> dict[str, str]:
    """host → node id of the live nodes."""
    return {r["host"]: r["id"] for r in rows(p, "SELECT id, host FROM fg.nodes WHERE alive")}


def lease_rows(c, p, job):
    """(generation, node, sets, status) of each catalog `leases` row of `job` (spec 5.51)."""
    return [
        (g, node, json.loads(sets), status)
        for g, node, sets, status in catalog(
            c,
            p,
            "SELECT generation, node, sets, status FROM leases WHERE project = ? AND job = ? ORDER BY generation",
            [job],
        )
    ]


def cluster_ops(module, ec, slow_host="", delay=0.0):
    return module(
        f"""
        import json, os, time
        from dataclasses import dataclass
        from typing import Iterable, Iterator

        def note(**kv):
            with open({ec!r}, "a") as f:
                f.write(json.dumps({{**kv, "host": os.environ.get("FG_HOST_ID"), "t": time.time()}}) + "\\n")

        def double(x: int) -> int:
            note(op="double", x=x)
            if os.environ.get("FG_HOST_ID") == {slow_host!r}:
                time.sleep({delay})
            return 2 * x

        def triple(d: int) -> int:
            note(op="triple", x=d)
            return 3 * d

        def parts(text: str) -> Iterator[dict]:
            note(op="parts", x=text)
            if os.environ.get("FG_HOST_ID") == {slow_host!r}:
                time.sleep({delay})
            for i, w in enumerate(text.split()):
                yield {{"w": w, "n": i}}

        def length(w: str) -> int:
            note(op="length", x=w)
            return len(w)

        def fan(x: int, shared: str) -> Iterator[dict]:
            note(op="fan", x=x)
            yield {{"id": "same" if str(x) in shared.split(",") else f"u{{x}}", "x": x}}

        @dataclass
        class State:
            step: int

        def train(rows: Iterable[dict], state: State) -> Iterator[State]:
            note(op="train", start=state.step)
            step = state.step
            for r in rows:
                step += 1
                time.sleep(0.05)
                if step % 5 == 0:
                    yield State(step)
        """
    )


def double(x: int) -> int:
    return 2 * x


def length(w: str) -> int:
    return len(w)


# ── views and retries (§12 rows "view `_id` uniqueness", FRI 2, 32) ─────────────


def words_of(text: str) -> Iterator[dict]:
    for i, w in enumerate(text.split()):
        yield {"w": w, "n": i}


def test_a_streaming_view_with_a_repeated_id_from_two_arms_fails_naming_it(p):
    """§12 "view `_id` uniqueness" (kept rule, interfaces §9.7): a view whose rows repeat an
    `_id` is refused naming it; a view running in the job over inputs written in the job
    checks what the view stage itself computed from (the ended live log of each input)."""
    first = p.table("first", [{"id": "a", "text": "alpha shared"}])
    second = p.table("second", [{"id": "a", "text": "beta shared"}])
    left = p.table("left_words", fg.op(words_of, key=None, name="left_split")(first.text))
    right = p.table("right_words", fg.op(words_of, key=None, name="right_split")(second.text))
    both = p.view("both_words", "SELECT w AS _id, n FROM left_words UNION ALL SELECT w AS _id, n FROM right_words")
    j = p.run(left, right, both).wait()
    assert j.status == "failed"
    assert "duplicate _id" in j._error and "shared" in j._error, j._error
    fixed = p.view(
        "both_words",
        "SELECT 'l:' || w AS _id, n FROM left_words UNION ALL SELECT 'r:' || w AS _id, n FROM right_words",
    )
    j = p.run(left, right, fixed).wait()
    assert j.status == "succeeded", j._error
    assert sorted(r["_id"] for r in rows(p, "SELECT _id FROM both_words")) == [
        "l:alpha",
        "l:shared",
        "r:beta",
        "r:shared",
    ]


def flaky_parts(text: str, flag: str) -> Iterator[dict]:
    """Yields its words by id; the first attempt raises after its first two yields had time
    to commit."""
    for i, w in enumerate(text.split()):
        yield {"id": w, "w": w}
        if i == 1 and not os.path.exists(flag):
            time.sleep(0.5)
            open(flag, "w").close()
            raise RuntimeError("flaky")


# plan gap: no hook makes the first attempt's yields commit before it fails; the test relies on a 1→N call's yields publishing while it runs (Expand mode) and a 10 ms commit interval
def test_a_retried_row_keeps_its_downstream_cells(tmp_path, monkeypatch):
    """§12 "FRI 2, 32" (spec 5.18): a retry of a call in the same job re-yields its rows at
    the same `_pos`; that is a no-op (the row joins the part's own deletion vector), so the
    stored row keeps the downstream cells the job computed for it."""
    monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", "10")
    p = fg.project("retried", store=str(tmp_path / "store"))
    docs = p.table("docs", [{"id": "d", "text": "one two three four"}])
    split = fg.op(flaky_parts, key="id", retries=2)
    words = p.table("words", split(docs.text, flag=str(tmp_path / "flag")))
    words["len"] = fg.op(length)(words.w)
    j = p.run(words, words.len).wait()
    assert j.status == "succeeded", j._error
    got = rows(p, "SELECT _id, w, len FROM words ORDER BY _pos")
    assert [r["w"] for r in got] == ["one", "two", "three", "four"], "each id once"
    assert all(r["len"] == len(r["w"]) for r in got), got
    assert rows(p, "SELECT max(attempt) AS a FROM fg.calls WHERE job = ? AND op = 'flaky_parts'", [j.id]) == [
        {"a": 2}
    ]
    assert progress(j)["length"]["done"] == 4, "the retried call's kept rows were not computed again"


# ── system tables as live inputs of follow jobs (spec 3.38, 4.8; §12 rows) ──────


def test_a_set_based_view_over_fg_errors_in_a_continuous_job_is_refused_at_run(p):
    """Spec 4.8: under `follow`, `fg.errors` is live and not editable, so a set-based view
    over it makes planning refuse the job with `FollowNeedsComplete` in today's text."""
    v = p.view("error_counts", "SELECT op AS _id, count(*) AS n FROM fg.errors GROUP BY op")
    jobs = rows(p, "SELECT count(*) AS n FROM fg.jobs")
    with pytest.raises(ValueError) as e:
        p.run(v, follow=True)
    assert type(e.value).__name__ == "PlanningError"
    text = str(e.value)
    want = (
        r'view "error_counts" waits for complete input downstream of a followed node in a continuous '
        r"job: set-based SQL \(.+\) needs complete inputs, and \"fg\.errors\" is live, and "
        r'"fg\.errors" is not an editable table \(a continuous job keeps a view up to date over '
        r"editable tables only\); run it in a batch run \(without follow=True\)"
    )
    assert re.search(want, text), text
    assert rows(p, "SELECT count(*) AS n FROM fg.jobs") == jobs, "refused before any job"
    assert p.run(v).wait().status == "succeeded", "a batch run of it is fine"


def mark_call(call: str, ec: str) -> str:
    with open(ec, "a") as f:
        f.write(call + "\n")
    return call


def test_a_follow_job_over_fg_calls_passes_each_record_once_across_a_calls_recent_move(p, tmp_path):
    """Spec 3.38, 5.50: a follow job's row-local view over `fg.calls` passes each record once
    (rows from `Committed.added`), also when maintenance moves `calls_recent` fragments into
    `fg.calls` (one Append there, one Delete of exactly those fragments)."""
    import lance

    ec = tmp_path / "calls.txt"
    ec.touch()
    seen = p.view("seen_calls", "SELECT id AS _id, id AS call FROM fg.calls WHERE op = 'double'")
    seen["marked"] = fg.op(mark_call)(seen.call, ec=str(ec))
    follow = p.run(seen, seen.marked, follow=True)
    t = p.table("t", [{"id": "r0", "x": 0}])
    t["y"] = fg.op(double)(t.x)
    jobs = 40  # past 32 calls_recent fragments: maintenance moves them (5.50)
    try:
        for i in range(jobs):
            if i:
                t.append([{"id": f"r{i}", "x": i}])
            assert p.run(t.y).wait().status == "succeeded"
        want = {r["id"] for r in rows(p, "SELECT id FROM fg.calls WHERE op = 'double'")}
        assert len(want) >= jobs
        recent = f"{p._runtime.store_uri}/system/calls_recent.lance"
        # The move runs after a job's reply, off the path (6.24): wait for it.
        wait_for(lambda: len(lance.dataset(recent).get_fragments()) <= 33, 120, "calls_recent moved into fg.calls")
        wait_for(lambda: len(ec.read_text().splitlines()) >= len(want), 120, "every record marked")
        assert follow.status == "running"
    finally:
        follow.cancel()
        follow.wait(30)
    marked = ec.read_text().splitlines()
    assert sorted(marked) == sorted(want), "each record once, none lost or repeated"
    # A repeated record would be a cache hit of mark_call, not a line: count what the view passed.
    pr = progress(follow)["mark_call"]
    assert pr["done"] + pr.get("cached", 0) == len(want), pr


def test_follow_job_inputs_name_every_version_it_read(p):
    """§12 row 4c.4: `fg.jobs.inputs` records the first read's version per table, and each
    `Committed` a follow job consumes adds its version."""
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    job = p.run(t.y, follow=True)
    try:
        wait_for(lambda: rows(p, "SELECT y FROM t") == [{"y": 2}], 60, "the first cell")
        appends = []
        for i, rid in enumerate(("b", "c")):
            t.append([{"id": rid, "x": 10 + i}])
            appends.append(
                rows(p, "SELECT max(version) AS v FROM fg.versions WHERE table_name = 't' AND job IS NULL")[0]["v"]
            )
            wait_for(
                lambda i=i: rows(p, "SELECT count(y) AS n FROM t")[0]["n"] == i + 2, 60, f"the cell of {rid}"
            )
    finally:
        job.cancel()
        job.wait(30)
    [rec] = rows(p, "SELECT inputs FROM fg.jobs WHERE id = ?", [job.id])
    read = {i["version"] for i in rec["inputs"] if i.get("table") == "t"}
    assert set(appends) <= read, (appends, rec["inputs"])
    assert len(read) >= 3, "the first read's version and each consumed append"


# ── `_id` checks (spec 5.18, 6.7) ─────────────────────────────────────────────


def test_a_duplicate_id_from_two_nodes_fails_the_job(tmp_path, monkeypatch, module, counter):
    """Spec 6.7, 5.18 (R3-B4): the coordinator checks every part's ids against the id tail
    and `__fg_id_idx`, so two nodes yielding one `_id` in one job fail it with `DuplicateId`
    naming the table and the id, before any write of that part."""
    c = Cluster(tmp_path)
    try:
        for h in ("a", "b"):
            c.node(h)
        m = cluster_ops(module, counter.path)
        p = c.project(monkeypatch)
        # Row mode (one fragment): a row's partition is hash(root _id) mod 65536 mod P (6.30);
        # two nodes split the partitions, so a low and a high one run on two nodes.
        low = next(x for x in range(400) if partition_of(f"p{x}") < 256)
        high = next(x for x in range(400) if partition_of(f"p{x}") >= 768)
        nums = p.table("nums", [{"id": f"p{x}", "x": x} for x in range(400)])
        out = p.table("out", fg.op(m.fan, key="id")(nums.x, shared=f"{low},{high}"))
        job = p.run(out).wait(180)
        assert job.status == "failed"
        hosts = {e["x"]: e["host"] for e in counter() if e["op"] == "fan"}
        assert hosts[low] != hosts[high], "the two parents ran on two nodes"
        errs = rows(p, "SELECT error_type, message FROM fg.errors WHERE job = ? AND error_type = 'DuplicateId'", [job.id])
        assert errs and 'duplicate _id "nums:same" in out' in errs[0]["message"], errs
        assert rows(p, "SELECT count(*) AS n FROM out WHERE _id = 'nums:same'")[0]["n"] <= 1
    finally:
        c.close()


def feed_one(n: int) -> Iterator[dict]:
    yield {"id": "a", "k": "a", "v": 1}
    yield {"id": "b", "k": "b", "v": 1}


def feed_two(n: int) -> Iterator[dict]:
    yield {"id": "b", "k": "b", "v": 2}
    yield {"id": "c", "k": "c", "v": 2}


def test_an_id_from_another_job_upserts(p):
    """Spec 5.18, 6.7 (FRI 13): a row bringing an `_id` that another job wrote is an upsert:
    the old row is deleted and the new one appended in one version."""
    events = p.table("events", fg.op(feed_one, name="feed")(n=1))
    j1 = p.run(events).wait()
    assert j1.status == "succeeded", j1._error
    # Same writer name so both jobs produce `_id = "feed:b"`, forcing a cross-job upsert.
    events = p.table("events", fg.op(feed_two, name="feed")(n=1))
    j2 = p.run(events).wait()
    assert j2.status == "succeeded", j2._error
    got = {r["k"]: (r["v"], r["_job"]) for r in rows(p, "SELECT k, v, _job FROM events")}
    assert got == {"a": (1, j1.id), "b": (2, j2.id), "c": (2, j2.id)}, got
    # The delete of the old b and the new b land in one version: the job's version holds b once.
    at = rows(p, f"SELECT count(*) AS n, count(DISTINCT k) AS k FROM events FOR VERSION AS OF '{j2.id}'")
    assert at == [{"n": 3, "k": 3}], at


# ── publish fencing and draining (spec 6.5, 6.6, 6.8, 6.15, 6.27) ─────────────


# plan gap: no hook sends a publish for a job id the coordinator never had; the test makes the job unknown by losing its jobs.json entry across a restart
def test_a_publish_for_an_unknown_job_is_fenced(tmp_path, monkeypatch, module, counter):
    """Spec 6.5 (FRI 34): `check_generation` accepts only a running lease record of a running
    job; a publish of a job with no record is refused, so nothing of it commits."""
    import lance

    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="1000")
    try:
        c.node("a")
        m = cluster_ops(module, counter.path, slow_host="a", delay=0.02)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(800)])
        t["d"] = fg.op(m.double)(t.x)
        job = p.run(t.d)
        wait_for(lambda: len(counter()) > 50, 60, "rows computed")
        c.kill_server()
        head = lance.dataset(str(root(c, p) / "tables" / "nums.lance")).version
        state = tmp_path / "state" / "jobs.json"
        state.write_text("".join(ln + "\n" for ln in state.read_text().splitlines() if job.id not in ln))
        c.start_server()
        p2 = fg.project(p.name, cluster=c.address)
        lost = p2.job(job.id)
        assert lost.wait(60).status == "failed"
        assert "the coordinator restarted before it stored the job's request; run it again" in lost._error
        time.sleep(3)  # several commit intervals: any late publish of the old lease has arrived
        later = catalog(
            c, p2, "SELECT lance_version, jobs FROM table_versions WHERE project = ? AND tbl = 'nums' AND lance_version > ?", [head]
        )
        assert not [v for v, jobs in later if job.id in (jobs or "")], "no publish of the unknown job committed"
    finally:
        c.close()


# plan gap: no hook holds back one part (e.g. a fragment's Append) while its dependent part is queued, so the drop of an unmeetable wait (6.27 step 2) is reached only when the timing gives it
def test_a_part_of_a_fenced_generation_whose_wait_cannot_be_met_is_acked_none_and_redone_by_the_new_lease(
    tmp_path, monkeypatch, module, counter
):
    """Spec 6.27 steps 1-2: at a fence, queued parts of the fenced generation whose wait can
    no longer be met (an Append of a `Job{g, n}` ref, `DependsOn::Cells`) are dropped and
    acked None, with every part waiting on them; the new lease computes their units again."""
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="1000", FG_COMMIT_INTERVAL_MS="1000")
    try:
        c.node("a")
        stopped = c.node("b")
        m = cluster_ops(module, counter.path, slow_host="b", delay=0.02)
        p = c.project(monkeypatch)
        nums = p.table("nums", [{"id": f"r{i}", "x": i, "text": f"a{i} bb{i}"} for i in range(600)])
        words = p.table("words", fg.op(m.parts, key=None)(nums.text))
        words["len"] = fg.op(m.length)(words.w)
        job = p.run(words, words.len)
        wait_for(lambda: any(e["host"] == "b" and e["op"] == "length" for e in counter()), 90, "b computing cells")
        b = node_ids(p)["b"]
        os.killpg(stopped.p.pid, signal.SIGSTOP)
        try:
            assert job.wait(240).status == "succeeded", job._error
        finally:
            os.killpg(stopped.p.pid, signal.SIGCONT)
        got = rows(p, "SELECT _id, w, len FROM words")
        assert len(got) == 1200 and len({r["_id"] for r in got}) == 1200
        assert all(r["len"] == len(r["w"]) for r in got), "every row has its cell, none dropped"
        statuses = {s for _, node, _, s in lease_rows(c, p, job.id) if node == b}
        assert "moved" in statuses, statuses
    finally:
        c.close()


# plan gap: no hook delivers a lease's withdrawal publish before its append, so the reorder (3.17 bulk stripes) is not forced
def test_a_withdrawal_publish_that_overtakes_its_append_lands_after_it(tmp_path, monkeypatch, module, counter):
    """Spec 6.6, 6.15, 5.19: a refreshed 1→N call withdraws its parent's old children with a
    `PosRange` in the part carrying its first new children; parts of one (generation, table)
    commit in seq order, so a withdrawal that arrives first waits and lands after the append
    it follows: the table holds exactly the new children."""
    c = Cluster(tmp_path, FG_COMMIT_INTERVAL_MS="100")
    try:
        for h in ("a", "b"):
            c.node(h)
        m = cluster_ops(module, counter.path)
        p = c.project(monkeypatch)
        nums = p.table("nums", [{"id": f"r{i}", "x": i, "text": f"a{i} bb{i}"} for i in range(300)])
        split = fg.op(m.parts, key=None)
        words = p.table("words", split(nums.text))
        assert p.run(words).wait(180).status == "succeeded"
        for i in range(0, 300, 3):
            nums.update(f"r{i}", text=f"c{i}")
        job = p.run(words, refresh=[split]).wait(180)
        assert job.status == "succeeded", job._error
        got = sorted((r["_parent"], r["w"]) for r in rows(p, "SELECT _parent, w FROM words"))
        want = sorted((f"r{i}", w) for i in range(300) for w in ([f"c{i}"] if i % 3 == 0 else [f"a{i}", f"bb{i}"]))
        assert got == want, "exactly the new children, each once"
    finally:
        c.close()


# plan gap: no hook delays the Append of a fragment made on node a until node b's op file for it arrived; the order comes only from the `Job{g, n}` wait (6.8)
def test_an_op_file_for_a_fragment_made_on_another_node_waits_for_its_append(tmp_path, monkeypatch, module, counter):
    """Spec 6.8, 6.15: an op file naming a fragment made in the job (`FragmentRef::Job{g,
    n}`) on another node waits for that fragment's Append (same cycle allowed); every cell
    lands on its row."""
    c = Cluster(tmp_path, FG_COMMIT_INTERVAL_MS="300")
    try:
        c.node("a", ["splitter"])
        c.node("b", ["measure"])
        m = cluster_ops(module, counter.path)
        p = c.project(monkeypatch)
        nums = p.table("nums", [{"id": f"r{i}", "x": i, "text": f"a{i} bb{i} ccc{i}"} for i in range(400)])
        split, measure = fg.op(m.parts, key=None), fg.op(m.length)
        words = p.table("words", split(nums.text))
        words["len"] = measure(words.w)
        p.worker("splitter", ops=[split], hosts="splitter")
        p.worker("measure", ops=[measure], hosts="measure")
        job = p.run(words, words.len).wait(180)
        assert job.status == "succeeded", job._error
        ec = counter()
        assert {e["host"] for e in ec if e["op"] == "parts"} == {"a"}
        assert {e["host"] for e in ec if e["op"] == "length"} == {"b"}
        got = rows(p, "SELECT w, len FROM words")
        assert len(got) == 1200 and all(r["len"] == len(r["w"]) for r in got)
    finally:
        c.close()


def test_a_streaming_call_rewinds_to_its_last_committed_yield_after_a_re_lease(tmp_path, monkeypatch, module, counter):
    """Spec 6.27 step 3, 6.46: a re-lease plans from committed state; a `resume=` call
    continues from its last committed yield (`CallPlan.resume`), so its yields are each
    committed once, with no gap and no repeat."""
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="1000")
    try:
        nodes = {h: c.node(h, ["trainer"]) for h in ("a", "b")}
        m = cluster_ops(module, counter.path)
        p = c.project(monkeypatch)
        t = p.table("t", [{"id": str(i), "x": i} for i in range(120)])
        train = fg.op(m.train, resume="state")
        run = train(t, state=m.State(0))
        states = p.table("states", run.of(m.State))
        p.worker("trainer", ops=[train], hosts="trainer")
        job = p.run(run, states)
        wait_for(lambda: rows(p, "SELECT count(*) AS n FROM states")[0]["n"] >= 3, 120, "three checkpoints")
        [first] = [e for e in counter() if e["op"] == "train"]
        nodes[first["host"]].kill()
        assert job.wait(240).status == "succeeded", job._error
        starts = [e["start"] for e in counter() if e["op"] == "train"]
        assert len(starts) == 2 and starts[1] >= 15, starts
        steps = [r["step"] for r in rows(p, "SELECT step FROM states ORDER BY _pos")]
        assert steps == list(range(5, 121, 5)), "each yield committed once, no gap"
        assert starts[1] in steps, "the new lease resumed from a committed yield"
    finally:
        c.close()


# ── recovery (spec 6.3, 6.32, 6.33, 6.27) ─────────────────────────────────────


def test_a_coordinator_restart_replans_a_follow_job_from_jobs_json(tmp_path, monkeypatch, module, counter):
    """Spec 6.3, 6.32 step 2 and 4: a follow job's `Entry` (whole `RunRequest`, body, inputs)
    is in `jobs.json`; a restarted coordinator plans it again from it, so it keeps following."""
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="1000")
    try:
        c.node("a")
        m = cluster_ops(module, counter.path)
        p = c.project(monkeypatch)
        t = p.table("t", [{"id": "a", "x": 1}])
        t["d"] = fg.op(m.double)(t.x)
        job = p.run(t.d, follow=True)
        wait_for(lambda: rows(p, "SELECT d FROM t") == [{"d": 2}], 60, "the first cell")
        c.kill_server()
        entries = [json.loads(ln) for ln in (tmp_path / "state" / "jobs.json").read_text().splitlines() if ln]
        assert any(job.id in json.dumps(e) for e in entries), "the job's Entry is in jobs.json"
        c.start_server()
        p2 = fg.project(p.name, cluster=c.address)
        assert p2.job(job.id).status == "running"
        p2.table("t").append([{"id": "b", "x": 5}])
        wait_for(lambda: rows(p2, "SELECT d FROM t WHERE _id = 'b'") == [{"d": 10}], 90, "a cell after the restart")
        p2.job(job.id).cancel()
        assert p2.job(job.id).wait(30).status == "cancelled"
    finally:
        c.close()


def test_a_coordinator_restart_with_one_node_missing_releases_the_job_whole(tmp_path, monkeypatch, module, counter):
    """Spec 6.32 step 7, 6.27 step 4: after a restart the planned jobs are leased once every
    node of the last fleet joined or `FG_REJOIN_GRACE_MS` passed; with one node missing the
    job is leased whole to the nodes that came back."""
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="2000")
    try:
        c.node("a")
        gone = c.node("b")
        m = cluster_ops(module, counter.path, slow_host="a", delay=0.01)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(600)])
        t["d"] = fg.op(m.double)(t.x)
        job = p.run(t.d)
        wait_for(lambda: {e["host"] for e in counter()} == {"a", "b"}, 90, "both nodes computing")
        # Catalog `leases` rows are written off the path (5.51): wait for them.
        before = max(wait_for(lambda: [g for g, _, _, _ in lease_rows(c, p, job.id)], 30, "the leases rows"))
        a = node_ids(p)["a"]
        c.kill_server()
        gone.kill()
        c.start_server()
        p2 = fg.project(p.name, cluster=c.address)
        assert p2.job(job.id).wait(240).status == "succeeded"
        after = [(node, sets) for g, node, sets, _ in lease_rows(c, p2, job.id) if g > before]
        assert after and {node for node, _ in after} == {a}, after
        got = rows(p2, "SELECT _id, d FROM nums")
        assert len(got) == 600 and len({r["_id"] for r in got}) == 600
        assert all(r["d"] == 2 * int(r["_id"][1:]) for r in got)
    finally:
        c.close()


def test_after_a_lost_catalog_transaction_restart_rebuilds_table_versions_of_an_edited_table_and_gc_keeps_its_files(
    tmp_path, monkeypatch
):
    """Spec 6.33, 5.54, 5.55 (R8-B2): catalog transactions are unsynced and Lance is the
    source of truth; a restart rebuilds every table's lost `table_versions` rows from the
    newer manifests, edited tables included, and gc spares every file the head names."""
    import lance

    c = Cluster(tmp_path)
    try:
        c.node("a")
        p = c.project(monkeypatch)
        t = p.table("t", [{"id": "a", "x": 1}])
        for i in range(4):
            t.append([{"id": f"e{i}", "x": i}])
        versions = rows(p, "SELECT version, rows FROM fg.versions WHERE table_name = 't' ORDER BY version")
        c.kill_server()
        [(top,)] = catalog(c, p, "SELECT max(seq) FROM table_versions WHERE project = ? AND tbl = 't'")
        with sqlite3.connect(root(c, p) / "_catalog.sqlite") as conn:
            conn.execute(
                "DELETE FROM table_versions WHERE project = ? AND tbl = 't' AND seq > ?", [f"local.{p.name}", top - 2]
            )
        c.start_server()
        p2 = fg.project(p.name, cluster=c.address)
        again = rows(p2, "SELECT version, rows FROM fg.versions WHERE table_name = 't' ORDER BY version")
        assert again == versions, "the lost rows came back from Lance"
        fg_cli(p2, "gc", FG_RETENTION="0")
        path = root(c, p) / "tables" / "t.lance"
        # Reading every column of the head opens every data and deletion file it names.
        assert lance.dataset(str(path)).to_table().num_rows == 5, "gc kept the head's files"
        assert sorted(r["_id"] for r in rows(p2, "SELECT _id FROM t")) == ["a", "e0", "e1", "e2", "e3"]
    finally:
        c.close()


# plan gap: no hook holds the ended lease's parts in its table's queue until the fence; the commit interval makes it likely, not certain
def test_a_re_lease_commits_the_queued_parts_of_a_lease_that_already_ended(tmp_path, monkeypatch, module, counter):
    """Spec 6.27 steps 1 and 3: parts of a fenced generation already queued stay and commit;
    units whose parts committed, a done lease's included, are covered and get no lease, so
    the rows a done lease computed are not computed again after another node's loss."""
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="1000", FG_COMMIT_INTERVAL_MS="3000", FG_HANDOFF_MS="60000")
    try:
        c.node("a")
        slow = c.node("b")
        m = cluster_ops(module, counter.path, slow_host="b", delay=0.05)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(400)])
        t["d"] = fg.op(m.double)(t.x)
        job = p.run(t.d)
        a = node_ids(p)["a"]

        def done_ranges():
            return [
                (r["lo"], r["hi"])
                for _, node, sets, s in lease_rows(c, p, job.id)
                if node == a and s == "done"
                for r in sets
            ]

        ranges = wait_for(done_ranges, 120, "node a's lease_done")
        slow.kill()
        # The rows of a's done lease: their parts commit (queued ones included) and are covered.
        on_a = {x for x in range(400) if any(lo <= partition_of(f"r{x}") <= hi for lo, hi in ranges)}
        assert job.wait(240).status == "succeeded", job._error
        computed = [e["x"] for e in counter() if e["op"] == "double"]
        assert all(computed.count(x) == 1 for x in on_a), "a's committed units were not leased again"
        got = rows(p, "SELECT _id, d FROM nums")
        assert len(got) == 400 and all(r["d"] == 2 * int(r["_id"][1:]) for r in got)
    finally:
        c.close()


# ── coverage, routing, tags (spec 5.36, 4.9, 5.44) ────────────────────────────


def test_coverage_of_a_fragment_made_in_the_job_is_recorded_by_its_lance_id(tmp_path, monkeypatch, module, counter):
    """Spec 5.36, 6.8: a node names a fragment it made in the job as `Job{g, n}`; the
    coordinator records coverage by the Lance fragment id from its (g, n) map, so a rerun
    finds every row covered."""
    import lance

    c = Cluster(tmp_path)
    try:
        c.node("a")
        c.node("b")
        m = cluster_ops(module, counter.path)
        p = c.project(monkeypatch)
        nums = p.table("nums", [{"id": f"r{i}", "x": i, "text": f"a{i} bb{i}"} for i in range(300)])
        words = p.table("words", fg.op(m.parts, key=None)(nums.text))
        words["len"] = fg.op(m.length)(words.w)
        assert p.run(words, words.len).wait(180).status == "succeeded"
        ids = {f.fragment_id for f in lance.dataset(str(root(c, p) / "tables" / "words.lance")).get_fragments()}
        covered = {f for (f,) in catalog(c, p, "SELECT fragment FROM coverage WHERE project = ? AND tbl = 'words'")}
        assert covered and covered <= ids, (covered, ids)
        again = p.run(words, words.len).wait(180)
        assert again.status == "succeeded"
        assert progress(again)["length"]["done"] == 0 and progress(again)["length"]["cached"] == 600
    finally:
        c.close()


def test_one_node_running_two_stage_sets_of_a_job_routes_each_by_its_own_range(tmp_path, monkeypatch, module, counter):
    """Spec 4.9, 6.26, 6.30: a lease holds every stage set of the job placed on its node, each
    with its own `SetRange`; rows reach each set by that set's range, so a node holding a
    split set and a home set computes each row once per op."""
    c = Cluster(tmp_path)
    try:
        c.node("a", ["cpu", "gpu"])
        c.node("b", ["cpu"])
        m = cluster_ops(module, counter.path)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(600)])
        double, triple = fg.op(m.double), fg.op(m.triple)
        t["d"] = double(t.x)
        t["e"] = triple(t.d)
        p.worker("cpu", ops=[double], hosts="cpu")
        p.worker("gpu", ops=[triple], hosts="gpu")
        job = p.run(t.d, t.e).wait(180)
        assert job.status == "succeeded", job._error
        ec = counter()
        assert sorted(e["x"] for e in ec if e["op"] == "double") == list(range(600)), "once per row"
        assert sorted(e["x"] for e in ec if e["op"] == "triple") == sorted(2 * i for i in range(600))
        assert {e["host"] for e in ec if e["op"] == "triple"} == {"a"}
        a = node_ids(p)["a"]
        held = [sets for _, node, sets, _ in lease_rows(c, p, job.id) if node == a]
        assert any(len({s["set"] for s in sets}) == 2 for sets in held), "a's lease holds both sets"
        assert rows(p, "SELECT count(*) AS n FROM nums WHERE e = 6 * x")[0]["n"] == 600
    finally:
        c.close()


def slow_double(x: int) -> int:
    time.sleep(0.002)
    return 2 * x


def slow_triple(x: int) -> int:
    time.sleep(0.002)
    return 3 * x


# plan gap: no hook makes two jobs' parts ride one cycle; two concurrent jobs on one table make it likely
def test_a_cycle_mixing_two_jobs_tags_each_jobs_last_version(p):
    """Spec 5.44, 6.11: one cycle may be the last of several jobs on a table and PUTs each
    one's output tag; each tag names that job's last version, so each job reads back whole."""
    t = p.table("t", [{"id": str(i), "x": i} for i in range(400)])
    t["a"] = fg.op(slow_double)(t.x)
    t["b"] = fg.op(slow_triple)(t.x)
    j1, j2 = p.run(t.a), p.run(t.b)
    assert j1.wait().status == "succeeded" and j2.wait().status == "succeeded"
    for j, col in ((j1, "a"), (j2, "b")):
        got = rows(p, f"SELECT count({col}) AS n FROM t FOR VERSION AS OF '{j.id}'")
        assert got == [{"n": 400}], (j.id, got)
        [last] = rows(p, "SELECT max(version) AS v FROM fg.versions WHERE table_name = 't' AND job = ?", [j.id])
        tag = pathlib.Path(p._runtime.store_uri) / "tables" / "t.lance" / "_refs" / "tags" / f"{j.id}.json"
        assert json.loads(tag.read_text())["version"] >= last["v"], "the tag names the job's last version"


def test_a_restarted_coordinator_fences_old_generations_and_re_leases_running_jobs(tmp_path, monkeypatch, module, counter):
    """Spec 6.32, 6.5: no lease of an earlier coordinator process is adopted; every old
    generation is refused (the new process holds no record of it) and the running job is
    leased again under new generations, its committed units covered."""
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="1000")
    try:
        for h in ("a", "b"):
            c.node(h)
        m = cluster_ops(module, counter.path, slow_host="a", delay=0.01)
        p = c.project(monkeypatch)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(800)])
        t["d"] = fg.op(m.double)(t.x)
        job = p.run(t.d)
        wait_for(lambda: len(counter()) > 150, 90, "rows computed")
        before = max(wait_for(lambda: [g for g, _, _, _ in lease_rows(c, p, job.id)], 30, "the leases rows"))
        c.kill_server()
        c.start_server()
        p2 = fg.project(p.name, cluster=c.address)
        assert p2.job(job.id).wait(240).status == "succeeded", p2.job(job.id)._error
        assert [g for g, _, _, _ in lease_rows(c, p2, job.id) if g > before], "new generations after the restart"
        got = rows(p2, "SELECT _id, d FROM nums")
        assert len(got) == 800 and len({r["_id"] for r in got}) == 800
        assert all(r["d"] == 2 * int(r["_id"][1:]) for r in got)
    finally:
        c.close()


# ── uploads, commits, records (spec 3.33, 5.59, 5.33, 5.50, 6.22) ─────────────


def test_a_client_upload_commits_its_blob_rows_before_the_upload_returns(p, tmp_path):
    """Spec 3.33, 5.59 (G16): a client upload replies after its `blob_rows` committed (no
    `settle`), so the blob is in `blobs.lance` the moment `p.table` returns."""
    data = os.urandom(1 << 20)
    f = tmp_path / "clip.bin"
    f.write_bytes(data)
    before = stored_blobs(p._runtime.store_uri)
    t = p.table("files", [{"id": "a", "f": f}])
    after = stored_blobs(p._runtime.store_uri)
    assert _native.hash_bytes(data) in after - before
    [got] = p.get(t.f)
    assert pathlib.Path(got).read_bytes() == data


def test_multi_chunk_blob_upload_with_small_final_chunk_completes(tmp_path, monkeypatch):
    """A multi-chunk (>16 MiB) upload whose small final chunk can race an earlier 8 MiB chunk
    across striped TCP sockets must reply to the final chunk's `seq` and never hang."""
    c = Cluster(tmp_path / "cluster")
    c.node("n1")
    try:
        for trial in range(10):
            p = c.project(monkeypatch)
            rows_in = []
            for i in range(60):
                f = tmp_path / f"t{trial}_{i:04d}.bin"
                f.write_bytes(os.urandom(419_430))
                rows_in.append({"id": f"r{i}", "audio": f})
            f_end = tmp_path / f"t{trial}_end.bin"
            f_end.write_bytes(os.urandom(16_384))
            rows_in.append({"id": "r_end", "audio": f_end})
            t = p.table("eval_audio", rows_in)
            assert rows(p, "SELECT COUNT(*) AS n FROM eval_audio") == [{"n": 61}]
            got = p.get(t.audio)
            assert len(got) == 61
            assert pathlib.Path(got[-1]).read_bytes() == f_end.read_bytes()
    finally:
        c.close()


# plan gap: no hook fails one manifest PUT, so the read-back of the commit's own inline transaction (6.13a, Lance `src/io/commit.rs:1867-1912`) is not reached; conftest's StoreProxy only delays requests
def test_commit_verifies_inline_transaction_without_transaction_file(p):
    """Spec 5.33: no transaction file is written (`BlockWrap` answers the PUT of an
    inline-sized `_transactions/*.txn` and its delete with Ok); every version still opens and
    reads through its manifest's inline transaction."""
    import lance

    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    assert p.run(t.y).wait().status == "succeeded"
    t.append([{"id": "b", "x": 2}])
    t.update("a", x=3)
    assert p.run(t.y).wait().status == "succeeded"
    store = pathlib.Path(p._runtime.store_uri)
    txns = [f for f in store.rglob("*.txn") if "_transactions" in f.parts]
    assert txns == [], txns[:3]
    path = store / "tables" / "t.lance"
    for v in lance.dataset(str(path)).versions():
        lance.dataset(str(path), version=v["version"]).count_rows()
    assert rows(p, "SELECT _id, y FROM t ORDER BY _id") == [{"_id": "a", "y": 6}, {"_id": "b", "y": 4}]


def test_concurrent_hit_only_reruns_share_one_records_commit(p):
    """Spec 5.50, 6.22 (R7-N3): a hit-only job's records go into the next `calls_recent`
    cycle; one `Records` commit carries every waiting job's records, so concurrent hit-only
    reruns add at most one commit behind the one in flight."""
    import lance

    t = p.table("t", [{"id": str(i), "x": i} for i in range(50)])
    t["y"] = fg.op(double)(t.x)
    assert p.run(t.y).wait().status == "succeeded"
    recent = f"{p._runtime.store_uri}/system/calls_recent.lance"
    before = len(lance.dataset(recent).versions())
    jobs = []
    start = threading.Barrier(6)

    def rerun():
        start.wait()
        jobs.append(p.run(t.y).wait())

    threads = [threading.Thread(target=rerun) for _ in range(6)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    assert [j.status for j in jobs] == ["succeeded"] * 6
    added = len(lance.dataset(recent).versions()) - before
    assert 1 <= added <= 2, f"{added} calls_recent commits for 6 hit-only reruns"
    hits = rows(
        p,
        "SELECT job FROM fg.calls WHERE op = 'double' AND rows_cached = rows_in",
    )
    assert {j.id for j in jobs} <= {r["job"] for r in hits}, "each rerun has its record"
