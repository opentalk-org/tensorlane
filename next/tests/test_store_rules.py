"""Store rules of the rewrite (spec part 5 and the store tests of spec §9's list): compaction
(5.22-5.26), types and widening (5.12-5.17), 1→N children (5.19), the commit (5.33-5.34),
blobs (5.37-5.43, 5.59), gc (5.41, 5.55, 5.60), positions (5.53), the catalog (5.51-5.52,
5.62), SQL (5.61), the disk cache (5.57) and `store=` moves (5.66)."""

import json
import os
import pathlib
import re
import sqlite3
import subprocess
import threading
import time
import uuid
from collections.abc import Iterator

import pytest

import fieldgraph as fg
from conftest import Cluster, Proc, StoreProxy, fg_cli, free_port, progress, rows, stored_blobs, wait_for

# ── helpers ─────────────────────────────────────────────────────────────────────


@pytest.fixture
def counter(tmp_path):
    """Execution counter: user code appends one JSON line per real computation."""
    path = tmp_path / "ec.jsonl"
    path.touch()

    def read():
        return [json.loads(ln) for ln in path.read_text().splitlines()]

    read.path = str(path)
    return read


@pytest.fixture
def postgres(tmp_path):
    """A throwaway Postgres server, a child of this process; its URL (as test_workers.py)."""
    data = tmp_path / "pg"
    subprocess.run(["initdb", "-D", str(data), "--auth=trust", "-U", "fg"], check=True, capture_output=True)
    port = free_port()
    server = Proc(
        ["postgres", "-D", str(data), "-k", str(tmp_path), "-p", str(port), "-h", "127.0.0.1"], os.environ
    )
    wait_for(lambda: _accepts(port), 30, "postgres to accept connections")
    yield f"postgres://fg@127.0.0.1:{port}/postgres"
    server.kill()


def _accepts(port: int) -> bool:
    import socket

    with socket.socket() as s:
        return s.connect_ex(("127.0.0.1", port)) == 0


def rows_so_far(p, sql, params=None):
    """`rows`, or [] while the job has not committed the table or its column yet."""
    try:
        return rows(p, sql, params)
    except Exception as e:
        assert "not found" in str(e) or "No field named" in str(e), e
        return []


def store_of(p) -> pathlib.Path:
    return pathlib.Path(p._runtime.store_uri)


def dataset(p, table, root="tables", version=None):
    """The Lance dataset of `table` (`root` "cache" for an op cache), read as an outside reader."""
    import lance

    return lance.dataset(str(store_of(p) / root / f"{table}.lance"), version=version)


def fragment_ids(p, table, root="tables"):
    return sorted(f.fragment_id for f in dataset(p, table, root).get_fragments())


def files_under(path: pathlib.Path) -> set[str]:
    return {str(f.relative_to(path)) for f in path.rglob("*") if f.is_file()}


def bytes_under(path: pathlib.Path) -> int:
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file())


def version_rows(db: pathlib.Path, table: str):
    """(kind, jobs, lance_version, rows) of every catalog `table_versions` row of `table`,
    in commit order (spec 5.51: a row on every coordinator commit, of every kind)."""
    with sqlite3.connect(db) as conn:
        got = conn.execute(
            "SELECT kind, jobs, lance_version, rows FROM table_versions WHERE tbl = ? ORDER BY seq", [table]
        ).fetchall()
    return [(k, json.loads(j or "[]"), v, n) for k, j, v, n in got]


def tm_catalog(p) -> pathlib.Path:
    """Test mode keeps the catalog in SQLite next to the store (spec 5.4). A query through
    the project first: every catalog read waits for the transactions in flight at its start
    (5.52), so the rows of commits already answered are in the file."""
    rows(p, "SELECT count(*) AS n FROM fg.versions")
    return store_of(p) / "_catalog.sqlite"


def cluster_catalog(c, p) -> pathlib.Path:
    rows(p, "SELECT count(*) AS n FROM fg.versions")  # waits for transactions in flight (5.52)
    return c.tmp / "store" / "local" / p.name / "_catalog.sqlite"


def without_deletions(p, table, root="tables"):
    """Whether no fragment of the table has a deleted row."""
    return all(f.count_rows() == f.physical_rows for f in dataset(p, table, root).get_fragments())


def blob_bytes(store: pathlib.Path, h: str) -> bytes:
    """A blob's bytes through the reading contract: its `blobs.lance` row names (pack, offset,
    len) of a pack object under `blobs/` (spec 5.37-5.38)."""
    import lance

    ds = lance.dataset(str(store / "blobs.lance"))
    [row] = ds.to_table(filter=f"hash = X'{h}'").to_pylist()[:1]
    name = pathlib.Path(row["pack"]).name
    [pack] = [f for f in (store / "blobs").rglob("*") if f.is_file() and f.name.startswith(name)][:1]
    with open(pack, "rb") as f:
        f.seek(row["offset"])
        return f.read(row["len"])


GATED = """
import json, os, pathlib, time
from typing import Iterator

def note(what, x):
    with open({ec!r}, "a") as f:
        f.write(json.dumps({{"op": what, "x": x, "host": os.environ.get("FG_HOST_ID")}}) + "\\n")

def wait_gate():
    pathlib.Path({started!r}).touch()
    while not pathlib.Path({gate!r}).exists():
        time.sleep(0.01)

def held(x: int) -> int:
    wait_gate()
    return x + 1

def double(x: int) -> int:
    return 2 * x

def parts(text: str) -> Iterator[dict]:
    for i, w in enumerate(text.split()):
        yield {{"w": w, "n": i}}

def length(w: str) -> int:
    return len(w)
"""


def gated(module, tmp_path):
    """Ops whose `held` waits for `tmp_path/gate`, touching `tmp_path/started` first."""
    ec = tmp_path / "gated.jsonl"
    ec.touch()
    return module(
        GATED.format(ec=str(ec), started=str(tmp_path / "started"), gate=str(tmp_path / "gate"))
    )


def tm_project(tmp_path, monkeypatch, commit_ms="100"):
    """A test-mode project in `tmp_path/store` committing every `commit_ms`."""
    monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", commit_ms)
    return fg.project(f"t{uuid.uuid4().hex[:8]}", store=str(tmp_path / "store"))


# ── compaction (5.22-5.26) ──────────────────────────────────────────────────────


def test_compaction_skips_fragments_a_running_op_has_not_covered(tmp_path, monkeypatch, module):
    """5.22: a fragment is open while a running job writes a column of its table and has not
    covered it; open fragments are never in a compaction group. Once covered they merge
    (5.25 rule 1 (a): 8 closed fragments of one class)."""
    m = gated(module, tmp_path)
    p = tm_project(tmp_path, monkeypatch)
    t = p.table("t", [{"id": "r0", "x": 0}])
    t["y"] = fg.op(m.held)(t.x)
    job = p.run(t, t.y)
    wait_for(lambda: (tmp_path / "started").exists(), what="the op under way")
    # Listed, the editable table is live: each append is a new fragment the held op has not covered.
    for i in range(1, 16):
        t.append([{"id": f"r{i}", "x": i}])
    before = fragment_ids(p, "t")
    assert len(before) == 16, before
    time.sleep(2.0)  # 20 commit intervals: a group over closed fragments would have committed by now
    assert fragment_ids(p, "t") == before, "an uncovered fragment was compacted"
    assert "compact" not in {k for k, *_ in version_rows(tm_catalog(p), "t")}
    (tmp_path / "gate").touch()
    assert job.wait(120).status == "succeeded", job._error
    wait_for(lambda: len(fragment_ids(p, "t")) < 16, 60, "the covered fragments to be compacted")
    assert rows(p, "SELECT count(*) AS n FROM t WHERE y = x + 1") == [{"n": 16}]


def test_a_running_jobs_covered_fragments_are_compacted_and_a_later_withdrawal_still_lands(
    tmp_path, monkeypatch, module
):
    """5.22: a running job's covered fragments may be compacted; no part names a covered
    fragment by id or offset, so a later withdrawal of a parent's children (a `PosRange`
    delete, 5.19, resolved at take by 5.20) lands on the compacted fragment."""
    m = gated(module, tmp_path)
    p = tm_project(tmp_path, monkeypatch)
    docs = p.table("docs", [{"id": "d0", "text": "a b c"}])
    words = p.table("words", fg.op(m.parts, key=None)(docs.text))
    words["len"] = fg.op(m.length)(words.w)
    job = p.run(docs, words, words.len, follow=True)
    try:
        done = "SELECT count(*) AS n FROM words WHERE len IS NOT NULL"
        wait_for(lambda: rows_so_far(p, done) == [{"n": 3}], what="d0's children")
        for i in range(1, 16):
            docs.append([{"id": f"d{i}", "text": "a b c"}])
            wait_for(
                lambda i=i: rows(p, done) == [{"n": 3 * (i + 1)}],
                what=f"the children of d{i}",
            )
        wait_for(lambda: len(fragment_ids(p, "words")) < 16, 60, "the job's covered fragments compacted")
        assert job.status == "running", job._error
        docs.update("d0", text="z")
        wait_for(
            lambda: rows(p, "SELECT w, len FROM words WHERE _parent = 'd0'") == [{"w": "z", "len": 1}],
            what="d0's old children withdrawn",
        )
        assert rows(p, "SELECT count(*) AS n, count(DISTINCT _id) AS u FROM words") == [{"n": 46, "u": 46}]
    finally:
        job.cancel()


# plan gap: no hook holds a compaction between its read of the old fragments and its take;
# the slow data GETs below make the delete likely to commit during the read, and the test
# checks the outcome 5.24 guarantees whatever the interleaving.
def test_a_delete_committed_during_a_compaction_read_is_kept(tmp_path, monkeypatch, s3_store):
    """5.24: a group whose old fragments' head entries differ from what it read (a delete
    committed meanwhile) is dropped and planned again: the deleted row stays deleted."""
    proxy = StoreProxy(os.environ["AWS_ENDPOINT_URL"])
    monkeypatch.setenv("AWS_ENDPOINT_URL", proxy.url)
    monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", "100")
    name = f"t{uuid.uuid4().hex[:8]}"
    p = fg.project(name, store=f"s3://fgblobs/{name}")
    t = p.table("t", [{"id": "r0", "x": 0}])
    for i in range(1, 7):
        t.append([{"id": f"r{i}", "x": i}])
    # The 8th fragment makes a group ready (5.25 rule 1 (a)); its reads of data files are slow.
    proxy.slow[r"/tables/t\.lance/data/"] = 3.0
    t.append([{"id": "r7", "x": 7}])
    time.sleep(0.5)
    t.delete("r3")
    proxy.slow.clear()

    def compacted():
        import lance

        ds = lance.dataset(f"s3://fgblobs/{name}/tables/t.lance")
        return len(ds.get_fragments()) < 8

    wait_for(compacted, 120, "the compaction planned again")
    assert sorted(r["_id"] for r in rows(p, "SELECT _id FROM t")) == [f"r{i}" for i in range(8) if i != 3]
    import lance

    outside = lance.dataset(f"s3://fgblobs/{name}/tables/t.lance").to_table(columns=["_id"])
    assert "r3" not in outside.column("_id").to_pylist(), "an outside reader sees the delete too"
    proxy.close()


def numbered_from(text: str) -> Iterator[dict]:
    # `text` is "w<k>": the parent yields one child with id k.
    yield {"id": int(text[1:]), "word": text}


def test_an_append_repeating_an_id_of_a_compacted_fragment_fails_with_duplicate_id(p):
    """5.26 with 5.18: the `_id` check reads the rows of a group's new fragments (index hits
    into fragments no longer in the head are ignored), so an id yielded by another 1→N parent
    after its fragment was compacted is still `DuplicateId`."""
    docs = p.table("docs", [{"id": "d0", "text": "w0"}])
    words = p.table("words", fg.op(numbered_from)(docs.text))
    assert p.run(words).wait().status == "succeeded"
    for k in range(1, 16):
        docs.append([{"id": f"d{k}", "text": f"w{k}"}])
        assert p.run(words).wait().status == "succeeded"
    fg_cli(p, "gc", FG_RETENTION="0")
    wait_for(lambda: len(fragment_ids(p, "words")) < 16, 60, "the children's fragments compacted")
    docs.append([{"id": "z", "text": "w3"}])
    job = p.run(words).wait()
    assert job.status == "failed"
    [err] = rows(p, "SELECT op, error_type, message FROM fg.errors WHERE job = ?", [job.id])
    assert (err["op"], err["error_type"]) == ("numbered_from", "DuplicateId")
    assert 'duplicate _id "docs:3" in words' in err["message"]
    assert rows(p, "SELECT _parent FROM words WHERE _id = 'docs:3'") == [{"_parent": "d3"}]


def test_gc_rewrites_a_mostly_deleted_cache_fragment_and_its_bytes_leave_the_store(
    tmp_path, monkeypatch, module
):
    """5.25 rule 4: a gc run queues a group for every closed fragment with a deleted row; each
    is rewritten alone without its deleted rows. 5.55/5.60: the old files, named by no kept
    version, leave the store on the next gc (cache/ included)."""
    m = gated(module, tmp_path)
    p = tm_project(tmp_path, monkeypatch)
    t = p.table("t", [{"id": f"r{i}", "x": i} for i in range(2000)])
    y = fg.op(m.double, name="y")
    t["y"] = y(t.x)
    assert p.run(t.y).wait().status == "succeeded"
    data = store_of(p) / "cache" / "y.lance" / "data"
    first_files, first_bytes = files_under(data), bytes_under(data)
    # 9 of every 10 entries, so every fragment of the first job is mostly deleted.
    most = p.view("most", "SELECT _id FROM t WHERE x % 10 != 0")
    j = p.run(t.y, refresh={y: most}).wait()
    assert j.status == "succeeded", j._error
    assert progress(j)["y"]["done"] == 1800
    fg_cli(p, "gc", FG_RETENTION="0")
    wait_for(lambda: without_deletions(p, "y", "cache"), 60, "the mostly deleted fragment rewritten")
    fg_cli(p, "gc", FG_RETENTION="0")
    assert not first_files & files_under(data), "the old fragment's files left the store"
    assert bytes_under(data) < 1.5 * first_bytes
    assert dataset(p, "y", "cache").count_rows() == 2000
    again = p.run(t.y).wait()
    assert progress(again)["y"]["done"] == 0, "every entry still hits"


# ── types and widening (5.12-5.17) ──────────────────────────────────────────────

TYPED = """
import json, os, pathlib, uuid

def note(what, x):
    with open({ec!r}, "a") as f:
        f.write(json.dumps({{"op": what, "x": x, "host": os.environ.get("FG_HOST_ID")}}) + "\\n")

def mode():
    path = pathlib.Path({mode!r})
    return path.read_text() if path.exists() else ""

def kinded(x: int):
    note("kinded", x)
    if mode() == "":
        return None
    return uuid.UUID(int=x) if os.environ.get("FG_HOST_ID") == "a" else str(x)

def stringy(x: int):
    note("stringy", x)
    if mode() == "":
        return x
    return x + 1000 if os.environ.get("FG_HOST_ID") == "a" else str(x)

def floaty(x: int):
    note("floaty", x)
    if mode() == "":
        return x
    return x + 0.5
"""


def typed(module, tmp_path, counter):
    return module(TYPED.format(ec=counter.path, mode=str(tmp_path / "mode")))


def two_nodes(tmp_path, **env):
    c = Cluster(tmp_path, **env)
    c.node("a")
    c.node("b")
    return c


def test_two_nodes_giving_a_none_column_different_kinds_fail_the_job_naming_both(
    tmp_path, monkeypatch, module, counter
):
    """5.16: a first kind for an `fg.none` column goes in `Part.schema`; the coordinator checks
    every taken part's kind against the head plus earlier parts, so a UUID part from one node
    and a string part from another fail the job with "column y holds X values but the table
    stores Y values", naming both kinds."""
    c = two_nodes(tmp_path)
    try:
        m = typed(module, tmp_path, counter)
        p = c.project(monkeypatch)
        t = p.table("t", [{"id": f"r{i}", "x": i} for i in range(2000)])
        op = fg.op(m.kinded)
        t["y"] = op(t.x)
        assert p.run(t.y).wait(120).status == "succeeded"
        assert rows(p, "SELECT count(*) AS n FROM t WHERE y IS NULL") == [{"n": 2000}], "an fg.none column"
        (tmp_path / "mode").write_text("kinds")
        start = len(counter())
        job = p.run(t.y, refresh=[op]).wait(120)
        assert job.status == "failed"
        assert {e["host"] for e in counter()[start:]} == {"a", "b"}, "both nodes gave values"
        assert re.search(r"column y holds .* values but the table stores .* values", job._error), job._error
        assert "fg.uuid" in job._error and "plain" in job._error, job._error
    finally:
        c.close()


# plan gap: no hook places the two nodes' parts in one cycle; the long commit interval makes
# both nodes' first parts queue together.
def test_a_string_meeting_an_int_column_on_another_node_fails_the_job_and_commits_the_rest_of_the_cycle(
    tmp_path, monkeypatch, module, counter
):
    """5.17: no unification at take (a string column meeting ints): that part fails alone with
    `TypeConflict{table, column}` naming both types; the rest of the cycle commits without it;
    the job fails."""
    c = two_nodes(tmp_path, FG_COMMIT_INTERVAL_MS="2000")
    try:
        m = typed(module, tmp_path, counter)
        p = c.project(monkeypatch)
        t = p.table("t", [{"id": f"r{i}", "x": i} for i in range(2000)])
        op = fg.op(m.stringy)
        t["y"] = op(t.x)
        assert p.run(t.y).wait(120).status == "succeeded"
        (tmp_path / "mode").write_text("strings on b")
        start = len(counter())
        job = p.run(t.y, refresh=[op]).wait(120)
        assert job.status == "failed"
        on = {e["host"] for e in counter()[start:]}
        assert on == {"a", "b"}, on
        assert "column y" in job._error and "Int64" in job._error and "Utf8" in job._error, job._error
        got = rows(p, "SELECT x, y FROM t")
        assert all(isinstance(r["y"], int) for r in got), "no string reached the int column"
        assert any(r["y"] == r["x"] + 1000 for r in got), "node a's part of the cycle committed"
    finally:
        c.close()


def test_an_int_column_meeting_a_float_on_two_nodes_mid_job_widens_once(tmp_path, monkeypatch, module, counter):
    """5.14: an int column meeting floats is one `Maintenance::Widen` of the whole column,
    alone in its cycle, before the cycle that needs it; parts of both nodes needing it make
    one Widen, not two (5.13: take order unifies the head with every part)."""
    c = two_nodes(tmp_path)
    try:
        m = typed(module, tmp_path, counter)
        p = c.project(monkeypatch)
        t = p.table("t", [{"id": f"r{i}", "x": i} for i in range(2000)])
        op = fg.op(m.floaty)
        t["y"] = op(t.x)
        assert p.run(t.y).wait(120).status == "succeeded"
        (tmp_path / "mode").write_text("floats")
        start = len(counter())
        job = p.run(t.y, refresh=[op]).wait(120)
        assert job.status == "succeeded", job._error
        assert {e["host"] for e in counter()[start:]} == {"a", "b"}
        kinds = [k for k, *_ in version_rows(cluster_catalog(c, p), "t")]
        assert kinds.count("widen") == 1, kinds
        assert rows(p, "SELECT count(*) AS n FROM t WHERE y = x + 0.5") == [{"n": 2000}]
        import pyarrow as pa

        assert dataset(p, "t").schema.field("y").type == pa.float64()
    finally:
        c.close()


def test_a_struct_field_added_in_a_later_commit_reads_null_before(tmp_path, monkeypatch):
    """5.13: a struct gaining a child adds a new field id on a new path; the cycle is one
    `Merge` (no Widen), and older fragments read the new id as null, in fieldgraph and in an
    outside Lance reader."""
    p = tm_project(tmp_path, monkeypatch)
    t = p.table("t", [{"id": "a", "s": {"a": 1}}])
    before = version_rows(tm_catalog(p), "t")
    t.append([{"id": "b", "s": {"a": 2, "b": "x"}}])
    added = version_rows(tm_catalog(p), "t")[len(before) :]
    assert [k for k, *_ in added] == ["edit"], "one version, no widen"
    assert rows(p, "SELECT _id, s['a'] AS a, s['b'] AS b FROM t ORDER BY _pos") == [
        {"_id": "a", "a": 1, "b": None},
        {"_id": "b", "a": 2, "b": "x"},
    ]
    outside = dataset(p, "t").to_table(columns=["s"]).column("s").to_pylist()
    assert outside == [{"a": 1, "b": None}, {"a": 2, "b": "x"}]


def int_then_float(x: int):
    return x if x < 100 else x + 0.5


def test_widening_a_column_computed_on_only_some_fragments_commits_and_reads(tmp_path, monkeypatch):
    """5.14: a Widen writes one one-column file per fragment of the table: a cast file for a
    fragment holding the column, an all-null file for one that does not; then the cycle that
    needed it commits and every row reads in the wider type."""
    p = tm_project(tmp_path, monkeypatch)
    t = p.table("t", [{"id": f"r{i}", "x": i} for i in range(100)])
    t["y"] = fg.op(int_then_float)(t.x)
    assert p.run(t.y).wait().status == "succeeded"
    # Two more fragments the column has not been computed on.
    t.append([{"id": f"r{i}", "x": i} for i in range(100, 200)])
    t.append([{"id": f"r{i}", "x": i} for i in range(200, 300)])
    j = p.run(t.y).wait()
    assert j.status == "succeeded", j._error
    assert progress(j)["int_then_float"]["done"] == 200
    kinds = [k for k, *_ in version_rows(tm_catalog(p), "t")]
    assert kinds.count("widen") == 1, kinds
    got = rows(p, "SELECT x, y FROM t ORDER BY _pos")
    assert [r["y"] for r in got] == [float(x) if x < 100 else x + 0.5 for x in range(300)]
    import pyarrow as pa

    assert dataset(p, "t").schema.field("y").type == pa.float64()
    assert dataset(p, "t").to_table(columns=["y"]).column("y").to_pylist()[:2] == [0.0, 1.0]


def btree_of(p, table, column):
    for ix in dataset(p, table).list_indices():
        if ix["name"] == f"__fg_btree_{column}":
            return ix
    return None


def test_a_widened_column_gets_its_index_rebuilt(tmp_path, monkeypatch):
    """5.14: after a Widen, a column that had an index gets a full `Maintenance::CreateIndex`
    (readers scan until it lands); lookups by the wider value find their rows."""
    p = tm_project(tmp_path, monkeypatch)
    t = p.table("t", [{"id": f"r{i}", "v": i} for i in range(1000)], index=["v"])
    wait_for(lambda: btree_of(p, "t", "v"), 60, "the BTREE of v")
    t.append([{"id": "f", "v": 2.5}])
    widen = [v for k, _, v, _ in version_rows(tm_catalog(p), "t") if k == "widen"]
    assert len(widen) == 1, widen

    def rebuilt():
        ix = btree_of(p, "t", "v")
        frags = set(fragment_ids(p, "t"))
        return ix and ix["version"] > widen[0] and set(ix["fragment_ids"]) == frags

    wait_for(rebuilt, 60, "the BTREE of v rebuilt over every fragment")
    assert rows(p, "SELECT _id FROM t WHERE v = 2.5") == [{"_id": "f"}]
    assert rows(p, "SELECT _id FROM t WHERE v = 7") == [{"_id": "r7"}]


# ── 1→N children (5.19) ─────────────────────────────────────────────────────────

CHILDREN = """
import json, os, pathlib, time
from typing import Iterator

def note(what, x):
    with open({ec!r}, "a") as f:
        f.write(json.dumps({{"op": what, "x": x, "host": os.environ.get("FG_HOST_ID")}}) + "\\n")

def children(doc: str) -> Iterator[dict]:
    n = int(pathlib.Path({count!r}).read_text()) if pathlib.Path({count!r}).exists() else 3
    extra = pathlib.Path({extra!r}).exists()
    for i in range(n):
        note("children", doc)
        if pathlib.Path({slow!r}).exists():
            time.sleep(0.05)
        if i == n // 2 and os.environ.get("FG_HOST_ID") == "h1":
            while not pathlib.Path({gate!r}).exists():
                time.sleep(0.01)
        yield {{"id": f"{{doc}}-{{i}}", "k": i, **({{"extra": 1}} if extra else {{}})}}
"""


def children_ops(module, tmp_path, counter):
    return module(
        CHILDREN.format(
            ec=counter.path,
            count=str(tmp_path / "count"),
            extra=str(tmp_path / "extra"),
            slow=str(tmp_path / "slow"),
            gate=str(tmp_path / "gate"),
        )
    )


def exactly_children(p, parents, n):
    got = rows(p, "SELECT _id, _parent, k FROM kids")
    assert len(got) == len({r["_id"] for r in got}), "no duplicate child"
    by_parent = {}
    for r in got:
        by_parent.setdefault(r["_parent"], []).append(r["k"])
    assert {d: sorted(ks) for d, ks in by_parent.items()} == {d: list(range(n)) for d in parents}


@pytest.mark.sim
def test_sim_a_1_to_n_call_killed_mid_call_leaves_exactly_its_new_children(sim, tmp_path, module, counter):
    """5.19: a 1→N call whose parent may already have committed children (a re-lease after its
    machine died) sends `PosRange{P, P⁺}` with its first new children; the version taking them
    drops all the old ones, so each parent ends with exactly its children."""
    (tmp_path / "count").write_text("40")
    (tmp_path / "slow").touch()
    (tmp_path / "gate").touch()
    m = children_ops(module, tmp_path, counter)
    s = sim(2, FG_HANDOFF_MS="2000")
    p = s.project()
    parents = [f"d{i}" for i in range(4)]
    docs = p.table("docs", [{"id": d, "doc": d} for d in parents])
    kids = p.table("kids", fg.op(m.children)(docs.doc))
    job = p.run(kids)

    def partly_committed():
        got = rows_so_far(p, "SELECT _parent, count(*) AS n FROM kids GROUP BY _parent")
        counts = {r["_parent"]: r["n"] for r in got}
        hosts = {e["x"]: e["host"] for e in counter()}
        return next((hosts[d] for d, n in counts.items() if 0 < n < 40 and d in hosts), None)

    host = wait_for(partly_committed, 120, "a call with some committed children")
    s.machines[host].kill()
    assert job.wait(300).status == "succeeded", job._error
    exactly_children(p, parents, 40)


def test_a_refreshed_1_to_n_op_yielding_fewer_children_keeps_only_the_new_ones(tmp_path, monkeypatch, module, counter):
    """5.19: a refreshed op's parent may already have children: the part with its first new
    children carries `PosRange{P, P⁺}`, and the version that takes them drops all the old
    ones, so a parent now yielding fewer keeps only the new children."""
    m = children_ops(module, tmp_path, counter)
    (tmp_path / "gate").touch()
    p = tm_project(tmp_path, monkeypatch)
    docs = p.table("docs", [{"id": d, "doc": d} for d in ("a", "b", "c")])
    op = fg.op(m.children)
    kids = p.table("kids", op(docs.doc))
    assert p.run(kids).wait().status == "succeeded"
    exactly_children(p, ["a", "b", "c"], 3)
    (tmp_path / "count").write_text("1")
    j = p.run(kids, refresh=[op]).wait()
    assert j.status == "succeeded", j._error
    exactly_children(p, ["a", "b", "c"], 1)
    assert {r["_job"] for r in rows(p, "SELECT _job FROM kids")} == {j.id}


def test_a_re_lease_after_a_partial_commit_of_children_leaves_no_duplicate(tmp_path, monkeypatch, module, counter):
    """5.19 and 5.18: after a node published some children of a call and lost its lease, the
    re-lease runs the call again with `PosRange{P, P⁺}`; ids by value (`key="id"`) are then
    neither `DuplicateId` nor twice in the table."""
    (tmp_path / "count").write_text("20")
    m = children_ops(module, tmp_path, counter)
    c = Cluster(tmp_path, FG_HANDOFF_MS="2000")
    try:
        first = c.node("h1")
        p = c.project(monkeypatch)
        parents = [f"d{i}" for i in range(3)]
        docs = p.table("docs", [{"id": d, "doc": d} for d in parents])
        kids = p.table("kids", fg.op(m.children)(docs.doc))
        job = p.run(kids)
        # h1 holds each call at its 10th child: the first 10 commit on the commit interval.
        wait_for(
            lambda: rows_so_far(p, "SELECT count(*) AS n FROM kids") not in ([], [{"n": 0}]),
            120,
            "some children committed",
        )
        first.kill()
        (tmp_path / "gate").touch()
        c.node("h2")
        assert job.wait(180).status == "succeeded", job._error
        exactly_children(p, parents, 20)
    finally:
        c.close()


# ── commit (5.33-5.34) ──────────────────────────────────────────────────────────


def test_a_cycle_that_adds_a_column_and_deletes_rows_is_one_version(tmp_path, monkeypatch, module, counter):
    """5.33: every `CommitBatch` is one Lance transaction: a cycle with new fields and deletes
    (a refreshed 1→N op whose fewer children gain a field: `PosRange` deletes and a new column
    in one part) is one `Merge`, so one version."""
    m = children_ops(module, tmp_path, counter)
    (tmp_path / "gate").touch()
    # One publish at the job's end: the whole job is one cycle.
    p = tm_project(tmp_path, monkeypatch, commit_ms="60000")
    docs = p.table("docs", [{"id": d, "doc": d} for d in ("a", "b", "c")])
    op = fg.op(m.children)
    kids = p.table("kids", op(docs.doc))
    assert p.run(kids).wait().status == "succeeded"
    (tmp_path / "count").write_text("1")
    (tmp_path / "extra").touch()
    j = p.run(kids, refresh=[op]).wait()
    assert j.status == "succeeded", j._error
    by_job = [r for r in version_rows(tm_catalog(p), "kids") if j.id in r[1]]
    assert [k for k, *_ in by_job] == ["job"], by_job
    assert rows(p, "SELECT count(*) AS n FROM fg.versions WHERE table_name = 'kids' AND job = ?", [j.id]) == [
        {"n": 1}
    ]
    assert rows(p, "SELECT _parent, k, extra FROM kids ORDER BY _parent") == [
        {"_parent": d, "k": 0, "extra": 1} for d in ("a", "b", "c")
    ]


OFFSET = """
import pathlib

def shifted(x: int) -> int:
    return x + int(pathlib.Path({offset!r}).read_text())
"""


def test_an_op_file_replaced_in_one_update_reads_the_new_values(tmp_path, monkeypatch, module):
    """5.6 and 5.34: a cycle's post-image adds the fragment's new op file and tombstones the
    fields it replaces in the old one; one (fragment, op) gets one file per cycle, so readers,
    fieldgraph's and outside ones, read only the new values."""
    (tmp_path / "offset").write_text("0")
    m = module(OFFSET.format(offset=str(tmp_path / "offset")))
    p = tm_project(tmp_path, monkeypatch, commit_ms="60000")
    t = p.table("t", [{"id": f"r{i}", "x": i} for i in range(100)])
    op = fg.op(m.shifted)
    t["y"] = op(t.x)
    assert p.run(t.y).wait().status == "succeeded"
    (tmp_path / "offset").write_text("1000")
    j = p.run(t.y, refresh=[op]).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT count(*) AS n FROM fg.versions WHERE table_name = 't' AND job = ?", [j.id]) == [{"n": 1}]
    assert rows(p, "SELECT count(*) AS n FROM t WHERE y = x + 1000") == [{"n": 100}]
    outside = dataset(p, "t").to_table(columns=["x", "y"]).to_pylist()
    assert all(r["y"] == r["x"] + 1000 for r in outside) and len(outside) == 100


# plan gap: no hook puts two edits in one cycle in a chosen receive order; a slow manifest PUT
# keeps the table busy while the upsert and then the delete queue behind it.
def test_upsert_then_delete_of_one_id_in_one_cycle_leaves_it_deleted(tmp_path, monkeypatch, s3_store):
    """5.34: within one `_id` an upsert and a delete apply in receive order, the later wins: a
    re-append of an id followed by its delete in one cycle leaves the id deleted."""
    proxy = StoreProxy(os.environ["AWS_ENDPOINT_URL"])
    monkeypatch.setenv("AWS_ENDPOINT_URL", proxy.url)
    name = f"t{uuid.uuid4().hex[:8]}"
    p = fg.project(name, store=f"s3://fgblobs/{name}")
    t = p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    proxy.slow[r"/tables/t\.lance/_versions/"] = 2.0
    busy = threading.Thread(target=t.append, args=([{"id": "c", "x": 3}],))
    busy.start()
    time.sleep(0.5)
    upsert = threading.Thread(target=t.append, args=([{"id": "a", "x": 10}],))
    upsert.start()
    time.sleep(0.3)
    delete = threading.Thread(target=t.delete, args=("a",))
    delete.start()
    for th in (busy, upsert, delete):
        th.join(60)
    proxy.slow.clear()
    assert rows(p, "SELECT _id, x FROM t ORDER BY _id") == [{"_id": "b", "x": 2}, {"_id": "c", "x": 3}]
    proxy.close()


# ── blobs (5.37-5.43, 5.59) ─────────────────────────────────────────────────────


def test_a_value_equal_to_a_collected_blob_is_written_again(tmp_path, monkeypatch):
    """5.41: once gc deleted a blob, a new value with the same bytes is not taken as known
    (the deleted-hash set, edits included: rule 5): its bytes are written again and readable."""
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "xdg"))
    p = tm_project(tmp_path, monkeypatch)
    store = store_of(p)
    data = os.urandom(5000)
    (tmp_path / "one.bin").write_bytes(data)
    t = p.table("t", [{"id": "a", "f": tmp_path / "one.bin"}])
    [h] = [r["f"] for r in rows(p, "SELECT f FROM t")]
    assert h in stored_blobs(store)
    t.delete("a")
    # In process: the committer holding the deleted-hash set is this process's (5.41 (2)).
    monkeypatch.setenv("FG_RETENTION", "0")
    p.gc()
    wait_for(lambda: h not in stored_blobs(store), 60, "gc's Delete of the blob no version names")
    (tmp_path / "two.bin").write_bytes(data)
    t.append([{"id": "b", "f": tmp_path / "two.bin"}])
    assert rows(p, "SELECT f FROM t") == [{"f": h}]
    assert h in stored_blobs(store), "the bytes were written again"
    assert blob_bytes(store, h) == data
    for f in (tmp_path / "xdg").rglob("blobs/*"):
        f.unlink()
    assert pathlib.Path(p.get(h)).read_bytes() == data


SAME_BLOB = """
import json, os, pathlib, tempfile, time

def note(what, x):
    with open({ec!r}, "a") as f:
        f.write(json.dumps({{"op": what, "x": x, "host": os.environ.get("FG_HOST_ID")}}) + "\\n")

def same(x: int) -> pathlib.Path:
    note("same", x)
    gate = pathlib.Path({gate!r})
    while x > 0 and not gate.exists():
        time.sleep(0.01)
    f = pathlib.Path(tempfile.mkdtemp()) / "same.bin"
    f.write_bytes(b"one blob for every row " * 64)
    return f
"""

SAME_BYTES = b"one blob for every row " * 64


def same_blob(module, tmp_path, counter):
    return module(SAME_BLOB.format(ec=counter.path, gate=str(tmp_path / "gate")))


# plan gap: no hook holds a part in the commit queue while gc queues the blob's Delete; gc
# runs beside the part's publish, and the test checks the outcome 5.41 (3) guarantees.
def test_gc_keeps_a_blob_a_queued_part_names(tmp_path, monkeypatch, module, counter):
    """5.41 (1)-(3) and 5.55: a part names in `Part.known` the blobs it uses without writing
    them; at take a known hash of a queued Delete is removed from that Delete (and one whose
    Delete committed fails the part with `BlobGone`, written again): the blob stays readable."""
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "xdg"))
    m = same_blob(module, tmp_path, counter)
    p = tm_project(tmp_path, monkeypatch)
    store = store_of(p)
    t = p.table("t", [{"id": "a", "x": 0}])
    t["f"] = fg.op(m.same)(t.x)
    assert p.run(t.f).wait().status == "succeeded"
    [h] = [r["f"] for r in rows(p, "SELECT f FROM t")]
    t.delete("a")
    assert p.run(t.f).wait().status == "succeeded"
    t.append([{"id": "b", "x": 1}])
    job = p.run(t.f)
    wait_for(lambda: any(e["x"] == 1 for e in counter()), what="the op under way")
    # In process: gc's Delete goes to the same committer that takes the part (5.41 (3)).
    monkeypatch.setenv("FG_RETENTION", "0")
    gc = threading.Thread(target=p.gc)
    (tmp_path / "gate").touch()
    gc.start()
    assert job.wait(120).status == "succeeded", job._error
    gc.join(120)
    assert rows(p, "SELECT f FROM t") == [{"f": h}]
    assert h in stored_blobs(store)
    assert blob_bytes(store, h) == SAME_BYTES
    for f in (tmp_path / "xdg").rglob("blobs/*"):
        f.unlink()
    assert pathlib.Path(p.get(h)).read_bytes() == SAME_BYTES


def test_after_a_coordinator_restart_a_part_naming_a_collected_blob_gets_blob_gone(
    tmp_path, monkeypatch, module, counter
):
    """5.41 (6): after a coordinator restart the deleted-hash set is empty; every `Part.known`
    hash is probed against `hash_idx`, and a missing one fails the part with `BlobGone`; the
    node puts the blob again and republishes, so the row's blob is in the store."""
    (tmp_path / "gate").touch()
    m = same_blob(module, tmp_path, counter)
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="6000")
    try:
        c.node("h1")
        p = c.project(monkeypatch)
        store = c.tmp / "store" / "local" / p.name
        t = p.table("t", [{"id": "a", "x": 0}])
        t["f"] = fg.op(m.same)(t.x)
        assert p.run(t.f).wait(120).status == "succeeded"
        [h] = [r["f"] for r in rows(p, "SELECT f FROM t")]
        t.delete("a")
        # As test_cache.py's takedown: the rerun leaves no latest version or job naming h.
        assert p.run(t.f).wait(120).status == "succeeded"
        fg_cli(p, "gc", FG_RETENTION="0")
        wait_for(lambda: h not in stored_blobs(store), 60, "gc's Delete of the blob; the node still holds it as known")
        c.kill_server()
        c.start_server()
        p2 = fg.project(p.name, cluster=c.address)
        t2 = p2.table("t")
        t2.append([{"id": "b", "x": 1}])
        job = p2.run(t2.f).wait(180)
        assert job.status == "succeeded", job._error
        assert rows(p2, "SELECT f FROM t") == [{"f": h}]
        assert h in stored_blobs(store), "the part failed with BlobGone and the blob was put again"
        assert blob_bytes(store, h) == SAME_BYTES
        assert pathlib.Path(p2.get(h)).read_bytes() == SAME_BYTES
    finally:
        c.close()


MAKE_AND_SIZE = """
import pathlib, tempfile

def make(x: int) -> pathlib.Path:
    f = pathlib.Path(tempfile.mkdtemp()) / f"{x}.bin"
    f.write_bytes(bytes([x % 256]) * 4096)
    return f

def size(f: pathlib.Path) -> int:
    return f.stat().st_size
"""


def test_a_blob_written_on_another_node_is_located_without_a_scan(tmp_path, monkeypatch, module, s3_store):
    """5.39: `locate` answers from the node's location cache (the `loc`s producers send) before
    any `hash_idx` probe, and blobs of another node are fetched from it first: a reader of
    blobs its peer just made reads neither `blobs.lance` nor a pack from the store."""
    proxy = StoreProxy(os.environ["AWS_ENDPOINT_URL"])
    c = Cluster(tmp_path, store="s3://fgblobs/root")
    try:
        c.node("a")
        c.node("b", AWS_ENDPOINT_URL=proxy.url)
        m = module(MAKE_AND_SIZE)
        p = c.project(monkeypatch)
        make, size = fg.op(m.make), fg.op(m.size)
        t = p.table("nums", [{"id": str(i), "x": i} for i in range(8)])
        t["f"] = make(t.x)
        t["n"] = size(t.f)
        p.worker("wa", ops=[make], hosts="a")
        p.worker("wb", ops=[size], hosts="b")
        assert p.run(t.f, t.n).wait(120).status == "succeeded"
        # The second job: b holds the code bundle already; only the new rows' blobs are new.
        t.append([{"id": str(i), "x": i} for i in range(8, 16)])
        since = len(proxy.requests)
        job = p.run(t.f, t.n).wait(120)
        assert job.status == "succeeded", job._error
        assert [r["n"] for r in rows(p, "SELECT n FROM nums ORDER BY _pos")] == [4096] * 16
        assert proxy.count("GET", r"/blobs\.lance/", since) == 0, "no blobs.lance read: located from the producer"
        assert proxy.count("GET", r"/blobs/[0-9a-f]/", since) == 0, "the bytes came from the peer"
    finally:
        c.close()
        proxy.close()


SMALL_BLOBS = """
import pathlib

def write(x: int, folder: str) -> pathlib.Path:
    path = pathlib.Path(folder) / f"s{x}.bin"
    path.write_bytes(x.to_bytes(8, "little") * 512)
    return path

def size(b: pathlib.Path) -> int:
    return len(b.read_bytes())
"""


def test_blob_reads_are_coalesced_and_read_ahead(tmp_path, monkeypatch, module, s3_store):
    """5.39: bytes come by one ranged GET per run of blobs of one pack (≤ `BLOB_CHUNK`), and
    `BlobFetch` looks up the next queued batches' blobs in the same step, so reads of later
    batches overlap earlier ones."""
    proxy = StoreProxy(os.environ["AWS_ENDPOINT_URL"])
    monkeypatch.setenv("AWS_ENDPOINT_URL", proxy.url)
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "xdg"))
    m = module(SMALL_BLOBS)
    (tmp_path / "src").mkdir()
    name = f"t{uuid.uuid4().hex[:8]}"
    p = fg.project(name, store=f"s3://fgblobs/{name}")
    t = p.table("rows", [{"id": str(i), "x": i} for i in range(128)])
    t["f"] = fg.op(m.write)(t.x, folder=str(tmp_path / "src"))
    assert p.run(t.f).wait(120).status == "succeeded"
    t.append([{"id": str(i), "x": i} for i in range(128, 256)])
    assert p.run(t.f).wait(120).status == "succeeded"
    for f in (tmp_path / "xdg").rglob("blobs/*"):
        f.unlink()
    pack = r"/blobs/[0-9a-f]/[^/]+\.pack$"
    since, reads_since = len(proxy.requests), len(proxy.reads)
    proxy.delay = 0.05
    t["n"] = fg.op(m.size)(t.f)
    job = p.run(t.n).wait(120)
    proxy.delay = 0.0
    assert job.status == "succeeded", job._error
    assert p.get(t.n) == [4096] * 256
    gets = [path for method, path, _, _ in proxy.requests[since:] if method == "GET" and re.search(pack, path)]
    assert len(set(gets)) >= 2, "the two jobs' blobs are in more than one pack"
    got = sum(n for path, n in proxy.reads[reads_since:] if re.search(pack, path))
    assert got >= 256 * 4096, "every blob came from a pack"
    assert got / len(gets) >= 8 * 4096, f"{len(gets)} GETs for {got} bytes: runs of blobs, not one GET per blob"
    assert proxy.peak(pack) >= 2, "the next batches' blobs are read ahead"
    proxy.close()


def test_two_nodes_writing_one_new_blob_in_one_cycle_commit_one_row(tmp_path, monkeypatch, module, counter):
    """5.59 (G16): at take a `blobs.lance` cycle drops rows repeating an earlier hash of the
    cycle, so two nodes writing one new blob commit one row for it per cycle (one Append
    fragment per cycle, 5.38); `locate` and readers get its bytes."""
    (tmp_path / "gate").touch()
    m = same_blob(module, tmp_path, counter)
    c = two_nodes(tmp_path)
    try:
        p = c.project(monkeypatch)
        t = p.table("t", [{"id": f"r{i}", "x": i} for i in range(2000)])
        t["f"] = fg.op(m.same)(t.x)
        job = p.run(t.f).wait(180)
        assert job.status == "succeeded", job._error
        assert {e["host"] for e in counter()} == {"a", "b"}, "both nodes made the blob"
        [h] = {r["f"] for r in rows(p, "SELECT f FROM t")}
        import lance

        store = c.tmp / "store" / "local" / p.name
        blobs = lance.dataset(str(store / "blobs.lance"))
        per_cycle = [
            [x.hex() for x in f.to_table(columns=["hash"]).column("hash").to_pylist()].count(h)
            for f in blobs.get_fragments()
        ]
        assert sum(per_cycle) >= 1 and max(per_cycle) == 1, per_cycle
        assert blob_bytes(store, h) == SAME_BYTES
    finally:
        c.close()


# ── gc (5.41, 5.55, 5.60) ───────────────────────────────────────────────────────


def test_gc_removes_files_no_version_names(tmp_path, monkeypatch, module):
    """5.55 and 5.60: gc lists each table's `data/` and `blobs/` once and deletes files older
    than the window that no version, head or live part names (a node PUT never published),
    `cache/` included; every file a version names stays."""
    m = gated(module, tmp_path)
    p = tm_project(tmp_path, monkeypatch)
    store = store_of(p)
    t = p.table("t", [{"id": f"r{i}", "x": i} for i in range(10)])
    t["y"] = fg.op(m.double, name="y")(t.x)
    assert p.run(t.y).wait().status == "succeeded"
    named = files_under(store / "tables" / "t.lance" / "data")
    strays = [
        store / "tables" / "t.lance" / "data" / f"{uuid.uuid4()}.lance",
        store / "cache" / "y.lance" / "data" / f"{uuid.uuid4()}.lance",
        store / "blobs" / "a" / f"a{uuid.uuid4().hex[1:]}.pack",
    ]
    hour_ago = time.time() - 3600
    for f in strays:
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_bytes(os.urandom(1000))
        os.utime(f, (hour_ago, hour_ago))
    fg_cli(p, "gc", FG_RETENTION="0")
    assert [f for f in strays if f.exists()] == [], "files no version names are gone"
    assert named <= files_under(store / "tables" / "t.lance" / "data"), "the head's files stay"
    assert rows(p, "SELECT count(*) AS n FROM t WHERE y = 2 * x") == [{"n": 10}]
    assert dataset(p, "t").to_table(columns=["y"]).num_rows == 10


def test_gc_of_project_a_keeps_the_version_project_b_read(tmp_path, monkeypatch):
    """open-fixes 4i.7 (5.44): input tags are PUT on every input table at its read version,
    other projects' tables included, and `collect` keeps tagged versions: gc of project a
    keeps the version of `a.clips` a job of project b read."""
    c = Cluster(tmp_path)
    try:
        c.node("h1")
        a = c.project(monkeypatch)
        b = c.project(monkeypatch)
        clips = a.table("clips", [{"id": f"c{i}", "x": i} for i in range(3)])
        read = dataset(a, "clips").version
        seen = b.view("seen", f"SELECT _id, x FROM {a.name}.clips")
        jb = b.run(seen).wait(120)
        assert jb.status == "succeeded", jb._error
        clips.append([{"id": "c3", "x": 3}])
        clips.append([{"id": "c4", "x": 4}])
        fg_cli(a, "gc", FG_RETENTION="0")
        assert dataset(a, "clips", version=read).count_rows() == 3, "the version b read is kept"
        assert rows(b, f"SELECT count(*) AS n FROM {a.name}.clips FOR VERSION AS OF '{jb.id}'") == [{"n": 3}]
        assert rows(a, "SELECT count(*) AS n FROM clips") == [{"n": 5}]
    finally:
        c.close()


KIDS_HELD = """
import pathlib, time
from typing import Iterator

def kid(x: int) -> Iterator[dict]:
    if x >= 10:
        pathlib.Path({started!r}).touch()
        while not pathlib.Path({gate!r}).exists():
            time.sleep(0.01)
    yield {{"x2": 2 * x}}
"""


def test_gc_during_a_long_job_keeps_its_input_versions(tmp_path, monkeypatch, module):
    """open-fixes FRI 40, 5.60: `collect` spares every version named by `jobs.inputs` of a
    running job and by the `InputHead.version` of every live lease: a gc while a long job
    reads `t` keeps the version it reads, and the job computes over that version's rows."""
    m = module(KIDS_HELD.format(started=str(tmp_path / "started"), gate=str(tmp_path / "gate")))
    p = tm_project(tmp_path, monkeypatch)
    t = p.table("t", [{"id": f"r{i}", "x": i} for i in range(20)])
    kids = p.table("kids", fg.op(m.kid, key=None)(t.x))
    read = dataset(p, "t").version
    job = p.run(kids)
    wait_for(lambda: (tmp_path / "started").exists(), what="the job under way")
    t.append([{"id": f"r{i}", "x": i} for i in range(20, 25)])
    t.delete("r0")
    monkeypatch.setenv("FG_RETENTION", "0")
    p.gc()
    assert dataset(p, "t", version=read).count_rows() == 20, "the running job's input version is kept"
    (tmp_path / "gate").touch()
    assert job.wait(120).status == "succeeded", job._error
    got = rows(p, "SELECT _parent, x2 FROM kids")
    assert sorted(r["_parent"] for r in got) == sorted(f"r{i}" for i in range(20)), "the rows of the version read"
    assert all(r["x2"] == 2 * int(r["_parent"][1:]) for r in got)


def test_recomputing_an_op_twice_keeps_its_cache_size(tmp_path, monkeypatch, module):
    """open-fixes 4g (N table): op-cache index deltas merge by `merge(k)`, refreshed entries are
    deleted, gc rewrites the mostly deleted fragments (5.25 rule 4) and deletes cache files no
    cache version names past `FG_RETENTION` (5.60): two recomputes leave the cache its size."""
    m = gated(module, tmp_path)
    p = tm_project(tmp_path, monkeypatch)
    t = p.table("t", [{"id": f"r{i}", "x": i} for i in range(100_000)])
    op = fg.op(m.double, name="y")
    t["y"] = op(t.x)
    assert p.run(t.y).wait(600).status == "succeeded"
    cache = store_of(p) / "cache" / "y.lance"
    first = bytes_under(cache)
    for _ in range(2):
        j = p.run(t.y, refresh=[op]).wait(600)
        assert j.status == "succeeded", j._error
        assert progress(j)["y"]["done"] == 100_000
    fg_cli(p, "gc", FG_RETENTION="0")
    wait_for(lambda: without_deletions(p, "y", "cache"), 120, "the refreshed fragments rewritten")
    fg_cli(p, "gc", FG_RETENTION="0")
    assert dataset(p, "y", "cache").count_rows() == 100_000
    assert bytes_under(cache) <= 1.25 * first, (bytes_under(cache), first)
    assert progress(p.run(t.y).wait(600))["y"]["done"] == 0


def test_gc_preserves_expand_op_cache_entries_referenced_by_output_table(tmp_path, monkeypatch, module):
    """1->N output tables keep `__fg_key` so GC with FG_RETENTION=0 does not wipe live `cache:<op>` rows."""
    m = module(
        """
        from collections.abc import Iterator
        from dataclasses import dataclass

        @dataclass
        class Chunk:
            val: int

        def split_two(x: int) -> Iterator[Chunk]:
            yield Chunk(val=x)
            yield Chunk(val=x + 1)
        """
    )
    p = tm_project(tmp_path, monkeypatch)
    t = p.table("parents", [{"id": f"p{i}", "x": i} for i in range(10)])
    op = fg.op(m.split_two, name="split_two")
    out = p.table("children", op(t.x))
    j1 = p.run(out).wait(60)
    assert j1.status == "succeeded", j1._error
    assert dataset(p, "split_two", "cache").count_rows() == 20
    # Two GC passes with retention=0 must keep every live 1->N cache entry intact.
    fg_cli(p, "gc", FG_RETENTION="0")
    fg_cli(p, "gc", FG_RETENTION="0")
    assert dataset(p, "split_two", "cache").count_rows() == 20
    # Re-running with a new output table hits the preserved 1->N cache with 0 recomputes.
    out2 = p.table("children2", op(t.x))
    j2 = p.run(out2).wait(60)
    assert j2.status == "succeeded", j2._error
    assert progress(j2)["split_two"]["done"] == 0
    assert progress(j2)["split_two"]["cached"] == 10


# ── positions (5.53) ────────────────────────────────────────────────────────────


def test_positions_after_a_coordinator_crash_are_never_reused(tmp_path, monkeypatch):
    """5.53: positions come from blocks reserved in a synced transaction and are handed out
    only below the durable value; after a crash the next process starts at the durable value:
    every row appended after a kill -9 of the coordinator has a new, greater position."""
    c = Cluster(tmp_path, FG_REJOIN_GRACE_MS="6000")
    try:
        c.node("h1")
        p = c.project(monkeypatch)
        t = p.table("t", [{"id": f"a{i}"} for i in range(10)])
        p.table("u", [{"id": f"b{i}"} for i in range(10)])
        t.append([{"id": f"a{i}"} for i in range(10, 20)])
        old = [r["_pos"] for q in ("t", "u") for r in rows(p, f"SELECT _pos FROM {q}")]
        c.kill_server()
        c.start_server()
        p2 = fg.project(p.name, cluster=c.address)
        p2.table("t").append([{"id": f"a{i}"} for i in range(20, 30)])
        p2.table("u").append([{"id": f"b{i}"} for i in range(10, 20)])
        new = [
            r["_pos"]
            for q in ("t", "u")
            for r in rows(p2, f"SELECT _id, _pos FROM {q}")
            if int(r["_id"][1:]) >= (20 if q == "t" else 10)
        ]
        assert len(new) == 20
        everything = old + new
        assert len({tuple(x) for x in everything}) == len(everything), "no position given twice"
        assert min(new) > max(old), "the new process starts at the durable value"
    finally:
        c.close()


# ── SQL, catalog, disk, moves (spec §9 store tests) ─────────────────────────────

SEGMENTS = """
from typing import Iterator

def segments(text: str) -> Iterator[dict]:
    for i, w in enumerate(text.split()):
        yield {"w": w, "i": i}

def length(w: str) -> int:
    return len(w)
"""


@pytest.mark.in_process("reads the SQL query counter of this process (_native.Runtime._sql_queries)")
def test_blocking_two_parents_deletes_only_their_segments_and_runs_two_view_queries(p, module):
    """5.61 (open-fixes 4f-A): `keyed_relations` keys `d._parent NOT IN (SELECT _id FROM r)`,
    so blocking two parents re-runs the arm over `_parent IN X` only: their segments leave the
    view and its op column, no cell computes, and the rerun runs 2 view queries (the
    `_parent IN` lookup and the requery)."""
    m = module(SEGMENTS)
    videos = p.table("videos", [{"id": f"v{i}", "text": f"a{i} b{i} c{i}"} for i in range(10)])
    segs = p.table("segs", fg.op(m.segments, key=None)(videos.text))
    blocklist = p.table("blocklist")
    blocklist.append([{"id": "none"}])
    kept = p.view("kept", "SELECT _id, _parent, w FROM segs WHERE _parent NOT IN (SELECT _id FROM blocklist)")
    kept["n"] = fg.op(m.length)(kept.w)
    assert p.run(segs, kept, kept.n).wait().status == "succeeded"
    before = {r["_id"]: r for r in rows(p, "SELECT _id, _parent, _job, n FROM kept")}
    assert len(before) == 30
    blocklist.append([{"id": "v3"}, {"id": "v7"}])
    queries = p._runtime._sql_queries()
    j = p.run(kept, kept.n).wait()
    assert j.status == "succeeded", j._error
    assert p._runtime._sql_queries() - queries == 2
    assert progress(j).get("length", {}).get("done", 0) == 0, "no cell computes"
    after = {r["_id"]: r for r in rows(p, "SELECT _id, _parent, _job, n FROM kept")}
    assert after == {i: r for i, r in before.items() if r["_parent"] not in ("v3", "v7")}
    assert len(rows(p, "SELECT _id FROM segs")) == 30, "the op table of the segments keeps them"


def test_json_operators_read_a_string_column(p):
    """5.61: JSON functions over Utf8 JSON (`json_get_*`, `json_as_text`, `json_contains`,
    `json_length`) and the `->` / `->>` operators (`FgDialect`), raised above comparisons."""
    p.table("t", [{"id": "a", "j": json.dumps({"a": 1, "b": {"c": "x"}, "l": [1, 2, 3]})}])
    assert rows(p, """SELECT '{"a":1}'->>'a' AS a""") == [{"a": "1"}]
    got = rows(
        p,
        "SELECT j->>'a' AS a, j->'b'->>'c' AS c, json_get_int(j, 'a') AS i, json_get_str(j->'b', 'c') AS s,"
        " json_length(j, 'l') AS n, json_contains(j, 'b') AS has, json_get_int(j->'l', 1) AS second FROM t",
    )
    assert got == [{"a": "1", "c": "x", "i": 1, "s": "x", "n": 3, "has": True, "second": 2}]
    assert rows(p, "SELECT _id FROM t WHERE j->>'a' = '1'") == [{"_id": "a"}], "->> binds tighter than ="


DISK_BLOBS = """
import pathlib, tempfile

def big(x: int) -> pathlib.Path:
    f = pathlib.Path(tempfile.mkdtemp()) / f"{x}.bin"
    f.write_bytes(bytes([x % 256]) * (1 << 20))
    return f

def size(f: pathlib.Path) -> int:
    return f.stat().st_size
"""


# plan gap: the plan never names the root directory of a node's `BlockCache` (spec 5.3 gives
# only blobs/, blocks/, graphs/); the test sums blobs/ and blocks/ under FG_NODE_DIR and
# FG_CACHE_ROOT.
def test_disk_cache_never_exceeds_its_budget_while_blobs_wait(tmp_path, monkeypatch, module):
    """5.57 (open-fixes 4i.3): `BlockCache::reserve` evicts unpinned LRU blocks until used +
    bytes ≤ `FG_DISK_CACHE`, pins counted; when pins fill it the writer waits. A job making
    40 MB of blobs on a node with an 8 MB disk cache never has more than 8 MB there."""
    c = Cluster(tmp_path)
    try:
        node_dir = tmp_path / "node-a"
        c.node("a", FG_DISK_CACHE="8MB", FG_NODE_DIR=str(node_dir))
        m = module(DISK_BLOBS)
        p = c.project(monkeypatch)
        t = p.table("t", [{"id": str(i), "x": i} for i in range(40)])
        t["f"] = fg.op(m.big)(t.x)
        t["n"] = fg.op(m.size)(t.f)

        def cached() -> int:
            # The node's disk cache: its blobs/ and blocks/ directories (spec 5.3), not the store.
            return sum(
                bytes_under(d)
                for root in (node_dir, c.tmp / "machine-cache")
                if root.exists()
                for d in root.rglob("*")
                if d.is_dir() and d.name in ("blobs", "blocks")
            )

        peak, done = [0], threading.Event()

        def sample():
            while not done.is_set():
                peak[0] = max(peak[0], cached())
                time.sleep(0.02)

        sampler = threading.Thread(target=sample)
        sampler.start()
        try:
            job = p.run(t.f, t.n).wait(300)
        finally:
            done.set()
            sampler.join()
        assert job.status == "succeeded", job._error
        assert [r["n"] for r in rows(p, "SELECT n FROM t")] == [1 << 20] * 40
        assert 0 < peak[0] <= 8 << 20, f"the disk cache held {peak[0]} bytes"
    finally:
        c.close()


def test_moving_a_table_while_a_job_writes_it_is_refused(tmp_path, monkeypatch, module):
    """5.66 (open-fixes 4i.4-6): a `store=` move is a `Maintenance` batch in the table's queue,
    refused while a job writes the table with "table <t> is being written by job <j>; cancel
    it or wait"; once the job ended the move goes through and keeps the results."""
    m = gated(module, tmp_path)
    p = tm_project(tmp_path, monkeypatch)
    t = p.table("t", [{"id": f"r{i}", "x": i} for i in range(10)])
    t["y"] = fg.op(m.held)(t.x)
    job = p.run(t.y)
    wait_for(lambda: (tmp_path / "started").exists(), what="the job writing t")
    other = tmp_path / "other"
    with pytest.raises(Exception, match=rf"table t is being written by job {job.id}; cancel it or wait"):
        p.table("t", store=str(other))
    (tmp_path / "gate").touch()
    assert job.wait(120).status == "succeeded", job._error
    p.table("t", store=str(other))
    assert any(other.rglob("t.lance")), "the table's data is in the new root"
    assert rows(p, "SELECT count(*) AS n FROM t WHERE y = x + 1") == [{"n": 10}]
    j = p.run(t.y).wait()
    assert progress(j)["held"]["done"] == 0, "a move keeps the results and the cache"


def test_fg_tables_lists_every_writer_of_a_writers_table(p):
    """5.62 (open-fixes 4i.11): `fg.tables` and `fg.ops WHERE current` come from the
    coordinator's definitions, where a writers table has every writer (op and table writers):
    every writer's op is current and every writer's columns are the table's."""
    yt = p.table("yt", [{"id": "a", "audio": "x yy"}])
    lj = p.table("lj", [{"id": "a", "audio": "zzz"}])
    local = p.table("local", [{"id": "l", "audio": "local", "note": "by hand"}])
    p.table("clips", fg.op(pieces)(yt.audio))
    p.table("clips", fg.op(pieces_upper)(lj.audio))
    clips = p.table("clips", local)
    assert p.run(clips).wait().status == "succeeded"
    [r] = rows(p, "SELECT name, kind, columns, rows FROM fg.tables WHERE name = 'clips'")
    assert (r["kind"], r["rows"]) == ("op", 4)
    assert {"audio", "note"} <= {c["name"] for c in r["columns"]}, "the table writer's columns are listed"
    current = {o["name"] for o in rows(p, "SELECT name FROM fg.ops WHERE current")}
    assert {"pieces", "pieces_upper"} <= current, "every op writer is current, not only the last"
    # plan gap: no public fg.tables column carries the writers and their ranks of 5.62
    # (__init__.pyi lists name, kind, doc, op, columns, rows, ...); only what they imply is checked.


def pieces(audio: str) -> Iterator[dict]:
    for k, part in enumerate(audio.split()):
        yield {"id": str(k), "audio": part}


def pieces_upper(audio: str) -> Iterator[dict]:
    for k, part in enumerate(audio.split()):
        yield {"id": str(k), "audio": part.upper()}


ONE_ROW = """
import json, os
from typing import Iterator

def note(what, x):
    with open({ec!r}, "a") as f:
        f.write(json.dumps({{"op": what, "x": x, "host": os.environ.get("FG_HOST_ID")}}) + "\\n")

def one(x: int) -> Iterator[dict]:
    note("one", x)
    yield {{"y": x}}
"""


def test_postgres_catalog_keeps_every_row_of_5000_concurrent_appends(tmp_path, monkeypatch, module, counter, postgres):
    """open-fixes C-EXEC-006, 5.51-5.52: one catalog transaction per commit, reads wait for the
    transactions in flight, nodes open no catalog: 5,000 rows appended by 4 nodes at once are
    all in the table and in the catalog's versions, with at most 4 connections per node."""
    c = Cluster(tmp_path / "c", postgres)
    try:
        hosts = [f"h{i}" for i in range(1, 5)]
        for h in hosts:
            c.node(h)
        m = module(ONE_ROW.format(ec=counter.path))
        p = c.project(monkeypatch)
        t = p.table("t", [{"id": f"r{i}", "x": i} for i in range(5000)])
        out = p.table("out", fg.op(m.one, key=None)(t.x))

        def connections() -> int:
            got = subprocess.run(
                ["psql", postgres, "-At", "-c", "SELECT count(*) FROM pg_stat_activity WHERE datname = 'postgres'"],
                capture_output=True,
                text=True,
                check=True,
            )
            return int(got.stdout.strip())

        peak, done = [0], threading.Event()

        def sample():
            while not done.is_set():
                peak[0] = max(peak[0], connections())
                time.sleep(0.1)

        sampler = threading.Thread(target=sample)
        sampler.start()
        try:
            job = p.run(out).wait(300)
        finally:
            done.set()
            sampler.join()
        assert job.status == "succeeded", job._error
        assert {e["host"] for e in counter()} == set(hosts), "rows came from 4 nodes"
        assert rows(p, "SELECT count(*) AS n, count(DISTINCT _id) AS u FROM out") == [{"n": 5000, "u": 5000}]
        assert rows(p, "SELECT sum(rows) AS n FROM fg.versions WHERE table_name = 'out'") == [{"n": 5000}]
        assert peak[0] <= 4 * len(hosts) + 1, f"{peak[0]} connections (the sampler's own psql is one)"
    finally:
        c.close()


def test_gc_during_running_column_op_does_not_compact_uncovered_fragments(tmp_path, monkeypatch, module):
    """Hourly/manual GC must not compact newly appended uncovered fragments while a running
    job's column op (OpFiles) has not covered them yet."""
    m = gated(module, tmp_path)
    monkeypatch.setenv("FG_RETENTION", "0")
    p = tm_project(tmp_path, monkeypatch)
    t = p.table("t", [{"id": "r0", "x": 0}])
    t["y"] = fg.op(m.held)(t.x)
    job = p.run(t, t.y)
    try:
        wait_for(lambda: (tmp_path / "started").exists(), what="the op under way")
        # Append 15 new fragments after lease start (absent from static lease_fragments).
        for i in range(1, 16):
            t.append([{"id": f"r{i}", "x": i}])
        before = fragment_ids(p, "t")
        assert len(before) == 16, before
        p.gc()
        assert fragment_ids(p, "t") == before, "gc compacted uncovered fragments of a running column writer"
        assert "gc" not in {k for k, *_ in version_rows(tm_catalog(p), "t")}
        (tmp_path / "gate").touch()
        assert job.wait(120).status == "succeeded", job._error
    finally:
        (tmp_path / "gate").touch()
    assert rows(p, "SELECT count(*) AS n FROM t WHERE y = x + 1") == [{"n": 16}]

