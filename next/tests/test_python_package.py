"""New tests of spec 4.6-9.5 (open-fixes §3-§4): graph diagrams and planning texts, and the
Python package (spec §9): codec limits, op keys, git state, test-mode workers, code refs."""

import dataclasses
import importlib
import pathlib
import subprocess
import sys
import textwrap
import time
from collections.abc import Iterator

import pytest

import fieldgraph as fg
from conftest import progress, rows


def box(g, title):
    """The box of diagram `g` titled `title`."""
    [b] = [b for b in g["boxes"] if b["title"] == title]
    return b


# ── graph: diagrams and planning (spec 4.6, 4.7) ─────────────────────────────


STEPS = """
def plus(x: int) -> int:
    return x + {k}

def times(y: int) -> int:
    return y * 10
"""


def test_diagram_marks_steps_current_data_behind_and_code_behind(p, module):
    """Spec 4.7 (open-fixes 4c.13): each op box of `p.diagram` has a status: "current",
    "data behind" (its code is current and coverage has uncovered rows) or "code behind"
    (planning would report it in `PlanError::Stale`: its definition changed)."""
    m = module(STEPS.format(k=1))
    t = p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    t["y"] = fg.op(m.plus)(t.x)
    t["z"] = fg.op(m.times)(t.y)
    assert p.run(t.y, t.z).wait().status == "succeeded"
    # plan gap: the plan names no JSON key for `NodeBox.status` in the `draw` reply; the test reads the box's "status" (a run's status sits under "run")
    g = p.diagram(t.z)
    assert box(g, "op `plus`")["status"] == "current"
    assert box(g, "op `times`")["status"] == "current"

    t.append([{"id": "c", "x": 3}])
    g = p.diagram(t.z)
    assert box(g, "op `plus`")["status"] == "data behind", "a new row no job computed"
    assert box(g, "op `times`")["status"] == "data behind"
    assert p.run(t.y, t.z).wait().status == "succeeded"
    assert box(p.diagram(t.z), "op `plus`")["status"] == "current"

    m = module(STEPS.format(k=2))
    t["y"] = fg.op(m.plus)(t.x)
    t["z"] = fg.op(m.times)(t.y)
    g = p.diagram(t.z)
    assert box(g, "op `plus`")["status"] == "code behind", "its code changed since it ran"
    assert box(g, "op `times`")["status"] == "current", "its own code and rows are current"
    assert rows(p, "SELECT count(*) AS n FROM fg.jobs")[0]["n"] == 2, "a diagram runs nothing"


def test_diagram_does_not_draw_cte_names(p):
    """Spec 4.7 (open-fixes 4h F5): a view's boxes are its `View.inputs` from
    `referenced_tables`, which leaves out the names its own `WITH` clauses define and
    derived-table aliases."""
    p.table("docs", [{"id": "a", "n": 1}, {"id": "b", "n": 5}])
    p.table("tags", [{"id": "a", "tag": "x"}])
    v = p.view(
        "big",
        "WITH recent AS (SELECT _id, n FROM docs WHERE n > 0) "
        "SELECT r._id, r.n, sub.tag FROM recent r "
        "LEFT JOIN (SELECT _id, tag FROM tags) AS sub ON r._id = sub._id",
    )
    g = p.diagram(v)
    titles = {b["title"] for b in g["boxes"]}
    assert {"editable table `docs`", "editable table `tags`", "view `big`"} <= titles, titles
    named = [b["title"] for b in g["boxes"]] + [e["from"] for e in g["edges"]] + [e["to"] for e in g["edges"]]
    assert not [n for n in named if "recent" in n or "sub" in n], named
    assert p.run(v).wait().status == "succeeded"
    assert rows(p, "SELECT _id, n, tag FROM big ORDER BY _id") == [
        {"_id": "a", "n": 1, "tag": "x"},
        {"_id": "b", "n": 5, "tag": None},
    ]


def add_one(x: int) -> int:
    return x + 1


def test_diagram_of_a_500_node_graph_takes_under_a_second(p):
    """Open-fixes 4g (`fg diagram` spun 28 CPU-minutes): `describe` is O(nodes + edges) and
    box statuses come from coordinator memory, so 500 chained ops draw in under a second."""
    t = p.table("t", [{"id": "a", "x": 0}])
    prev = t.x
    ops = []
    for i in range(500):
        op = fg.op(add_one, name=f"add{i}")
        ops.append(op)
        t[f"c{i}"] = op(prev)
        prev = t[f"c{i}"]
    # The client's op keys are hashed (and cached) before the clock starts: the test times
    # the diagram, not Python key hashing.
    for op in ops:
        assert op._op_key
    p.diagram(prev)
    start = time.monotonic()
    g = p.diagram(prev)
    took = time.monotonic() - start
    assert sum(b["title"].startswith("op `add") for b in g["boxes"]) == 500
    assert took < 1.0, f"p.diagram of 500 ops took {took:.2f} s"


def test_a_diamond_through_an_unlisted_step_is_a_planning_error(p):
    """Spec 4.6 (open-fixes 3.2 Rule 6): a listed step reading an unlisted stored per-row step
    both directly and through another unlisted per-row step is refused at planning with
    `Diamond`: "<node> reads <through> twice through unlisted per-row steps; list <through>"."""
    t = p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    t["a"] = fg.op(add_one, name="first")(t.x)
    t["b"] = fg.op(add_one, name="second")(t.a)
    t["c"] = fg.op(lambda a, b: a + b, name="both")(t.a, t.b)
    assert p.run(t.a, t.b).wait().status == "succeeded"
    jobs = rows(p, "SELECT count(*) AS n FROM fg.jobs")
    with pytest.raises(
        ValueError, match=r'op "both" reads t\.a twice through unlisted per-row steps; list t\.a'
    ) as e:
        p.run(t.c)
    assert type(e.value).__name__ == "PlanningError"
    assert rows(p, "SELECT count(*) AS n FROM fg.jobs") == jobs, "no job was recorded"
    j = p.run(t.a, t.b, t.c).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT c FROM t ORDER BY _pos") == [{"c": 5}, {"c": 7}]


# ── codec (spec 9.3, 9.4) ─────────────────────────────────────────────────────


def huge(x: int) -> int:
    return 2**70 if x == 2 else x * 10


def test_an_int_op_returning_a_huge_int_fails_that_row_only(p):
    """Spec 9.3 (C8): `-> int` is Int64; a computed int beyond int64 fails its row only, with
    "<table>.<column>: <op> returned <value>, which is beyond int64, for row <_id>"; the
    other rows of its batch commit and the job ends `partial`."""
    t = p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}, {"id": "c", "x": 3}])
    t["y"] = fg.op(huge)(t.x)
    j = p.run(t.y).wait()
    assert j.status == "partial", j._error
    [err] = rows(p, "SELECT op, _id, message FROM fg.errors WHERE job = ?", [j.id])
    assert err["op"] == "huge" and err["_id"] == "b"
    assert err["message"] == f"t.y: huge returned {2**70}, which is beyond int64, for row b"
    assert rows(p, "SELECT _id, y FROM t ORDER BY _pos") == [
        {"_id": "a", "y": 10},
        {"_id": "b", "y": None},
        {"_id": "c", "y": 30},
    ], "no value is stored with lost precision; the batch's other rows commit"
    assert rows(p, "SELECT arrow_typeof(y) AS ty FROM t LIMIT 1") == [{"ty": "Int64"}], "-> int is Int64"


@dataclasses.dataclass
class Tagged:
    id: str
    extra: dict[str, str] = dataclasses.field(default_factory=dict)


def tags(n: int) -> Iterator[Tagged]:
    yield Tagged("a", {"lang": "en"})
    yield Tagged("b", {"speaker": "s1", "split": "train"})


def raw_rows(n: int) -> Iterator[dict]:
    yield {"id": "r0", "audio": "a.wav", "lang": "en"}
    yield {"id": "r1", "audio": "b.wav", "speaker": "s2"}


def recording(row: dict) -> Tagged:
    """Stands in for `examples/speech/library/sources.py` `hf_recording`: every input key that
    is not used, not private and not the yield table's `type` column goes into `extra`."""
    used = {"id", "audio", "type"}
    return Tagged(row["id"], {k: str(v) for k, v in row.items() if k not in used and not k.startswith("_")})


def test_extra_map_holds_only_given_keys(p):
    """Spec 9.4 (open-fixes 4g): a field annotated `dict[K, V]` is a map holding only each
    value's own keys; the reported `{type: dict}` entry was the `type` column of the
    `.of(dict)` input row (a documented yield-table column), skipped by the example."""
    t = p.table("tagged", fg.op(tags)(n=2))
    assert p.run(t).wait().status == "succeeded"
    assert p.get(t.extra) == [{"lang": "en"}, {"speaker": "s1", "split": "train"}]
    keys = rows(p, "SELECT _id, map_keys(extra) AS k FROM tagged ORDER BY _pos")
    assert [sorted(r["k"]) for r in keys] == [["lang"], ["speaker", "split"]]

    run = fg.op(raw_rows)(n=2)
    raw = p.table("raw", run.of(dict))
    raw["rec"] = fg.op(recording)(raw)
    j = p.run(run, raw, raw.rec).wait()
    assert j.status == "succeeded", j._error
    assert {r["type"] for r in rows(p, "SELECT type FROM raw")} == {"dict"}, "the documented column"
    # plan gap: next/examples/speech does not exist yet, so `hf_recording` itself (its skip of `type`, spec §10 item 7) is checked through the stand-in above
    keys = rows(p, "SELECT map_keys(rec['extra']) AS k FROM raw ORDER BY _pos")
    assert [sorted(r["k"]) for r in keys] == [["lang"], ["speaker"]], "no `type` key"


# ── op keys (spec 9.4) ────────────────────────────────────────────────────────


OWN_PATH = """
import os

def read_own(x: int, path: str = __file__, where: str = os.path.dirname(__file__)) -> int:
    return x + len(path) + len(where) + len(__name__)

def read_literal(x: int, path: str = {literal!r}) -> int:
    return x + len(path)
"""


def _import_from(monkeypatch, root: pathlib.Path, literal: str):
    """`ownpath` from project `root`, as a script there imports it."""
    root.mkdir(parents=True)
    (root / "pyproject.toml").write_text('[project]\nname = "proj"\nversion = "0"\n')
    (root / "ownpath.py").write_text(textwrap.dedent(OWN_PATH.format(literal=literal)))
    monkeypatch.chdir(root)
    monkeypatch.setattr(sys, "argv", [str(root / "run.py")])
    monkeypatch.syspath_prepend(str(root))
    sys.modules.pop("ownpath", None)
    importlib.invalidate_caches()
    return importlib.import_module("ownpath")


def test_an_op_reading_its_own_file_path_keeps_its_key_after_the_project_moves(tmp_path, monkeypatch):
    """Spec 9.4 (open-fixes 4f-B): `op_key` maps strings equal to the op module's `__file__`,
    its directory, `project_root` and `__name__` to `<file>`, `<dir>`, `<root>`, `<module>`,
    so a moved checkout keeps its keys; a changed literal path elsewhere still re-keys."""
    a = _import_from(monkeypatch, tmp_path / "a" / "proj", "/data/one")
    key_a, literal_a = fg.op(a.read_own)._op_key, fg.op(a.read_literal)._op_key
    b = _import_from(monkeypatch, tmp_path / "b" / "proj", "/data/two")
    assert b.__file__ != a.__file__
    assert fg.op(b.read_own)._op_key == key_a, "the moved project keeps the op's key"
    assert fg.op(b.read_literal)._op_key != literal_a, "another literal path is another key"
    p = fg.project("moved", store=str(tmp_path / "store"))
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(b.read_own)(t.x)
    j = p.run(t.y).wait()
    assert j.status == "succeeded", j._error
    [op] = rows(p, "SELECT op_key FROM fg.ops WHERE name = 'read_own' AND current")
    assert op["op_key"] == key_a


def fourfold(x: int) -> int:
    return 4 * x


def fourfold_lists(x: list[int]) -> list[int]:
    return [4 * v for v in x]


class Offset:
    def __init__(self, by: int):
        self.by = by

    def __call__(self, x: int) -> int:
        return x + self.by


def test_fg_calls_op_key_equals_fg_ops_key(p):
    """Spec 9.4 (open-fixes 4g, RF:956): `fg.ops` and `fg.calls` use one `op_key`: per-row
    batches, batched ops, ops with `init=` and worker counts record the key `fg.ops` shows."""
    t = p.table("t", [{"id": str(i), "x": i} for i in range(6)])
    plain = fg.op(fourfold)
    batched = fg.op(fourfold_lists, batch=fg.Batch(max_items=4))
    offset = fg.op(Offset, init={"by": 3})
    t["a"], t["b"], t["c"] = plain(t.x), batched(t.x), offset(t.x)
    p.worker("pair", ops=[batched], count=2)
    j = p.run(t.a, t.b, t.c).wait()
    assert j.status == "succeeded", j._error
    for op in (plain, batched, offset):
        [defined] = rows(p, "SELECT op_key FROM fg.ops WHERE name = ? AND current", [op.name])
        called = rows(p, "SELECT DISTINCT op_key FROM fg.calls WHERE job = ? AND op = ?", [j.id, op.name])
        assert called == [defined], op.name
        assert defined["op_key"] == op._op_key


# ── client project: git state, code refs (spec 9.4, 9.5) ─────────────────────


def _git(cwd, *args):
    subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
        cwd=cwd,
        check=True,
        capture_output=True,
    )


def test_an_untracked_file_sets_git_dirty_hash(p, tmp_path, monkeypatch):
    """Spec 9.4 (open-fixes 4g): the dirty hash covers untracked files that the bundle
    includes, so a run with only an untracked change records a `git_dirty_hash`."""
    proj = tmp_path / "proj"
    proj.mkdir()
    (proj / "pyproject.toml").write_text('[project]\nname = "proj"\nversion = "0"\n')
    (proj / "settings.py").write_text("LR = 1\n")
    _git(proj, "init", "-q")
    _git(proj, "add", "-A")
    _git(proj, "commit", "-q", "-m", "first")
    monkeypatch.chdir(proj)
    monkeypatch.setattr(sys, "argv", [str(proj / "run.py")])
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(fourfold)(t.x)

    def dirty():
        j = p.run(t.y).wait()
        assert j.status == "succeeded", j._error
        [job] = rows(p, "SELECT git_commit, git_dirty_hash FROM fg.jobs WHERE id = ?", [j.id])
        assert job["git_commit"]
        return job["git_dirty_hash"]

    assert dirty() is None, "a clean tree"
    (proj / "notes.py").write_text("A = 1\n")
    first = dirty()
    assert first is not None, "an untracked file the bundle includes makes the tree dirty"
    (proj / "notes.py").write_text("A = 2\n")
    second = dirty()
    assert second not in (None, first), "the hash covers the untracked file's content"


FINDER = """
from typing import Iterable, Iterator

def first_row(rows: Iterable[dict]) -> dict:
    for r in rows:
        return {"id": r["id"], "x": r["x"]}
    return {}

def words(text: str) -> Iterator[dict]:
    for i, w in enumerate(text.split()):
        yield {"n": i, "w": w}

def size(w: str) -> int:
    return len(w)
"""


def test_a_run_from_another_directory_finds_its_nodes(p, tmp_path, monkeypatch):
    """Open-fixes 4g ("unknown node n5" from another cwd): node ids come from the graph spec,
    never from paths relative to the cwd; the client sends `project_root`-relative code refs."""
    proj = tmp_path / "proj"
    (proj / "jobs").mkdir(parents=True)
    (proj / "pyproject.toml").write_text('[project]\nname = "proj"\nversion = "0"\n')
    (proj / "finder_ops.py").write_text(textwrap.dedent(FINDER))
    (tmp_path / "elsewhere").mkdir()
    monkeypatch.syspath_prepend(str(proj))
    monkeypatch.setattr(sys, "argv", [str(proj / "jobs" / "run.py")])
    monkeypatch.chdir(tmp_path / "elsewhere")
    sys.modules.pop("finder_ops", None)
    m = importlib.import_module("finder_ops")
    docs = p.table("docs", [{"id": "a", "x": 1, "text": "one two"}, {"id": "b", "x": 2, "text": "three"}])
    first = fg.op(m.first_row)(docs)
    parts = p.table("parts", fg.op(m.words, key=None)(docs.text))
    parts["len"] = fg.op(m.size)(parts.w)
    j = p.run(first, parts, parts.len).wait()
    assert j.status == "succeeded", j._error
    assert p.get(first) == {"id": "a", "x": 1}
    assert rows(p, "SELECT w, len FROM parts ORDER BY _pos") == [
        {"w": "one", "len": 3},
        {"w": "two", "len": 3},
        {"w": "three", "len": 5},
    ]


def counted(x: int) -> int:
    return 3 * x


def test_an_op_beside_its_graph_records_its_table(p):
    """Open-fixes 4g, spec 9.2 (W1): an op used as a column and inside a graph is one call
    (`_named_twin`), and the twin gets the table of its column: every op-cache entry names
    the table (`__fg_table`), none is NULL."""
    import lance

    thrice = fg.op(counted)
    plus = fg.op(add_one, name="plus_one")

    @fg.graph
    def thrice_plus(x: int) -> int:
        return plus(thrice(x))

    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    t["d"] = thrice(t.x)
    t["g"] = thrice_plus(t.x)
    j = p.run(t.d, t.g).wait()
    assert j.status == "succeeded", j._error
    assert progress(j)["counted"]["done"] == 3, "one call per row"
    assert rows(p, "SELECT d, g FROM t ORDER BY _pos") == [{"d": 0, "g": 1}, {"d": 3, "g": 4}, {"d": 6, "g": 7}]
    cache = lance.dataset(f"{p._runtime.store_uri}/cache/counted.lance")
    assert set(cache.to_table(columns=["__fg_table"]).column("__fg_table").to_pylist()) == {"t"}


# ── test-mode workers (spec 9.4) ─────────────────────────────────────────────


DRAWS = """
import random, time
from typing import Iterable, Iterator

def draw_a(rows: Iterable[dict]) -> Iterator[dict]:
    for r in rows:
        time.sleep(0.003)
        yield {"x": r["x"], "r": random.random()}

def draw_b(rows: Iterable[dict]) -> Iterator[dict]:
    for r in rows:
        a = random.random()
        time.sleep(0.002)
        yield {"x": r["x"], "r": a + random.random()}
"""


@pytest.mark.in_process("test mode runs both streaming calls on threads of this process")
def test_two_streaming_calls_in_test_mode_draw_independent_numbers(p, module):
    """Spec 9.4 (open-fixes 4i.4-6 rule 1): in test mode every call, streaming calls
    included, gets its own `random.Random` (and NumPy generator) seeded from its call seed
    through `contextvars`, so two streaming calls running at once never share a stream: each
    draws what it draws alone."""
    m = module(DRAWS)
    t = p.table("t", [{"id": str(i), "x": i} for i in range(40)])
    a, b = fg.op(m.draw_a), fg.op(m.draw_b)
    out_a, out_b = p.table("out_a", a(t)), p.table("out_b", b(t))

    def drawn(*targets, refresh):
        j = p.run(*targets, refresh=refresh).wait()
        assert j.status == "succeeded", j._error
        return [[r["r"] for r in rows(p, f"SELECT r FROM {t.name} ORDER BY _pos")] for t in targets]

    [alone_a] = drawn(out_a, refresh=[a])
    [alone_b] = drawn(out_b, refresh=[b])
    assert len(set(alone_a)) == 40, "draws within one call differ"
    for i in range(5):
        assert drawn(out_a, out_b, refresh=[a, b]) == [alone_a, alone_b], f"run {i}"


DDP = """
import os
from typing import Iterable

def reduce_ranks(rows: Iterable[dict]) -> float:
    import torch
    import torch.distributed as dist

    dist.init_process_group("gloo")
    total = torch.tensor([float(dist.get_rank())])
    dist.all_reduce(total)
    n = sum(1 for _ in rows)
    out = torch.tensor([float(n)])
    dist.all_reduce(out)
    with open(os.environ["FG_TEST_DDP_LOG"], "a") as f:
        f.write(f"{dist.get_rank()} {os.getpid()} {total.item()}\\n")
    dist.destroy_process_group()
    return total.item() + out.item()

class Reducer:
    def all_reduce(self) -> float:
        import torch
        import torch.distributed as dist

        if not dist.is_initialized():
            dist.init_process_group("gloo")
        t = torch.tensor([float(dist.get_rank())])
        dist.all_reduce(t)
        return t.item()
"""


def test_ddp_all_reduce_in_test_mode_ends(tmp_path, monkeypatch, module):
    """Spec 9.4 (open-fixes 4g): a DDP call with ranks > 1 in test mode starts one
    `python -m fieldgraph.workers` child process per rank (thread ranks hang `all_reduce`),
    with the rank env a node gives, so `all_reduce` ends and the job succeeds."""
    pytest.importorskip("torch")
    import os

    log = tmp_path / "ranks.txt"
    monkeypatch.setenv("FG_TEST_DDP_LOG", str(log))
    m = module(DDP)
    p = fg.project("ddp", store=str(tmp_path / "store"))
    t = p.table("t", [{"id": str(i), "x": i} for i in range(6)])
    reduce = fg.op(m.reduce_ranks)
    value = reduce(t)
    p.worker("ranks", ops=[reduce], count=2)
    j = p.run(value).wait(120)
    assert j.status == "succeeded", j._error
    ranks = [ln.split() for ln in log.read_text().splitlines()]
    assert sorted(r[0] for r in ranks) == ["0", "1"]
    assert {r[2] for r in ranks} == {"1.0"}, "gloo all_reduce of ranks 0 and 1"
    assert all(int(r[1]) != os.getpid() for r in ranks), "each rank is a child process"
    assert len({r[1] for r in ranks}) == 2
    assert p.get(value) == 1.0 + 6.0, "every row was dealt to some rank"

    # The reported hang was a DDP actor's all_reduce (pass3-ACT:37): the same rule.
    reducer = fg.op(m.Reducer)
    p.worker("actor_ranks", ops=[reducer], count=2)
    actor = p.actor("reducer", reducer)
    try:
        assert actor.all_reduce().result(timeout=120) == 1.0
    finally:
        actor.stop()
