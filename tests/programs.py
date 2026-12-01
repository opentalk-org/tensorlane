"""Random fieldgraph programs, their plain-Python oracle and readers, for the behaviour-category
suites (docs/tests.md, "Behaviour categories"). A `Case` renders as the script it runs, so a
Hypothesis failure prints a minimal runnable program. Ops write `<ctl>/log` lines (`tag pid`) and
hold while `<ctl>/hold` names their input and `<ctl>/gate` is missing (kill points)."""

import dataclasses
import os
import time
import uuid
from collections.abc import Iterator
from pathlib import Path

from hypothesis import HealthCheck, assume, settings
from hypothesis import strategies as st
from hypothesis.internal.conjecture import engine

import fieldgraph as fg

EXTRAS = ("expand", "stream", "value", "view", "join")
SHAPES = ("row", "batch", *EXTRAS)


def note(ctl: str, tag: str, x) -> None:
    if not ctl:
        return
    with open(os.path.join(ctl, "log"), "a") as f:
        f.write(f"{tag} {os.getpid()}\n")
    hold, gate = os.path.join(ctl, "hold"), os.path.join(ctl, "gate")
    if os.path.exists(hold) and Path(hold).read_text() == f"{tag}:{x}":
        Path(ctl, "held").write_text(str(os.getpid()))
        while not os.path.exists(gate):
            time.sleep(0.01)


def affine(x: int, a: int, b: int, ctl: str) -> int:
    note(ctl, "row", x)
    return (a * x + b) % 997


def affine_batch(xs: list[int], a: int, b: int, ctl: str) -> list[int]:
    for x in xs:
        note(ctl, "batch", x)
    return [(a * x + b) % 997 for x in xs]


def children(pid: str, x: int, n: int, ctl: str) -> Iterator[dict]:
    note(ctl, "expand", x)
    for i in range(x % n):
        yield {"id": f"{pid}.{i}", "v": 10 * x + i}


def running(rows: Iterator[dict], ctl: str) -> Iterator[dict]:
    acc = 0
    for r in rows:
        note(ctl, "stream", r["x"])
        acc += r["x"]
        yield {"id": f"s{r['id']}", "s": acc}


def total(xs: Iterator[int], ctl: str) -> int:
    note(ctl, "value", 0)
    return sum(xs)


@dataclasses.dataclass(frozen=True)
class Stage:
    kind: str  # "row" | "batch"
    src: int  # -1: x, else an earlier stage
    a: int
    b: int


@dataclasses.dataclass(frozen=True)
class Program:
    rows: tuple[tuple[str, int], ...]
    stages: tuple[Stage, ...]
    extras: tuple[str, ...] = ()
    k: int = 3  # view threshold, expansion modulus

    def last(self) -> str:
        return f"c{len(self.stages) - 1}" if self.stages else "x"

    def literal(self) -> str:
        return "[" + ", ".join(f"{{'id': {i!r}, 'x': {x}}}" for i, x in self.rows) + "]"

    def stage_line(self, i: int, o: dict) -> str:
        s = self.stages[i]
        src = "t.x" if s.src < 0 else f"t.c{s.src}"
        opts = f", profile={o['profile']!r}" if o.get("profile") else ""
        if s.kind == "batch":
            batch = o.get("batch", (4, 50))
            opts += f", batch=fg.Batch(max_items={batch[0]}, max_wait_ms={batch[1]})"
        fn = "affine_batch" if s.kind == "batch" else "affine"
        return f"t['c{i}'] = fg.op({fn}, name='c{i}'{opts})({src}, {s.a}, {s.b}, ctl)"

    def script(self, o: dict | None = None) -> list[str]:
        """Definition lines; `o` holds placement options: batch, profile, index, disk_cache."""
        o = o or {}
        place = "".join(f", {k}={o[k]!r}" for k in ("index", "disk_cache") if k in o)
        lines = [f"t = p.table('t', {self.literal()}{place})"]
        lines += [self.stage_line(i, o) for i in range(len(self.stages))]
        last = self.last()
        extra = {
            "expand": f"kids = p.table('kids', fg.op(children)(t.id, t.{last}, {self.k}, ctl))",
            "stream": "run = p.table('run', fg.op(running)(t, ctl))",
            "value": "tot = fg.op(total)(t.x, ctl)",
            "view": f"v = p.view('v', 'SELECT _id, {last} AS z FROM t WHERE x > {self.k}')",
            "join": f"u = p.table('u', {self.joined()})\n"
            f"j = p.view('j', 'SELECT t._id, t.{last} AS z, u.w FROM t JOIN u ON u._id = t._id')",
        }
        return lines + [extra[e] for e in self.extras]

    def joined(self) -> str:
        return "[" + ", ".join(f"{{'id': {i!r}, 'w': {x * 2}}}" for i, x in self.rows[::2]) + "]"

    def targets(self) -> str:
        names = {"expand": "kids", "stream": "run", "value": "tot", "view": "v", "join": "j"}
        listed = ["t"] if self.stages or not self.extras else []  # an unread editable table is refused
        return ", ".join([*listed, *(names[e] for e in self.extras)])

    def run_line(self) -> str:
        return f"assert p.run({self.targets()}).wait(60).status == 'succeeded'"

    def __repr__(self) -> str:
        return "\n" + "\n".join([*self.script(), self.run_line()])


def columns(prog: Program) -> list[list]:
    """Oracle: `t` rows as [id, x, c0, ...]."""
    out = []
    for i, x in prog.rows:
        vals = [x]
        for s in prog.stages:
            vals.append((s.a * vals[s.src + 1] + s.b) % 997)
        out.append([i, *vals])
    return out


def oracle(prog: Program) -> dict:
    t = columns(prog)
    out: dict = {"t": [tuple(r) for r in t]}
    acc, last = 0, len(prog.stages) + 1
    if "expand" in prog.extras:
        out["kids"] = []
        for r in t:
            out["kids"] += [(f"{r[0]}.{i}", 10 * r[last] + i) for i in range(r[last] % prog.k)]
    if "stream" in prog.extras:
        out["run"] = []
        for r in t:
            acc += r[1]
            out["run"].append((f"s{r[0]}", acc))
    if "value" in prog.extras:
        out["tot"] = sum(r[1] for r in t)
    if "view" in prog.extras:
        out["v"] = [(r[0], r[last]) for r in t if r[1] > prog.k]
    if "join" in prog.extras:
        w = {i: 2 * x for i, x in prog.rows[::2]}
        out["j"] = sorted((r[0], r[last], w[r[0]]) for r in t if r[0] in w)
    return out


def snapshot(p, prog: Program, ns: dict | None = None) -> dict:
    """The committed state in the oracle's shape (`ns`: the script's names, for the Value)."""
    cols = ", ".join(["_id", "x", *(f"c{i}" for i in range(len(prog.stages)))])
    q = {
        "t": f"SELECT {cols} FROM t ORDER BY _pos",
        "kids": "SELECT _id, v FROM kids ORDER BY _pos",
        "run": "SELECT _id, s FROM run ORDER BY _pos",
        "v": "SELECT _id, z FROM v ORDER BY _pos",
        "j": "SELECT _id, z, w FROM j ORDER BY _id",
    }
    out = {"t": rows(p, q["t"])}
    for name in ("kids", "run", "v", "j"):
        if {"kids": "expand", "run": "stream", "v": "view", "j": "join"}[name] in prog.extras:
            out[name] = rows(p, q[name])
    if "value" in prog.extras:
        out["tot"] = p.get(ns["tot"]) if ns else None
    return out


def raw(p, prog: Program) -> dict:
    """Every stored output as Arrow (user columns, `_id`, `_pos`) for byte equality."""
    names = [
        "t",
        *({"expand": "kids", "stream": "run", "view": "v", "join": "j"}.get(e) for e in prog.extras),
    ]
    return {n: p.sql(f"SELECT *, _pos FROM {n} ORDER BY _pos").to_arrow() for n in names if n}


def rows(p, query: str) -> list[tuple]:
    return [tuple(r.values()) for r in p.sql(query).to_pylist()]


def keys(p) -> dict:
    return {
        r["name"]: r["op_key"] for r in p.sql("SELECT name, op_key FROM fg.ops WHERE current").to_pylist()
    }


def execute(p, lines: list[str], ctl: str = "", ns: dict | None = None) -> dict:
    ops = {f.__name__: f for f in (affine, affine_batch, children, running, total)}
    ns = ns if ns is not None else {"p": p, "fg": fg, "ctl": ctl, **ops}
    exec(compile("\n".join(lines), "<program>", "exec"), ns)  # noqa: S102 (the printed program)
    return ns


@st.composite
def programs(draw, shape: str = "row", extras: tuple[str, ...] | None = None, max_rows: int = 6) -> Program:
    n = draw(st.integers(1, max_rows))
    xs = draw(st.lists(st.integers(0, 9), min_size=n, max_size=n))
    kinds = ["row", "batch"] if shape in ("row", "batch") else ["row"]
    stages = []
    for i in range(draw(st.integers(1 if shape in ("row", "batch") else 0, 3))):
        kind = shape if i == 0 and shape == "batch" else draw(st.sampled_from(kinds))
        stages.append(
            Stage(kind, draw(st.integers(-1, i - 1)), draw(st.integers(1, 3)), draw(st.integers(0, 5)))
        )
    chosen = extras if extras is not None else ((shape,) if shape in EXTRAS else ())
    chosen = tuple(sorted(draw(chosen))) if isinstance(chosen, st.SearchStrategy) else chosen
    prog = Program(
        tuple((f"r{i}", x) for i, x in enumerate(xs)), tuple(stages), chosen, draw(st.integers(2, 4))
    )
    # An expansion with no children declares no columns (model.md), so `kids` would have no `v`.
    assume("expand" not in chosen or oracle(prog)["kids"])
    return prog


def bounded(n: int, shrink_seconds: int = 20):
    """Random-seed settings: `n` examples, shrinking cut at `shrink_seconds` (a private Hypothesis
    knob, read when shrinking starts) so a red test still reports within one 120 s command. A
    failure prints its `@reproduce_failure` blob, so it replays."""
    engine.MAX_SHRINKING_SECONDS = shrink_seconds
    return settings(
        max_examples=n,
        database=None,
        deadline=None,
        print_blob=True,
        suppress_health_check=[
            HealthCheck.function_scoped_fixture,
            HealthCheck.too_slow,
            HealthCheck.data_too_large,
        ],
    )


class Projects:
    """A brand-new project per call in the test's mode (examples never share state)."""

    def __init__(self, request):
        self.mode = request.node.callspec.params["mode"]
        self.tmp = request.getfixturevalue("tmp_path")
        self.cluster = request.getfixturevalue("cluster") if self.mode == "cluster" else None

    def new(self, mode: str | None = None):
        return self.open(*self.place(mode), mode)

    def place(self, mode: str | None = None) -> tuple[str, Path]:
        """A new project's name and store root, without opening it."""
        name = f"p{uuid.uuid4().hex[:8]}"
        if (mode or self.mode) == "cluster":
            return name, Path(self.cluster.store) / name
        return name, self.tmp / f"s-{name}"

    def open(self, name: str, store: Path, mode: str | None = None):
        if (mode or self.mode) == "cluster":
            return self.cluster.project(name), store
        return fg.project(name, store=str(store)), store

    def ctl(self) -> str:
        d = self.tmp / f"ctl-{uuid.uuid4().hex[:8]}"
        d.mkdir()
        return str(d)

    def open_line(self, name: str, store: Path) -> str:
        """Python that opens project `name` from another process."""
        if self.mode == "cluster":
            return f"p = fg.project({name!r}, cluster={self.cluster.clients!r})"
        return f"p = fg.project({name!r}, store={str(store)!r})"


def go(p, prog: Program, ctl: str = "", o: dict | None = None, lines=(), wait: float = 60, ns=None) -> dict:
    """Defines `prog` (or, given the names `ns` of an earlier script, only `lines`) on `p`, runs its
    targets and returns the script's names."""
    ns = execute(p, list(lines), ctl, ns) if ns is not None else execute(p, [*prog.script(o), *lines], ctl)
    job = eval(f"p.run({prog.targets()})", ns).wait(wait)
    assert job.status == "succeeded", f"{job.status}: {errors(p, job.id)}"
    return ns


def errors(p, job: str) -> list:
    q = f"SELECT op, _id, error_type, message FROM fg.errors WHERE job = '{job}'"
    return p.sql(q).to_pylist()[:5]
