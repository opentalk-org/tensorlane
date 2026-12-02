"""Op shapes for tests/test_robustness.py. `source(shape, g)` is Python source that defines the
row function `g` (source text) and `build(p, t, n="o", **opts) -> Out`: the shape `shape` over the
editable table `t` (columns id, x, k), every value of its output `n` computed by `g` of one input.
The text runs as a module from a file (`load`) or as a script's `__main__`, so the walker reads
real source. Views read an upstream row column `<n>_w`; the actor replies `g(x)` to each row of
`t`; `source` and `loop` do not read `t` (`inputs` gives the arguments `g` sees per shape)."""

import concurrent.futures
import dataclasses
import importlib
import json
import os
import re
import sys
import time
import uuid
from pathlib import Path

from conftest import run_script

SHAPES = ("row", "batch", "expand", "stream", "source", "set_view", "row_view", "live_join")
SHAPES += ("actor", "loop", "by", "ranks")
N = 4
HEAD = "import os\nfrom collections.abc import Iterator\n\nimport fieldgraph as fg\n\n"
STREAM = """
def fs(rows: Iterator[dict]) -> Iterator[dict]:
    for r in rows:
        yield {"id": r["id"], "v": g(r["x"])}
"""
VIEW = """
def build(p, t, n="o", **o):
    from robust_shapes import Out

    t[n + "_w"] = fg.op(g, name=n + "_w", **o)(t.x)
    v = p.view(n, SQL.format(n=n, t=t.name))
    return Out(p, [t[n + "_w"], v], v)
"""
OUT = """
def build(p, t, n="o", **o):
    from robust_shapes import Out

    out = p.table(n, fg.op({fn}, name=n, {opt}**o)({arg}))
    return Out(p, [out], out)
"""
SRC = {
    "row": """
def build(p, t, n="o", **o):
    from robust_shapes import Out

    t[n] = fg.op(g, name=n, **o)(t.x)
    return Out(p, [t[n]], t, n)
""",
    "batch": """
def fb(xs):
    return [g(x) for x in xs]

def build(p, t, n="o", **o):
    from robust_shapes import Out

    t[n] = fg.op(fb, name=n, batch=fg.Batch(max_items=1024), **o)(t.x)
    return Out(p, [t[n]], t, n)
""",
    "expand": '\ndef fe(x):\n    yield {"v": g(x)}\n' + OUT.format(fn="fe", opt="", arg="t.x"),
    "stream": STREAM + OUT.format(fn="fs", opt="", arg="t"),
    "by": STREAM + OUT.format(fn="fs", opt='by="k", ', arg="t"),
    "source": """
def fsrc(count: int) -> Iterator[dict]:
    for i in range(count):
        yield {"id": str(i), "v": g(i)}
"""
    + OUT.format(fn="fsrc", opt="", arg="4"),
    "set_view": '\nSQL = \'SELECT _id, first_value("{n}_w") AS v FROM "{t}" GROUP BY _id\'\n' + VIEW,
    "row_view": '\nSQL = \'SELECT _id, "{n}_w" AS v FROM "{t}"\'\n' + VIEW,
    "live_join": """
SQL = 'SELECT a._id, a."{n}_w" AS v FROM "{t}" a JOIN "{n}_s" s ON s._id = a.k'
"""
    # the literal after the op: a literal is stored at once (definitions.md:49), a bad option is not
    + VIEW.replace("    v = p.view", '    p.table(n + "_s", [{"id": "a"}, {"id": "b"}])\n    v = p.view', 1),
    "actor": """
class A:
    def call(self, x):
        return g(x)

def build(p, t, n="o", **o):
    from robust_shapes import Calls

    return Calls(p, p.actor(n + os.urandom(4).hex(), fg.op(A, name=n, **o)), t)
""",
    "loop": """
def learner(samples: Iterator[dict]) -> Iterator[dict]:
    yield {"id": "p0", "w": 0}
    for seen, _ in enumerate(samples, 1):
        if seen % 2 == 0:
            yield {"id": f"p{seen // 2}", "w": seen // 2}
            if seen // 2 >= 2:
                return

def explorer(policy: Iterator[dict]) -> Iterator[dict]:
    for pol in policy:
        for j in range(2):
            yield {"id": f"s{pol['w']}-{j}", "v": g(pol["w"])}

def build(p, t, n="o", **o):
    from robust_shapes import Out

    p.table(n + "_p", fg.op(learner, name=n + "_l", **o)(p.table(n)))
    out = p.table(n, fg.op(explorer, name=n, **o)(p.table(n + "_p")))
    return Out(p, [out], out)
""",
    "ranks": """
def fr(rows: Iterator[dict]) -> Iterator[dict]:
    for r in rows:
        yield {"id": f"{os.environ['RANK']}-{r['id']}", "v": g(r["x"])}

def build(p, t, n="o", **o):
    from robust_shapes import Out

    op = fg.op(fr, name=n, **o)
    p.worker(n, ops=[op], count=2)
    out = p.table(n, op(t))
    return Out(p, [out], out)
""",
}


def source(shape: str, g: str) -> str:
    return HEAD + g + "\n" + SRC[shape]


def load(tmp: Path, shape: str, g: str):
    """`source(shape, g)` imported as a fresh module from `tmp`, which joins `sys.path`."""
    name = f"rs_{uuid.uuid4().hex[:10]}"
    (tmp / f"{name}.py").write_text(source(shape, g))
    if str(tmp) not in sys.path:
        sys.path.insert(0, str(tmp))
    return importlib.import_module(name)


def rows(n: int = N) -> list[dict]:
    return [{"id": i, "x": i, "k": "ab"[i % 2]} for i in range(n)]


def inputs(shape: str, xs) -> list:
    """The arguments `g` is called with, as a multiset, for the shape over `t.x == xs`."""
    return {"loop": [0, 0, 1, 1, 2, 2], "source": list(range(N))}.get(shape, list(xs))


def first_error(text: str) -> str:
    """The last `...Error: ...` line of a traceback, else its last line."""
    lines = (
        re.findall(r"^\s*(\S*(?:Error|Exception|Conflict)\b.*)$", text, re.MULTILINE)
        or text.strip().splitlines()
    )
    return lines[-1][:300]


def norm(v):
    """A comparable plain form: dataclasses as dicts, arrays as (dtype, list)."""
    if dataclasses.is_dataclass(v) and not isinstance(v, type):
        return norm(dataclasses.asdict(v))
    if hasattr(v, "dtype") and hasattr(v, "tolist"):
        return ["array", str(v.dtype), v.tolist()]
    if isinstance(v, int | float) and not isinstance(v, bool):
        return float(v)  # 1 == 1.0, as Python compares them
    if isinstance(v, dict):  # a record over its column's keys: a missing key reads null (contracts.md §8.33)
        return {k: norm(x) for k, x in v.items() if x is not None}
    if isinstance(v, list | tuple):
        return [norm(x) for x in v]
    return v


def bag(values) -> list[str]:
    return sorted(json.dumps(norm(v), sort_keys=True, default=repr) for v in values)


def why(p, job, seconds: float | None = None) -> str:
    """A job's status, wait in seconds and first fg.errors rows (its recorded causes)."""
    sql = "SELECT op, _id, error_type, message FROM fg.errors WHERE job = $1 LIMIT 5"
    took = "" if seconds is None else f" after {seconds:.1f} s"
    return f"job {job.id} {job.status}{took}; fg.errors: {p.sql(sql, [job.id]).to_pylist()}"


class Out:
    """A built shape: `run()` submits its targets; `values()` reads output column `col` by SQL in
    `_pos` order and `get()` by `p.get`."""

    def __init__(self, p, targets, table, col: str = "v"):
        self.p, self.targets, self.table, self.col = p, targets, table, col

    def run(self, timeout: float = 90):
        start = time.monotonic()
        self.job = self.p.run(*self.targets).wait(timeout)
        self.seconds = time.monotonic() - start
        return self.job

    def why(self) -> str:
        """Why the last run ended as it did, for assertion messages."""
        return why(self.p, self.job, self.seconds)

    def values(self) -> list:
        sql = f'SELECT "{self.col}" FROM "{self.table.name}" ORDER BY _pos'
        return [r[self.col] for r in self.p.sql(sql).to_pylist()]

    def get(self) -> list:
        return self.p.get(self.table[self.col])

    def schema(self):
        return self.p.sql(f'SELECT * FROM "{self.table.name}" LIMIT 0').to_arrow().schema


class Calls(Out):
    """The actor shape: `run()` calls `call(x)` for every row of `t`; values are the replies."""

    def __init__(self, p, actor, t):
        super().__init__(p, [], t)
        self.actor, self.replies, self.error = actor, [], None

    def run(self, timeout: float = 90):
        start = time.monotonic()
        xs = [r["x"] for r in self.p.sql(f'SELECT x FROM "{self.table.name}" ORDER BY _pos').to_pylist()]
        try:
            with self.actor as a:
                calls = [a.call(x) for x in xs]
                self.replies = [c.result(timeout) for c in calls]
        except Exception as e:  # noqa: BLE001 (the test reads it)
            self.error = e
        self.seconds = time.monotonic() - start
        return self

    def why(self) -> str:
        return f"actor calls {self.status} after {self.seconds:.1f} s: {self.error!r}"

    status = property(lambda self: "failed" if self.error else "succeeded")
    values = get = lambda self: self.replies


FOOT = """
import json
from robust_shapes import norm, rows
out = build(p, p.table("t", rows()))
job = out.run()
print(json.dumps({"status": job.status, "why": out.why(), "sql": norm(out.values()), "get": norm(out.get())}, default=repr))
"""


def rows_of(p, table: str) -> list[dict]:
    return p.sql(f'SELECT *, _pos FROM "{table}" ORDER BY _pos').to_pylist()


def xs_of(p, t) -> list:
    return [r["x"] for r in rows_of(p, t.name)]


def expect(m, shape: str, xs) -> list[str]:
    values = []
    for x in inputs(shape, xs):
        values.append(m.g(x))
    return bag(values)


def raises(fn) -> BaseException | None:
    try:
        fn()
    except Exception as e:  # noqa: BLE001 (the caller checks what raised)
        return e
    return None


def scripted(opener, tmp: Path, shape: str, variants: dict) -> list[str]:
    """Runs each variant (g source, tail source, files, expected g) with K=1 then K=2 in a fresh
    interpreter on its own project; each run's values must be the expected g over its inputs."""

    def one(item: tuple) -> list[str]:
        label, (g, tail, files, want) = item
        errs = []
        for k in (1, 2):
            cwd = tmp / label
            for rel, text in files.items():
                (cwd / rel).parent.mkdir(parents=True, exist_ok=True)
                (cwd / rel).write_text(text.format(K=k))
            code = opener(f"_{label}") + source(shape, g.format(K=k)) + tail.format(K=k) + FOOT
            try:
                out = json.loads(run_script(code, cwd, timeout=100).splitlines()[-1])
            except AssertionError as e:
                errs.append(f"{label} K={k}: {first_error(str(e))}")
                break
            wanted = []
            for x in inputs(shape, range(N)):
                wanted.append(want(x, k))
            for how in ("sql", "get"):
                if out["status"] != "succeeded" or bag(out[how]) != bag(wanted):
                    errs.append(f"{label} K={k} {how}: {out[how]} != {wanted}; {out['why']}")
        return errs

    bad = []
    cap = 2 if os.environ.get("PYTEST_XDIST_WORKER") else 3
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(cap, max(1, len(variants)))) as pool:
        for errs in pool.map(one, variants.items()):
            bad.extend(errs)
    return bad


EDITS = {
    "below": ("def g(x):\n    return h(x) + C\n", "\ndef h(x):\n    return x + {K}\n\nC = {K}\n", {}),
    "augassign": ("X = 1\nX += {K}\n\n\ndef g(x):\n    return x + X - 1\n", "", {}),
    "lambdas": ("h, g = (lambda x: x * 2), (lambda x: x + {K})\n", "", {}),
    "reload": (
        "import importlib\nimport usermod\n\nwith open(usermod.__file__, 'w') as fh:\n"
        + "    fh.write('def g(x):\\n    return x + {K}\\n')\nimportlib.reload(usermod)\ng = usermod.g\n",
        "",
        {"usermod.py": "def g(x):\n    return x - 1000  # stale\n"},
    ),
    "frompkg": (
        "from pkg.mod import fn as g\n",
        "",
        {"pkg/__init__.py": "", "pkg/mod.py": "def fn(x):\n    return x + {K}\n"},
    ),
}


VALUES = {
    "empty": "[[], [1], [], [2, 3]]",
    "null": "[None, 1, None, 2]",
    "mixed": "[1, 1.5, 2, 2.5]",
    "dicts": '[{}, {"k": 1}, {}, {"k": 2}]',
    "records": '[{"a": 1, "b": "x"}, {"a": 2.5, "b": None}, {"a": 3, "b": "z"}, {"a": 4, "b": "w"}]',
    "nested": '[{"a": i, "b": [i, i + 1], "c": {"d": str(i)}} for i in range(4)]',
    "dataclass": "[D(i, str(i)) for i in range(4)]",
    "tensor": "[np.arange(i, dtype=np.float32) for i in range(4)]",
}
KIND = """import dataclasses

import numpy as np


@dataclasses.dataclass
class D:
    a: int
    b: str


VALUES = {expr}


def g(x):
    return VALUES[x % 4]
"""


FORMS = {
    "def": "def g(x):\n    return x + {K}\n",
    "lambda": "g = lambda x: x + {K}  # noqa: E731\n",
    "closure": "def mk(k):\n    def g(x):\n        return x + k\n\n    return g\n\n\ng = mk({K})\n",
    "partial": "import functools\n\n\ndef add(x, k):\n    return x + k\n\n\ng = functools.partial(add, k={K})\n",
    "class": "class G:\n    def __init__(self, k):\n        self.k = k\n\n    def __call__(self, x):\n"
    "        return x + self.k\n\n\ng = G({K})\n",
    "dataclass": "import dataclasses\n\n\n@dataclasses.dataclass\nclass D:\n    v: int\n\n\n"
    "def g(x):\n    return D(x + {K})\n",
}


FAILING = {
    "raise": "def g(x):\n    if x == 2:\n        raise ValueError(f'bad row {x}')\n    return x\n",
    "unencodable": "def g(x):\n    return object() if x == 2 else x\n",
    "widening": "def g(x):\n    return [x] * x\n",
}


CLOSURE = "def mk(k):\n    def g(x):\n        if x == 2:\n            raise ValueError('bad row')\n"
CLOSURE += "        return x + k\n\n    return g\n\n\ng = mk(1)\n"
