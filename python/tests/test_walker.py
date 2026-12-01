import functools
import os
import shutil
import sys
import warnings

import pytest
from conftest import KEYS, WIRE

import fieldgraph as fg
from fieldgraph import walker

HELPER = "def helper(x):\n    return x + 1\n"
RULES = [  # module a, module b, same key
    ("import fieldgraph as fg\n@fg.op\ndef f(x):\n    return x\n", "def f(x):\n    return x\n", True),
    (
        "def f(x):\n    y = x + 1  # c\n    return y\n",
        'def f(x):\n    """Doc."""\n    y = (x +\n 1)\n    return y\n',
        True,
    ),
    ("def f(x):\n    y = x\n    return y\n", "def f(x):\n    z = x\n    return z\n", True),
    ("def f(x):\n    return x\n", "def f(a):\n    return a\n", False),
    (
        HELPER + "def f(x):\n    return helper(x)\n",
        HELPER.replace("1", "2") + "def f(x):\n    return helper(x)\n",
        False,
    ),
    (
        "def g():\n    return 1\ndef f(x):\n    return x\n",
        "def g():\n    return 2\ndef f(x):\n    return x\n",
        True,
    ),
    ("K = 2\ndef f(x):\n    return x * K\n", "K = 3\ndef f(x):\n    return x * K\n", False),
    (
        "import math\ndef f(x):\n    return math.sqrt(x)\n",
        "import math\ndef f(x):\n    return math.floor(x)\n",
        False,
    ),
    ("def f(x):\n    return len(x)\n", "def f(x):\n    return abs(x)\n", False),
    (
        "from dataclasses import dataclass\n@dataclass\nclass P:\n    a: int\nV = list[P]\ndef f(x: V):\n    return x\n",
        "from dataclasses import dataclass\n@dataclass\nclass P:\n    b: int\nV = list[P]\ndef f(x: V):\n    return x\n",
        False,
    ),
]


def code(fn):
    return walker.walk(getattr(fn, "fn", fn)).code


def test_op_key_walker_rules(module, tmp_path, monkeypatch):
    for a, b, same in RULES:
        assert (code(module(a).f) == code(module(b).f)) is same, (a, b)
    shared = module(HELPER + "def g(x):\n    return helper(x)\ndef f(x):\n    return g(x) + helper(x)\n")
    reaches = [r.split("=")[0] for r in walker.walk(shared.f).reaches]
    assert sorted(reaches) == [f"{shared.__name__}.{n}" for n in ("f", "g", "helper")], "helpers read once"
    call = "class S:\n    def __init__(self, k):\n        self.k = k\n    def __call__(self, x):\n        return x * self.k\n"
    s = module(call)
    assert code(s.S(2)) == code(s.S(2)) != code(s.S(3))
    assert code(s.S(2)) != code(module(call.replace("x * ", "x + ")).S(2))
    part = module("def f(x, k):\n    return x * k\n")
    assert code(functools.partial(part.f, k=2)) == code(functools.partial(part.f, k=2))
    assert code(functools.partial(part.f, k=2)) != code(functools.partial(part.f, k=3))
    (tmp_path / "a.txt").write_text("same")
    (tmp_path / "b.txt").write_text("same")
    assert walker.value_hash(tmp_path / "a.txt") == walker.value_hash(tmp_path / "b.txt")
    (tmp_path / "b.txt").write_text("other")
    assert walker.value_hash(tmp_path / "a.txt") != walker.value_hash(tmp_path / "b.txt")
    state = module(
        "import os\nCACHE = {}\nclass C:\n    n = 0\ndef f(x):\n    return CACHE.get(x, C.n), os.environ.get('Q')\n"
    )
    before = code(state.f)
    state.CACHE["k"], state.C.n = 1, 5
    monkeypatch.setenv("Q", "changed")
    assert code(state.f) == before
    lam = module("g = lambda x: x + 1\n")
    assert (
        code(lam.g)
        == code(module("g = lambda x: x + 1  # same\n").g)
        != code(module("g = lambda x: x + 2\n").g)
    )


@pytest.mark.parametrize(
    ("body", "warns"),
    [
        ("return eval(x)", True),
        ("return getattr(x, x.name)", True),
        ("import importlib\n    return importlib.import_module(x)", True),
        ("return getattr(x, 'name')", False),
        ("return x.eval()", False),
    ],
)
def test_dynamic_access_warns(module, body, warns):
    fn = module(f"def f(x):\n    {body}\n").f
    with warnings.catch_warnings(record=True) as got:
        warnings.simplefilter("always")
        walker.walk(fn)
    assert bool([w for w in got if "dynamic" in str(w.message)]) is warns


def test_packages_enter_the_key_from_the_worker_lock(module, package, tmp_path, monkeypatch):
    site, lock = package
    src = "import fakepkg\ndef f(x):\n    return fakepkg.mean(x)\n"
    op = fg.op(module(src).f)
    assert op.walk.packages == ("fakepkg",)
    v1, v2 = walker.lock_versions(lock("2.1.0")), walker.lock_versions(lock("2.2.0"))
    assert v1 == {"fakepkg": "2.1.0"}, "the lockfile, not the installed 1.0"
    assert op.key(v1) == walker.op_key(op.walk.code, b"fakepkg==2.1.0\n", b"row") != op.key(v2)
    assert walker.lock_versions(lock("2.1.0", git="abc123")) == {"fakepkg": "2.1.0+git.abc123"}
    assert op.key(v1) != fg.op(module(src.replace("mean", "total")).f).key(v1)
    monkeypatch.delitem(sys.modules, "fakepkg")
    moved = tmp_path / "elsewhere" / "site-packages"
    shutil.move(site, moved)
    monkeypatch.setattr(sys, "path", [str(moved), *[p for p in sys.path if p != str(site)]])
    assert fg.op(module(src).f).key(v1) == op.key(v1), "a moved package keeps its key"
    assert os.path.dirname(sys.modules["fakepkg"].__file__) == str(moved / "fakepkg")
    for line in KEYS:  # golden vectors shared with fg-logic
        if "op" in line:
            parts = [bytes.fromhex(line["op"][k]) for k in ("code", "lock", "shape")]
            assert walker.op_key(*parts).hex() == line["key"]
        if "cell" in line:
            c = line["cell"]
            args = [bytes.fromhex(a) for a in c["args"]]
            got = walker.cell_key(bytes.fromhex(c["op_key"]), bytes.fromhex(c["constants"]), args)
            assert got.hex() == line["key"]
    assert walker.derive(walker.CELL, b"ab", b"").hex() == (WIRE / "cell_ab.hex").read_text().strip()


def test_placement_options_stay_out_of_the_key(module):
    m = module(
        "class M:\n    def __init__(self, k):\n        self.k = k\n    def __call__(self, x):\n        return x\n"
        "def f(x):\n    return x\nasync def g(x):\n    return x\n"
    )
    key = fg.op(m.f).key(None)
    assert fg.op(m.f, name="f").key(None) != key != fg.op(m.f, name="f2").key(None), (
        "an explicit name is identity"
    )
    assert fg.op(m.f, batch=fg.Batch(max_items=4, cost="x"), retries=5, timeout=9.0).key(None) == key
    assert fg.op(m.g, concurrency=4).key(None) == fg.op(m.g).key(None)
    p = fg.Project("p", None)
    op = fg.op(m.M, init={"k": 1})
    before = op.key(None)
    p.worker("w", ops=[op, "f"], cpu=4, gpu=1, memory="8GB", count=3, hosts=["h*"])
    p.actor("a", op, idle="1h")
    t = fg.Table(p._conn, name="t", editable=True)
    assert op.key(None) == before
    assert fg.op(m.M, init={"k": 2}).key(None) != before
    assert fg.op(m.M, init={"k": fg.secret("a")}).key(None) != fg.op(m.M, init={"k": fg.secret("b")}).key(
        None
    )
    one, other = fg.op(m.f)(t.x), fg.op(m.f)(t.y)
    assert one._node.constants == other._node.constants, "column names are not constants"
    assert fg.op(m.f)(3)._node.constants != fg.op(m.f)(4)._node.constants


def test_a_streams_rank_group_size_enters_its_key_and_nothing_else_does(module):
    m = module(
        "import typing\ndef s(xs: typing.Iterator[int]):\n    yield from xs\ndef f(x):\n    return x\n"
    )
    stream, by, row = fg.op(m.s), fg.op(m.s, by="k"), fg.op(m.f)
    assert stream.key(None, 2) != stream.key(None) == stream.key(None, 1) != stream.key(None, 3)
    assert (by.key(None, 2), row.key(None, 2)) == (by.key(None), row.key(None)), (
        "by= and rows run per key/row"
    )
    p = fg.Project("p", None)
    p.worker("w", ops=[stream], count=2)
    p.worker("v", ops=["s"], count=3, hosts=["h*"])
    t = fg.Table(p._conn, name="t", editable=True)
    assert p._conn._lock(stream(t.x)._node) == (None, 3), "the largest group listing the op"


def test_reaches_lists_each_followed_name(module):
    m = module("import math\ndef h(x):\n    return x\ndef f(x):\n    return h(math.floor(x))\n")
    reaches = dict(r.split("=") for r in fg.op(m.f).walk.reaches)
    assert set(reaches) == {f"{m.__name__}.f", f"{m.__name__}.h", "math.floor"}
    assert next(iter(reaches)) == f"{m.__name__}.f", "the op itself first, before what it reaches"
    assert all(len(h) == 16 and int(h, 16) >= 0 for h in reaches.values())
    assert reaches[f"{m.__name__}.h"] != reaches[f"{m.__name__}.f"]


def test_op_keys_see_late_names_augmented_constants_lambdas_reloads_and_package_callables(module, tmp_path):
    def key(fn):
        return fn.key(None)

    # A helper or constant defined below the op enters its key: names resolve at first use.
    below = "import fieldgraph as fg\n@fg.op\ndef f(x):\n    return helper(x) * K\n"
    late = [
        module(below + f"def helper(x):\n    return x + {a}\nK = {k}\n") for a, k in ((1, 2), (2, 2), (1, 3))
    ]
    assert len({key(m.f) for m in late}) == 3
    # `X += 1` adds to X's source; it does not replace `X = 10`.
    aug = [
        module(f"X = {x}\n{more}def f(y):\n    return y + X\n")
        for x, more in ((10, "X += 1\n"), (11, "X += 1\n"))
    ]
    assert code(aug[0].f) != code(aug[1].f)
    # Two lambdas on one line keep their own code.
    two = module("f, g = lambda x: x + 1, lambda x: x + 2\n")
    assert code(two.f) != code(two.g)
    # A reloaded module's new source enters the key.
    path = tmp_path / "fg_unit_reload.py"
    path.write_text("K = 1\ndef f(x):\n    return x + K\n")
    sys.path.insert(0, str(tmp_path))
    try:
        import importlib

        mod = importlib.import_module("fg_unit_reload")
        before = code(mod.f)
        path.write_text("K = 2\ndef f(x):\n    return x + K\n")
        os.utime(path, ns=(1, 1))
        assert code(importlib.reload(mod).f) != before
    finally:
        sys.path.remove(str(tmp_path))
    # A package callable without `__dict__` (a numpy ufunc) is named, not hashed by state.
    np_ops = [module(f"from numpy import {fn}\ndef f(x):\n    return {fn}(x)\n") for fn in ("sqrt", "exp")]
    assert code(np_ops[0].f) != code(np_ops[1].f)
    getters = [
        module(f"from operator import itemgetter\nG = itemgetter({i})\ndef f(x):\n    return G(x)\n")
        for i in (0, 1)
    ]
    assert code(getters[0].f) != code(getters[1].f)
    assert walker.value_hash(getters[0].G) != walker.value_hash(getters[1].G), "by value, without __dict__"
