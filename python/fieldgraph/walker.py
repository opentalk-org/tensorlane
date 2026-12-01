"""Op-key inputs: the code an op reaches, its constants and package versions; and the key
derivations of crates/fg-model `ids.rs` and fg-logic `keys.rs` (golden: fg-logic `keys.jsonl`).

- Code is hashed as normalized syntax: no comments, docstrings, formatting or local variable names.
  Code is named by qualname, not module, so moving a file keeps its keys.
- Only reached code is followed: project code by source; package code by name, plus its version in
  the worker lockfile; stdlib and builtins by name.
- A module-level name hashes by the source of its assignment, so runtime module, class and
  environment state stay out. Closures, defaults, partials and callable objects hash by value.
"""

import ast
import builtins
import dataclasses
import functools
import importlib.metadata
import importlib.util
import inspect
import operator
import pathlib
import re
import sys
import textwrap
import tomllib
import types
import typing
import warnings

import blake3

OP, CELL, VALUE = b"fg-op", b"fg-cell", b"fg-value"
_DYNAMIC = {"eval", "exec", "__import__"}


def derive(tag: bytes, *parts: bytes) -> bytes:
    """The first 16 bytes of BLAKE3 over the tag and each part, each framed by a u32 LE length."""
    h = blake3.blake3()
    for part in (tag, *parts):
        h.update(len(part).to_bytes(4, "little") + part)
    return h.digest()[:16]


def op_key(code: bytes, lock: bytes, shape: bytes) -> bytes:
    return derive(OP, code, lock, shape)


def cell_key(op: bytes, constants: bytes, args: list[bytes]) -> bytes:
    return derive(CELL, op, constants, *args)


def seed(key: bytes) -> int:
    """The call seed: the first 8 bytes, little-endian, of BLAKE3("fg-seed" ‖ key), unframed."""
    return int.from_bytes(blake3.blake3(b"fg-seed" + key).digest()[:8], "little")


def _norm(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def lock_versions(path: str | pathlib.Path) -> dict[str, str]:
    """Each package of a `uv.lock` and its version; a git package's version names its commit."""
    out = {}
    for p in tomllib.loads(pathlib.Path(path).read_text()).get("package", []):
        _, git, commit = p.get("source", {}).get("git", "").rpartition("#")
        out[_norm(p["name"])] = p["version"] + (f"+git.{commit}" if git else "")
    return out


def lock_bytes(packages: tuple[str, ...], versions: dict[str, str] | None) -> bytes:
    """`name==version` lines of the packages an op reaches, from the worker lock, or from this
    environment when there is none (the client runs as the worker)."""
    missing = [n for n in packages if versions is not None and n not in versions]
    if missing:
        raise ValueError(f"the worker lockfile has no {', '.join(missing)}, which the op imports")
    get = versions.__getitem__ if versions is not None else importlib.metadata.version
    return "".join(f"{n}=={get(n)}\n" for n in sorted(packages)).encode()


def _kind(module: types.ModuleType) -> str:
    top = module.__name__.partition(".")[0]
    if top in sys.stdlib_module_names or top in sys.builtin_module_names:
        return "stdlib"
    parts = pathlib.Path(getattr(module, "__file__", None) or "").parts
    return "package" if top == "fieldgraph" or {"site-packages", "dist-packages"} & set(parts) else "project"


def _imports(tree: ast.AST) -> set[str]:
    """The top-level modules a body imports by absolute name."""
    names = set()
    for n in ast.walk(tree):
        if isinstance(n, ast.Import):
            names |= {a.name.partition(".")[0] for a in n.names}
        elif isinstance(n, ast.ImportFrom) and not n.level and n.module:
            names.add(n.module.partition(".")[0])
    return names


def _dist(module: types.ModuleType) -> str:
    top = module.__name__.partition(".")[0]
    return _norm(importlib.metadata.packages_distributions().get(top, [top])[0])


def value_hash(v) -> bytes:
    """The hash of a constant by value: callables by their code and state, paths by content."""
    return derive(VALUE, *_parts(v))


def _parts(v) -> list[bytes]:
    if v is None or isinstance(v, bool | int | float | str | bytes):
        return [type(v).__name__.encode(), repr(v).encode()]
    if isinstance(v, pathlib.PurePath):
        return [b"path", _content(pathlib.Path(v))]
    if isinstance(v, list | tuple):
        return [b"seq", *map(value_hash, v)]
    if isinstance(v, set | frozenset):
        return [b"set", *sorted(map(value_hash, v))]
    if isinstance(v, dict):
        return [b"map", *sorted(value_hash(k) + value_hash(x) for k, x in v.items())]
    if hasattr(v, "__fg_identity__"):  # Value refs and secrets
        return [b"ref", v.__fg_identity__().encode()]
    if hasattr(v, "__array__") and hasattr(v, "dtype"):  # numpy arrays and torch tensors
        a = v.detach().cpu().numpy() if hasattr(v, "detach") else v.__array__()
        return [b"array", str(a.dtype).encode(), repr(a.shape).encode(), a.tobytes()]
    if dataclasses.is_dataclass(v) and not isinstance(v, type):
        return [b"record", type(v).__qualname__.encode(), value_hash(vars(v))]
    if callable(v):
        return [b"code", walk(v).code]
    raise TypeError(f"a {type(v).__qualname__} constant cannot be hashed by value")


def _content(p: pathlib.Path) -> bytes:
    if p.is_dir():
        return b"".join(
            sorted(str(q.relative_to(p)).encode() + _content(q) for q in p.rglob("*") if q.is_file())
        )
    return blake3.blake3(p.read_bytes()).digest()


@dataclasses.dataclass(frozen=True)
class Walk:
    """The code digest (reached code and constants), the packages reached and `fg.ops.reaches`."""

    code: bytes
    packages: tuple[str, ...]
    reaches: tuple[str, ...]
    modules: tuple[str, ...] = ()  # project modules whose code it reached: the bundle's roots


def walk(fn, init=None) -> Walk:
    w = _Walker()
    w.value(fn)
    if init is not None:
        w.const(init)
    code = blake3.blake3("\n".join(w.pieces).encode()).digest()
    reaches = tuple(f"{q}={h}" for q, h in w.reaches.items())
    return Walk(code, tuple(sorted(w.packages)), reaches, tuple(sorted(w.modules)))


class _Walker:
    def __init__(self):
        self.pieces: list[str] = []
        self.packages: set[str] = set()
        self.reaches: dict[str, str] = {}
        self.seen: set[int] = set()
        self.modules: set[str] = set()

    def reached(self, qual: str, start: int) -> None:
        self.reaches.setdefault(qual, blake3.blake3("\n".join(self.pieces[start:]).encode()).hexdigest()[:16])

    def name(self, qual: str) -> None:
        self.pieces.append(f"ref {qual}")
        self.reached(qual, len(self.pieces) - 1)

    def const(self, v) -> None:
        self.pieces.append(f"const {value_hash(v).hex()}")

    def value(self, v) -> None:
        """Follows a runtime value the code reads: the root callable, closures, defaults."""
        if isinstance(v, types.ModuleType):
            if _kind(v) == "package":
                self.packages.add(_dist(v))
        elif isinstance(v, types.MethodType):
            self.value(v.__func__)
        elif isinstance(v, functools.partial):
            self.value(v.func)
            self.const((v.args, v.keywords))
        elif isinstance(v, types.FunctionType | type | types.BuiltinFunctionType):
            module = sys.modules.get(v.__module__ or "builtins", builtins)
            if _kind(module) == "project" and not isinstance(v, types.BuiltinFunctionType):
                self.code(v)
                return
            if _kind(module) == "package":
                self.packages.add(_dist(module))
            self.name(f"{v.__module__}.{v.__qualname__}")
        elif typing.get_origin(v) is not None:
            for arg in typing.get_args(v):
                self.value(arg)
        elif callable(v):  # a callable object: its class's code and its state
            self.value(type(v))
            self.const(vars(v))
        else:
            self.const(v)

    def code(self, obj) -> None:
        if id(obj) in self.seen:
            return
        self.seen.add(id(obj))
        self.modules.add(obj.__module__)
        start = len(self.pieces)
        tree, scope = _tree(obj), vars(sys.modules[obj.__module__])
        if hasattr(tree, "decorator_list"):  # `@fg.op` wraps; it is not the op's code
            tree.decorator_list = [d for d in tree.decorator_list if _resolve(scope, d) is not _fg_op()]
        self.pieces.append(f"code {obj.__qualname__} {ast.dump(tree)}")
        self.warn_dynamic(obj, tree)
        code = getattr(obj, "__code__", None)
        local = set(code.co_varnames) | set(code.co_cellvars) if code else set()
        if code and obj.__closure__:
            for name, cell in zip(code.co_freevars, obj.__closure__, strict=True):
                local.add(name)
                self.value(cell.cell_contents)
        for chain in _chains(tree):
            if chain[0] not in local:
                self.chain(scope, chain)
        for top in _imports(tree):  # an import inside the body binds a local, which chains skip
            if top in sys.modules:
                self.value(sys.modules[top])
            elif (spec := importlib.util.find_spec(top)) is not None:  # classified unimported
                (unloaded := types.ModuleType(top)).__file__ = spec.origin
                self.value(unloaded)
            else:  # not installed here: only the worker's lock has it
                self.packages.add(_norm(top))
        if isinstance(obj, type):
            for base in obj.__bases__:
                if base is not object:
                    self.value(base)
        else:
            for d in [*(obj.__defaults__ or ()), *(obj.__kwdefaults__ or {}).values()]:
                self.value(d)
        self.reached(f"{obj.__module__}.{obj.__qualname__}", start)

    def chain(self, scope: dict, chain: list[str]) -> None:
        """Follows a dotted name read from module scope, through project modules only."""
        if chain[0] not in scope:
            if hasattr(builtins, chain[0]):
                self.name(f"builtins.{chain[0]}")
            return
        owner, name, v = sys.modules[scope["__name__"]], chain[0], scope[chain[0]]
        for i, part in enumerate(chain[1:], 1):
            if not isinstance(v, types.ModuleType):
                break
            if _kind(v) != "project":
                if _kind(v) == "package":
                    self.packages.add(_dist(v))
                self.name(".".join([v.__name__, *chain[i:]]))
                return
            if not hasattr(v, part):
                break
            owner, name, v = v, part, getattr(v, part)
        if isinstance(v, types.ModuleType | types.FunctionType | type | types.BuiltinFunctionType):
            self.value(v)
            return
        source = _assignments(owner).get(name)
        if source is None:
            self.const(v)
        else:
            self.pieces.append(f"const {name}={source}")
        if typing.get_origin(v) is not None or callable(v):
            self.value(v)

    def warn_dynamic(self, obj, tree: ast.AST) -> None:
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            fn = _dotted(node.func) or []
            what = None
            if fn and fn[-1] in _DYNAMIC and fn[:-1] in ([], ["builtins"]):
                what = f"{fn[-1]}()"
            elif fn == ["getattr"] and len(node.args) > 1 and not isinstance(node.args[1], ast.Constant):
                what = "getattr() with a computed name"
            elif fn and fn[-1] == "import_module":
                what = "importlib.import_module()"
            if what:
                msg = f"{obj.__qualname__} uses dynamic {what}; code reached only this way is not in its key"
                warnings.warn(msg, stacklevel=5)


def _fg_op():
    from fieldgraph.bind import op

    return op


def _resolve(scope: dict, node: ast.AST):
    chain = _dotted(node) or ["<expr>"]
    return functools.reduce(lambda v, part: getattr(v, part, None), chain[1:], scope.get(chain[0]))


def _dotted(node: ast.AST) -> list[str] | None:
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    return [node.id, *reversed(parts)] if isinstance(node, ast.Name) else None


def _chains(tree: ast.AST) -> list[list[str]]:
    """The longest dotted names the tree reads."""
    out = []

    class Visit(ast.NodeVisitor):
        def visit_Attribute(self, node):
            chain = _dotted(node)
            if chain and isinstance(node.ctx, ast.Load):
                out.append(chain)
            else:
                self.generic_visit(node)

        def visit_Name(self, node):
            if isinstance(node.ctx, ast.Load):
                out.append([node.id])

    Visit().visit(tree)
    return out


def _tree(obj) -> ast.AST:
    """The normalized syntax of a function, lambda or class: no docstrings, locals numbered."""
    tree = ast.parse(textwrap.dedent(inspect.getsource(obj)))
    code = getattr(obj, "__code__", None)
    node = tree.body[0]
    if obj.__name__ == "<lambda>":
        params = list(code.co_varnames[: code.co_argcount])
        lambdas = (n for n in ast.walk(tree) if isinstance(n, ast.Lambda))
        node = next(n for n in lambdas if list(map(operator.attrgetter("arg"), n.args.args)) == params)
    for n in ast.walk(node):
        body = getattr(n, "body", None)
        first = body[0] if isinstance(body, list) and body else None
        if (
            isinstance(first, ast.Expr)
            and isinstance(first.value, ast.Constant)
            and isinstance(first.value.value, str)
        ):
            n.body = body[1:] or [ast.Pass()]
    if code is not None:
        n_params = (
            code.co_argcount + code.co_kwonlyargcount + bool(code.co_flags & 4) + bool(code.co_flags & 8)
        )
        local = (set(code.co_varnames[n_params:]) | set(code.co_cellvars)) - set(code.co_varnames[:n_params])
        numbered: dict[str, str] = {}
        for n in ast.walk(node):
            if isinstance(n, ast.Name) and n.id in local:
                n.id = numbered.setdefault(n.id, f"_{len(numbered)}")
    return node


@functools.lru_cache(maxsize=256)
def _assignments(module: types.ModuleType) -> dict[str, str]:
    """The normalized source of each top-level assignment of a project module."""
    out = {}
    for node in ast.parse(inspect.getsource(module)).body:
        targets = node.targets if isinstance(node, ast.Assign) else [getattr(node, "target", None)]
        for t in targets:
            if isinstance(t, ast.Name) and getattr(node, "value", None) is not None:
                out[t.id] = ast.dump(node.value)
    return out
