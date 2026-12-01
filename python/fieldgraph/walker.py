"""Op-key inputs: the code an op reaches, its constants and package versions; and the key
derivations of crates/fg-model `ids.rs` and fg-logic `keys.rs` (golden: fg-logic `keys.jsonl`).

- Code is hashed as normalized syntax (no comments, docstrings, formatting or local names), named by
  qualname, not module, so moving a file keeps its keys. Only reached code is followed: project code
  by source; package code by name, plus its worker-lock version; stdlib and builtins by name.
- A module-level name hashes by its assignment's source, a script's (`__main__`) by value as it ships
  (`blob._script`). Closures, defaults, partials, callable objects and caches hash by value; what is
  not plain data, by its pickle (`blob._dumps`). Rebinding a name read walks the op again (`Op.walk`).
"""

import ast
import builtins
import dataclasses
import functools
import importlib.util
import pathlib
import re
import sys
import types
import typing
import warnings

import blake3

from fieldgraph.syntax import _assignments, _chains, _dotted, _imports, _resolve, _tree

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
    out = {}  # tomllib and importlib.metadata load on use: a worker's start waits on its imports
    for p in importlib.import_module("tomllib").loads(pathlib.Path(path).read_text()).get("package", []):
        _, git, commit = p.get("source", {}).get("git", "").rpartition("#")
        out[_norm(p["name"])] = p["version"] + (f"+git.{commit}" if git else "")
    return out


def lock_bytes(packages: tuple[str, ...], versions: dict[str, str] | None) -> bytes:
    """`name==version` lines of the packages an op reaches, from the worker lock, or from this
    environment when there is none (the client runs as the worker)."""
    if missing := [n for n in packages if versions is not None and n not in versions]:
        raise ValueError(f"the worker lockfile has no {', '.join(missing)}, which the op imports")
    get = importlib.import_module("importlib.metadata").version if versions is None else versions.__getitem__
    return "".join(f"{n}=={get(n)}\n" for n in sorted(packages)).encode()


def _kind(module: types.ModuleType) -> str:
    top = module.__name__.partition(".")[0]
    if top in sys.stdlib_module_names or top in sys.builtin_module_names:
        return "stdlib"
    parts = pathlib.Path(getattr(module, "__file__", None) or "").parts
    return "package" if top == "fieldgraph" or {"site-packages", "dist-packages"} & set(parts) else "project"


def _dist(module: types.ModuleType) -> str:
    top = module.__name__.partition(".")[0]
    return _norm(importlib.import_module("importlib.metadata").packages_distributions().get(top, [top])[0])


def value_hash(v) -> bytes:
    """A constant's hash by value: callables by code and state, paths by content, else its pickle."""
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
    return [b"pickle", sys.modules["fieldgraph.blob"]._dumps(v)]  # the bytes that ship (a logger: its name)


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
    read: tuple = ()  # (module dict, name, value) of each global it read: rebound, it walks again


def walk(fn, init=None) -> Walk:
    w = _Walker()
    w.value(fn)
    if init is not None:
        w.const(init)
    code = blake3.blake3("\n".join(w.pieces).encode()).digest()
    reaches = tuple(f"{q}={h}" for q, h in w.reaches.items())
    return Walk(code, tuple(sorted(w.packages)), reaches, tuple(sorted(w.modules)), tuple(w.read))


class _Walker:
    def __init__(self):
        self.pieces, self.read = [], []
        self.packages, self.seen, self.modules = set(), set(), set()
        self.reaches: dict[str, str] = {}

    def reached(self, qual: str, start: int) -> None:
        if not self.reaches.get(qual):
            self.reaches[qual] = blake3.blake3("\n".join(self.pieces[start:]).encode()).hexdigest()[:16]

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
        elif callable(v):  # a callable object: its class's code and its state; a cache: the code it wraps
            self.value(type(v))
            self.value(v.__wrapped__) if type(v) is functools._lru_cache_wrapper else self.const(_state(v))
        else:
            self.const(v)

    def code(self, obj) -> None:
        if id(obj) in self.seen:
            return
        self.seen.add(id(obj))
        self.modules.add(obj.__module__)
        start, qual = len(self.pieces), f"{obj.__module__}.{obj.__qualname__}"
        self.reaches.setdefault(qual, "")  # its own name before what it reaches; its hash at the end
        tree, scope = _tree(obj), vars(sys.modules[obj.__module__])
        if hasattr(tree, "decorator_list"):  # `@fg.op` wraps; it is not the op's code
            fg_op = sys.modules["fieldgraph.bind"].op
            tree.decorator_list = [d for d in tree.decorator_list if _resolve(scope, d) is not fg_op]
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
                self.chain(scope, chain, obj.__qualname__)
        for top in _imports(tree):  # an import inside the body binds a local, which chains skip
            if top in sys.modules:
                self.value(sys.modules[top])
            elif (spec := importlib.util.find_spec(top)) is not None:  # classified unimported
                (unloaded := types.ModuleType(top)).__file__ = spec.origin
                self.value(unloaded)
            else:  # not installed here: only the worker's lock has it
                self.packages.add(_norm(top))
        if isinstance(obj, type):
            for base in (b for b in obj.__bases__ if b is not object):
                self.value(base)
        else:
            for d in [*(obj.__defaults__ or ()), *(obj.__kwdefaults__ or {}).values()]:
                self.value(d)
        self.reached(qual, start)

    def chain(self, scope: dict, chain: list[str], reader: str) -> None:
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
        self.read.append((vars(owner), name, v))
        if isinstance(v, types.ModuleType | types.FunctionType | type | types.BuiltinFunctionType):
            self.value(v)
            return
        source = None if owner.__name__ == "__main__" else _assignments(owner).get(name)
        if source is not None:
            self.pieces.append(f"const {name}={source}")
        if typing.get_origin(v) is not None or callable(v):
            self.value(v)
        elif source is None:
            try:
                self.const(str(v) if isinstance(v, pathlib.PurePath) else v)  # a path ships as its name
            except Exception as e:  # noqa: BLE001 (it cannot ship: make it in the op, or pass it by argument)
                raise TypeError(f"{reader!r} reads {name!r}, which cannot be pickled: {e}") from None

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


def _state(v) -> object:
    """A callable object's state: its `__dict__`, its slots, or (a C object such as
    `operator.itemgetter(0)`) its repr when that names no address."""
    if hasattr(v, "__dict__"):
        return vars(v)
    slots = []
    for c in type(v).__mro__:
        slots += getattr(c, "__slots__", ())
    if slots:
        return {s: getattr(v, s, None) for s in slots}
    if " at 0x" in repr(v):
        raise TypeError(f"a {type(v).__qualname__} callable has no state to hash by value")
    return repr(v)
