"""Op keys from the code an op reaches (design section 4).

Starting from the function (or the whole class), every global name it uses is followed:
project functions and classes recursively, module-level constants by value, installed
packages by version (from `uv.lock`, else the installed version; a package from git by
version and commit) plus the qualified name of each package function or class reached
directly. Each piece of
code is hashed as normalized syntax, so comments, docstrings and formatting never change a key.
"""

from __future__ import annotations

import ast
import builtins
import copy
import dataclasses
import functools
import importlib.metadata
import inspect
import json
import os
import pathlib
import random
import sys
import sysconfig
import textwrap
import tomllib
import types
import warnings
from collections.abc import Callable
from typing import Any

import cloudpickle

from fieldgraph import _native
from fieldgraph.tables import tensors

# Key as earlier releases did (tests build stores an older client wrote with it).
LEGACY_ONLY = False


def blake3_hex(data: bytes) -> str:
    return _native.hash_bytes(data)


@dataclasses.dataclass
class Reached:
    code_hash: str
    # The packages it imports: their versions come from the env of the op's worker
    # (`env_packages`).
    names: list[str]
    # Versions from the client's `uv.lock` (else installed): the key of an op whose worker
    # runs in the client's env.
    packages: dict[str, str]
    reaches: list[str]
    # It may draw random numbers: it reaches the `random` module or any package.
    draws: bool
    # The key the walker of earlier releases gave: labels with module paths, packages from
    # the client. Only for the migration of stored keys (redesign-step1.md 1.4).
    legacy_code_hash: str


_STDLIB = {
    pathlib.Path(p).resolve() for p in {sysconfig.get_paths()["stdlib"], sysconfig.get_paths()["platstdlib"]}
}
_SITE = {
    pathlib.Path(p).resolve() for p in {sysconfig.get_paths()["purelib"], sysconfig.get_paths()["platlib"]}
}


def _module_kind(module: types.ModuleType | None) -> str:
    """'project', 'package', 'stdlib' or 'builtin'."""
    if module is None:
        return "builtin"
    name = module.__name__.split(".")[0]
    if name == "fieldgraph":
        return "package"
    if name in sys.builtin_module_names or name in sys.stdlib_module_names:
        return "stdlib"
    file = getattr(module, "__file__", None)
    if not file:
        return "builtin"
    path = pathlib.Path(file).resolve()
    if (
        any(path.is_relative_to(s) for s in _SITE)
        or "site-packages" in path.parts
        or "dist-packages" in path.parts
    ):
        return "package"
    if any(path.is_relative_to(s) for s in _STDLIB):
        return "stdlib"
    return "project"


@functools.cache
def _distributions() -> dict[str, list[str]]:
    return importlib.metadata.packages_distributions()


def _lock_versions(lock: str | None) -> dict[str, str]:
    if not lock:
        return {}
    try:
        st = os.stat(lock)
        return _parsed_lock(lock, st.st_size, st.st_mtime_ns)
    except (OSError, tomllib.TOMLDecodeError):
        return {}


@functools.lru_cache(maxsize=64)
def _parsed_lock(lock: str, size: int, mtime: int) -> dict[str, str]:
    return lock_versions(lock)


def env_packages(op: str, names: list[str], env: str | None, client: dict[str, str]) -> dict[str, str]:
    """The versions an op's key names for the packages it imports: those of the env its worker
    runs (rule 2). `client`: the versions in the client's env, for `env=None`."""
    if env is None:
        return client
    if env.startswith("docker://"):
        digest = env.rpartition("@sha256:")[2]
        return {n: f"image:{digest}" for n in names}
    from fieldgraph.workers.bundle import project_root

    lock = project_root() / env / "uv.lock"
    if not lock.is_file():
        raise ValueError(f"op {op!r}: its worker's env {env!r} has no uv.lock")
    locked = _lock_versions(str(lock))
    out = {}
    for n in names:
        if n not in locked:
            raise ValueError(f"op {op!r} imports {n}, which env {env!r} of its worker does not have")
        out[n] = locked[n]
    return out


def lock_versions(lock: str) -> dict[str, str]:
    """Each package of `lock` with its version as op keys name it (a git one with its commit)."""
    data = tomllib.loads(pathlib.Path(lock).read_text())
    return {
        p["name"].lower().replace("_", "-"): _with_commit(p.get("version", ""), _locked_commit(p))
        for p in data.get("package", [])
    }


def _locked_commit(package: dict[str, Any]) -> str | None:
    """The commit of a package `uv.lock` takes from git (`source = { git = "…#<sha>" }`)."""
    _, sep, commit = package.get("source", {}).get("git", "").rpartition("#")
    return commit if sep else None


def _installed_commit(name: str) -> str | None:
    """The commit of a package installed from git (PEP 610 `direct_url.json`)."""
    try:
        text = importlib.metadata.distribution(name).read_text("direct_url.json")
        return json.loads(text or "{}").get("vcs_info", {}).get("commit_id")
    except (importlib.metadata.PackageNotFoundError, ValueError, AttributeError):
        return None


def _with_commit(version: str, commit: str | None) -> str:
    """A git package keeps its version across commits, so its key names the commit too."""
    return f"{version}+git.{commit}" if commit else version


def find_lock() -> str | None:
    """The client project's `uv.lock`, in its directory or one above (a uv workspace)."""
    from fieldgraph.workers.bundle import project_root

    d = project_root().resolve()
    for p in [d, *d.parents]:
        if (p / "uv.lock").exists():
            return str(p / "uv.lock")
    return None


def package_version(top_module: str, lock: str | None) -> tuple[str, str]:
    dists = _distributions().get(top_module, [top_module])
    name = dists[0]
    norm = name.lower().replace("_", "-")
    locked = _lock_versions(lock).get(norm)
    if locked:
        return norm, locked
    try:
        return norm, _with_commit(importlib.metadata.version(name), _installed_commit(name))
    except importlib.metadata.PackageNotFoundError:
        return norm, "unknown"


class _Normalize(ast.NodeTransformer):
    """Drop docstrings; the rest of the tree is compared without positions."""

    def _strip(self, node: Any) -> Any:
        self.generic_visit(node)
        body = getattr(node, "body", None)
        if (
            body
            and isinstance(body[0], ast.Expr)
            and isinstance(getattr(body[0], "value", None), ast.Constant)
            and isinstance(body[0].value.value, str)
        ):
            node.body = body[1:] or [ast.Pass()]
        return node

    visit_FunctionDef = visit_AsyncFunctionDef = visit_ClassDef = visit_Module = _strip


def _source_tree(obj: Any) -> ast.AST | None:
    """The normalized syntax of `obj`, parsed once per object: every op of a script walks
    the same helpers, and on Python 3.12 the source of a class parses its whole module."""
    try:
        return _parsed(obj)
    except TypeError:  # unhashable
        return _parse_source(obj)


@functools.lru_cache(maxsize=8192)
def _parsed(obj: Any) -> ast.AST | None:
    return _parse_source(obj)


def _parse_source(obj: Any) -> ast.AST | None:
    try:
        src = textwrap.dedent(inspect.getsource(obj))
    except (OSError, TypeError):
        return None
    try:
        tree = ast.parse(src)
    except SyntaxError:
        try:
            tree = ast.parse("if True:\n" + textwrap.indent(src, " "))
        except SyntaxError:
            return None
    return _Normalize().visit(tree)


def _dotted(node: ast.AST) -> list[str] | None:
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append(node.id)
        return parts[::-1]
    return None


_DYNAMIC = {"eval", "exec", "__import__"}


# A label of a constant in the key: (as keyed now, as the walker of earlier releases keyed it).
Label = tuple[str, str]


def _same(label: str) -> Label:
    return (label, label)


class _Walker:
    def __init__(self, name: str):
        self.name = name
        self.lock = find_lock()
        self.pieces: list[str] = []
        self.legacy: list[str] = []
        # The pieces of each function being walked, innermost last (for `reaches`).
        self.own: list[list[str]] = []
        self.names: set[str] = set()
        self.packages: dict[str, str] = {}
        self.reaches: list[str] = []
        self.seen: set[int] = set()
        self.warned: set[str] = set()
        self.random = False
        # Inside code only today's walker follows: its pieces are not legacy ones.
        self.quiet = 0

    def warn(self, what: str) -> None:
        if what not in self.warned:
            self.warned.add(what)
            warnings.warn(
                f"op {self.name!r}: {what}; code reached only this way is invisible to its key", stacklevel=4
            )

    def package(self, module_name: str) -> str:
        name, version = package_version(module_name.split(".")[0], self.lock)
        self.names.add(name)
        if not self.quiet:
            self.packages[name] = version
        return version

    def piece(self, p: str, legacy: str | None = None) -> None:
        self.pieces.append(p)
        if not self.quiet:
            self.legacy.append(p if legacy is None else legacy)
        if self.own:
            self.own[-1].append(p)

    @staticmethod
    def named(qual: str, pieces: list[str]) -> str:
        """An entry of `fg.ops.reaches`: a followed name and the hash of what it adds to the
        key (a function's code and constants, a package function's version)."""
        h = blake3_hex("\n".join(pieces).encode())
        return f"{qual}={h[:16]}"

    def package_name(self, obj: Any) -> None:
        qual = f"{obj.__module__}.{getattr(obj, '__qualname__', obj.__name__)}"
        version = self.package(obj.__module__)
        self.reaches.append(self.named(qual, [f"package {qual} {version}"]))
        self.piece(f"package {qual}")

    def follow(self, obj: Any, label: Label) -> None:
        if isinstance(obj, types.ModuleType):
            self.random |= obj.__name__ == "random"
            kind = _module_kind(obj)
            if kind == "package":
                self.package(obj.__name__)
            return
        if id(obj) in self.seen:
            return
        if isinstance(obj, types.FunctionType | type | types.MethodType | functools.partial):
            self.seen.add(id(obj))
        target = obj.__func__ if isinstance(obj, types.MethodType) else obj
        if isinstance(target, functools.partial):
            self.follow(target.func, label)
            self.constant(("partial", target.args, sorted(target.keywords.items())), label)
            return
        wrapped = getattr(target, "__wrapped__", None)
        if hasattr(target, "cache_info") and isinstance(wrapped, types.FunctionType):
            # `functools.cache`: the code it wraps (earlier releases hashed its pickle, which
            # names the module).
            pieces = len(self.pieces)
            self.constant(target, label)
            del self.pieces[pieces:]
            seen = set(self.seen)
            self.quiet += 1
            try:
                self.follow(wrapped, label)
            finally:
                self.quiet -= 1
                self.seen = seen
            return
        if isinstance(target, types.FunctionType | type):
            module = sys.modules.get(getattr(target, "__module__", "") or "")
            kind = _module_kind(module)
            # Code that is not followed is named: two of its functions differ.
            if kind == "package":
                self.package_name(target)
                return
            if kind in ("stdlib", "builtin") and module is not None and target.__module__ != "__main__":
                self.piece(f"ref {target.__module__}.{target.__qualname__}")
                return
            self.code(target)
            return
        if isinstance(target, types.BuiltinFunctionType | types.BuiltinMethodType):
            self.random |= isinstance(getattr(target, "__self__", None), random.Random)
            mod = getattr(target, "__module__", None)
            if mod and _module_kind(sys.modules.get(mod)) == "package":
                self.package_name(target)
            else:
                self.piece(f"ref {mod}.{getattr(target, '__qualname__', target.__name__)}")
            return
        self.constant(obj, label)

    def constant(self, v: Any, label: Label) -> None:
        try:
            h = value_hash(v, self)
            old = value_hash(v, self, legacy=True) if _keyed_by_mode(v) else h
        except TypeError:
            # Runtime objects the code uses (locks, events, connections) have no value to hash.
            warnings.warn(
                f"op {self.name}: {label[0]} is a {type(v).__qualname__}, which cannot be hashed by "
                "value; the op key covers its type only",
                stacklevel=4,
            )
            h = old = f"type:{type(v).__module__}.{type(v).__qualname__}"
        self.piece(f"const {label[0]}={h}", f"const {label[1]}={old}")

    def code(self, obj: Any) -> None:
        qual = f"{obj.__module__}.{obj.__qualname__}"
        at = len(self.reaches)
        self.reaches.append(qual)
        self.own.append([])
        try:
            self.walk_code(obj, qual)
        finally:
            self.reaches[at] = self.named(qual, self.own.pop())

    def walk_code(self, obj: Any, qual: str) -> None:
        """Labels name code by qualname only, so a moved package keeps its keys; `qual` (with
        the module) is the label of earlier releases."""
        name = obj.__qualname__
        tree = None if getattr(obj, "__name__", "") == "<lambda>" else _source_tree(obj)
        if tree is None:
            # Lambdas and code without source: the bytecode, which ignores comments and layout.
            code = getattr(obj, "__code__", None)
            digest = _code_digest(code) if code else None
            self.piece(f"code {name} {digest or name}", f"code {qual} {digest or qual}")
            self.globals_of(obj, [[n] for n in _code_names(code)] if code else [])
            return
        numbered = _local_names_numbered(tree, obj)
        self.piece(
            f"code {name} {ast.dump(_project_imports_unnamed(numbered), include_attributes=False)}",
            f"code {name} {ast.dump(numbered, include_attributes=False)}",
        )
        chains: list[list[str]] = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute | ast.Name) and isinstance(
                getattr(node, "ctx", None), ast.Load
            ):
                d = _dotted(node)
                if d:
                    chains.append(d)
            elif isinstance(node, ast.Import):
                for a in node.names:
                    self.imported(a.name)
            elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
                self.imported(node.module, [a.name for a in node.names])
            if isinstance(node, ast.Call):
                fn = _dotted(node.func) or []
                # `model.eval()` is a method, not the builtin.
                if fn and fn[-1] in _DYNAMIC and fn[:-1] in ([], ["builtins"]):
                    self.warn(f"{fn[-1]}() is called")
                if fn == ["getattr"] and len(node.args) >= 2 and not isinstance(node.args[1], ast.Constant):
                    self.warn("getattr() with a computed name")
                if fn and fn[-1] == "import_module":
                    self.warn("importlib.import_module() is called")
        self.globals_of(obj, chains)
        if isinstance(obj, type):
            for base in obj.__bases__:
                if base is not object:
                    self.follow(base, _same(base.__qualname__))
        else:
            if obj.__defaults__:
                for i, d in enumerate(obj.__defaults__):
                    self.follow_value(d, (f"{name}.default{i}", f"{qual}.default{i}"))
            for k, d in (obj.__kwdefaults__ or {}).items():
                self.follow_value(d, (f"{name}.{k}", f"{qual}.{k}"))
            wrapped = getattr(obj, "__wrapped__", None)
            if wrapped is not None:
                self.follow(wrapped, (name, qual))

    def imported(self, module: str, names: list[str] | None = None) -> None:
        self.random |= module == "random"
        try:
            mod = importlib.import_module(module)
        except Exception:
            return
        kind = _module_kind(mod)
        if kind == "package":
            self.package(module)
        elif kind == "project":
            for n in names or []:
                if hasattr(mod, n):
                    self.follow_value(getattr(mod, n), (n, f"{module}.{n}"))

    def follow_value(self, v: Any, label: Label, owner: Any = None, name: str = "") -> None:
        """`owner`: the module or class `v` is the attribute `name` of."""
        if callable(v) or isinstance(v, types.ModuleType):
            self.follow(v, label)
            return
        source = _assigned(owner, name) if owner is not None else None
        if source is not None:
            h = blake3_hex(source.encode())
            self.piece(f"const {label[0]}={h}", f"const {label[1]}={h}")
        elif isinstance(v, dict):
            for k, x in sorted(v.items(), key=lambda kv: repr(kv[0])):
                self.follow_value(x, (f"{label[0]}[{k!r}]", f"{label[1]}[{k!r}]"))
        else:
            self.constant(v, label)

    def globals_of(self, obj: Any, chains: list[list[str]]) -> None:
        fn = obj
        scope: dict[str, Any] = {}
        closure: set[str] = set()
        if isinstance(obj, type):
            module = sys.modules.get(obj.__module__)
            scope = dict(vars(module)) if module else {}
        else:
            scope = dict(getattr(fn, "__globals__", {}))
            code = getattr(fn, "__code__", None)
            if code is not None and fn.__closure__:
                for name, cell in zip(code.co_freevars, fn.__closure__, strict=False):
                    try:
                        scope[name] = cell.cell_contents
                        closure.add(name)
                    except ValueError:
                        pass
        local_names = _local_names(obj)
        for chain in chains:
            root = chain[0]
            if root in local_names or root not in scope:
                continue
            v = scope[root]
            owner = None if root in closure else sys.modules.get(getattr(obj, "__module__", "") or "")
            name = root
            label = ".".join(chain)
            for part in chain[1:]:
                # Names inside packages, the stdlib and builtins are not project code: the
                # package version covers them, and their state (os.environ) is not hashed.
                if isinstance(v, types.ModuleType) and _module_kind(v) != "project":
                    break
                nxt = getattr(v, part, None) if isinstance(v, types.ModuleType | type) else None
                if nxt is None:
                    break
                owner, name, v = v, part, nxt
            if isinstance(v, types.ModuleType):
                self.follow(v, _same(label))
            elif v is not builtins and v is not obj:
                self.follow_value(v, _same(label), owner, name)


def _assigned(owner: Any, name: str) -> str | None:
    """The source a module- or class-level name is keyed by instead of its current value:
    its literal (`SCALE = 2`, `_MASKS = {}`), or, for a name some function of the module
    rebinds with `global`, its assignment (`model = None`; no assignment: ""). A literal
    filled or a global rebound while the program runs is state, not code. None: key the
    value (`TABLE = build()`)."""
    if not isinstance(owner, types.ModuleType | type):
        return None
    try:
        src = _owner_source(owner, _file_stamp(owner))
    except (OSError, TypeError):
        return None
    literals, rebound = _assignments(src, isinstance(owner, type))
    if name in literals:
        return literals[name]
    return "" if name in rebound else None


def _file_stamp(owner: types.ModuleType | type) -> tuple[int, int] | None:
    """Size and mtime of a module's file: `importlib.reload` keeps the module object."""
    f = getattr(owner, "__file__", None) if isinstance(owner, types.ModuleType) else None
    try:
        st = os.stat(f) if f else None
    except OSError:
        return None
    return (st.st_size, st.st_mtime_ns) if st else None


@functools.lru_cache(maxsize=4096)
def _owner_source(owner: types.ModuleType | type, stamp: tuple[int, int] | None) -> str:
    """A module's or class's dedented source, read once per `stamp` (each global name a
    walk follows asks for it)."""
    return textwrap.dedent(inspect.getsource(owner))


@functools.lru_cache(maxsize=256)
def _assignments(src: str, is_class: bool) -> tuple[dict[str, str], frozenset[str]]:
    """Top-level names of a module (or class body) bound to a literal, plus the assignments
    of names its functions declare `global`, as normalized syntax; and those `global` names."""
    try:
        tree = ast.parse(src)
    except SyntaxError:
        return {}, frozenset()
    body = (
        tree.body[0].body if is_class and tree.body and isinstance(tree.body[0], ast.ClassDef) else tree.body
    )
    rebound = frozenset(
        () if is_class else (n for node in ast.walk(tree) if isinstance(node, ast.Global) for n in node.names)
    )
    literals: dict[str, str] = {}
    for stmt in body:
        targets = (
            stmt.targets
            if isinstance(stmt, ast.Assign)
            else [stmt.target]
            if isinstance(stmt, ast.AnnAssign)
            else []
        )
        value = getattr(stmt, "value", None)
        for t in targets:
            if not isinstance(t, ast.Name):
                continue
            literals.pop(t.id, None)
            if value is None:
                continue
            try:
                ast.literal_eval(value)
            except (ValueError, TypeError, SyntaxError, MemoryError, RecursionError):
                if t.id in rebound:
                    literals[t.id] = ast.dump(value)
                continue
            literals[t.id] = ast.dump(value)
    return literals, rebound


def _code_digest(code: types.CodeType) -> str:
    consts = [_code_digest(c) if isinstance(c, types.CodeType) else repr(c) for c in code.co_consts]
    return blake3_hex(code.co_code + repr((consts, code.co_names, code.co_varnames)).encode())


def _code_names(code: types.CodeType) -> list[str]:
    names = list(code.co_names)
    for c in code.co_consts:
        if isinstance(c, types.CodeType):
            names.extend(_code_names(c))
    return names


def _local_names_numbered(tree: ast.AST, obj: Any) -> ast.AST:
    """`tree` with the function's local variables (not its parameters) renamed by order of
    first use, so renaming a local keeps the key."""
    code = getattr(obj, "__code__", None)
    if code is None:
        return tree
    n = code.co_argcount + code.co_kwonlyargcount
    n += bool(code.co_flags & inspect.CO_VARARGS) + bool(code.co_flags & inspect.CO_VARKEYWORDS)
    local = (set(code.co_varnames[n:]) | set(code.co_cellvars)) - set(code.co_varnames[:n])
    if not local:
        return tree
    numbered: dict[str, str] = {}

    class Rename(ast.NodeTransformer):
        def visit_Name(self, node: ast.Name) -> ast.Name:
            if node.id in local:
                return ast.Name(id=numbered.setdefault(node.id, f"_local{len(numbered)}"), ctx=node.ctx)
            return node

    return Rename().visit(copy.deepcopy(tree))


def _project_imports_unnamed(tree: ast.AST) -> ast.AST:
    """`tree` with the module of each `from <project module> import ...` blanked: the names
    imported are followed, so a moved package keeps its keys."""

    def project(n: ast.AST) -> bool:
        return (
            isinstance(n, ast.ImportFrom)
            and bool(n.module)
            and n.level == 0
            and _module_kind(_imported(n.module or "")) == "project"
        )

    if not any(project(n) for n in ast.walk(tree)):
        return tree
    tree = copy.deepcopy(tree)
    for n in ast.walk(tree):
        if project(n):
            n.module = "<project>"  # type: ignore[attr-defined]
    return tree


def _imported(module: str) -> types.ModuleType | None:
    try:
        return importlib.import_module(module)
    except Exception:
        return None


def _local_names(obj: Any) -> set[str]:
    code = getattr(obj, "__code__", None)
    if code is None:
        return set()
    return set(code.co_varnames) | set(code.co_cellvars)


_CODE = (
    types.FunctionType,
    type,
    types.MethodType,
    functools.partial,
    types.BuiltinFunctionType,
    types.BuiltinMethodType,
)


def _keyed_by_mode(v: Any) -> bool:
    """Whether `v` hashes differently under the walker of earlier releases: it holds a
    dataclass, a callable or a Value."""
    if isinstance(v, list | tuple | set | frozenset):
        return any(_keyed_by_mode(x) for x in v)
    if isinstance(v, dict):
        return any(_keyed_by_mode(k) or _keyed_by_mode(x) for k, x in v.items())
    return (
        callable(v)
        or hasattr(v, "__fg_identity__")
        or (dataclasses.is_dataclass(v) and not isinstance(v, type))
    )


def value_hash(v: Any, walker: _Walker | None = None, *, env: str | None = None, legacy: bool = False) -> str:
    """Hash of an argument or constant by value. Paths by content; callables by code, with the
    package versions of `env` (the env of the op's worker; inside a walk, the op's own).
    `legacy`: as the walker of earlier releases hashed it."""

    def rec(x: Any) -> str:
        return value_hash(x, walker, env=env, legacy=legacy)

    def code(prefix: str, r: Reached, name: str) -> str:
        if legacy:
            return f"{prefix}:{r.legacy_code_hash}:{sorted(r.packages.items())}"
        if walker is not None:
            walker.names.update(r.names)
            return f"{prefix}:{r.code_hash}"
        return f"{prefix}:{r.code_hash}:{sorted(env_packages(name, r.names, env, r.packages).items())}"

    if v is None or isinstance(v, bool | int | float | str | bytes):
        return blake3_hex(repr((type(v).__name__, v)).encode())
    if isinstance(v, pathlib.PurePath):
        return blake3_hex(("path:" + path_hash(pathlib.Path(v))).encode())
    canonical = tensors.canonical_bytes(v)
    if canonical is not None:
        return blake3_hex(canonical)
    if isinstance(v, list | tuple):
        return blake3_hex(("seq:" + ",".join(rec(x) for x in v)).encode())
    if isinstance(v, set | frozenset):
        return blake3_hex(("set:" + ",".join(sorted(rec(x) for x in v))).encode())
    if isinstance(v, dict):
        items = sorted((rec(k), rec(x)) for k, x in v.items())
        return blake3_hex(("map:" + ",".join(f"{a}={b}" for a, b in items)).encode())
    secret = getattr(v, "__fg_secret__", None)
    if secret is not None:
        return blake3_hex(f"secret:{secret}".encode())
    identity = getattr(v, "__fg_legacy_identity__" if legacy else "__fg_identity__", None) or getattr(
        v, "__fg_identity__", None
    )
    if identity is not None:
        return blake3_hex(f"ref:{identity()}".encode())
    if dataclasses.is_dataclass(v) and not isinstance(v, type):
        fields = {f.name: getattr(v, f.name) for f in dataclasses.fields(v)}
        name = f"{type(v).__module__}.{type(v).__qualname__}" if legacy else type(v).__qualname__
        return blake3_hex((f"dc:{name}:" + rec(fields)).encode())
    if isinstance(v, _CODE):
        name = getattr(v, "__qualname__", type(v).__qualname__)
        return blake3_hex(code("fn", reached(v, name), name).encode())
    if callable(v):
        # An instance with __call__ (also typing aliases): its class's code plus its state.
        r = reached(type(v), type(v).__qualname__)
        try:
            state = blake3_hex(cloudpickle.dumps(v))
        except Exception as e:
            raise TypeError(f"a {type(v).__name__} value cannot be hashed by value ({e})") from None
        return blake3_hex(f"{code('obj', r, type(v).__qualname__)}:{state}".encode())
    try:
        return blake3_hex(cloudpickle.dumps(v))
    except Exception as e:
        raise TypeError(f"a {type(v).__name__} value cannot be hashed by value ({e})") from None


_path_cache: dict[tuple[str, int, int], str] = {}


def path_hash(p: pathlib.Path) -> str:
    """Content hash of a file, cached per path/size/mtime."""
    try:
        st = p.stat()
    except OSError:
        return blake3_hex(f"missing:{p}".encode())
    k = (str(p.resolve()), st.st_size, st.st_mtime_ns)
    if k not in _path_cache:
        if p.is_dir():
            parts = sorted(f"{q.relative_to(p)}={path_hash(q)}" for q in p.rglob("*") if q.is_file())
            _path_cache[k] = blake3_hex("\n".join(parts).encode())
        else:
            _path_cache[k] = blake3_hex(p.read_bytes())
    return _path_cache[k]


def reached(fn: Callable[..., Any], name: str) -> Reached:
    """The code `fn` reaches, its packages, and the qualified names followed."""
    w = _Walker(name)
    w.follow(fn, _same(name))
    return Reached(
        code_hash=blake3_hex("\n".join(w.pieces).encode()),
        names=sorted(w.names),
        packages=dict(sorted(w.packages.items())),
        reaches=w.reaches,
        draws=w.random or bool(w.packages),
        legacy_code_hash=blake3_hex("\n".join(w.legacy).encode()),
    )


def git_state(cwd: str | None = None) -> tuple[str | None, str | None]:
    """`(commit, hash of uncommitted changes)` of the client's working tree."""
    import subprocess

    cwd = cwd or os.getcwd()
    try:
        commit = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=cwd, capture_output=True, text=True, timeout=5
        )
        if commit.returncode != 0:
            return None, None
        diff = subprocess.run(["git", "diff", "HEAD"], cwd=cwd, capture_output=True, timeout=10)
        dirty = blake3_hex(diff.stdout) if diff.stdout else None
        return commit.stdout.strip(), dirty
    except (OSError, subprocess.SubprocessError):
        return None, None
