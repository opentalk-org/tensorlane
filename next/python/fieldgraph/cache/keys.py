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
import importlib.util
import inspect
import json
import os
import pathlib
import random
import sys
import sysconfig
import textwrap
import threading
import tomllib
import types
import warnings
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

import cloudpickle

from fieldgraph import _native
from fieldgraph.tables import tensors

if TYPE_CHECKING:
    from fieldgraph.graph.ops import Op


def blake3_hex(data: bytes) -> str:
    return _native.hash_bytes(data)


@dataclasses.dataclass(frozen=True)
class OpKey:
    """The key of an op in one env and the walk it came from (packages: the env's versions)."""

    key: str
    reached: Reached


@dataclasses.dataclass
class Reached:
    code_hash: str
    # The packages it imports (their versions come from the worker's env, `env_packages`).
    names: list[str]
    # Versions from the client's `uv.lock`, else installed.
    packages: dict[str, str]
    reaches: list[str]
    # It may draw random numbers: it reaches the `random` module or any package.
    draws: bool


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


class _Records:
    """`$XDG_CACHE_HOME/fieldgraph/records/<kind>.json`: loaded once, written whole (tmp + rename)."""

    def __init__(self, kind: str) -> None:
        self.kind = kind
        self.data: dict[str, Any] | None = None
        self.dirty = False
        self.lock = threading.Lock()

    def path(self) -> pathlib.Path:
        base = os.environ.get("XDG_CACHE_HOME") or os.path.join(os.path.expanduser("~"), ".cache")
        return pathlib.Path(base) / "fieldgraph" / "records" / f"{self.kind}.json"

    def loaded(self) -> dict[str, Any]:
        if self.data is None:
            try:
                data = json.loads(self.path().read_text())
            except (OSError, ValueError):
                data = {}
            self.data = data if isinstance(data, dict) else {}
        return self.data

    def get(self, key: str) -> Any | None:
        """The value stored under `key`, or None."""
        with self.lock:
            return self.loaded().get(key)

    # plan gap: `write=False` defers the write to `write()`, so one batch of n files writes once.
    def put(self, key: str, value: Any, write: bool = True) -> None:
        """Stores `value` and writes the file."""
        with self.lock:
            self.loaded()[key] = value
            self.dirty = True
        if write:
            self.write()

    def write(self) -> None:
        # plan gap: records are never pruned; an entry per (file, size, mtime) ever hashed stays.
        with self.lock:
            if not self.dirty or self.data is None:
                return
            text = json.dumps(self.data)
            self.dirty = False
        path = self.path()
        tmp = path.with_name(f"{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp.write_text(text)
            os.replace(tmp, path)
        except OSError:  # a read-only cache only costs the work again
            pass


_LOCK = _Records("lock")
_GIT = _Records("git")
_PATHS = _Records("paths")
_OPS = _Records("ops")


def _stamp(path: str | pathlib.Path) -> list[Any] | None:
    """`[path, size, mtime_ns]` of a file, None when it is missing."""
    try:
        st = os.stat(path)
    except OSError:
        return None
    return [str(path), st.st_size, st.st_mtime_ns]


def _lock_versions(lock: str | None) -> dict[str, str]:
    if not lock:
        return {}
    stamp = _stamp(lock)
    if stamp is None:
        return {}
    key = "|".join(map(str, stamp))
    versions = _LOCK.get(key)
    if versions is None:
        try:
            versions = lock_versions(lock)
        except (OSError, tomllib.TOMLDecodeError):
            return {}
        _LOCK.put(key, versions)
    return versions


def env_packages(op: str, names: list[str], env: str | None, client: dict[str, str]) -> dict[str, str]:
    """Versions of the imported packages in the worker's env (rule 2); `client` for env None."""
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
    """The normalized syntax of `obj`, parsed once per object."""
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


class _Placeholders(ast.NodeTransformer):
    """`__file__`, its dir, the project root, `__name__` -> "<file>", "<dir>", "<root>", "<module>"."""

    def __init__(self, module: types.ModuleType | None) -> None:
        from fieldgraph.workers.bundle import project_root

        self.strings: dict[str, str] = {str(project_root()): "<root>"}
        file = getattr(module, "__file__", None)
        if file:
            self.strings[os.path.dirname(file)] = "<dir>"
            self.strings[file] = "<file>"
        if module is not None:
            self.strings[module.__name__] = "<module>"

    def visit_Constant(self, node: ast.Constant) -> ast.Constant:
        v = self.value(node.value)
        return node if v is node.value else ast.Constant(value=v)

    def value(self, v: Any) -> Any:
        """A str constant's placeholder, else `v` unchanged."""
        if isinstance(v, str) and v in self.strings:
            return self.strings[v]
        return v


class _Walker:
    def __init__(self, name: str):
        self.name = name
        self.lock = find_lock()
        self.pieces: list[str] = []
        # The pieces of each function being walked, innermost last (for `reaches`).
        self.own: list[list[str]] = []
        self.names: set[str] = set()
        self.packages: dict[str, str] = {}
        self.reaches: list[str] = []
        self.seen: set[int] = set()
        self.warned: set[str] = set()
        self.random = False
        # The placeholders of the op's module (the first code walked).
        self.places: _Placeholders | None = None
        # plan gap: files read and runtime values hashed decide whether the ops record may hold it.
        self.files: set[str] = set()
        self.by_value = False

    def note(self, owner: Any) -> None:
        """Notes the file a module, class or function's source is read from."""
        module = owner
        if not isinstance(owner, types.ModuleType):
            module = sys.modules.get(getattr(owner, "__module__", "") or "")
        file = getattr(module, "__file__", None)
        if file:
            self.files.add(str(pathlib.Path(file).resolve()))
        else:
            self.by_value = True

    def result(self) -> Reached:
        return Reached(
            code_hash=blake3_hex("\n".join(self.pieces).encode()),
            names=sorted(self.names),
            packages=dict(sorted(self.packages.items())),
            reaches=self.reaches,
            draws=self.random or bool(self.packages),
        )

    def warn(self, what: str) -> None:
        if what not in self.warned:
            self.warned.add(what)
            self.by_value = True
            warnings.warn(
                f"op {self.name!r}: {what}; code reached only this way is invisible to its key", stacklevel=4
            )

    def package(self, module_name: str) -> str:
        name, version = package_version(module_name.split(".")[0], self.lock)
        self.names.add(name)
        self.packages[name] = version
        return version

    def piece(self, p: str) -> None:
        self.pieces.append(p)
        if self.own:
            self.own[-1].append(p)

    @staticmethod
    def named(qual: str, pieces: list[str]) -> str:
        """An entry of `fg.ops.reaches`: a followed name and the hash of what it adds to the key."""
        h = blake3_hex("\n".join(pieces).encode())
        return f"{qual}={h[:16]}"

    def package_name(self, obj: Any) -> None:
        qual = f"{obj.__module__}.{getattr(obj, '__qualname__', obj.__name__)}"
        version = self.package(obj.__module__)
        self.reaches.append(self.named(qual, [f"package {qual} {version}"]))
        self.piece(f"package {qual}")

    def follow(self, obj: Any, label: str) -> None:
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
            # `functools.cache`: the code it wraps.
            self.follow(wrapped, label)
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

    def constant(self, v: Any, label: str, by_value: bool = True) -> None:
        """`by_value`: `v` is a runtime value no source covers (False for default values)."""
        if self.places is not None:
            placed = self.places.value(v)
            if placed is not v:
                v, by_value = placed, False
        self.by_value |= by_value
        try:
            h = value_hash(v, self)
        except TypeError:
            # Runtime objects the code uses (locks, events, connections) have no value to hash.
            self.by_value = True
            warnings.warn(
                f"op {self.name}: {label} is a {type(v).__qualname__}, which cannot be hashed by "
                "value; the op key covers its type only",
                stacklevel=4,
            )
            h = f"type:{type(v).__module__}.{type(v).__qualname__}"
        self.piece(f"const {label}={h}")

    def code(self, obj: Any) -> None:
        if self.places is None:
            self.places = _Placeholders(sys.modules.get(getattr(obj, "__module__", "") or ""))
        self.note(obj)
        qual = f"{obj.__module__}.{obj.__qualname__}"
        at = len(self.reaches)
        self.reaches.append(qual)
        self.own.append([])
        try:
            self.walk_code(obj, qual)
        finally:
            self.reaches[at] = self.named(qual, self.own.pop())

    def walk_code(self, obj: Any, qual: str) -> None:
        """Labels name code by qualname only, so a moved package keeps its keys."""
        name = obj.__qualname__
        tree = None if getattr(obj, "__name__", "") == "<lambda>" else _source_tree(obj)
        if tree is None:
            # Lambdas and code without source: the bytecode, which ignores comments and layout.
            code = getattr(obj, "__code__", None)
            digest = _code_digest(code) if code else None
            self.piece(f"code {name} {digest or name}")
            self.globals_of(obj, [[n] for n in _code_names(code)] if code else [])
            return
        shown = _local_names_numbered(tree, obj)
        places = self.places
        if places is not None and any(
            isinstance(n, ast.Constant) and places.value(n.value) is not n.value for n in ast.walk(shown)
        ):
            # The parsed tree is cached: rewrite a copy.
            shown = places.visit(copy.deepcopy(shown))
        self.piece(f"code {name} {ast.dump(_project_imports_unnamed(shown), include_attributes=False)}")
        chains: list[list[str]] = []
        local_imports: dict[str, types.ModuleType] = {}
        obj_mod = sys.modules.get(getattr(obj, "__module__", "") or "")
        pkg = getattr(obj_mod, "__package__", None)
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute | ast.Name) and isinstance(
                getattr(node, "ctx", None), ast.Load
            ):
                d = _dotted(node)
                if d:
                    chains.append(d)
            elif isinstance(node, ast.Import):
                for a in node.names:
                    mod = self.imported(a.name)
                    if mod is not None:
                        if a.asname:
                            local_imports[a.asname] = mod
                        else:
                            top = a.name.split(".")[0]
                            top_mod = _imported(top)
                            if top_mod is not None:
                                local_imports[top] = top_mod
            elif isinstance(node, ast.ImportFrom):
                target_mod: str | None = None
                if node.level == 0:
                    target_mod = node.module
                elif pkg:
                    try:
                        target_mod = importlib.util.resolve_name("." * node.level + (node.module or ""), pkg)
                    except (ImportError, ValueError):
                        target_mod = None
                if target_mod:
                    mod = self.imported(target_mod, [a.name for a in node.names])
                    if mod is not None and _module_kind(mod) == "project":
                        for a in node.names:
                            if a.name == "*":
                                continue
                            sub = getattr(mod, a.name, None)
                            if sub is None:
                                sub = _imported(f"{target_mod}.{a.name}")
                            if isinstance(sub, types.ModuleType) and _module_kind(sub) == "project":
                                local_imports[a.asname or a.name] = sub
            if isinstance(node, ast.Call):
                fn = _dotted(node.func) or []
                # `model.eval()` is a method, not the builtin.
                if fn and fn[-1] in _DYNAMIC and fn[:-1] in ([], ["builtins"]):
                    self.warn(f"{fn[-1]}() is called")
                if fn == ["getattr"] and len(node.args) >= 2 and not isinstance(node.args[1], ast.Constant):
                    self.warn("getattr() with a computed name")
                if fn and fn[-1] == "import_module":
                    self.warn("importlib.import_module() is called")
        self.globals_of(obj, chains, local_imports)
        if isinstance(obj, type):
            for base in obj.__bases__:
                if base is not object:
                    self.follow(base, base.__qualname__)
        else:
            if obj.__defaults__:
                for i, d in enumerate(obj.__defaults__):
                    self.follow_value(d, f"{name}.default{i}", by_value=False)
            for k, d in (obj.__kwdefaults__ or {}).items():
                self.follow_value(d, f"{name}.{k}", by_value=False)
            wrapped = getattr(obj, "__wrapped__", None)
            if wrapped is not None:
                self.follow(wrapped, name)

    def imported(self, module: str, names: list[str] | None = None) -> types.ModuleType | None:
        self.random |= module == "random"
        try:
            mod = importlib.import_module(module)
        except Exception:
            return None
        kind = _module_kind(mod)
        if kind == "package":
            self.package(module)
        elif kind == "project":
            for n in names or []:
                if n == "*":
                    for k, v in sorted(vars(mod).items()):
                        if not k.startswith("_"):
                            self.follow_value(v, k, mod, k)
                    continue
                if hasattr(mod, n):
                    self.follow_value(getattr(mod, n), n, mod, n)
                else:
                    sub = _imported(f"{module}.{n}")
                    if sub is not None:
                        self.follow(sub, n)
        return mod

    def follow_value(
        self, v: Any, label: str, owner: Any = None, name: str = "", by_value: bool = True
    ) -> None:
        """`owner`: the module or class `v` is the attribute `name` of."""
        if callable(v) or isinstance(v, types.ModuleType):
            self.follow(v, label)
            return
        source = _assigned(owner, name) if owner is not None else None
        mutable_global = (
            isinstance(owner, types.ModuleType)
            and isinstance(v, dict | list | set)
            and not _is_mutated_state(owner, name)
        )
        if source is not None and not mutable_global:
            self.note(owner)
            h = blake3_hex(source.encode())
            self.piece(f"const {label}={h}")
        elif isinstance(v, dict):
            self.by_value |= by_value
            if not v:
                self.constant(v, label, by_value)
            else:
                for k, x in sorted(v.items(), key=lambda kv: repr(kv[0])):
                    self.follow_value(x, f"{label}[{k!r}]", by_value=by_value)
        else:
            self.constant(v, label, by_value)

    def globals_of(
        self,
        obj: Any,
        chains: list[list[str]],
        local_imports: dict[str, types.ModuleType] | None = None,
    ) -> None:
        fn = obj
        scope: dict[str, Any] = {}
        closure: set[str] = set()
        if isinstance(obj, type):
            module = sys.modules.get(obj.__module__)
            scope = dict(vars(module)) if module else {}
            for attr, cname, val in _class_closures(obj):
                if cname in closure and scope[cname] is not val:
                    self.by_value = True
                    if val is not builtins and val is not obj:
                        self.follow_value(val, f"{obj.__qualname__}.{attr}.{cname}")
                else:
                    scope[cname] = val
                    closure.add(cname)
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
        followed_closures: set[str] = set()
        resolved_local_mods: set[str] = set()
        for chain in chains:
            root = chain[0]
            if local_imports and root in local_imports:
                base_mod = local_imports[root]
                v: Any = base_mod
                owner: Any = base_mod
                attr_name = root
                label = ".".join(chain)
                for part in chain[1:]:
                    if isinstance(v, types.ModuleType) and _module_kind(v) != "project":
                        break
                    nxt = getattr(v, part, None) if isinstance(v, types.ModuleType | type) else None
                    if nxt is None and isinstance(v, types.ModuleType):
                        nxt = _imported(f"{v.__name__}.{part}")
                    if nxt is None:
                        break
                    owner, attr_name, v = v, part, nxt
                if v is not base_mod:
                    resolved_local_mods.add(root)
                    if isinstance(v, types.ModuleType):
                        self.follow(v, label)
                    elif v is not builtins and v is not obj:
                        self.follow_value(v, label, owner, attr_name)
                continue
            if root in local_names or root not in scope:
                continue
            v = scope[root]
            owner = None if root in closure else sys.modules.get(getattr(obj, "__module__", "") or "")
            name = root
            label = ".".join(chain)
            for part in chain[1:]:
                # Names inside packages, the stdlib and builtins: the package version covers them.
                if isinstance(v, types.ModuleType) and _module_kind(v) != "project":
                    break
                nxt = getattr(v, part, None) if isinstance(v, types.ModuleType | type) else None
                if nxt is None:
                    break
                owner, name, v = v, part, nxt
            if isinstance(v, types.ModuleType):
                self.follow(v, label)
            elif v is not builtins and v is not obj:
                # A closure cell is a runtime value (`constant` marks the others).
                if root in closure:
                    self.by_value = True
                    followed_closures.add(root)
                self.follow_value(v, label, owner, name)
        for cname in sorted(closure - followed_closures):
            v = scope[cname]
            if isinstance(v, types.ModuleType):
                self.follow(v, cname)
            elif v is not builtins and v is not obj:
                self.by_value = True
                self.follow_value(v, cname)
        for alias, mod in sorted((local_imports or {}).items()):
            if alias not in resolved_local_mods and _module_kind(mod) == "project":
                self.note(mod)
                try:
                    src = _owner_source(mod, _file_stamp(mod))
                    tree_m = _Normalize().visit(ast.parse(src))
                    h = blake3_hex(ast.dump(tree_m, include_attributes=False).encode())
                    self.piece(f"module {mod.__name__} {h}")
                except (OSError, TypeError, SyntaxError):
                    self.piece(f"module {mod.__name__}")


def _class_closures(cls: type) -> list[tuple[str, str, Any]]:
    """`(method_attr, freevar_name, value)` captured by methods defined on `cls`."""
    out: list[tuple[str, str, Any]] = []
    for attr, raw in vars(cls).items():
        fns: list[Any] = []
        if isinstance(raw, types.FunctionType):
            fns.append(raw)
        elif isinstance(raw, staticmethod | classmethod):
            if isinstance(raw.__func__, types.FunctionType):
                fns.append(raw.__func__)
        elif isinstance(raw, property):
            for accessor in (raw.fget, raw.fset, raw.fdel):
                if isinstance(accessor, types.FunctionType):
                    fns.append(accessor)
        for fn in fns:
            code = getattr(fn, "__code__", None)
            if code is None or not fn.__closure__:
                continue
            for name, cell in zip(code.co_freevars, fn.__closure__, strict=False):
                try:
                    val = cell.cell_contents
                except ValueError:
                    continue
                if name == "__class__" and val is cls:
                    continue
                out.append((attr, name, val))
    return out


_MUTATING_METHODS = frozenset({
    "append",
    "extend",
    "insert",
    "pop",
    "remove",
    "clear",
    "sort",
    "reverse",
    "update",
    "setdefault",
    "popitem",
    "add",
    "discard",
    "difference_update",
    "intersection_update",
    "symmetric_difference_update",
})


def _is_mutated_state(owner: Any, name: str) -> bool:
    """Whether `name` is a module container mutated inside a function (runtime cache state)."""
    if not isinstance(owner, types.ModuleType):
        return False
    try:
        src = _owner_source(owner, _file_stamp(owner))
    except (OSError, TypeError):
        return False
    _, _, mutated = _assignments(src, False)
    return name in mutated


def _assigned(owner: Any, name: str) -> str | None:
    """The literal (or `global`-rebound assignment) a name is keyed by; None: key the value."""
    if not isinstance(owner, types.ModuleType | type):
        return None
    try:
        src = _owner_source(owner, _file_stamp(owner))
    except (OSError, TypeError):
        return None
    literals, rebound, _ = _assignments(src, isinstance(owner, type))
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
    """A module's or class's dedented source, read once per `stamp`."""
    return textwrap.dedent(inspect.getsource(owner))


@functools.lru_cache(maxsize=256)
def _assignments(src: str, is_class: bool) -> tuple[dict[str, str], frozenset[str], frozenset[str]]:
    """Top-level literal (and `global`-rebound) assignments as syntax, `global` names, and
    module-level containers mutated inside function bodies."""
    try:
        tree = ast.parse(src)
    except SyntaxError:
        return {}, frozenset(), frozenset()
    body = (
        tree.body[0].body if is_class and tree.body and isinstance(tree.body[0], ast.ClassDef) else tree.body
    )
    rebound = frozenset(
        () if is_class else (n for node in ast.walk(tree) if isinstance(node, ast.Global) for n in node.names)
    )
    mutated_set: set[str] = set()
    if not is_class:
        for stmt in tree.body:
            if isinstance(stmt, ast.FunctionDef | ast.AsyncFunctionDef):
                for node in ast.walk(stmt):
                    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                        if isinstance(node.func.value, ast.Name) and node.func.attr in _MUTATING_METHODS:
                            mutated_set.add(node.func.value.id)
                    elif isinstance(node, ast.Assign):
                        for t in node.targets:
                            if isinstance(t, ast.Subscript) and isinstance(t.value, ast.Name):
                                mutated_set.add(t.value.id)
                    elif isinstance(node, ast.AugAssign):
                        if isinstance(node.target, ast.Subscript) and isinstance(node.target.value, ast.Name):
                            mutated_set.add(node.target.value.id)
                    elif isinstance(node, ast.Delete):
                        for t in node.targets:
                            if isinstance(t, ast.Subscript) and isinstance(t.value, ast.Name):
                                mutated_set.add(t.value.id)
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
    return literals, rebound, frozenset(mutated_set)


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
    """`tree` with locals (not parameters) renamed by order of first use."""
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
    """`tree` with the module of each `from <project module> import ...` blanked."""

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


def value_hash(v: Any, walker: _Walker | None = None, *, env: str | None = None) -> str:
    """Hash of an argument or constant by value (callables by code, with `env`'s versions)."""

    def rec(x: Any) -> str:
        return value_hash(x, walker, env=env)

    def code(prefix: str, r: Reached, name: str) -> str:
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
    identity = getattr(v, "__fg_identity__", None)
    if identity is not None:
        return blake3_hex(f"ref:{identity()}".encode())
    if dataclasses.is_dataclass(v) and not isinstance(v, type):
        fields = {f.name: getattr(v, f.name) for f in dataclasses.fields(v)}
        return blake3_hex((f"dc:{type(v).__qualname__}:" + rec(fields)).encode())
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


def path_hash(path: pathlib.Path) -> str:
    """BLAKE3 of a file's bytes, recorded by (path, size, mtime_ns); a dir hashes its files."""
    return path_hashes([path])[0]


# plan gap: `path_hashes` (one batch, one record write) is called by `codec._gather`.
def path_hashes(paths: list[pathlib.Path]) -> list[str]:
    """`path_hash` of each path, with one write of the record."""
    out = [_path_hash(pathlib.Path(p)) for p in paths]
    _PATHS.write()
    return out


def _path_hash(p: pathlib.Path) -> str:
    try:
        st = p.stat()
    except OSError:
        return blake3_hex(f"missing:{p}".encode())
    if p.is_dir():
        # Not recorded: editing a file inside keeps the directory's own mtime.
        parts = sorted(f"{q.relative_to(p)}={_path_hash(q)}" for q in p.rglob("*") if q.is_file())
        return blake3_hex("\n".join(parts).encode())
    key = f"{p.resolve()}|{st.st_size}|{st.st_mtime_ns}"
    h = _PATHS.get(key)
    if h is None:
        h = blake3_hex(p.read_bytes())
        _PATHS.put(key, h, write=False)
    return h


def reached(fn: Callable[..., Any], name: str) -> Reached:
    """The code `fn` reaches, its packages, and the qualified names followed."""
    w = _Walker(name)
    w.follow(fn, name)
    return w.result()


def _source_stamps() -> list[list[Any]] | None:
    """Stamps of the project's source files (`bundle.sources`), None when they cannot be listed."""
    from fieldgraph.workers import bundle

    try:
        files = bundle.sources(bundle.project_root())
    except (OSError, ValueError):
        return None
    stamps = [_stamp(p) for p in files]
    return None if None in stamps else stamps  # type: ignore[return-value]


def op_key(op: Op, env: str | None) -> OpKey:
    """blake3("<code hash>|<sorted packages>|<shape bits>") of `op` with its worker in `env`."""
    r = op._reached
    pkgs = env_packages(op.name, r.names, env, r.packages)
    packages = sorted(pkgs.items())
    key = blake3_hex(f"{r.code_hash}|{packages}|{op._shape_bits(op._init_hash(env))}".encode())
    return OpKey(key, Reached(r.code_hash, r.names, pkgs, r.reaches, r.draws))


def _fn_ident(fn: Any) -> Any:
    """Distinguish conditional definitions with the same `(module, qualname)` in one file."""
    code = getattr(fn, "__code__", None)
    if code is not None:
        return [code.co_firstlineno, _code_digest(code)]
    if isinstance(fn, type):
        methods = []
        for k, raw in sorted(vars(fn).items()):
            m = raw.__func__ if isinstance(raw, staticmethod | classmethod) else raw
            mc = getattr(m, "__code__", None)
            if mc is not None:
                methods.append([k, mc.co_firstlineno, _code_digest(mc)])
        return [getattr(fn, "__firstlineno__", None), methods]
    return None


def _op_walk(op: Op, env: str | None) -> Reached:
    """The walk of `op` with `env`'s versions, from the "ops" record when nothing changed."""
    from fieldgraph.workers.bundle import project_root

    lock = find_lock()
    stamps = None if op._init_values else _source_stamps()
    record = None
    if stamps is not None:
        fn = op._fn
        ident = [op.name, getattr(fn, "__module__", None), getattr(fn, "__qualname__", None), _fn_ident(fn), env]
        record = blake3_hex(json.dumps([*ident, _stamp(lock) if lock else None, stamps]).encode())
    got = _OPS.get(record) if record is not None else None
    try:
        r = Reached(**got) if isinstance(got, dict) else None
    except TypeError:  # a record of another shape
        r = None
    if r is None:
        w = _Walker(op.name)
        w.follow(op._fn, op.name)
        r = w.result()
        r.packages = env_packages(op.name, r.names, env, r.packages)
        # plan gap: recorded only if it read stamped sources only and hashed no runtime value.
        if record is not None and not w.by_value:
            stamped = {str(pathlib.Path(s[0]).resolve()) for s in stamps or []}
            # plan gap: and only if every version comes from a stamped lock (installed ones have none).
            if env is None:
                locked = _lock_versions(lock)
                from_lock = all(locked.get(n) == v for n, v in r.packages.items())
            elif env.startswith("docker://"):
                from_lock = True
            else:
                from_lock = str((project_root() / env / "uv.lock").resolve()) in stamped
            if from_lock and w.files <= stamped:
                _OPS.put(record, dataclasses.asdict(r))
    # plan gap: the record holds the walk, not the key (shape bits are not in its key).
    return r


def _git_files(git: pathlib.Path) -> list[str]:
    """The files of a `.git` directory whose change can move the commit or the index."""
    files = [git / "HEAD", git / "index", git / "packed-refs"]
    try:
        head = (git / "HEAD").read_text().strip()
    except OSError:
        head = ""
    if head.startswith("ref: "):
        files.append(git / head[5:])
    return [str(f) for f in files]


def git_state(root: str | pathlib.Path | None = None) -> tuple[str | None, str | None]:
    """(commit, blake3 of `git diff HEAD` + untracked bundled files), kept in the "git" record."""
    import subprocess

    from fieldgraph.workers import bundle

    root = pathlib.Path(root or os.getcwd()).resolve()
    try:
        sources = [str(p) for p in bundle.sources(bundle.project_root())]
    except (OSError, ValueError):
        sources = None
    git = next((d / ".git" for d in [root, *root.parents] if (d / ".git").exists()), None)

    def now(p: str) -> list[int] | None:
        s = _stamp(p)
        return s[1:] if s else None

    # plan gap: also stamps the branch ref, packed-refs and tracked files (commits, tracked edits).
    recordable = git is not None and git.is_dir() and sources is not None
    if recordable:
        got = _GIT.get(str(root))
        need = _git_files(git) + sources  # type: ignore[arg-type, operator]
        if (
            isinstance(got, dict)
            and all(p in got.get("stamps", {}) for p in need)
            and all(now(p) == s for p, s in got["stamps"].items())
        ):
            return got["commit"], got["dirty"]
        stamps = {p: now(p) for p in need}
    try:
        head = subprocess.run(
            ["git", "rev-parse", "--show-toplevel", "HEAD"], cwd=root, capture_output=True, text=True, timeout=5
        )
        if head.returncode != 0:
            return None, None
        top, commit = head.stdout.split("\n")[:2]
        diff = subprocess.run(["git", "diff", "HEAD"], cwd=root, capture_output=True, timeout=10)
        listed = subprocess.run(["git", "ls-files", "-z"], cwd=top, capture_output=True, timeout=10)
    except (OSError, subprocess.SubprocessError, ValueError):
        return None, None
    tracked = [os.path.join(top, n) for n in listed.stdout.decode(errors="surrogateescape").split("\0") if n]
    real = {os.path.realpath(p) for p in tracked}
    untracked = [p for p in sources or [] if os.path.realpath(p) not in real]
    extra = "".join(
        f"untracked {os.path.relpath(p, top)} {h}\n"
        for p, h in zip(untracked, path_hashes(untracked), strict=True)
    )
    data = diff.stdout + extra.encode()
    dirty = blake3_hex(data) if data else None
    if recordable:
        stamps.update((p, now(p)) for p in tracked if p not in stamps)
        _GIT.put(str(root), {"stamps": stamps, "commit": commit, "dirty": dirty})
    return commit, dirty
