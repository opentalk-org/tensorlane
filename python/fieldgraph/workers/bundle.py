"""Code bundles (design §6): the project's own source, packed into a content-addressed
tar archive that every job records (`fg.jobs.bundle`) and process workers fetch by hash,
plus the pickled call sites of a job. Both are
built deterministically, so the same code gives the same hashes."""

from __future__ import annotations

import io
import os
import pathlib
import pickle
import socket
import sys
import tarfile
import types
from typing import Any

import cloudpickle
from cloudpickle.cloudpickle import _should_pickle_by_reference as _by_reference

import fieldgraph

SKIP_DIRS = {
    ".git",
    ".venv",
    "venv",
    "target",
    "__pycache__",
    "node_modules",
    ".claude",
    ".pytest_cache",
    ".ruff_cache",
    ".mypy_cache",
    "dist",
    "build",
}
KEEP_NAMES = {"pyproject.toml", "uv.lock"}
# A project tree holding more entries is not a project (a home or temp directory).
MAX_ENTRIES = 100_000
KEEP_SUFFIXES = {".py", ".pyi"}
# The Python that pickles a job's call sites; only the same major.minor runs the bytecode
# of functions they carry by value.
PYTHON = f"{sys.version_info.major}.{sys.version_info.minor}"


def project_root() -> pathlib.Path:
    """The client project: the nearest directory with a `pyproject.toml` above the script
    (or the working directory), else the working directory itself. A script inside the
    Python installation (`python -m pytest`) counts as none."""
    script = pathlib.Path(sys.argv[0]).resolve() if sys.argv and sys.argv[0] else None
    if script and script.is_relative_to(pathlib.Path(sys.prefix).resolve()):
        script = None
    start = script.parent if script and script.suffix == ".py" else pathlib.Path.cwd()
    for d in [start, *start.parents]:
        if (d / "pyproject.toml").exists():
            return d
    return pathlib.Path.cwd()


def sources(root: pathlib.Path) -> list[pathlib.Path]:
    """The project's Python source and lockfiles, in bundle order."""
    files = []
    seen = 0
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(d for d in dirnames if d not in SKIP_DIRS and not d.endswith(".egg-info"))
        seen += len(dirnames) + len(filenames)
        if seen > MAX_ENTRIES:
            raise ValueError(
                f"the code bundle of {root} would scan more than {MAX_ENTRIES} files: no pyproject.toml "
                "is above the script, so its whole directory is the project; run it from the project's "
                "directory or put a pyproject.toml at the project's root"
            )
        for f in sorted(filenames):
            p = pathlib.Path(dirpath) / f
            if f in KEEP_NAMES or p.suffix in KEEP_SUFFIXES:
                files.append(p)
    return files


class Bundles:
    """A project's bundle hash, packed and uploaded again only when a file's path, size or
    mtime changes. `hash` reuses an upload only after `recorded`: gc keeps the bundles that
    jobs name, so the upload of a refused run may be gone. An actor's job starts at its first
    call, so its upload is never reused."""

    def __init__(self) -> None:
        self._kept: tuple[tuple[Any, ...], str] | None = None
        self._sent: tuple[tuple[Any, ...], str] | None = None

    def hash(self, client: Any, root: pathlib.Path) -> str:
        files = sources(root)
        stamp = (root, *((p, s.st_size, s.st_mtime_ns) for p in files for s in [p.stat()]))
        if self._kept is None or self._kept[0] != stamp:
            self._sent = stamp, client.put_blob_bytes(pack(root, files))
            return self._sent[1]
        return self._kept[1]

    def recorded(self) -> None:
        """A job names the bundle the last `hash` uploaded."""
        if self._sent is not None:
            self._kept, self._sent = self._sent, None


def pack(root: pathlib.Path, files: list[pathlib.Path]) -> bytes:
    """A reproducible tar of `files` under `root`."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w", format=tarfile.USTAR_FORMAT) as tar:
        for p in files:
            data = p.read_bytes()
            info = tarfile.TarInfo(p.relative_to(root).as_posix())
            info.size, info.mtime, info.mode = len(data), 0, 0o644
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def _import_paths(root: pathlib.Path) -> list[str]:
    """The client's own `sys.path` entries: everything but the interpreter's libraries and
    the directory holding fieldgraph itself. Workers on the client's host import from
    them; elsewhere only those inside the project exist (in the bundle)."""
    own = pathlib.Path(fieldgraph.__file__).resolve().parent.parent
    system = {pathlib.Path(p).resolve() for p in (sys.prefix, sys.base_prefix, sys.exec_prefix)}
    out = []
    for e in sys.path:
        p = pathlib.Path(e or ".").resolve()
        if p == own or not p.is_dir() or any(p == s or s in p.parents for s in system):
            continue
        if str(p) not in out:
            out.append(str(p))
    if str(root) not in out:
        out.append(str(root))
    return out


def code_ref(client: Any, nodes: dict[str, Any], root: pathlib.Path) -> dict[str, Any]:
    """Upload the job's call sites; returns the run request's `code`."""
    from fieldgraph.graph.refs import CallNode

    sites = {nid: n for nid, n in nodes.items() if isinstance(n, CallNode)}
    return {
        "entry": client.put_blob_bytes(_pickle_sites(sites, root)),
        "root": str(root),
        "paths": _import_paths(root),
        "host": os.environ.get("FG_HOST_ID") or socket.gethostname(),
        "python": PYTHON,
    }


class _Site:
    """A call site as a worker needs it: the op, its constant arguments, and for each ref
    argument whether it is rows (a Table or Column) and the field access applied to it."""

    def __init__(self, op: Any, shape: str, consts: dict[str, Any], args: list[tuple[str, Any]]):
        from fieldgraph.graph.refs import Value

        self.op = op
        self.shape = shape
        self.consts = consts
        self.args = [(name, v if isinstance(v, Value) else _Ref(v)) for name, v in args]


class _ValueNode:
    """What a worker needs of the call behind a `Value`: its key base (to find the result)."""

    def __init__(self, key_base: str, id: str):
        self.key_base, self.id = key_base, id


class _Pickler(cloudpickle.Pickler):
    """Ships `Value` refs (in arguments and `init`) as their call's key base, so a worker
    reads the committed value without the client's project. `by_value` says whether a
    function went by value: its bytecode then runs only on this Python version."""

    by_value = False

    def reducer_override(self, obj: Any) -> Any:
        from fieldgraph.graph.refs import Value

        if type(obj) is Value:
            node = obj._node
            return (Value, (_ValueNode(node.key_base, node.id), obj._fields))
        if isinstance(obj, types.FunctionType) and not _by_reference(obj):
            self.by_value = True
        return super().reducer_override(obj)


class _Ref:
    def __init__(self, ref: Any):
        from fieldgraph.graph.refs import Column, Table

        self._fg_rows = isinstance(ref, Table | Column)
        self._fg_column = isinstance(ref, Column)
        producer = producer_of(ref)
        self._fg_yields = (
            getattr(getattr(producer, "op", None), "_is_generator", False) and not self._fg_column
        )
        self._fg_yield_type = yield_type(ref)
        self._fields = tuple(_attr(ref, "_fields") or ())


def yield_type(ref: Any) -> Any:
    """The `T` its producer's `Iterator[T]` annotation names, when `ref` is a generator's
    output table. It travels with the call, so a worker that cannot import `T` rebuilds the
    rows as `T`."""
    from fieldgraph.graph.ops import _yielded_type

    op = getattr(producer_of(ref), "op", None)
    if not getattr(op, "_is_generator", False):
        return None
    return _yielded_type(op._hints.get("return"))


def producer_of(ref: Any) -> Any:
    """The node yielding a table's rows: its own, or the call of its one writer."""
    writers = _attr(ref, "_writers")
    if writers is not None:
        return next(iter(writers.values())).call() if len(writers) == 1 else None
    return _attr(ref, "_node")


def _attr(ref: Any, name: str) -> Any:
    """An attribute a ref object has itself (refs turn other attribute access into columns)."""
    try:
        return object.__getattribute__(ref, name)
    except AttributeError:
        return None


def _outside(module: Any, root: pathlib.Path) -> bool:
    """A module that is neither in the project (the bundle carries it) nor installed."""
    f = getattr(module, "__file__", None)
    if f is None or module.__name__ == "__main__":
        return False
    p = pathlib.Path(f).resolve()
    system = [pathlib.Path(x).resolve() for x in (sys.prefix, sys.base_prefix, sys.exec_prefix)]
    return not (root in p.parents or any(s in p.parents for s in system))


def load_sites(f: Any, unpickler: type[pickle.Unpickler] = pickle.Unpickler) -> Any:
    """The call sites `_pickle_sites` wrote to `f`. Bytecode of another Python version
    crashes the interpreter that runs it, so that version is refused here."""
    made = f.readline().decode().removeprefix("python ").strip()
    if made not in ("any", PYTHON):
        raise RuntimeError(
            f"the job carries functions by value, pickled by Python {made}, and this worker runs "
            f"Python {PYTHON}: run its workers on the client's Python version"
        )
    return unpickler(f).load()


def _pickle_sites(sites: dict[str, Any], root: pathlib.Path) -> bytes:
    """The call sites, pickled. Ops from modules outside the project and its packages travel
    by value, so workers on other machines can run them."""
    by_value = []
    for n in sites.values():
        m = sys.modules.get(getattr(n.op._fn, "__module__", ""))
        if m is not None and _outside(m, root) and m not in by_value:
            by_value.append(m)
    for m in by_value:
        cloudpickle.register_pickle_by_value(m)
    try:
        buf = io.BytesIO()
        pickler = _Pickler(buf)
        pickler.dump({nid: _Site(n.op, n.shape, n.consts, n.args) for nid, n in sites.items()})
        return f"python {PYTHON if pickler.by_value else 'any'}\n".encode() + buf.getvalue()
    finally:
        for m in by_value:
            cloudpickle.unregister_pickle_by_value(m)
