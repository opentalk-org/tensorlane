"""The worker loop: calls user functions on batches the node sends over a `_native.WorkerLink`.
One loop for both modes: a worker process (`python -m fieldgraph.workers`, `main`) and test
mode, where the client's in-process node pool runs `Worker(link).run()` on a thread over an
in-process link. It never talks to the coordinator; blobs, values, secrets and logs go
through the node.

A per-row call makes one attempt per row; the node sends failed rows again. A timed-out
attempt is abandoned (its thread is left to finish) and counts as a failure.
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import dataclasses
import importlib.abc
import importlib.machinery
import importlib.util
import inspect
import io
import json
import os
import pathlib
import pickle
import queue
import random
import shutil
import socket
import sys
import sysconfig
import tarfile
import tempfile
import threading
import time
import traceback
import typing
from collections.abc import Callable, Iterator
from typing import Any

import cloudpickle
import pyarrow as pa

from fieldgraph import _native
from fieldgraph._native import SEED
from fieldgraph.graph.ops import fill
from fieldgraph.graph.refs import Value
from fieldgraph.tables import codec, tensors
from fieldgraph.workers import bundle

YIELD_CHUNK = 256
# A source's chunk is returned this long after its first yield (seconds).
YIELD_WAIT = 0.05
_END = object()
_CANCEL = object()


# ── output capture ──────────────────────────────────────────────────────────


class _Capture(threading.local):
    lines: list[tuple[str, str]] | None = None


_capture = _Capture()


class _Tee(io.TextIOBase):
    """Routes writes made while a user function runs into that call's log lines."""

    def __init__(self, stream_name: str, original: Any):
        self.stream_name = stream_name
        self.original = original
        self.partial = threading.local()

    def write(self, s: str) -> int:
        lines = _capture.lines
        if lines is None:
            return self.original.write(s)
        buf = getattr(self.partial, "buf", "") + s
        *done, rest = buf.split("\n")
        for line in done:
            lines.append((self.stream_name, line))
        self.partial.buf = rest
        return len(s)

    def flush_partial(self) -> None:
        buf = getattr(self.partial, "buf", "")
        if buf and _capture.lines is not None:
            _capture.lines.append((self.stream_name, buf))
        self.partial.buf = ""

    def flush(self) -> None:
        self.original.flush()

    def fileno(self) -> int:
        return self.original.fileno()

    def __getattr__(self, name: str) -> Any:
        return getattr(self.original, name)


def _install_tees() -> list[_Tee]:
    """Wrap the current stdout/stderr (someone, e.g. pytest, may have replaced them), and
    point `logging` handlers that write to the wrapped streams at the wrappers."""
    if not isinstance(sys.stdout, _Tee):
        sys.stdout = _Tee("stdout", sys.stdout)
    if not isinstance(sys.stderr, _Tee):
        sys.stderr = _Tee("stderr", sys.stderr)
    tees = [sys.stdout, sys.stderr]
    logging = sys.modules.get("logging")
    if logging is not None:
        for ref in list(logging._handlerList):
            h = ref()
            if isinstance(h, logging.StreamHandler) and not isinstance(h.stream, _Tee):
                for t in tees:
                    if h.stream is t.original:
                        h.setStream(t)
    return tees


class _FdCapture:
    """Bytes written to fds 1 and 2 (C extensions, `os.write`) while calls run join the log
    lines of the newest running call; other output passes through. Process workers only."""

    MARK = b"\0fg-sync:"

    def __init__(self) -> None:
        self.active: list[list[tuple[str, str]]] = []
        self.cond = threading.Condition()
        self.sent = 0
        self.seen: dict[int, int] = {}
        for fd, name in ((1, "stdout"), (2, "stderr")):
            r, w = os.pipe()
            out = os.dup(fd)
            os.dup2(w, fd)
            os.close(w)
            self.seen[fd] = 0
            threading.Thread(target=self._read, args=(fd, r, out, name), daemon=True).start()

    def _read(self, fd: int, r: int, out: int, name: str) -> None:
        buf = b""
        while chunk := os.read(r, 65536):
            buf += chunk
            *lines, buf = buf.split(b"\n")
            for line in lines:
                text, mark, n = line.partition(self.MARK)
                with self.cond:
                    if text:
                        if self.active:
                            self.active[-1].append((name, text.decode(errors="replace")))
                        else:
                            os.write(out, text + b"\n")
                    if mark:
                        # Calls running at once write their marks in any order.
                        self.seen[fd] = max(self.seen[fd], int(n))
                        self.cond.notify_all()

    def push(self, lines: list[tuple[str, str]]) -> None:
        with self.cond:
            self.active.append(lines)

    def pop(self, lines: list[tuple[str, str]]) -> None:
        """Wait until the output written so far was read, then stop capturing into `lines`."""
        with self.cond:
            self.sent += 1
            n = self.sent
        for fd in self.seen:
            os.write(fd, self.MARK + str(n).encode() + b"\n")
        with self.cond:
            self.cond.wait_for(lambda: all(v >= n for v in self.seen.values()), timeout=5)
            self.active = [a for a in self.active if a is not lines]


_fds: _FdCapture | None = None


def capture_fds() -> None:
    """Route fds 1 and 2 into call logs (the worker process calls this once at start)."""
    global _fds
    _fds = _FdCapture()


class _Logged:
    def __enter__(self) -> list[tuple[str, str]]:
        self.tees = _install_tees()
        self.lines: list[tuple[str, str]] = []
        _capture.lines = self.lines
        if _fds is not None:
            _fds.push(self.lines)
        return self.lines

    def __exit__(self, *exc: object) -> None:
        for t in self.tees:
            t.flush_partial()
        if _fds is not None:
            _fds.pop(self.lines)
        _capture.lines = None


# ── blobs, failures ─────────────────────────────────────────────────────────


class _BlobPaths:
    """Blob files this worker was handed, both ways: a hash read again skips the node runtime
    while its file is there, and a handed-out file returned unchanged (same size and mtime)
    keeps its hash without being hashed and stored again. Bounded: cleared when full."""

    LIMIT = 65536

    def __init__(self) -> None:
        self.paths: dict[str, str] = {}
        self.hashes: dict[str, tuple[str, int, int]] = {}
        self.lock = threading.Lock()

    def path(self, h: str, fetch: Callable[[str], str]) -> str:
        p = self.paths.get(h)
        if p is not None:
            st = _stat(p)
            if st is not None and self.hashes.get(p, ("", -1, -1))[1:] == st:
                return p
        p = fetch(h)
        st = _stat(p)
        if st is not None:
            with self.lock:
                if len(self.paths) >= self.LIMIT:
                    self.paths.clear()
                    self.hashes.clear()
                self.paths[h] = p
                self.hashes[p] = (h, *st)
        return p

    def hash(self, p: str, put: Callable[[str], str]) -> str:
        known = self.hashes.get(p)
        if known is not None and _stat(p) == known[1:]:
            return known[0]
        return put(p)


def _stat(p: str) -> tuple[int, int] | None:
    try:
        st = os.stat(p)
    except OSError:
        return None
    return st.st_size, st.st_mtime_ns


class SecretNotSet(LookupError):
    pass


class _Failure(Exception):
    def __init__(self, error_type: str, message: str, tb: str, oom: bool):
        self.error_type, self.message, self.tb, self.oom = error_type, message, tb, oom

    def row(self, i: int) -> tuple[int, int, str, str, str, bool]:
        """The fg.errors entry of row `i`'s attempt (the node runtime numbers attempts)."""
        return (i, 1, self.error_type, self.message, self.tb, self.oom)


# The messages of torch and CUDA ("out of memory") and of ONNX Runtime's BFCArena.
_OOM_TEXT = ("out of memory", "failed to allocate memory")


def _failure(e: BaseException) -> _Failure:
    text = str(e).lower()
    oom = type(e).__name__ in ("OutOfMemoryError", "MemoryError") or any(m in text for m in _OOM_TEXT)
    return _Failure(type(e).__name__, str(e), "".join(traceback.format_exception(e)), oom)


# ── random numbers ──────────────────────────────────────────────────────────


class _CallRng:
    """One call's own generators, seeded from its call seed: a `random.Random`, and once
    NumPy is loaded a NumPy generator. `_install` rebinds the public functions of `random`
    and of `numpy.random` once to proxies that draw from the current context's generators
    (the module globals outside a call), so two calls running at once never share a stream."""

    installed: set[str] = set()
    lock = threading.Lock()

    def __init__(self, seed: int) -> None:
        self.seed = seed
        self.random = random.Random(seed)
        self._numpy: Any = None
        self._legacy: Any = None

    def numpy(self) -> Any:
        """The call's `numpy.random.Generator`."""
        if self._numpy is None:
            import numpy

            self._numpy = numpy.random.default_rng(self.seed)
        return self._numpy

    def legacy(self) -> Any:
        """What NumPy's legacy module functions (`np.random.rand`, …) draw from in this call."""
        # plan gap: a numpy.random.Generator lacks the legacy names (rand, randn,
        # random_sample, …), so those proxies draw from a RandomState of the same seed.
        if self._legacy is None:
            import numpy

            self._legacy = numpy.random.RandomState(self.seed & 0xFFFFFFFF)
        return self._legacy

    @staticmethod
    def _install() -> None:
        targets: list[tuple[str, Any, Any, Callable[[_CallRng], Any]]] = [
            ("random", random, random._inst, lambda r: r.random)  # type: ignore[attr-defined]
        ]
        np = sys.modules.get("numpy")
        mtrand = getattr(getattr(np, "random", None), "mtrand", None)
        if mtrand is not None:  # NumPy loaded (not mid-import)
            targets.append(("numpy", np.random, mtrand._rand, _CallRng.legacy))
        with _CallRng.lock:
            for key, module, default, pick in targets:
                if key in _CallRng.installed:
                    continue
                _CallRng.installed.add(key)
                for name in dir(module):
                    fn = getattr(module, name)
                    if name.startswith("_") or getattr(fn, "__self__", None) is not default:
                        continue

                    def proxy(*a: Any, _n: str = name, _d: Any = default, _p: Any = pick, **k: Any) -> Any:
                        rng = _rng.get()
                        return getattr(_d if rng is None else _p(rng), _n)(*a, **k)

                    proxy.__name__, proxy.__doc__ = name, fn.__doc__
                    setattr(module, name, proxy)


_rng: contextvars.ContextVar[_CallRng | None] = contextvars.ContextVar("fg_rng", default=None)


@contextlib.contextmanager
def seeded(seed: int | _CallRng | None) -> Iterator[_CallRng | None]:
    """Run the body with the call's own generators. An int starts a call: new generators,
    and torch seeded once (torch keeps the seed-at-start rule); a `_CallRng` continues one
    (a streaming call's next chunk). Gives the call's `_CallRng`; None draws nothing."""
    if seed is None:
        yield None
        return
    if not _SeedOnImport.installed:
        _SeedOnImport.installed = True
        sys.meta_path.insert(0, _SeedOnImport())
    _CallRng._install()
    rng = seed
    if not isinstance(rng, _CallRng):
        rng = _CallRng(rng)
        _SeedOnImport.value = rng.seed
        torch = sys.modules.get("torch")
        if torch is not None:
            _seed_module("torch", torch, rng.seed)
    token = _rng.set(rng)
    try:
        yield rng
    finally:
        _rng.reset(token)


def _seed_module(name: str, module: Any, value: int) -> None:
    if name == "numpy":
        _CallRng._install()
    elif hasattr(module, "default_generator"):
        module.default_generator.manual_seed(value)
        if module.cuda.is_initialized():
            module.cuda.manual_seed_all(value)


class _SeedOnImport(importlib.abc.MetaPathFinder):
    """Once NumPy's import finishes its proxies go in; torch is seeded with the running
    call's seed once its import finishes."""

    MODULES = ("numpy", "torch")
    value = 0
    installed = False

    def find_spec(self, name: str, path: Any, target: Any = None) -> Any:
        if name not in self.MODULES:
            return None
        spec = importlib.machinery.PathFinder.find_spec(name, path)
        if spec is None or spec.loader is None:
            return spec
        exec_module = spec.loader.exec_module

        def run(module: Any) -> None:
            exec_module(module)
            _seed_module(name, module, self.value)

        spec.loader.exec_module = run  # type: ignore[method-assign]
        return spec


def _seeds(batch: pa.RecordBatch, draws: bool) -> tuple[pa.RecordBatch, list[int | None]]:
    """`batch` without its `SEED` column, and each row's seed: None when the op reaches no
    code that may draw random numbers (`Reached.draws`), so it pays nothing."""
    i = batch.schema.get_field_index(SEED)
    if i < 0:
        return batch, [None] * batch.num_rows
    seeds = batch.column(i).to_pylist() if draws else [None] * batch.num_rows
    return batch.remove_column(i), seeds


# ── GPU seconds ─────────────────────────────────────────────────────────────


class _GpuClock:
    """GPU seconds of one call on a `gpu=` worker: CUDA event time when torch has CUDA
    initialised, else wall time × the mean NVML utilisation at start and end, else wall
    time; 0.0 on a worker without `gpu=`."""

    def __init__(self, gpu: bool) -> None:
        self.gpu = gpu
        self.events: Any = None
        self.util: float | None = None
        self.started = 0.0

    def start(self) -> None:
        if not self.gpu:
            return
        self.started = time.perf_counter()
        torch = sys.modules.get("torch")
        if torch is not None and torch.cuda.is_initialized():
            self.events = (torch.cuda.Event(enable_timing=True), torch.cuda.Event(enable_timing=True))
            self.events[0].record()
        else:
            self.util = self._util()

    def stop(self) -> float:
        if not self.gpu:
            return 0.0
        wall = time.perf_counter() - self.started
        if self.events is not None:
            self.events[1].record()
            self.events[1].synchronize()
            return self.events[0].elapsed_time(self.events[1]) / 1000.0
        end = self._util()
        if self.util is None or end is None:
            return wall
        return wall * (self.util + end) / 2

    @staticmethod
    def _util() -> float | None:
        """This worker's GPU utilisation (0-1) from NVML, None without it."""
        try:
            import pynvml

            pynvml.nvmlInit()
            index = int((os.environ.get("CUDA_VISIBLE_DEVICES") or "0").split(",")[0])
            handle = pynvml.nvmlDeviceGetHandleByIndex(index)
            return pynvml.nvmlDeviceGetUtilizationRates(handle).gpu / 100.0
        except Exception:  # noqa: BLE001 - no NVML: wall time
            return None


# ── code ────────────────────────────────────────────────────────────────────


def _cache_dir() -> pathlib.Path:
    base = pathlib.Path(os.environ.get("XDG_CACHE_HOME", pathlib.Path.home() / ".cache"))
    return base / "fieldgraph" / "bundles"


_STDLIB_DIRS = {
    pathlib.Path(p).resolve() for p in {sysconfig.get_paths()["stdlib"], sysconfig.get_paths()["platstdlib"]}
}


class _NodeEnvUnpickler(pickle.Unpickler):
    """Call sites on a host with a policy (design §6): every function and class they name is
    imported from the node's own env. Only safe builtins, allowlisted stdlib data modules,
    numeric/arrow/fieldgraph packages, and non-stdlib host/bundle modules are permitted."""

    BUILTINS = frozenset({
        "set",
        "frozenset",
        "object",
        "list",
        "dict",
        "tuple",
        "bytearray",
        "bytes",
        "complex",
        "slice",
        "range",
        "bool",
        "int",
        "float",
        "str",
        "NoneType",
    })
    ALLOWED_STDLIB: dict[str, frozenset[str] | None] = {
        "_operator": frozenset({"getitem"}),
        "collections": frozenset({"OrderedDict", "defaultdict", "deque", "Counter", "ChainMap"}),
        "collections.abc": None,
        "copyreg": frozenset({"_reconstructor"}),
        "dataclasses": None,
        "datetime": frozenset({"date", "time", "datetime", "timedelta", "timezone"}),
        "decimal": frozenset({"Decimal", "Context"}),
        "enum": None,
        "fractions": frozenset({"Fraction"}),
        "functools": frozenset({"partial"}),
        "inspect": frozenset({"Signature", "Parameter", "_ParameterKind", "_empty"}),
        "operator": frozenset({"getitem"}),
        "pathlib": frozenset({"PurePath", "PurePosixPath", "PureWindowsPath"}),
        "re": frozenset({"_compile", "Pattern", "RegexFlag"}),
        "types": frozenset({"SimpleNamespace", "MappingProxyType", "UnionType", "GenericAlias"}),
        "typing": None,
        "uuid": frozenset({"UUID"}),
    }
    ALLOWED_PREFIXES = frozenset({"fieldgraph", "numpy", "pyarrow"})
    DENIED_PACKAGES = frozenset({
        "cloudpickle",
        "dill",
        "pip",
        "setuptools",
        "pkg_resources",
        "distutils",
        "pytest",
        "pluggy",
        "IPython",
        "jupyter",
        "pydoc",
    })

    def _refuse(self, module: str, name: str) -> Any:
        raise pickle.UnpicklingError(
            f"this host's policy runs code from its own env only: {module}.{name} is refused "
            "(define the op in a package installed on the host, not in the client script)"
        )

    def find_class(self, module: str, name: str) -> Any:
        if module == "builtins":
            if name in self.BUILTINS:
                return super().find_class(module, name)
            return self._refuse(module, name)
        if module in self.ALLOWED_STDLIB:
            allowed = self.ALLOWED_STDLIB[module]
            if allowed is None or name in allowed:
                return super().find_class(module, name)
            return self._refuse(module, name)
        top = module.split(".")[0]
        if top in self.ALLOWED_PREFIXES:
            return super().find_class(module, name)
        if (
            top in self.DENIED_PACKAGES
            or top in sys.builtin_module_names
            or top in sys.stdlib_module_names
        ):
            return self._refuse(module, name)
        try:
            spec = importlib.util.find_spec(top)
        except (ImportError, ValueError):
            spec = None
        origin = getattr(spec, "origin", None)
        if origin in ("built-in", "frozen"):
            return self._refuse(module, name)
        if origin:
            p = pathlib.Path(origin).resolve()
            if (
                any(p.is_relative_to(d) for d in _STDLIB_DIRS)
                and "site-packages" not in p.parts
                and "dist-packages" not in p.parts
            ):
                return self._refuse(module, name)
        return super().find_class(module, name)


def _path_under(path: str, roots: tuple[str, ...]) -> bool:
    try:
        rp = os.path.realpath(path)
    except OSError:
        return False
    return any(rp == r or rp.startswith(r + os.sep) for r in roots)


class _Code:
    """Import paths and call sites of the jobs this worker serves."""

    def __init__(self, link: _native.WorkerLink, blobs: _BlobPaths):
        self.link, self.blobs = link, blobs
        self.lock = threading.RLock()
        self.current = threading.local()
        self.entries: dict[str, dict[str, Any]] = {}
        self.jobs: dict[str, str] = {}
        self.op_keys: dict[tuple[str, str], str] = {}
        self.assigns: dict[str, dict[str, Any]] = {}
        self.paths: set[str] = set()
        self.active_paths: list[str] = []
        self.bundle_hash: str | None = None
        self.refused: dict[str, str] = {}

    def _evict_modules(self, roots: list[str]) -> None:
        resolved = tuple(os.path.realpath(r) for r in roots if r)
        if not resolved:
            return
        to_evict: list[str] = []
        for name, mod in list(sys.modules.items()):
            if name == "fieldgraph" or name.startswith("fieldgraph."):
                continue
            mod_file = getattr(mod, "__file__", None)
            if isinstance(mod_file, str) and _path_under(mod_file, resolved):
                to_evict.append(name)
                continue
            mod_path = getattr(mod, "__path__", None)
            if mod_path is not None:
                try:
                    paths = list(mod_path)
                except (TypeError, KeyError):
                    raw = getattr(mod_path, "_path", ())
                    paths = list(raw) if isinstance(raw, (list, tuple)) else []
                if any(isinstance(mp, str) and _path_under(mp, resolved) for mp in paths):
                    to_evict.append(name)
        for name in to_evict:
            sys.modules.pop(name, None)
        importlib.invalidate_caches()

    def use(self, job: str) -> None:
        """Make the call sites of `job` the ones this thread looks up."""
        with self.lock:
            if job in self.refused:
                raise RuntimeError(f"cannot load the code of job {job}: {self.refused[job]}")
            assign = self.assigns.get(job)
            entry = self.jobs.get(job, "")
            wanted_bundle = (assign.get("bundle") or "") if assign is not None else ""
            needs_load = assign is not None and (
                not entry
                or entry not in self.entries
                or (bool(wanted_bundle) and self.bundle_hash is not None and wanted_bundle != self.bundle_hash)
            )
            if needs_load:
                self.load(assign)
                entry = self.jobs.get(job, "")
            nodes = self.entries.get(entry, {})
        self.current.job = job
        self.current.nodes = nodes

    def sites(self) -> dict[str, Any]:
        """Call sites of the job this thread works for."""
        return getattr(self.current, "nodes", {})

    def job(self) -> str | None:
        return getattr(self.current, "job", None)

    def op_key(self, op_name: str) -> str | None:
        job = self.job()
        return self.op_keys.get((job, op_name)) if job is not None else None

    def load(self, assign: dict[str, Any], *, defer_if_bundle_changed: bool = False) -> bool:
        with self.lock:
            job = assign["job"]
            if assign.get("op") and assign.get("op_key"):
                self.op_keys[(job, assign["op"])] = assign["op_key"]
            if len(self.assigns) >= 256 and job not in self.assigns:
                self.assigns.pop(next(iter(self.assigns)))
            self.assigns[job] = assign
            bundle_hash = assign.get("bundle") or ""
            bundle_changed = (
                bool(bundle_hash)
                and self.bundle_hash is not None
                and bundle_hash != self.bundle_hash
            )
            if defer_if_bundle_changed and bundle_changed:
                return False
            where = json.loads(assign["workdir"]) if assign.get("workdir") else None
            paths: list[str] = []
            if where is not None:
                if where["local"]:
                    paths = where["paths"]
                else:
                    dest = _cache_dir() / bundle_hash
                    if not (dest / ".fg-unpacked").exists():
                        dest.parent.mkdir(parents=True, exist_ok=True)
                        tmp = pathlib.Path(tempfile.mkdtemp(dir=dest.parent, prefix=f".{bundle_hash}."))
                        try:
                            with tarfile.open(self.blobs.path(bundle_hash, self.link.fetch)) as tar:
                                tar.extractall(tmp, filter="data")
                            (tmp / ".fg-unpacked").touch()
                            try:
                                os.replace(tmp, dest)
                            except OSError:  # another thread or process unpacked it first
                                shutil.rmtree(tmp, ignore_errors=True)
                                if not (dest / ".fg-unpacked").exists():
                                    raise
                        except BaseException:
                            shutil.rmtree(tmp, ignore_errors=True)
                            raise
                    root = pathlib.Path(where["root"])
                    paths = [
                        str(dest / pathlib.Path(p).relative_to(root))
                        for p in where["paths"]
                        if pathlib.Path(p).is_relative_to(root)
                    ]
            if bundle_changed and (tensors.PROCESS_WORKER or (where is not None and not where["local"])):
                evict_roots = [*self.active_paths, *paths]
                if where is not None and not where["local"]:
                    evict_roots.append(str(_cache_dir()))
                for old_p in self.active_paths:
                    while old_p in sys.path:
                        sys.path.remove(old_p)
                    self.paths.discard(old_p)
                self._evict_modules(evict_roots)
                self.entries.clear()
            if paths:
                for p in reversed(paths):
                    if p not in self.paths:
                        sys.path.insert(0, p)
                        self.paths.add(p)
                self.active_paths = list(paths)
            if bundle_hash:
                self.bundle_hash = bundle_hash
            entry = assign["entry"]
            if entry and entry not in self.entries:
                with open(self.blobs.path(entry, self.link.fetch), "rb") as f:
                    try:
                        self.entries[entry] = bundle.load_sites(
                            f, _NodeEnvUnpickler if os.environ.get("FG_HOST_POLICY") else pickle.Unpickler
                        )
                    except Exception as e:  # every batch of the job reports it
                        self.refused[job] = str(e)
                        self.assigns.pop(job, None)
                        raise
            self.jobs[job] = entry
            return True


class _LinkFeed:
    """Stream parameters of a call, read from the node (`Read` / `Rows`)."""

    def __init__(self, link: _native.WorkerLink, call: int):
        self.link, self.call = link, call

    def read(self, param: str, pass_: int, offset: int) -> pa.RecordBatchReader | None:
        return self.link.read(self.call, param, pass_, offset)


# ── the loop ────────────────────────────────────────────────────────────────


class Worker:
    """Serves the ops of the jobs its node assigns, one loop per worker process (or per
    test-mode worker thread)."""

    def __init__(self, link: _native.WorkerLink):
        self.link = link
        self.blobs = _BlobPaths()
        self.code = _Code(link, self.blobs)
        self.instances: dict[str, Any] = {}
        self.lock = threading.Lock()
        # Running generator calls by call seq: (queue of Read requests, run, job, call id).
        self.calls: dict[int, tuple[queue.Queue, _Run, str, str | None]] = {}
        self.calls_lock = threading.Lock()
        self.cancelled_jobs: set[str] = set()
        worker = os.environ.get("FG_WORKER_NAME", "default")
        host = os.environ.get("FG_HOST_ID") or socket.gethostname()
        self.name = f"{worker}@{host}:{os.getpid()}"
        resources = json.loads(os.environ.get("FG_WORKER_RESOURCES") or "null") or {}
        self.gpu = bool(resources.get("gpu"))

    # ── messages ────────────────────────────────────────────────────────────

    def run(self) -> None:
        """Receive until the link closes. Per-row batches run one at a time on one batch
        thread (batches the node sends ahead wait in its queue); the rest on this thread."""
        batches: queue.Queue = queue.Queue()

        def run_batches() -> None:
            while (item := batches.get()) is not None:
                self.batch(*item)

        threading.Thread(target=run_batches, daemon=True, name="fg-batches").start()
        while True:
            got = self.link.recv()
            if got is None:
                batches.put(None)
                self.close()
                return
            header, body = got
            msg = json.loads(header)
            kind = msg["type"]
            try:
                if kind == "Batch" and msg["mode"] in ("rows", "expand", "costs"):
                    batches.put((msg, body))
                elif kind == "Batch":
                    self.batch(msg, body)
                elif kind == "Assign":
                    self.assign(msg)
                elif kind == "Read":
                    self.read(msg)
                elif kind == "Discard":
                    self.discard(body)
                elif kind == "Cancel":
                    self.cancel(msg)
            except Exception:  # noqa: BLE001 - reported to the node, which retries or records it
                self._send_error(msg.get("seq", 0))

    def assign(self, msg: dict) -> None:
        try:
            if not self.code.load(msg, defer_if_bundle_changed=True):
                return
            # A class op loads once per process, when the process first serves it.
            self.code.use(msg["job"])
            for site in self.code.sites().values():
                if site.op.name == msg["op"] and site.op._is_class and site.shape != "actor":
                    self._callable(site)
        except Exception as e:  # noqa: BLE001 - every batch of the job then fails with it
            print(f"fieldgraph worker: cannot load job code: {e}", file=sys.stderr)

    def batch(self, msg: dict, body: Any) -> None:
        seq, job, op, mode = msg["seq"], msg["job"], msg["op"], msg["mode"]
        if mode in ("rows", "expand", "costs") and job in self.cancelled_jobs:
            return
        try:
            self.code.use(job)
            if mode in ("stream", "source"):
                self._start_call(msg, body)
                return
            self.link.running(job)
            try:
                if mode == "rows":
                    values, errors, logs, seconds, gpu = self._rows(msg, body)
                    self._send_logs(job, op, logs)
                    self._send_result(seq, errors, values, seconds, gpu)
                elif mode == "expand":
                    rows, errors, logs, seconds, gpu = self._expand(msg, body)
                    self._send_logs(job, op, logs)
                    self._send_result(seq, errors, rows, seconds, gpu)
                elif mode == "costs":
                    self._send_result(seq, [], self._costs(msg, body))
            finally:
                self.link.running(None)
        except Exception:  # noqa: BLE001 - reported to the node, which retries or records it
            self._send_error(seq)

    def read(self, msg: dict) -> None:
        call, seq, max_rows = msg["call"], msg["seq"], msg["max_rows"]
        with self.calls_lock:
            running = self.calls.get(call)
            if running is not None:
                running[0].put((seq, max_rows))
                return
        if max_rows != 0:
            raise KeyError(f"no running call {call}")
        # Closing a call that already ended (its stream reads were ended to replace it).
        self._closed(call, seq)

    def discard(self, body: Any) -> None:
        # GPU handles this process exported that no reader will open.
        tensors.discard_handles(body.read_all().column(0))

    def cancel(self, msg: dict) -> None:
        """Close the named calls, or every call of the job without `calls`."""
        names = msg.get("calls")
        with self.calls_lock:
            if names is None:
                if len(self.cancelled_jobs) > 1024:
                    self.cancelled_jobs.clear()
                self.cancelled_jobs.add(msg["job"])
            hit = [
                (q, run)
                for q, run, job, call_id in self.calls.values()
                if (call_id in names if names is not None else job == msg["job"])
            ]
        for q, run in hit:
            run.cancel()
            q.put((_CANCEL, 0))

    def close(self) -> None:
        """Before the process exits: stop running calls and run each loaded class op instance's
        `close()`, if it has one (free a model, flush a file); an error there is printed, not raised."""
        with self.calls_lock:
            active = [(q, run) for q, run, _, _ in self.calls.values()]
        for q, run in active:
            run.cancel()
            q.put((_CANCEL, 0))
        with self.lock:
            instances, self.instances = list(self.instances.values()), {}
        for inst in instances:
            close = getattr(inst, "close", None)
            if callable(close):
                try:
                    close()
                except Exception:  # noqa: BLE001 - the process is exiting either way
                    traceback.print_exc()

    # ── helpers ─────────────────────────────────────────────────────────────

    def _node(self, job: str, node_id: str) -> Any:
        """The call site `node_id` as job `job`'s pickled code holds it (`fg.jobs` code)."""
        node = self.code.sites().get(node_id)
        if node is None:
            raise KeyError(f"unknown node {node_id} in the code of job {job}")
        return node

    def _callable(self, node: Any) -> Callable[..., Any]:
        op = node.op
        if not op._is_class:
            return op._fn
        op_key = self.code.op_key(op.name) or op._op_key
        key = f"{self.code.bundle_hash or ''}:{op.name}:{op_key}"
        with self.lock:
            inst = self.instances.get(key)
            if inst is None:
                inst = op._fn(**self._resolve(op._init))
                self.instances[key] = inst
        return inst

    def _resolve(self, values: dict[str, Any]) -> dict[str, Any]:
        out = {}
        for k, v in values.items():
            secret = getattr(v, "__fg_secret__", None)
            if secret is not None:
                out[k] = self._secret(secret)
            elif isinstance(v, Value):
                out[k] = self._value(v)
            else:
                out[k] = v
        return out

    def _secret(self, name: str) -> str:
        if name in os.environ:
            return os.environ[name]
        args: dict[str, Any] = {"name": name}
        job = self.code.job()
        if job is not None:
            args["job"] = job
        value = json.loads(self.link.request("secret", json.dumps(args)))
        if value is None:
            raise SecretNotSet(
                f"secret {name!r} is unresolved: set env var {name} on the worker or run `fg secret set {name}`"
            )
        return value

    def _value(self, ref: Any) -> Any:
        """The committed value of a `Value` argument (what `p.get` gives the client)."""
        # plan gap: the `value` request's `name` is the Value's key base (its call's
        # `LeaseSpec.values` key), as the call sites carry it.
        args = {"name": ref._node.key_base, "job": self.code.job()}
        path = json.loads(self.link.request("value", json.dumps(args)))
        if path is None:
            raise LookupError(f"{ref!r} has not been computed (run the call that produces it first)")
        with open(path, "rb") as f:
            batch = pa.ipc.open_stream(f.read()).read_all().to_batches()[0]
        value = codec.decode(batch.column(0), batch.schema.field(0), self._blob_path)[0]
        for name in ref._fields:
            value = value[name] if isinstance(value, dict) else getattr(value, name)
        return value

    def _blob_path(self, h: str) -> str:
        return self.blobs.path(h, self.link.fetch)

    def _put_blobs(self, paths: list[pathlib.Path], hashes: list[str | None]) -> list[str]:
        def put(p: str) -> str:
            return json.loads(self.link.request("put_blob", json.dumps({"path": p})))

        # Spec 7.23: a local worker names a file it made by its absolute path, and the node
        # stores it while it handles the reply. A packed directory (a temporary file, hash
        # None) and a worker over TCP send `put_blob`.
        local = getattr(self.link, "transport", "tcp") != "tcp"
        return [
            self.blobs.hash(str(pathlib.Path(p).absolute()), lambda q: q)
            if local and h is not None
            else self.blobs.hash(str(p), put)
            for p, h in zip(paths, hashes, strict=True)
        ]

    def _setup(
        self, node: Any, n: int, cols: dict[str, list[Any]] | None = None
    ) -> tuple[dict[str, Any], Callable[..., Any]] | list[Any]:
        """The call's arguments (secrets and init Values resolved, `Value` arguments taken out
        of `cols`, where the node repeated them per row) and its callable, or, if that fails,
        the failure of all `n` rows."""
        try:
            values = _take_values(node, cols) if cols is not None else {}
            return {**self._resolve(node.consts), **values}, self._callable(node)
        except Exception as e:  # noqa: BLE001 - user __init__ may raise anything
            f = _failure(e)
            return [(i, 1, f.error_type, f.message, f.tb, f.oom) for i in range(n)]

    def _timed(self, node: Any, fn: Callable[[], Any]) -> Any:
        timeout = node.op._timeout
        try:
            if timeout is None:
                return fn()
            parent_lines = _capture.lines
            attempt_lines: list[tuple[str, str]] | None = [] if parent_lines is not None else None
            tees = [t for t in (sys.stdout, sys.stderr) if isinstance(t, _Tee)]
            outcome: list[tuple[bool, Any]] = []

            def run() -> None:
                _capture.lines = attempt_lines
                try:
                    outcome.append((True, fn()))
                except BaseException as exc:  # noqa: BLE001
                    outcome.append((False, exc))
                finally:
                    for t in tees:
                        t.flush_partial()
                    _capture.lines = None

            thread = threading.Thread(target=run, daemon=True, name="fg-timeout")
            thread.start()
            thread.join(timeout=timeout)
            if parent_lines is not None and attempt_lines:
                parent_lines.extend(attempt_lines[:])
            if thread.is_alive() or not outcome:
                raise TimeoutError(f"attempt exceeded timeout={timeout}s")
            ok, val = outcome[0]
            if ok:
                return val
            raise val
        except _Failure:
            raise
        except BaseException as e:  # noqa: BLE001 - user code may raise anything
            if isinstance(e, KeyboardInterrupt | SystemExit):
                raise
            raise _failure(e) from None

    def _call(self, fn: Callable[..., Any], node: Any, kwargs: dict[str, Any], seed: int | None) -> Any:
        with seeded(seed):
            out = _invoke(fn, node, kwargs)
            if asyncio.iscoroutine(out):
                return asyncio.run(out)
            return out

    # ── 1→1 ─────────────────────────────────────────────────────────────────

    def _rows(self, msg: dict, body: Any):
        """Values (+ CUDA handle column), errors, logs, the seconds the call computed and its
        GPU seconds."""
        started = time.perf_counter()
        clock = _GpuClock(self.gpu)
        clock.start()
        node = self._node(msg["job"], msg["node"])
        feed = _LinkFeed(self.link, msg["seq"]) if msg.get("feed") else None
        batches = body.read_all().combine_chunks().to_batches() if body is not None else []
        rows = batches[0] if batches else None
        n = rows.num_rows if rows is not None else 0
        seeds: list[int | None] = [None] * n
        if rows is not None:
            rows, seeds = _seeds(rows, node.op._draws)
        cols = codec.decode_batch(rows, self._blob_path) if rows is not None else {}
        cols.pop("_id", None)
        values: list[Any] = [None] * n
        errors: list[tuple[int, int, str, str, str, bool]] = []
        streams = self._row_streams(node, feed)
        with _Logged() as logs:
            setup = self._setup(node, n, cols)
            if isinstance(setup, list):
                errors = setup
            elif node.op._batch is not None:
                consts, fn = setup
                # The node packed this request as one batch.
                kwargs = _batch_kwargs(consts, cols, n)
                try:
                    raw = self._timed(node, lambda: self._call(fn, node, kwargs, seeds[0] if n else None))
                    out = raw if type(raw) is list else list(raw)
                    if len(out) != n:
                        raise _Failure(
                            "ValueError",
                            f"op {node.op.name!r}: batched op returned {len(out)} values for {n} rows",
                            "",
                            False,
                        )
                    values = out
                except _Failure as f:
                    for i in range(n):
                        errors.append(f.row(i))
            elif node.op._is_async and node.op._concurrency > 1:
                consts, fn = setup
                values, errors = self._async_rows(node, fn, cols, consts, streams, seeds)
            else:
                consts, fn = setup
                values, errors = self._sync_rows(node, fn, cols, consts, streams, seeds, n)
        if errors:
            bad = {e[0] for e in errors}
            values = [None if i in bad else v for i, v in enumerate(values)]
        with tensors.exporting():
            try:
                field, arr = codec.encode("value", values, self._put_blobs)
            except codec._Unfit:
                # A value its column cannot hold fails its row only, naming the op (C8); the
                # node adds the table, column and row.
                unfit = codec.unfit(values)
                if not unfit:
                    raise
                for i, why in unfit.items():
                    v = values[i]
                    if isinstance(v, int) and not isinstance(v, bool):
                        detail = "is beyond int64" if not -(2**63) <= v < 2**63 else "is beyond 2^53 next to floats"
                        text = f"{node.op.name} returned {v}, which {detail}"
                    else:
                        text = f"{node.op.name} returned {v!r}: {why}"
                    errors.append(_Failure("_Unfit", text, "", False).row(i))
                    values[i] = None
                field, arr = codec.encode("value", values, self._put_blobs)
            handles = tensors.take_handles()
        fields, arrays = [field], [arr]
        if handles is not None:
            fields.append(pa.field(tensors.HANDLES + "value", pa.binary()))
            arrays.append(pa.array(handles, pa.binary()))
        out = pa.RecordBatch.from_arrays(arrays, schema=pa.schema(fields))
        return out, errors, logs, time.perf_counter() - started, clock.stop()

    def _costs(self, msg: dict, body: Any) -> pa.RecordBatch:
        """`Batch(cost=fn)`: fn(**row) for every row of the request, as column `cost`."""
        node = self._node(msg["job"], msg["node"])
        batches = body.read_all().combine_chunks().to_batches() if body is not None else []
        out: list[float] = []
        if batches:
            cols = codec.decode_batch(_seeds(batches[0], False)[0], self._blob_path)
            cols.pop("_id", None)
            cost = node.op._batch._cost
            consts = self._resolve(node.consts)
            row_params = {k.partition("#")[0] for k in cols}
            for i in range(batches[0].num_rows):
                kwargs = _row_kwargs(consts, cols, i)
                out.append(float(cost(**{k: v for k, v in kwargs.items() if k in row_params})))
        return pa.RecordBatch.from_pydict({"cost": pa.array(out, pa.float64())})

    def _sync_rows(
        self,
        node: Any,
        fn: Callable[..., Any],
        cols: dict[str, list[Any]],
        consts: dict[str, Any],
        streams: dict[str, Any],
        seeds: list[int | None],
        n: int,
    ) -> tuple[list[Any], list[tuple[int, int, str, str, str, bool]]]:
        """Per-row sync execution with a fast path when no timeout/RNG/async/slots apply."""
        values: list[Any] = [None] * n
        errors: list[tuple[int, int, str, str, str, bool]] = []
        if n == 0:
            return values, errors
        params = node.op._params
        positional_only = [p.name for p in params if p.kind == p.POSITIONAL_ONLY]
        plain = not any("#" in k for k in cols) and not any(_dataclass_param(node, k) for k in cols)
        if (
            node.op._timeout is None
            and not node.op._draws
            and not node.op._is_async
            and not positional_only
            and plain
            and not streams
            and not consts
        ):
            col_names = list(cols)
            if len(col_names) == len(params) and all(
                p.name == k and p.kind == p.POSITIONAL_OR_KEYWORD for p, k in zip(params, col_names, strict=True)
            ):
                if len(col_names) == 1:
                    col0 = cols[col_names[0]]
                    i = 0
                    try:
                        for i, v in enumerate(col0):
                            values[i] = fn(v)
                    except (KeyboardInterrupt, SystemExit):
                        raise
                    except BaseException as e:  # noqa: BLE001
                        errors.append(_failure(e).row(i))
                        for j in range(i + 1, n):
                            try:
                                values[j] = fn(col0[j])
                            except (KeyboardInterrupt, SystemExit):
                                raise
                            except BaseException as e2:  # noqa: BLE001
                                errors.append(_failure(e2).row(j))
                else:
                    col_lists = [cols[k] for k in col_names]
                    i = 0
                    try:
                        for i, row in enumerate(zip(*col_lists, strict=True)):
                            values[i] = fn(*row)
                    except (KeyboardInterrupt, SystemExit):
                        raise
                    except BaseException as e:  # noqa: BLE001
                        errors.append(_failure(e).row(i))
                        for j in range(i + 1, n):
                            try:
                                values[j] = fn(*(c[j] for c in col_lists))
                            except (KeyboardInterrupt, SystemExit):
                                raise
                            except BaseException as e2:  # noqa: BLE001
                                errors.append(_failure(e2).row(j))
                if values and asyncio.iscoroutine(values[0]):
                    for idx, v in enumerate(values):
                        if asyncio.iscoroutine(v):
                            try:
                                values[idx] = asyncio.run(v)
                            except (KeyboardInterrupt, SystemExit):
                                raise
                            except BaseException as e:  # noqa: BLE001
                                errors.append(_failure(e).row(idx))
                                values[idx] = None
                return values, errors
        for i in range(n):
            try:
                raw = _row_kwargs(consts, cols, i)
                kwargs = {**(raw if plain else _annotated(node, raw, cols)), **streams}
                values[i] = self._timed(node, lambda kw=kwargs, s=seeds[i]: self._call(fn, node, kw, s))
            except _Failure as f:
                errors.append(f.row(i))
            except (KeyboardInterrupt, SystemExit):
                raise
            except BaseException as e:  # noqa: BLE001
                errors.append(_failure(e).row(i))
        return values, errors

    def _async_rows(
        self,
        node: Any,
        fn: Callable[..., Any],
        cols: dict[str, list[Any]],
        consts: dict[str, Any],
        streams: dict[str, Any],
        seeds: list[int | None],
    ):
        n = len(seeds)
        values: list[Any] = [None] * n
        errors: list[tuple[int, int, str, str, str, bool]] = []
        sem_size = node.op._concurrency
        plain = not any("#" in k for k in cols) and not any(_dataclass_param(node, k) for k in cols)

        async def one(i: int, sem: asyncio.Semaphore) -> None:
            async with sem:
                try:
                    raw = _row_kwargs(consts, cols, i)
                    kwargs = {**(raw if plain else _annotated(node, raw, cols)), **streams}
                    # Each row is its own task, so its generators are its own.
                    with seeded(seeds[i]):
                        coro = _invoke(fn, node, kwargs)
                        values[i] = await (asyncio.wait_for(coro, node.op._timeout) if node.op._timeout else coro)
                except Exception as e:  # noqa: BLE001
                    errors.append(_failure(e).row(i))

        async def main() -> None:
            sem = asyncio.Semaphore(sem_size)
            await asyncio.gather(*(one(i, sem) for i in range(n)))

        asyncio.run(main())
        return values, errors

    # ── 1→N ─────────────────────────────────────────────────────────────────

    def _yields(self, node: Any, gen: Any) -> Iterator[Any]:
        if hasattr(gen, "__anext__"):
            loop = asyncio.new_event_loop()
            try:
                while True:
                    try:
                        yield loop.run_until_complete(gen.__anext__())
                    except StopAsyncIteration:
                        return
            finally:
                loop.close()
        else:
            ret = yield from gen
            return ret

    def _records(self, node: Any, items: list[Any], row: int) -> list[dict[str, Any]]:
        out = []
        key = node.op._key
        for i, item in enumerate(items):
            type_name, fields = codec.as_record(item)
            idval = fields.get(key) if key is not None else None
            rec = {
                "__fg_row": row,
                "__fg_index": i,
                "__fg_idval": None if idval is None else str(idval),
                "type": type_name,
            }
            rec.update(fields)
            out.append(rec)
        return out

    def _yield_batch(self, records: list[dict[str, Any]]) -> pa.RecordBatch:
        types = [r["type"] for r in records]
        first = {
            "__fg_row": pa.array([r["__fg_row"] for r in records], pa.uint32()),
            "__fg_index": pa.array([r["__fg_index"] for r in records], pa.uint32()),
            "__fg_idval": pa.array([r["__fg_idval"] for r in records], pa.string()),
            "type": pa.array(types, pa.string()),
        }
        meta = ("__fg_row", "__fg_index", "__fg_idval", "type")
        body = [{k: v for k, v in r.items() if k not in meta} for r in records]
        hints = {}
        for t in dict.fromkeys(types):
            for name, kind in codec.record_hints(t).items():
                hints.setdefault(name, kind)
        return codec.encode_records(body, self._put_blobs, first, hints)

    def _safe_yield_batch(
        self,
        node: Any,
        records: list[dict[str, Any]],
        errors: list[tuple[int, int, str, str, str, bool]],
    ) -> pa.RecordBatch:
        try:
            return self._yield_batch(records)
        except codec._Unfit as e:
            meta = {"__fg_row", "__fg_index", "__fg_idval", "type"}
            col_names = list(dict.fromkeys(k for r in records for k in r if k not in meta))
            bad_rows: dict[int, str] = {}
            for col in col_names:
                for rec_idx, why in codec.unfit([r.get(col) for r in records]).items():
                    bad_rows.setdefault(records[rec_idx]["__fg_row"], f"column {col!r}: {why}")
            if not bad_rows:
                errors.append(_Failure("ValueError", f"{node.op.name}: {e}", "", False).row(0))
                return self._yield_batch([])
            for row_idx in sorted(bad_rows):
                errors.append(_Failure("ValueError", f"{node.op.name}: {bad_rows[row_idx]}", "", False).row(row_idx))
            kept = [r for r in records if r["__fg_row"] not in bad_rows]
            return self._yield_batch(kept)

    def _expand(self, msg: dict, body: Any):
        """1→N: every parent row's yields; (rows, errors, logs, seconds, GPU seconds)."""
        started = time.perf_counter()
        clock = _GpuClock(self.gpu)
        clock.start()
        node = self._node(msg["job"], msg["node"])
        feed = _LinkFeed(self.link, msg["seq"]) if msg.get("feed") else None
        batches = body.read_all().combine_chunks().to_batches() if body is not None else []
        rows = batches[0] if batches else None
        n = rows.num_rows if rows is not None else 0
        seeds: list[int | None] = [None] * n
        if rows is not None:
            rows, seeds = _seeds(rows, node.op._draws)
        cols = codec.decode_batch(rows, self._blob_path) if rows is not None else {}
        cols.pop("_id", None)
        records: list[dict[str, Any]] = []
        errors: list[tuple[int, int, str, str, str, bool]] = []
        streams = self._row_streams(node, feed)

        def one(fn: Callable[..., Any], kwargs: dict[str, Any], seed: int | None) -> list[Any]:
            with seeded(seed):
                return list(self._yields(node, _invoke(fn, node, kwargs)))

        with _Logged() as logs:
            setup = self._setup(node, n, cols)
            if isinstance(setup, list):
                errors = setup
            else:
                consts, fn = setup
                for i in range(n):
                    try:
                        kwargs = {**_annotated(node, _row_kwargs(consts, cols, i), cols), **streams}
                        items = self._timed(node, lambda kw=kwargs, s=seeds[i]: one(fn, kw, s))
                        records.extend(self._records(node, items, i))
                    except _Failure as f:
                        errors.append(f.row(i))
                    except (KeyboardInterrupt, SystemExit):
                        raise
                    except BaseException as e:  # noqa: BLE001
                        errors.append(_failure(e).row(i))
        return self._safe_yield_batch(node, records, errors), errors, logs, time.perf_counter() - started, clock.stop()

    # ── generator calls ─────────────────────────────────────────────────────

    def _start_call(self, msg: dict, body: Any) -> None:
        """Start a source or streaming call on its own thread: a call blocked reading a
        stream another call of this worker produces never stops that call."""
        seq, job, op = msg["seq"], msg["job"], msg["op"]
        node = self._node(job, msg["node"])
        st = msg["stream"]
        run: _Run
        if msg["mode"] == "source":
            run = _SourceRun(self, node, st["seed"])
        else:
            if st["ranks"] > 1:
                # torch.distributed reads the real environment (a process per rank).
                os.environ.update(_rank_env(st["rank"], st["ranks"], st["call_id"], st["group"]))
            feed = _LinkFeed(self.link, seq)
            body = body.read_all().combine_chunks()
            row, values, resume = _part(body, "row"), _part(body, "values"), _part(body, "resume")
            if node.shape == "actor":
                state = None
                if resume is not None:
                    state = _record_value(_one_batch(resume), self._blob_path, node.op._resume_type())
                run = _ActorRun(self, node, feed, state, st["seed"])
            else:
                kwargs = self._resolve(node.consts)
                kwargs.update(self._values(node, values))
                if row is not None:
                    cols = codec.decode_batch(_one_batch(row), self._blob_path)
                    cols.pop("_id", None)
                    kwargs.update(_take_values(node, cols))
                    for k, v in cols.items():
                        kwargs[k] = _as_annotated(node, k, v[0])
                positions = _Positions({p: (ps, off) for p, ps, off in st["starts"]})
                cancelled = threading.Event()
                for param in node.op._streams:
                    if param in _stream_params(node):
                        kwargs[param] = _Stream(self, node, param, feed, positions, cancelled)
                if resume is not None:
                    kwargs[node.op._resume] = _record_value(
                        _one_batch(resume), self._blob_path, _element_type(node, node.op._resume)
                    )
                run = _StreamRun(self, node, kwargs, positions, st["seed"], cancelled)
        q: queue.Queue = queue.Queue()
        with self.calls_lock:
            self.calls[seq] = (q, run, job, st.get("call_id"))
        threading.Thread(target=self._serve_call, args=(seq, job, op, run, q), daemon=True).start()
        self._send_result(seq, [])

    def _serve_call(self, call: int, job: str, op: str, run: _Run, q: queue.Queue) -> None:
        link = self.link
        try:
            while True:
                seq, max_rows = q.get()
                if seq is _CANCEL:
                    run.close()
                    break
                try:
                    if max_rows == 0:
                        run.close()
                        self._closed(call, seq)
                        break
                    self.code.use(job)
                    clock = _GpuClock(self.gpu)
                    clock.start()
                    chunk = run.next_chunk()
                    gpu = clock.stop()
                    if chunk is None:
                        link.send(
                            json.dumps({"type": "Return", "seq": seq, "call": call, "errors": []}), run.result()
                        )
                        break
                    rows, errors, logs, positions = chunk
                    self._send_logs(job, op, logs)
                    header = {"type": "Yield", "seq": seq, "call": call, "errors": _errors(errors), "gpu_seconds": gpu}
                    if positions is not None:
                        header["positions"] = positions
                    link.send(json.dumps(header), rows, tensors.take_shared())
                except Exception:  # noqa: BLE001 - reported to the node
                    self._send_error(seq)
                    break
        finally:
            run.close()
            with self.calls_lock:
                self.calls.pop(call, None)
            # Requests queued behind the call's end (a close after its last chunk) still get
            # their answer: the node waits for it.
            while not q.empty():
                seq, _ = q.get_nowait()
                if seq is not _CANCEL:
                    self._closed(call, seq)

    def _closed(self, call: int, seq: int) -> None:
        self.link.send(json.dumps({"type": "Return", "seq": seq, "call": call, "errors": []}))

    def _send_result(
        self,
        seq: int,
        errors: list,
        body: pa.RecordBatch | None = None,
        seconds: float | None = None,
        gpu_seconds: float = 0.0,
    ) -> None:
        msg = {
            "type": "Result",
            "seq": seq,
            "errors": _errors(errors),
            "worker": self.name,
            "seconds": seconds,
            "gpu_seconds": gpu_seconds,
        }
        self.link.send(json.dumps(msg), body, tensors.take_shared())

    def _send_error(self, seq: int) -> None:
        self.link.send(
            json.dumps({"type": "Error", "seq": seq, "kind": "Worker", "message": traceback.format_exc()})
        )

    def _send_logs(self, job: str, op: str, logs: list[tuple[str, str]]) -> None:
        for stream, line in logs:
            self.link.send(json.dumps({"type": "Log", "job": job, "op": op, "stream": stream, "line": line}))

    def _row_streams(self, node: Any, feed: Any) -> dict[str, _Stream]:
        """Stream parameters of a per-row op: every `iter()`, in any row, is a new full pass."""
        if feed is None:
            return {}
        positions = _Positions({})
        return {p: _Stream(self, node, p, feed, positions) for p in _stream_params(node)}

    def _values(self, node: Any, values: pa.RecordBatchReader | None) -> dict[str, Any]:
        """`Value` arguments, with the field access the client applied (`v.model`)."""
        if values is None:
            return {}
        cols = codec.decode_batch(_one_batch(values), self._blob_path)
        out = {}
        refs = {name: v for name, v in node.args}
        for name, vals in cols.items():
            v = vals[0]
            for f in getattr(refs.get(name), "_fields", ()):
                v = v[f] if isinstance(v, dict) else getattr(v, f)
            out[name] = v
        return out


# ── running calls ───────────────────────────────────────────────────────────


class _Run:
    """What source, streaming and actor calls share: the generator's return value as a
    one-row `value` batch."""

    worker: Worker
    node: Any
    returned: Any = None
    cancelled: threading.Event

    def result(self) -> pa.RecordBatch | None:
        if self.returned is None:
            return None
        field, arr = codec.encode("value", [self.returned], self.worker._put_blobs)
        return pa.RecordBatch.from_arrays([arr], schema=pa.schema([field]))

    def _wrap(self, gen: Any) -> Iterator[Any]:
        self.returned = yield from self.worker._yields(self.node, gen)

    def next_chunk(self) -> tuple[pa.RecordBatch, list, list[tuple[str, str]], str | None] | None:
        raise NotImplementedError

    def cancel(self) -> None:
        self.cancelled.set()
        self.close()

    def close(self) -> None:
        return


class _SourceRun(_Run):
    """One running source call: yields are pulled in chunks by the node.

    The generator runs on its own thread while a chunk is asked for. A chunk is returned
    once it has `YIELD_CHUNK` yields, or `YIELD_WAIT` after its first yield, so a slow or
    blocking source (a clock, a poller) hands on each yield instead of waiting for a full
    chunk. At most one yield is computed ahead of the chunks returned."""

    def __init__(self, worker: Worker, node: Any, seed: int):
        self.worker = worker
        self.node = node
        self.seed = seed
        self.cancelled = threading.Event()
        self.rng: _CallRng | None = None
        self.index = 0
        self.done = False
        self.gen: Iterator[Any] | None = None
        self.cond = threading.Condition()
        self.items: list[Any] = []
        self.failure: _Failure | None = None
        self.finished = False
        self.wanted = False
        self.closed = False
        self.lines: list[tuple[str, str]] = []

    def _start(self) -> None:
        fn = self.worker._callable(self.node)
        kwargs = self.worker._resolve(self.node.consts)
        for name, ref in self.node.args:
            if isinstance(ref, Value):
                kwargs[name] = self.worker._value(ref)
        with seeded(self.seed) as self.rng:
            self.gen = self._wrap(_invoke(fn, self.node, kwargs))
        threading.Thread(target=self._produce, daemon=True).start()

    def _produce(self) -> None:
        assert self.gen is not None
        with _Logged() as lines:
            self.lines = lines
            while True:
                with self.cond:
                    self.cond.wait_for(lambda: self.wanted or self.closed)
                    if self.closed:
                        break
                try:
                    with seeded(self.rng):
                        item = next(self.gen)
                except StopIteration:
                    item = _END
                except Exception as e:  # noqa: BLE001
                    item = _failure(e)
                with self.cond:
                    if self.closed:
                        break
                    if isinstance(item, _Failure):
                        self.failure, self.finished = item, True
                    elif item is _END:
                        self.finished = True
                    else:
                        self.items.append(item)
                    self.cond.notify_all()
                    if self.finished:
                        return
            self.gen.close()

    def next_chunk(self):
        if self.done or self.cancelled.is_set():
            return None
        items: list[Any] = []
        errors: list[tuple[int, int, str, str, str, bool]] = []
        with _Logged() as logs:
            try:
                if self.gen is None:
                    self._start()
            except Exception as e:  # noqa: BLE001
                f = _failure(e)
                errors.append((0, 1, f.error_type, f.message, f.tb, f.oom))
                self.done = True
        if not self.done:
            with self.cond:
                self.wanted = True
                self.cond.notify_all()
                self.cond.wait_for(lambda: self.items or self.finished or self.closed)
                if not self.closed:
                    deadline = time.monotonic() + YIELD_WAIT
                    self.cond.wait_for(
                        lambda: len(self.items) >= YIELD_CHUNK or self.finished or self.closed,
                        timeout=max(0.0, deadline - time.monotonic()),
                    )
                self.wanted = False
                if self.closed:
                    self.done = True
                    return None
                items, self.items = self.items[:YIELD_CHUNK], self.items[YIELD_CHUNK:]
                if self.finished and not self.items:
                    self.done = True
                    if self.failure is not None:
                        f = self.failure
                        errors.append((0, 1, f.error_type, f.message, f.tb, f.oom))
        n = len(self.lines)
        logs.extend(self.lines[:n])
        del self.lines[:n]
        if not items and not errors and self.done:
            return None
        records = self.worker._records(self.node, items, 0)
        for k, r in enumerate(records):
            r["__fg_index"] = self.index + k
        self.index += len(records)
        return self.worker._safe_yield_batch(self.node, records, errors), errors, logs, None

    def close(self) -> None:
        with self.cond:
            self.closed = True
            self.cond.notify_all()
        self.done = True


class _Positions:
    """Where a call stands in each stream parameter: (pass, rows consumed), plus the `_id`
    of the row it is processing (named in errors)."""

    def __init__(self, starts: dict[str, tuple[int, int]]):
        self.lock = threading.Lock()
        self.starts = dict(starts)
        self.current: dict[str, tuple[int, int]] = dict(starts)
        self.next_pass: dict[str, int] = {p: ps for p, (ps, _) in starts.items()}
        self.row: str | None = None

    def open_pass(self, param: str) -> tuple[int, int, bool]:
        """The next pass of `param` and where it starts; True when it continues a pass a
        resumed call had read up to its yield."""
        with self.lock:
            resumed = param in self.starts
            if resumed:
                ps, off = self.starts.pop(param)
            else:
                ps, off = self.next_pass.get(param, 0), 0
            self.next_pass[param] = ps + 1
            self.current[param] = (ps, off)
            return ps, off, resumed

    def consumed(self, param: str, ps: int, off: int, row_id: str | None) -> None:
        with self.lock:
            self.current[param] = (ps, off)
            self.row = row_id

    def json(self) -> str:
        with self.lock:
            return json.dumps(
                {
                    "positions": [
                        {"param": p, "pass": ps, "offset": off}
                        for p, (ps, off) in sorted(self.current.items())
                    ],
                    "row": self.row,
                }
            )


class _Stream:
    """A stream parameter: each `iter()` is a new pass from the start, rows in table order,
    fetched from the node (`Read` / `Rows`) as the function consumes them."""

    def __init__(
        self,
        worker: Worker,
        node: Any,
        param: str,
        feed: Any,
        positions: _Positions,
        cancelled: threading.Event | None = None,
    ):
        self.worker, self.node, self.param, self.feed, self.positions = worker, node, param, feed, positions
        self.cancelled = cancelled
        ref = next((v for name, v in node.args if name == param), None)
        self.column = _own(ref, "_fg_column", type(ref).__name__ == "Column")
        # A generator's own output table: its rows are the yielded values.
        producer = bundle.producer_of(ref)
        self.yields = _own(
            ref,
            "_fg_yields",
            getattr(getattr(producer, "op", None), "_is_generator", False) and not self.column,
        )
        self.yield_type = _own(ref, "_fg_yield_type", None) or bundle.yield_type(ref)

    def __iter__(self) -> Iterator[Any]:
        ps, off, resumed = self.positions.open_pass(self.param)
        while True:
            if self.cancelled is not None and self.cancelled.is_set():
                return
            reader = self.feed.read(self.param, ps, off)
            if reader is None and resumed and off > 0:
                # The call had read this pass to its end before its yield: the `iter()`
                # after resuming is its next pass.
                ps, off, resumed = self.positions.open_pass(self.param)
                continue
            resumed = False
            if reader is None:
                return
            batch = _one_batch(reader)
            cols = codec.decode_batch(batch, self.worker._blob_path)
            ids = cols.pop("_id")
            if self.column:
                rows = cols["value"]
            elif self.yields and "type" in cols:
                names = list(cols)
                rows = [
                    _yielded({k: cols[k][i] for k in names}, self.yield_type) for i in range(batch.num_rows)
                ]
            else:
                names = list(cols)
                rows = [
                    _as_annotated(self.node, self.param, {k: cols[k][i] for k in names})
                    for i in range(batch.num_rows)
                ]
            for i, r in enumerate(rows):
                if self.cancelled is not None and self.cancelled.is_set():
                    return
                off += 1
                self.positions.consumed(self.param, ps, off, ids[i])
                yield r

    def __repr__(self) -> str:
        return f"<stream {self.param}>"


class _StreamRun(_Run):
    """One running streaming call: yields are pulled in chunks by the node, each with the
    read positions at the moment it was yielded."""

    def __init__(
        self,
        worker: Worker,
        node: Any,
        kwargs: dict[str, Any],
        positions: _Positions,
        seed: int,
        cancelled: threading.Event | None = None,
    ):
        self.worker, self.node, self.kwargs, self.positions = worker, node, kwargs, positions
        self.seed = seed
        self.cancelled = cancelled if cancelled is not None else threading.Event()
        self.rng: _CallRng | None = None
        self.index = 0
        self.done = False
        self.gen: Iterator[Any] | None = None
        self.is_generator = node.op._is_generator

    def _start(self) -> None:
        fn = self.worker._callable(self.node)
        if self.is_generator:
            self.gen = self._wrap(_invoke(fn, self.node, self.kwargs))
        else:
            out = _invoke(fn, self.node, self.kwargs)
            if asyncio.iscoroutine(out):
                out = asyncio.run(out)
            self.returned = out
            self.done = True

    def next_chunk(self):
        if self.cancelled.is_set() or (self.done and self.gen is None):
            return None
        items: list[Any] = []
        cursors: list[str] = []
        errors: list[tuple[int, int, str, str, str, bool]] = []
        ended = False
        with _Logged() as logs, seeded(self.rng or self.seed) as self.rng:
            try:
                if self.gen is None and not self.done:
                    self._start()
                # One yield per chunk: a generator may block reading a live stream right
                # after yielding, and its readers (a feedback loop) need that yield first.
                if self.gen is not None and not self.cancelled.is_set():
                    try:
                        items.append(next(self.gen))
                        cursors.append(self.positions.json())
                    except StopIteration:
                        self.gen = None
                        self.done = True
                        ended = True
                    if (self.done or self.cancelled.is_set()) and self.gen is not None:
                        self.gen.close()  # closed by another thread while it ran
                        self.gen = None
            except Exception as e:  # noqa: BLE001
                f = _failure(e)
                errors.append((0, 1, f.error_type, f.message, f.tb, f.oom))
                self.gen = None
                self.done = True
        if self.cancelled.is_set():
            self.done = True
            return None
        # The end of a generator sends what it read after its last yield: the call's cursor
        # then says it read its streams to the end, so a rerun continues it.
        if not items and not errors and self.done and not ended:
            return None
        records = self.worker._records(self.node, items, 0)
        for k, r in enumerate(records):
            r["__fg_index"] = self.index + k
            r["__fg_cursor"] = cursors[k]
        self.index += len(records)
        batch = self.worker._safe_yield_batch(self.node, records, errors) if records else pa.RecordBatch.from_pydict({})
        return batch, errors, logs, self.positions.json()

    def close(self) -> None:
        self.done = True
        if self.gen is not None:
            try:
                self.gen.close()
            except ValueError:
                return  # running on another thread: closed when its next yield comes back
        self.gen = None


@dataclasses.dataclass
class Raised:
    """What an actor's rank yields when a method raised; the instance keeps its state."""

    error_type: str
    message: str
    traceback: str
    exception: bytes


class _ActorRun(_Run):
    """One rank of an actor (design 3.11): the class instance, built once from `init` (the
    last `resume=` value in place of its parameter), runs each call row of the feed in
    order; each reply is one chunk."""

    def __init__(self, worker: Worker, node: Any, feed: Any, state: Any, seed: int):
        self.worker, self.node, self.feed, self.state = worker, node, feed, state
        self.seed = seed
        self.cancelled = threading.Event()
        self.rng: _CallRng | None = None
        self.instance: Any = None
        self.calls = self._calls()
        self.index = 0

    def _calls(self) -> Iterator[tuple[str, dict[str, Any]]]:
        offset = 0
        while True:
            if self.cancelled.is_set():
                return
            reader = self.feed.read("calls", 0, offset)
            if reader is None:
                return
            batch = _one_batch(reader)
            cols = codec.decode_batch(batch, self.worker._blob_path)
            for i in range(batch.num_rows):
                offset += 1
                yield cols["method"][i], cols["args"][i] or {}

    def next_chunk(self):
        if self.cancelled.is_set():
            return None
        errors: list[tuple[int, int, str, str, str, bool]] = []
        out: Any = None
        with _Logged() as logs, seeded(self.rng or self.seed) as self.rng:
            try:
                if self.instance is None:
                    op = self.node.op
                    init = self.worker._resolve(op._init)
                    if self.state is not None:
                        init[op._resume] = self.state
                    self.instance = op._fn(**init)
            except Exception as e:  # noqa: BLE001 - user __init__ may raise anything
                f = _failure(e)
                errors.append((0, 1, f.error_type, f.message, f.tb, f.oom))
            if not errors:
                call = next(self.calls, None)
                if call is None:
                    return None
                method, args = call
                try:
                    out = _bound_call(getattr(self.instance, method), args)
                except Exception as e:  # noqa: BLE001 - the Future re-raises it
                    out = Raised(type(e).__name__, str(e), "".join(traceback.format_exception(e)), _pickled(e))
        if errors:
            return pa.RecordBatch.from_pydict({}), errors, logs, None
        records = self.worker._records(self.node, [out], 0)
        records[0]["__fg_index"] = self.index
        try:
            batch = self.worker._yield_batch(records)
        except codec._Unfit as e:
            err = ValueError(str(e))
            raised = Raised("ValueError", str(e), "", _pickled(err))
            records = self.worker._records(self.node, [raised], 0)
            records[0]["__fg_index"] = self.index
            batch = self.worker._yield_batch(records)
        self.index += 1
        return batch, errors, logs, None

    def close(self) -> None:
        inst, self.instance = self.instance, None
        if inst is not None:
            close = getattr(inst, "close", None)
            if callable(close):
                try:
                    close()
                except Exception:  # noqa: BLE001 - actor is shutting down
                    traceback.print_exc()


# ── argument helpers ────────────────────────────────────────────────────────


def _take_values(node: Any, cols: dict[str, list[Any]]) -> dict[str, Any]:
    """`Value` arguments of a per-row call: one value each, with the client's field access."""
    out = {}
    for name, ref in node.args:
        if isinstance(ref, Value) and name in cols:
            v = cols.pop(name)[0]
            for f in ref._fields:
                v = v[f] if isinstance(v, dict) else getattr(v, f)
            out[name] = _as_annotated(node, name, v)
    return out


def _row_kwargs(consts: dict[str, Any], cols: dict[str, list[Any]], i: int) -> dict[str, Any]:
    """Arguments of row i. Columns named `param#k` fill the slots of a list/dict argument."""
    out = dict(consts)
    slots: dict[str, dict[int, Any]] = {}
    for k, col in cols.items():
        base, sep, idx = k.partition("#")
        if sep:
            slots.setdefault(base, {})[int(idx)] = col[i]
        else:
            out[k] = col[i]
    for base, values in slots.items():
        out[base] = fill(consts[base], values)
    return out


def _dataclass_param(node: Any, param: str) -> bool:
    t = _element_type(node, param)
    return isinstance(t, type) and dataclasses.is_dataclass(t)


def _annotated(node: Any, kwargs: dict[str, Any], cols: dict[str, list[Any]]) -> dict[str, Any]:
    return {k: _as_annotated(node, k, v) if k in cols else v for k, v in kwargs.items()}


def _invoke(fn: Callable[..., Any], node: Any, kwargs: dict[str, Any]) -> Any:
    """Call with positional-only parameters passed by position (`dataclasses.replace(obj, /, ...)`)."""
    positional = [p.name for p in node.op._params if p.kind == p.POSITIONAL_ONLY]
    if not positional:
        return fn(**kwargs)
    kw = dict(kwargs)
    return fn(*[kw.pop(n) for n in positional], **kw)


def _one_batch(reader: pa.RecordBatchReader) -> pa.RecordBatch:
    return reader.read_all().combine_chunks().to_batches()[0]


def _own(obj: Any, name: str, default: Any) -> Any:
    """An attribute the object has itself (refs answer any other name with a new ref)."""
    try:
        return object.__getattribute__(obj, name)
    except AttributeError:
        return default


def _stream_params(node: Any) -> set[str]:
    from fieldgraph.graph.refs import Column, Table

    return {
        name
        for name, v in node.args
        if (isinstance(v, Table | Column) or _own(v, "_fg_rows", False)) and name in node.op._streams
    }


def _element_type(node: Any, param: str) -> Any:
    """The `A` of a parameter annotated `Iterable[A]` (or `A` for a plain parameter)."""
    hint = node.op._hints.get(param)
    if param in node.op._streams:
        args = typing.get_args(hint)
        return args[0] if args else None
    return hint


def _as_annotated(node: Any, param: str, value: Any) -> Any:
    """A row given as a dict becomes the annotated dataclass (`Table` to a plain or stream
    parameter: each row as one record)."""
    t = _element_type(node, param)
    if isinstance(value, dict) and isinstance(t, type) and dataclasses.is_dataclass(t):
        names = {f.name for f in dataclasses.fields(t) if f.init}
        return t(**{k: v for k, v in value.items() if k in names})
    return value


def _record_value(batch: pa.RecordBatch, blob_path: Callable[[str], str], annotated: Any = None) -> Any:
    """A yielded value rebuilt from its yield-table row (`type` plus its fields).
    `annotated`: the parameter's type, used when the class is not importable by name (it
    came pickled with the function)."""
    cols = codec.decode_batch(batch, blob_path)
    return _yielded({k: v[0] for k, v in cols.items()}, annotated)


def _yielded(row: dict[str, Any], annotated: Any = None) -> Any:
    row = {k: v for k, v in row.items() if not k.startswith("_")}
    type_name = row.pop("type", None)
    if type_name == "dict" or type_name is None:
        return {k: v for k, v in row.items() if v is not None}
    cls = codec._load_class(type_name)
    if cls is None:
        candidates = typing.get_args(annotated) or (annotated,)
        cls = next(
            (t for t in candidates if isinstance(t, type) and type_name.endswith(":" + t.__qualname__)),
            None,
        )
    if isinstance(cls, type) and dataclasses.is_dataclass(cls):
        names = {f.name for f in dataclasses.fields(cls) if f.init}
        return cls(**{k: v for k, v in row.items() if k in names})
    return row.get("value")


def _rank_env(rank: int, ranks: int, call_id: str, group: dict | None = None) -> dict[str, str]:
    """`group`: where the rank runs on a cluster (rank 0's host, the rank's index on its
    machine); without it every rank runs on this machine."""
    port = 20000 + int(call_id.removeprefix("call-")[:4], 16) % 20000
    group = group or {"master": "127.0.0.1", "local_rank": rank, "local_ranks": ranks}
    return {
        "RANK": str(rank),
        "LOCAL_RANK": str(group["local_rank"]),
        "WORLD_SIZE": str(ranks),
        "LOCAL_WORLD_SIZE": str(group["local_ranks"]),
        "MASTER_ADDR": group["master"],
        "MASTER_PORT": str(port),
    }


def _bound_call(fn: Callable[..., Any], args: dict[str, Any]) -> Any:
    """Call `fn` with arguments bound by parameter name (`*args` as a list, `**kwargs` as a
    dict), as `Actor` sent them."""
    pos: list[Any] = []
    kw: dict[str, Any] = {}
    for p in inspect.signature(fn).parameters.values():
        if p.name not in args:
            continue
        v = args[p.name]
        if p.kind is p.POSITIONAL_ONLY:
            pos.append(v)
        elif p.kind is p.VAR_POSITIONAL:
            pos.extend(v or ())
        elif p.kind is p.VAR_KEYWORD:
            kw.update(v or {})
        else:
            kw[p.name] = v
    out = fn(*pos, **kw)
    if asyncio.iscoroutine(out):
        return asyncio.run(out)
    return out


def _pickled(e: BaseException) -> bytes:
    try:
        return cloudpickle.dumps(e)
    except Exception:  # noqa: BLE001 - an exception that cannot travel is raised by name
        return b""


def _batch_kwargs(consts: dict[str, Any], cols: dict[str, list[Any]], n: int) -> dict[str, Any]:
    """Arguments of a batched call: a list per row parameter, plain arguments as they are."""
    rows = [_row_kwargs(consts, cols, i) for i in range(n)] if any("#" in k for k in cols) else None
    out = dict(consts)
    for k in {k.partition("#")[0] for k in cols}:
        out[k] = [r[k] for r in rows] if rows is not None else cols[k]
    return out


def _errors(errors: list[tuple[int, int, str, str, str, bool]]) -> list[dict[str, Any]]:
    return [
        {"row": r, "attempt": a, "error_type": t, "message": m, "traceback": tb, "out_of_memory": oom}
        for r, a, t, m, tb, oom in errors
    ]


def _part(batch: Any, name: str) -> pa.RecordBatchReader | None:
    """One part of a `Stream` batch body (a struct column) as a reader, or None."""
    if name not in batch.schema.names:
        return None
    one = pa.RecordBatch.from_struct_array(batch.column(name).combine_chunks())
    return pa.RecordBatchReader.from_batches(one.schema, [one])


# ── worker process ──────────────────────────────────────────────────────────


def main() -> None:
    """`python -m fieldgraph.workers`: a worker process its node started (or a DDP rank of
    a test-mode call), or one started by hand on another machine."""
    tensors.PROCESS_WORKER = True
    capture_fds()
    # A worker started by hand on another machine (`fg worker start --connect fg://`) dials the
    # node's data port with its certificate; one the node starts, its Unix socket.
    identity = os.environ.pop("FG_WORKER_IDENTITY", None)
    link = _native.WorkerLink(
        os.environ["FG_NODE_ADDRESS"] if identity else os.environ["FG_NODE_SOCKET"],
        os.environ["FG_PROJECT"],
        os.environ.get("FG_WORKER_NAME", "default"),
        os.environ.get("FG_WORKER_TOKEN"),
        os.environ.get("FG_HOST_ID") or socket.gethostname(),
        json.loads(os.environ.get("FG_WORKER_OPS", "[]")),
        os.environ.get("FG_WORKER_RESOURCES"),
        identity,
    )
    Worker(link).run()
