"""The worker loop: calls user functions on batches. In test mode the node runtime calls this
object directly (the direct-call transport); process workers run the same code behind FGP.

A per-row call makes one attempt per row; the node runtime sends failed rows again. A timed-out
attempt is abandoned (its thread is left to finish) and counts as a failure.
"""

from __future__ import annotations

import asyncio
import collections.abc
import concurrent.futures
import contextlib
import dataclasses
import importlib.abc
import importlib.machinery
import inspect
import io
import os
import random
import socket
import sys
import threading
import time
import traceback
import typing
from collections.abc import Callable, Iterator
from typing import TYPE_CHECKING, Any

import cloudpickle
import pyarrow as pa

from fieldgraph.graph.ops import fill
from fieldgraph.graph.refs import Value
from fieldgraph.tables import codec, tensors
from fieldgraph.workers import bundle

if TYPE_CHECKING:
    from fieldgraph.graph.refs import CallNode
    from fieldgraph.project import Project

# Each row's RNG seed in a per-row batch (fg_protocol::SEED).
SEED = "__fg_seed"
YIELD_CHUNK = 256
# A source's chunk is returned this long after its first yield (seconds).
YIELD_WAIT = 0.05
_END = object()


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


class _Slots:
    """`n` processes taken in arrival order: a retried row waits behind the rows already
    waiting (a semaphore lets any waiter take a freed slot)."""

    def __init__(self, n: int) -> None:
        self.free = n
        self.waiting: collections.deque[threading.Event] = collections.deque()
        self.lock = threading.Lock()

    def __enter__(self) -> None:
        with self.lock:
            if self.free and not self.waiting:
                self.free -= 1
                return
            turn = threading.Event()
            self.waiting.append(turn)
        turn.wait()

    def __exit__(self, *exc: object) -> None:
        with self.lock:
            if self.waiting:
                self.waiting.popleft().set()
            else:
                self.free += 1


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


def seed(value: int) -> None:
    """Seed the generators a call may draw from (Python's, NumPy's and torch's), so its
    results depend on its key only, not on what else ran in the process. NumPy and torch
    are seeded when loaded: a call that imports them gets them seeded too."""
    if not _SeedOnImport.installed:
        _SeedOnImport.installed = True
        sys.meta_path.insert(0, _SeedOnImport())
    _SeedOnImport.value = value
    random.seed(value)
    for name in _SeedOnImport.MODULES:
        module = sys.modules.get(name)
        if module is not None:
            _seed_module(name, module, value)


def _seed_module(name: str, module: Any, value: int) -> None:
    if name == "numpy":
        module.random.seed(value & 0xFFFFFFFF)
    elif hasattr(module, "default_generator"):
        module.default_generator.manual_seed(value)
        if module.cuda.is_initialized():
            module.cuda.manual_seed_all(value)


class _SeedOnImport(importlib.abc.MetaPathFinder):
    """Seeds NumPy or torch with the running call's seed once their import finishes."""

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


# Test mode: requests of ops that may draw random numbers take turns, so each call's seed
# holds on the process-wide generators while it runs.
_DRAWS = threading.RLock()


def _seeds(batch: pa.RecordBatch, draws: bool) -> tuple[pa.RecordBatch, list[int | None]]:
    """`batch` without its `SEED` column, and each row's seed: None when the op reaches no
    code that may draw random numbers (`Reached.draws`), so it pays nothing."""
    i = batch.schema.get_field_index(SEED)
    if i < 0:
        return batch, [None] * batch.num_rows
    seeds = batch.column(i).to_pylist() if draws else [None] * batch.num_rows
    return batch.remove_column(i), seeds


def _seeded(value: int | None, fn: Callable[..., Any], kwargs: dict[str, Any]) -> Any:
    if value is not None:
        seed(value)
    return fn(**kwargs)


# The messages of torch and CUDA ("out of memory") and of ONNX Runtime's BFCArena.
_OOM_TEXT = ("out of memory", "failed to allocate memory")


def _failure(e: BaseException) -> _Failure:
    text = str(e).lower()
    oom = type(e).__name__ in ("OutOfMemoryError", "MemoryError") or any(m in text for m in _OOM_TEXT)
    return _Failure(type(e).__name__, str(e), "".join(traceback.format_exception(e)), oom)


class InProcessWorker:
    """Serves every op of a project in this process (the implicit `default` worker)."""

    def __init__(self, project: Project, processes: Callable[[str], int] | None = None):
        self.project = project
        self.instances: dict[str, Any] = {}
        self.lock = threading.Lock()
        # Test mode: per-row requests of an op run at most as many at once as its worker has
        # processes (`count`), as on a cluster, where each process takes one at a time.
        self.processes = processes
        self.slots: dict[str, _Slots] = {}
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=8, thread_name_prefix="fg-timeout")
        self.name = f"default@{socket.gethostname()}:{os.getpid()}"
        self.blobs = _BlobPaths()

    # ── helpers ─────────────────────────────────────────────────────────────

    def _node(self, job: str, node_id: str) -> CallNode:
        """The call site `node_id` as job `job`'s pickled code holds it (`fg.jobs` code)."""
        node = self.project._sites(job).get(node_id)
        if node is None:
            raise KeyError(f"unknown node {node_id} in the code of job {job}")
        return node

    def close(self) -> None:
        """Before the process exits: each loaded class op instance's `close()`, if it has
        one (free a model, flush a file); an error there is printed, not raised."""
        with self.lock:
            instances, self.instances = list(self.instances.values()), {}
        for inst in instances:
            close = getattr(inst, "close", None)
            if callable(close):
                try:
                    close()
                except Exception:  # noqa: BLE001 - the process is exiting either way
                    traceback.print_exc()

    def _callable(self, node: CallNode) -> Callable[..., Any]:
        op = node.op
        if not op._is_class:
            return op._fn
        key = f"{op.name}:{op._op_key}"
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
                out[k] = self.project.get(v)
            else:
                out[k] = v
        return out

    def _secret(self, name: str) -> str:
        if name in os.environ:
            return os.environ[name]
        value = self.project._runtime.secret(name)
        if value is None:
            raise SecretNotSet(
                f"secret {name!r} is unresolved: set env var {name} on the worker or run `fg secret set {name}`"
            )
        return value

    def _setup(
        self, node: CallNode, n: int, cols: dict[str, list[Any]] | None = None
    ) -> tuple[dict[str, Any], Callable[..., Any]] | list[Any]:
        """The call's arguments (secrets and init Values resolved, `Value` arguments taken out
        of `cols`, where the node runtime repeated them per row) and its callable, or, if
        that fails, the failure of all `n` rows."""
        try:
            values = _take_values(node, cols) if cols is not None else {}
            return {**self._resolve(node.consts), **values}, self._callable(node)
        except Exception as e:  # noqa: BLE001 - user __init__ may raise anything
            f = _failure(e)
            return [(i, 1, f.error_type, f.message, f.tb, f.oom) for i in range(n)]

    def _blob_path(self, h: str) -> str:
        return self.blobs.path(h, self.project._runtime.blob_path)

    def _put_blob(self, p: Any) -> str:
        return self.blobs.hash(str(p), self.project._runtime.put_blob)

    def _timed(self, node: CallNode, fn: Callable[[], Any]) -> Any:
        timeout = node.op._timeout
        try:
            if timeout is None:
                return fn()
            fut = self.pool.submit(fn)
            try:
                return fut.result(timeout=timeout)
            except concurrent.futures.TimeoutError:
                raise TimeoutError(f"attempt exceeded timeout={timeout}s") from None
        except _Failure:
            raise
        except BaseException as e:  # noqa: BLE001 - user code may raise anything
            if isinstance(e, KeyboardInterrupt | SystemExit):
                raise
            raise _failure(e) from None

    def _call(self, fn: Callable[..., Any], kwargs: dict[str, Any], seed_value: int | None) -> Any:
        out = _seeded(seed_value, fn, kwargs)
        if asyncio.iscoroutine(out):
            return asyncio.run(out)
        return out

    # ── 1→1 ─────────────────────────────────────────────────────────────────

    def call_rows(self, job: str, node_id: str, op: str, reader: pa.RecordBatchReader, feed: Any = None):
        """Values, errors, logs, the worker, and the seconds the call computed: not its wait
        for a free process."""
        if self.processes is None:
            return self._timed_rows(job, node_id, reader, feed)
        with self.lock:
            slots = self.slots.setdefault(op, _Slots(self.processes(op)))
        with slots, self._drawing(job, node_id):
            return self._timed_rows(job, node_id, reader, feed)

    def _timed_rows(self, job: str, node_id: str, reader: pa.RecordBatchReader, feed: Any):
        started = time.perf_counter()
        return (*self._call_rows(job, node_id, reader, feed), time.perf_counter() - started)

    def _drawing(self, job: str, node_id: str) -> contextlib.AbstractContextManager[Any]:
        if self.processes is not None and self._node(job, node_id).op._draws:
            return _DRAWS
        return contextlib.nullcontext()

    def _call_rows(self, job: str, node_id: str, reader: pa.RecordBatchReader, feed: Any):
        node = self._node(job, node_id)
        batch = reader.read_all().combine_chunks().to_batches()
        rows = batch[0] if batch else None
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
                # The node runtime packed this request as one batch (crates/node/src/batching.rs).
                kwargs = _batch_kwargs(consts, cols, n)
                try:
                    out = list(self._timed(node, lambda: self._call(fn, kwargs, seeds[0] if n else None)))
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
                values, errors = self._async_rows(node, fn, cols, consts, seeds)
            else:
                consts, fn = setup
                for i, kwargs in enumerate(_rows_kwargs(node, consts, cols, streams, n)):
                    try:
                        values[i] = self._timed(node, lambda kw=kwargs, s=seeds[i]: self._call(fn, kw, s))
                    except _Failure as f:
                        errors.append(f.row(i))
        bad = {e[0] for e in errors}
        with tensors.exporting():
            try:
                field, arr = codec.encode(
                    "value", [None if i in bad else v for i, v in enumerate(values)], self._put_blob
                )
            except ValueError:
                # A value its column cannot hold fails its row, naming it.
                unfit = codec.unfit([None if i in bad else v for i, v in enumerate(values)])
                if not unfit:
                    raise
                for i, message in unfit.items():
                    errors.append(_Failure("ValueError", f"op {node.op.name!r}: {message}", "", False).row(i))
                    bad.add(i)
                field, arr = codec.encode(
                    "value", [None if i in bad else v for i, v in enumerate(values)], self._put_blob
                )
            handles = tensors.take_handles()
        fields, arrays = [field], [arr]
        if handles is not None:
            fields.append(pa.field(tensors.HANDLES + "value", pa.binary()))
            arrays.append(pa.array(handles, pa.binary()))
        out = pa.RecordBatch.from_arrays(arrays, schema=pa.schema(fields))
        return out, errors, logs, self.name

    def call_costs(self, job: str, node_id: str, op: str, reader: pa.RecordBatchReader) -> list[float]:
        """`Batch(cost=fn)`: fn(**row) for every row of the request."""
        node = self._node(job, node_id)
        batches = reader.read_all().combine_chunks().to_batches()
        if not batches:
            return []
        cols = codec.decode_batch(_seeds(batches[0], False)[0], self._blob_path)
        cols.pop("_id", None)
        cost = node.op._batch._cost
        consts = self._resolve(node.consts)
        row_params = {k.partition("#")[0] for k in cols}
        out = []
        for i in range(batches[0].num_rows):
            kwargs = _row_kwargs(consts, cols, i)
            out.append(float(cost(**{k: v for k, v in kwargs.items() if k in row_params})))
        return out

    def _async_rows(
        self,
        node: CallNode,
        fn: Callable[..., Any],
        cols: dict[str, list[Any]],
        consts: dict[str, Any],
        seeds: list[int | None],
    ):
        n = len(seeds)
        values: list[Any] = [None] * n
        errors: list[tuple[int, int, str, str, str, bool]] = []
        sem_size = node.op._concurrency

        async def one(i: int, sem: asyncio.Semaphore) -> None:
            kwargs = _row_kwargs(consts, cols, i)
            async with sem:
                try:
                    coro = _seeded(seeds[i], fn, kwargs)
                    values[i] = await (asyncio.wait_for(coro, node.op._timeout) if node.op._timeout else coro)
                except Exception as e:  # noqa: BLE001
                    errors.append(_failure(e).row(i))

        async def main() -> None:
            sem = asyncio.Semaphore(sem_size)
            await asyncio.gather(*(one(i, sem) for i in range(n)))

        asyncio.run(main())
        return values, errors

    # ── 1→N ─────────────────────────────────────────────────────────────────

    def _yields(self, node: CallNode, gen: Any) -> Iterator[Any]:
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

    def _records(self, node: CallNode, items: list[Any], row: int) -> list[dict[str, Any]]:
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
        types = [r.pop("type") for r in records]
        first = {
            "__fg_row": pa.array([r.pop("__fg_row") for r in records], pa.uint32()),
            "__fg_index": pa.array([r.pop("__fg_index") for r in records], pa.uint32()),
            "__fg_idval": pa.array([r.pop("__fg_idval") for r in records], pa.string()),
            "type": pa.array(types, pa.string()),
        }
        hints = {}
        for t in dict.fromkeys(types):
            for name, kind in codec.record_hints(t).items():
                hints.setdefault(name, kind)
        return codec.encode_records(records, self._put_blob, first, hints)

    def call_expand(self, job: str, node_id: str, op: str, reader: pa.RecordBatchReader, feed: Any = None):
        with self._drawing(job, node_id):
            return self._call_expand(job, node_id, reader, feed)

    def _call_expand(self, job: str, node_id: str, reader: pa.RecordBatchReader, feed: Any):
        node = self._node(job, node_id)
        batches = reader.read_all().combine_chunks().to_batches()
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
        with _Logged() as logs:
            setup = self._setup(node, n, cols)
            if isinstance(setup, list):
                return self._yield_batch(records), setup, logs
            consts, fn = setup
            for i in range(n):
                kwargs = {**_annotated(node, _row_kwargs(consts, cols, i), cols), **streams}
                try:
                    items = self._timed(
                        node, lambda kw=kwargs, s=seeds[i]: list(self._yields(node, _seeded(s, fn, kw)))
                    )
                    records.extend(self._records(node, items, i))
                except _Failure as f:
                    errors.append(f.row(i))
        return self._yield_batch(records), errors, logs

    # ── sources ─────────────────────────────────────────────────────────────

    def start_source(self, job: str, node_id: str, op: str, seed_value: int) -> _SourceRun:
        node = self._node(job, node_id)
        return _SourceRun(self, node, seed_value)

    # ── streaming calls ─────────────────────────────────────────────────────

    def start_stream(
        self,
        job: str,
        node_id: str,
        op: str,
        call_id: str,
        row: pa.RecordBatchReader | None,
        values: pa.RecordBatchReader | None,
        resume: pa.RecordBatchReader | None,
        starts: list[tuple[str, int, int]],
        feed: Any,
        rank: int,
        ranks: int,
        group: dict | None = None,
        *,
        seed_value: int,
    ) -> _StreamRun:
        node = self._node(job, node_id)
        env = _rank_env(rank, ranks, call_id, group) if ranks > 1 else None
        if node.shape == "actor":
            state = None
            if resume is not None:
                state = _record_value(_one_batch(resume), self._blob_path, node.op._resume_type())
            return _ActorRun(self, node, feed, state, env, seed_value)
        kwargs = self._resolve(node.consts)
        for name, vals in self._values(node, values).items():
            kwargs[name] = vals
        if row is not None:
            cols = codec.decode_batch(_one_batch(row), self._blob_path)
            cols.pop("_id", None)
            kwargs.update(_take_values(node, cols))
            for k, v in cols.items():
                kwargs[k] = _as_annotated(node, k, v[0])
        positions = _Positions({p: (ps, off) for p, ps, off in starts})
        for param in node.op._streams:
            if param in _stream_params(node):
                kwargs[param] = _Stream(self, node, param, feed, positions)
        if resume is not None:
            kwargs[node.op._resume] = _record_value(
                _one_batch(resume), self._blob_path, _element_type(node, node.op._resume)
            )
        return _StreamRun(self, node, kwargs, positions, env, seed_value)

    def _row_streams(self, node: CallNode, feed: Any) -> dict[str, _Stream]:
        """Stream parameters of a per-row op: every `iter()`, in any row, is a new full pass."""
        if feed is None:
            return {}
        positions = _Positions({})
        return {p: _Stream(self, node, p, feed, positions) for p in _stream_params(node)}

    def _values(self, node: CallNode, values: pa.RecordBatchReader | None) -> dict[str, Any]:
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


class _SourceRun:
    """One running source call: yields are pulled in chunks by the node runtime.

    The generator runs on its own thread while a chunk is asked for. A chunk is returned
    once it has `YIELD_CHUNK` yields, or `YIELD_WAIT` after its first yield, so a slow or
    blocking source (a clock, a poller) hands on each yield instead of waiting for a full
    chunk. At most one yield is computed ahead of the chunks returned."""

    def __init__(self, worker: InProcessWorker, node: CallNode, seed_value: int):
        self.worker = worker
        self.node = node
        self.seed = seed_value
        self.index = 0
        self.returned: Any = None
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
                kwargs[name] = self.worker.project.get(ref)
        self.gen = self._wrap(_seeded(self.seed, fn, kwargs))
        threading.Thread(target=self._produce, daemon=True).start()

    def _wrap(self, gen: Any) -> Iterator[Any]:
        self.returned = yield from self.worker._yields(self.node, gen)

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
                    item = next(self.gen)
                except StopIteration:
                    item = _END
                except Exception as e:  # noqa: BLE001
                    item = _failure(e)
                with self.cond:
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
        if self.done:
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
                self.cond.wait_for(lambda: self.items or self.finished)
                deadline = time.monotonic() + YIELD_WAIT
                self.cond.wait_for(
                    lambda: len(self.items) >= YIELD_CHUNK or self.finished,
                    timeout=deadline - time.monotonic(),
                )
                self.wanted = False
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
        return self.worker._yield_batch(records), errors, logs

    def result(self):
        if self.returned is None:
            return None
        field, arr = codec.encode("value", [self.returned], self.worker._put_blob)
        return pa.RecordBatch.from_arrays([arr], schema=pa.schema([field]))

    def close(self) -> None:
        with self.cond:
            self.closed = True
            self.cond.notify_all()
        self.done = True


def _take_values(node: CallNode, cols: dict[str, list[Any]]) -> dict[str, Any]:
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


def _rows_kwargs(
    node: CallNode, consts: dict[str, Any], cols: dict[str, list[Any]], streams: dict[str, Any], n: int
) -> Iterator[dict[str, Any]]:
    """The arguments of each row of a per-row call. Plain columns (no list/dict slots, no
    parameter annotated with a dataclass) zip straight into the constants."""
    plain = not any("#" in k for k in cols) and not any(_dataclass_param(node, k) for k in cols)
    if not plain:
        for i in range(n):
            yield {**_annotated(node, _row_kwargs(consts, cols, i), cols), **streams}
        return
    names = list(cols)
    for row in zip(*cols.values(), strict=True) if names else ((),) * n:
        kwargs = consts.copy()
        kwargs.update(zip(names, row, strict=True))
        if streams:
            kwargs.update(streams)
        yield kwargs


def _dataclass_param(node: CallNode, param: str) -> bool:
    import dataclasses

    t = _element_type(node, param)
    return isinstance(t, type) and dataclasses.is_dataclass(t)


def _annotated(node: CallNode, kwargs: dict[str, Any], cols: dict[str, list[Any]]) -> dict[str, Any]:
    return {k: _as_annotated(node, k, v) if k in cols else v for k, v in kwargs.items()}


def _invoke(fn: Callable[..., Any], node: CallNode, kwargs: dict[str, Any]) -> Any:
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


def _stream_params(node: CallNode) -> set[str]:
    from fieldgraph.graph.refs import Column, Table

    return {
        name
        for name, v in node.args
        if (isinstance(v, Table | Column) or _own(v, "_fg_rows", False)) and name in node.op._streams
    }


def _element_type(node: CallNode, param: str) -> Any:
    """The `A` of a parameter annotated `Iterable[A]` (or `A` for a plain parameter)."""
    import typing

    hint = node.op._hints.get(param)
    if param in node.op._streams:
        args = typing.get_args(hint)
        return args[0] if args else None
    return hint


def _as_annotated(node: CallNode, param: str, value: Any) -> Any:
    """A row given as a dict becomes the annotated dataclass (`Table` to a plain or stream
    parameter: each row as one record)."""
    import dataclasses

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
    import dataclasses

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
        import json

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
    fetched from the node runtime (`Read` / `Rows`) as the function consumes them."""

    def __init__(self, worker: InProcessWorker, node: CallNode, param: str, feed: Any, positions: _Positions):
        self.worker, self.node, self.param, self.feed, self.positions = worker, node, param, feed, positions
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
                off += 1
                self.positions.consumed(self.param, ps, off, ids[i])
                yield r

    def __repr__(self) -> str:
        return f"<stream {self.param}>"


class _RankEnviron(collections.abc.MutableMapping):
    """`os.environ` with per-thread overrides: in-process DDP ranks are threads, and each
    sees its own RANK / WORLD_SIZE / MASTER_* variables. Writes go to the real environment
    (`putenv`), so code outside the ranks, and native code, see them."""

    local = threading.local()

    def __init__(self, real: Any):
        self.real = real

    def _over(self) -> dict[str, str] | None:
        return getattr(self.local, "env", None)

    def __getitem__(self, k: str) -> str:
        over = self._over()
        if over is not None and k in over:
            return over[k]
        return self.real[k]

    def __setitem__(self, k: str, v: str) -> None:
        self.real[k] = v

    def __delitem__(self, k: str) -> None:
        del self.real[k]

    def __iter__(self) -> Iterator[str]:
        over = self._over() or {}
        yield from over
        yield from (k for k in self.real if k not in over)

    def __len__(self) -> int:
        return len(set(self.real) | set(self._over() or {}))

    def copy(self) -> dict[str, str]:
        return dict(self)


class _StreamRun:
    """One running streaming call: yields are pulled in chunks by the node runtime, each
    with the read positions at the moment it was yielded."""

    def __init__(
        self,
        worker: InProcessWorker,
        node: CallNode,
        kwargs: dict[str, Any],
        positions: _Positions,
        env: dict[str, str] | None,
        seed_value: int,
    ):
        self.worker, self.node, self.kwargs, self.positions, self.env = worker, node, kwargs, positions, env
        self.seed = seed_value
        self.index = 0
        self.returned: Any = None
        self.done = False
        self.gen: Iterator[Any] | None = None
        self.is_generator = node.op._is_generator

    def _start(self) -> None:
        fn = self.worker._callable(self.node)
        seed(self.seed)
        if self.is_generator:
            self.gen = self._wrap(_invoke(fn, self.node, self.kwargs))
        else:
            out = _invoke(fn, self.node, self.kwargs)
            if asyncio.iscoroutine(out):
                out = asyncio.run(out)
            self.returned = out
            self.done = True

    def _wrap(self, gen: Any) -> Iterator[Any]:
        self.returned = yield from self.worker._yields(self.node, gen)

    def _env(self) -> Any:
        return _ranked(self.env)

    def next_chunk(self):
        if self.done and self.gen is None:
            return None
        items: list[Any] = []
        cursors: list[str] = []
        errors: list[tuple[int, int, str, str, str, bool]] = []
        ended = False
        with _Logged() as logs, self._env():
            try:
                if self.gen is None and not self.done:
                    self._start()
                # One yield per chunk: a generator may block reading a live stream right
                # after yielding, and its readers (a feedback loop) need that yield first.
                if self.gen is not None:
                    try:
                        items.append(next(self.gen))
                        cursors.append(self.positions.json())
                    except StopIteration:
                        self.gen = None
                        self.done = True
                        ended = True
                    if self.done and self.gen is not None:
                        self.gen.close()  # closed by another thread while it ran
                        self.gen = None
            except Exception as e:  # noqa: BLE001
                f = _failure(e)
                errors.append((0, 1, f.error_type, f.message, f.tb, f.oom))
                self.gen = None
                self.done = True
        # The end of a generator sends what it read after its last yield: the call's cursor
        # then says it read its streams to the end, so a rerun continues it.
        if not items and not errors and self.done and not ended:
            return None
        records = self.worker._records(self.node, items, 0)
        for k, r in enumerate(records):
            r["__fg_index"] = self.index + k
            r["__fg_cursor"] = cursors[k]
        self.index += len(records)
        batch = self.worker._yield_batch(records) if records else pa.RecordBatch.from_pydict({})
        return batch, errors, logs, self.positions.json()

    def result(self):
        if self.returned is None:
            return None
        field, arr = codec.encode("value", [self.returned], self.worker._put_blob)
        return pa.RecordBatch.from_arrays([arr], schema=pa.schema([field]))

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


class _ActorRun:
    """One rank of an actor (design 3.11): the class instance, built once from `init` (the
    last `resume=` value in place of its parameter), runs each call row of the feed in
    order; each reply is one chunk."""

    def __init__(
        self,
        worker: InProcessWorker,
        node: CallNode,
        feed: Any,
        state: Any,
        env: dict | None,
        seed_value: int,
    ):
        self.worker, self.node, self.feed, self.state, self.env = worker, node, feed, state, env
        self.seed = seed_value
        self.instance: Any = None
        self.calls = self._calls()
        self.index = 0

    def _calls(self) -> Iterator[tuple[str, dict[str, Any]]]:
        offset = 0
        while True:
            reader = self.feed.read("calls", 0, offset)
            if reader is None:
                return
            batch = _one_batch(reader)
            cols = codec.decode_batch(batch, self.worker._blob_path)
            for i in range(batch.num_rows):
                offset += 1
                yield cols["method"][i], cols["args"][i] or {}

    def _env(self) -> Any:
        return _ranked(self.env)

    def next_chunk(self):
        errors: list[tuple[int, int, str, str, str, bool]] = []
        out: Any = None
        with _Logged() as logs, self._env():
            try:
                if self.instance is None:
                    op = self.node.op
                    init = self.worker._resolve(op._init)
                    if self.state is not None:
                        init[op._resume] = self.state
                    seed(self.seed)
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
                    out = Raised(
                        type(e).__name__, str(e), "".join(traceback.format_exception(e)), _pickled(e)
                    )
        if errors:
            return pa.RecordBatch.from_pydict({}), errors, logs, None
        records = self.worker._records(self.node, [out], 0)
        records[0]["__fg_index"] = self.index
        self.index += 1
        return self.worker._yield_batch(records), errors, logs, None

    def result(self):
        return None

    def close(self) -> None:
        return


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
            kw.update({k: x for k, x in (v or {}).items() if x is not None})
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


def _ranked(env: dict[str, str] | None) -> Any:
    """The context a DDP rank's code runs in: its own RANK / WORLD_SIZE / MASTER_* variables."""
    if env is None:
        return contextlib.nullcontext()
    if not isinstance(os.environ, _RankEnviron):
        os.environ = _RankEnviron(os.environ)  # type: ignore[assignment]  # noqa: B003 - wraps the real one
    return _with_env(env)


@contextlib.contextmanager
def _with_env(env: dict[str, str]) -> Iterator[None]:
    _RankEnviron.local.env = env
    try:
        yield
    finally:
        _RankEnviron.local.env = None


def _batch_kwargs(consts: dict[str, Any], cols: dict[str, list[Any]], n: int) -> dict[str, Any]:
    """Arguments of a batched call: a list per row parameter, plain arguments as they are."""
    rows = [_row_kwargs(consts, cols, i) for i in range(n)] if any("#" in k for k in cols) else None
    out = dict(consts)
    for k in {k.partition("#")[0] for k in cols}:
        out[k] = [r[k] for r in rows] if rows is not None else cols[k]
    return out
