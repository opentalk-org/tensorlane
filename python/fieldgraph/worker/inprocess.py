"""The worker loop: calls user functions on batches. In test mode the node runtime calls this
object directly (the direct-call transport); process workers run the same code behind FGP.

Per-row calls retry in place up to `retries` times; a timed-out attempt is abandoned (its
thread is left to finish) and counts as a failure.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import io
import os
import socket
import sys
import threading
import traceback
from collections.abc import Callable, Iterator
from typing import TYPE_CHECKING, Any

import pyarrow as pa

from fieldgraph.graph.ops import fill
from fieldgraph.graph.refs import Value
from fieldgraph.tables import codec

if TYPE_CHECKING:
    from fieldgraph.graph.refs import CallNode
    from fieldgraph.project import Project

YIELD_CHUNK = 256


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

    def __getattr__(self, name: str) -> Any:
        return getattr(self.original, name)


def _install_tees() -> list[_Tee]:
    """Wrap the current stdout/stderr (someone, e.g. pytest, may have replaced them)."""
    if not isinstance(sys.stdout, _Tee):
        sys.stdout = _Tee("stdout", sys.stdout)
    if not isinstance(sys.stderr, _Tee):
        sys.stderr = _Tee("stderr", sys.stderr)
    return [sys.stdout, sys.stderr]


class _Logged:
    def __enter__(self) -> list[tuple[str, str]]:
        self.tees = _install_tees()
        self.lines: list[tuple[str, str]] = []
        _capture.lines = self.lines
        return self.lines

    def __exit__(self, *exc: object) -> None:
        for t in self.tees:
            t.flush_partial()
        _capture.lines = None


class SecretNotSet(LookupError):
    pass


class _Failure(Exception):
    def __init__(self, error_type: str, message: str, tb: str, oom: bool):
        self.error_type, self.message, self.tb, self.oom = error_type, message, tb, oom


def _failure(e: BaseException) -> _Failure:
    oom = type(e).__name__ in ("OutOfMemoryError", "MemoryError") or "out of memory" in str(e).lower()
    return _Failure(type(e).__name__, str(e), "".join(traceback.format_exception(e)), oom)


class InProcessWorker:
    """Serves every op of a project in this process (the implicit `default` worker)."""

    def __init__(self, project: Project):
        self.project = project
        self.instances: dict[str, Any] = {}
        self.lock = threading.Lock()
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=8, thread_name_prefix="fg-timeout")
        self.name = f"default@{socket.gethostname()}:{os.getpid()}"

    # ── helpers ─────────────────────────────────────────────────────────────

    def _node(self, node_id: str) -> CallNode:
        node = self.project._nodes.get(node_id)
        if node is None:
            raise KeyError(f"unknown node {node_id}: was it defined in this process?")
        return node

    def _callable(self, node: CallNode) -> Callable[..., Any]:
        op = node.op
        if not op._is_class:
            return op._fn
        with self.lock:
            inst = self.instances.get(op.name)
            if inst is None:
                inst = op._fn(**self._resolve(op._init))
                self.instances[op.name] = inst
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

    def _setup(self, node: CallNode, n: int) -> tuple[dict[str, Any], Callable[..., Any]] | list[Any]:
        """The call's arguments (secrets and init Values resolved) and its callable, or, if
        that fails, the failure of all `n` rows."""
        try:
            return self._resolve(node.consts), self._callable(node)
        except Exception as e:  # noqa: BLE001 - user __init__ may raise anything
            f = _failure(e)
            return [(i, 1, f.error_type, f.message, f.tb, f.oom) for i in range(n)]

    def _blob_path(self, h: str) -> str:
        return self.project._runtime.blob_path(h)

    def _put_blob(self, p: Any) -> str:
        return self.project._runtime.put_blob(str(p))

    def _attempts(self, node: CallNode, fn: Callable[[], Any], split_on_oom: bool = False) -> Any:
        """Run `fn` up to retries+1 times; raise the last failure. With `split_on_oom`, an
        out-of-memory failure is raised at once: the node runtime splits the batch instead."""
        last: _Failure | None = None
        for attempt in range(1, node.op._retries + 2):
            try:
                return attempt, self._timed(node, fn)
            except _Failure as f:
                last = f
                last.attempt = attempt  # type: ignore[attr-defined]
                if f.oom and split_on_oom:
                    break
        assert last is not None
        raise last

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

    def _call(self, fn: Callable[..., Any], kwargs: dict[str, Any]) -> Any:
        out = fn(**kwargs)
        if asyncio.iscoroutine(out):
            return asyncio.run(out)
        return out

    # ── 1→1 ─────────────────────────────────────────────────────────────────

    def call_rows(self, job: str, node_id: str, op: str, reader: pa.RecordBatchReader):
        node = self._node(node_id)
        batch = reader.read_all().combine_chunks().to_batches()
        rows = batch[0] if batch else None
        n = rows.num_rows if rows is not None else 0
        cols = codec.decode_batch(rows, self._blob_path) if rows is not None else {}
        cols.pop("_id", None)
        values: list[Any] = [None] * n
        errors: list[tuple[int, int, str, str, str, bool]] = []
        with _Logged() as logs:
            setup = self._setup(node, n)
            if isinstance(setup, list):
                errors = setup
            elif node.op._batch is not None:
                consts, fn = setup
                # The node runtime packed this request as one batch (features/batching).
                kwargs = _batch_kwargs(consts, cols, n)
                try:
                    _, out = self._attempts(node, lambda: self._call(fn, kwargs), split_on_oom=n > 1)
                    out = list(out)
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
                        errors.append((i, getattr(f, "attempt", 1), f.error_type, f.message, f.tb, f.oom))
            elif node.op._is_async and node.op._concurrency > 1:
                consts, fn = setup
                values, errors = self._async_rows(node, fn, cols, consts, n)
            else:
                consts, fn = setup
                for i in range(n):
                    kwargs = _row_kwargs(consts, cols, i)
                    try:
                        _, values[i] = self._attempts(node, lambda kw=kwargs: self._call(fn, kw))
                    except _Failure as f:
                        errors.append((i, getattr(f, "attempt", 1), f.error_type, f.message, f.tb, f.oom))
        bad = {e[0] for e in errors}
        field, arr = codec.encode(
            "value", [None if i in bad else v for i, v in enumerate(values)], self._put_blob
        )
        out = pa.RecordBatch.from_arrays([arr], schema=pa.schema([field]))
        return out, errors, logs, self.name

    def call_costs(self, job: str, node_id: str, op: str, reader: pa.RecordBatchReader) -> list[float]:
        """`Batch(cost=fn)`: fn(**row) for every row of the request."""
        node = self._node(node_id)
        batches = reader.read_all().combine_chunks().to_batches()
        if not batches:
            return []
        cols = codec.decode_batch(batches[0], self._blob_path)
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
        n: int,
    ):
        values: list[Any] = [None] * n
        errors: list[tuple[int, int, str, str, str, bool]] = []
        sem_size = node.op._concurrency

        async def one(i: int, sem: asyncio.Semaphore) -> None:
            kwargs = _row_kwargs(consts, cols, i)
            async with sem:
                for attempt in range(1, node.op._retries + 2):
                    try:
                        coro = fn(**kwargs)
                        values[i] = await (
                            asyncio.wait_for(coro, node.op._timeout) if node.op._timeout else coro
                        )
                        return
                    except Exception as e:  # noqa: BLE001
                        if attempt == node.op._retries + 1:
                            f = _failure(e)
                            errors.append((i, attempt, f.error_type, f.message, f.tb, f.oom))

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
        first = {
            "__fg_row": pa.array([r.pop("__fg_row") for r in records], pa.uint32()),
            "__fg_index": pa.array([r.pop("__fg_index") for r in records], pa.uint32()),
            "__fg_idval": pa.array([r.pop("__fg_idval") for r in records], pa.string()),
            "type": pa.array([r.pop("type") for r in records], pa.string()),
        }
        return codec.encode_records(records, self._put_blob, first)

    def call_expand(self, job: str, node_id: str, op: str, reader: pa.RecordBatchReader):
        node = self._node(node_id)
        batches = reader.read_all().combine_chunks().to_batches()
        rows = batches[0] if batches else None
        n = rows.num_rows if rows is not None else 0
        cols = codec.decode_batch(rows, self._blob_path) if rows is not None else {}
        cols.pop("_id", None)
        records: list[dict[str, Any]] = []
        errors: list[tuple[int, int, str, str, str, bool]] = []
        with _Logged() as logs:
            setup = self._setup(node, n)
            if isinstance(setup, list):
                return self._yield_batch(records), setup, logs
            consts, fn = setup
            for i in range(n):
                kwargs = _row_kwargs(consts, cols, i)
                try:
                    _, items = self._attempts(node, lambda kw=kwargs: list(self._yields(node, fn(**kw))))
                    records.extend(self._records(node, items, i))
                except _Failure as f:
                    errors.append((i, getattr(f, "attempt", 1), f.error_type, f.message, f.tb, f.oom))
        return self._yield_batch(records), errors, logs

    # ── sources ─────────────────────────────────────────────────────────────

    def start_source(self, job: str, node_id: str, op: str) -> _SourceRun:
        node = self._node(node_id)
        return _SourceRun(self, node)


class _SourceRun:
    """One running source call: yields are pulled in chunks by the node runtime."""

    def __init__(self, worker: InProcessWorker, node: CallNode):
        self.worker = worker
        self.node = node
        self.index = 0
        self.returned: Any = None
        self.done = False
        self.gen: Iterator[Any] | None = None

    def _start(self) -> None:
        fn = self.worker._callable(self.node)
        self.gen = self._wrap(fn(**self.worker._resolve(self.node.consts)))

    def _wrap(self, gen: Any) -> Iterator[Any]:
        self.returned = yield from self.worker._yields(self.node, gen)

    def next_chunk(self):
        if self.done:
            return None
        items: list[Any] = []
        errors: list[tuple[int, int, str, str, str, bool]] = []
        with _Logged() as logs:
            try:
                if self.gen is None:
                    self._start()
                assert self.gen is not None
                while len(items) < YIELD_CHUNK:
                    try:
                        items.append(next(self.gen))
                    except StopIteration:
                        self.done = True
                        break
            except Exception as e:  # noqa: BLE001
                f = _failure(e)
                errors.append((0, 1, f.error_type, f.message, f.tb, f.oom))
                self.done = True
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
        if self.gen is not None:
            self.gen.close()
        self.done = True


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


def _batch_kwargs(consts: dict[str, Any], cols: dict[str, list[Any]], n: int) -> dict[str, Any]:
    """Arguments of a batched call: a list per row parameter, plain arguments as they are."""
    rows = [_row_kwargs(consts, cols, i) for i in range(n)] if any("#" in k for k in cols) else None
    out = dict(consts)
    for k in {k.partition("#")[0] for k in cols}:
        out[k] = [r[k] for r in rows] if rows is not None else cols[k]
    return out
