"""Actor handles (contract/actors.md): batches same-method calls up to `BATCH` or 1 ms."""

import collections
import contextlib
import inspect
import threading
import time
from collections.abc import Callable
from typing import Any, Self

import pyarrow as pa

from fieldgraph import blob, codec, ir
from fieldgraph.bind import Op
from fieldgraph.handles import typed, worker_defs

BATCH = 4096
ERROR = ("type_name", "message", "traceback")
POSITIONAL = (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
_One = collections.namedtuple("_One", "project method reply")


class Actor:
    def __init__(self, project, name: str, op: Op, idle: float | None):
        self._project, self._name, self._op, self._idle = project, name, op, idle
        self._sent: list[Future] = []
        self._bundle, self._open, self._batch = None, None, None
        self._lock, self._called, self._kick = threading.RLock(), threading.Event(), threading.Event()
        self._watching, self._flusher = False, False

    def __getattr__(self, method: str) -> Callable[..., "Future"]:
        if method.startswith("_") or not callable(getattr(self._op.fn, method, None)):
            raise AttributeError(method)
        static = inspect.getattr_static(self._op.fn, method)
        sig = inspect.signature(getattr(self._op.fn, method))
        if not isinstance(static, staticmethod | classmethod):
            sig = sig.replace(parameters=list(sig.parameters.values())[1:])
        names, ps = list(sig.parameters), list(sig.parameters.values())
        rows = (
            self._op.resume is None
            and self._op.timeout is None
            and bool(ps)
            and all(p.kind in POSITIONAL for p in ps)
        )

        def call(*args, **kwargs) -> Future:
            if kwargs or len(args) != len(ps) or not rows:
                bound = sig.bind(*args, **kwargs)
                bound.apply_defaults()
                args = tuple(bound.arguments.values())
            with self._lock:
                if not rows:
                    self._send()
                    reply = self._call(method, codec.encode({k: [v] for k, v in zip(names, args)}))
                    self._sent.append(Future(_One(self._project, method, reply), -1))
                    self._prune(), self._idle_after()
                    return self._sent[-1]
                b = self._batch
                if b is None or b.method != method:
                    self._send()
                    b = self._batch = _Batch(self, method, names)
                    self._wake()
                i, b.n = b.n, b.n + 1
                for c, v in zip(b.cols, args):
                    c.append(v)
                if b.n >= BATCH:
                    self._send()
                return Future(b, i)

        self.__dict__[method] = call
        return call

    def _call(self, method: str, body) -> Any:
        if self._open is None:
            self._bundle = self._bundle or blob.bundle([self._op])
            graph = ir.actor_ir(self._name, self._op, self._project._lock)
            self._open = graph, {self._bundle[0]: str(self._bundle[1])}, worker_defs(self._project._workers)
        graph, blobs, workers = self._open
        return self._project._rt.actor_call(self._name, graph, method, body, self._idle, blobs, workers)

    def _send(self) -> None:
        b, self._batch = self._batch, None
        if b is None:
            return
        try:
            body = codec.encode(dict(zip(b.names, b.cols)))
        except TypeError:
            if b.n <= 1:
                raise
            b.reply = []
            for i in range(b.n):
                row = {k: [c[i]] for k, c in zip(b.names, b.cols)}
                b.reply.append(self._call(b.method, codec.encode(row)))
        else:
            b.reply = self._call(b.method, body)
        self._sent[:] = [Future(b, b.n - 1)]
        self._idle_after()

    def _wake(self) -> None:
        self._kick.set()
        if self._flusher:
            return
        self._flusher = True

        def flush() -> None:
            while True:
                self._kick.wait()
                time.sleep(0.001)
                with self._lock:
                    self._kick.clear(), self._send()

        threading.Thread(target=flush, daemon=True).start()

    def stop(self) -> None:
        with self._lock:
            self._send()
            if unsaved := self._unsaved():
                names = ", ".join(f._reply.method for f in unsaved)
                msg = f"actor {self._name}: calls after the last checkpoint would be lost: {names}"
                raise RuntimeError(msg)
            self._stop()

    def _state(self):
        from fieldgraph.worker import _resume_type

        return self._op.resume and _resume_type(self._op)

    def _unsaved(self) -> list["Future"]:
        for f in self._sent:
            with contextlib.suppress(Exception):
                f.result()
        if not (state := self._state()):
            return []
        done = [i for i, f in enumerate(self._sent) if f._done and isinstance(f._done[0], state)]
        return self._sent[done[-1] + 1 if done else 0 :]

    def _prune(self) -> None:
        state, cut = self._state(), 0
        for i, f in enumerate(self._sent[:-1]):
            try:
                f.result(0)
            except TimeoutError:
                break
            except Exception:  # noqa: BLE001, S110 (a raised call is answered too)
                pass
            if not state or (f._done and isinstance(f._done[0], state)):
                cut = i + (not state)
        del self._sent[:cut]

    def _stop(self) -> None:
        if self._sent:
            self._project._rt.actor_stop(self._name)
            self._sent, self._open = [], None

    def _idle_after(self) -> None:
        if self._idle is None:
            return
        self._called.set()
        if self._watching:
            return
        self._watching = True

        def watch() -> None:
            while True:
                with self._lock:
                    last, _ = self._sent[-1] if self._sent else None, self._called.clear()
                with contextlib.suppress(Exception):
                    last is None or last.result()
                if self._called.wait(self._idle):
                    continue
                with self._lock:
                    if self._called.is_set():
                        continue
                    if self._sent[-1:] in ([], [last]) and not self._unsaved():
                        self._stop()
                    self._watching = False
                    return

        threading.Thread(target=watch, daemon=True).start()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop()


class _Batch:
    __slots__ = ("actor", "cols", "got", "method", "n", "names", "reply")

    def __init__(self, actor: Actor, method: str, names: list[str]):
        self.actor, self.method, self.names, self.cols, self.n = actor, method, names, [[] for _ in names], 0
        self.reply, self.got = None, None

    def row(self, i: int, timeout: float | None) -> tuple:
        if self.reply is None:
            with self.actor._lock:
                if self.actor._batch is self:
                    self.actor._send()
        if isinstance(self.reply, list):
            row = self.actor._project._decode(self.reply[i].result(timeout))[0]
            error = tuple(row.get(k) for k in ERROR)
            return row.get("value"), (error if error[0] is not None else None)
        if self.got is None:
            batch = self.reply.result(timeout)
            names, n = batch.schema.names, self.n
            if "value" not in names and "__fg_poly" not in names:
                self.got = [None] * n, [tuple(batch.column(k)[0].as_py() for k in ERROR)] * n
            else:
                if "__fg_poly" in names:
                    blob_fn = self.actor._project._blob
                    values = [
                        codec.decode(pa.ipc.open_stream(pa.py_buffer(b)).read_next_batch(), blob_fn)[0][
                            "value"
                        ]
                        for b in batch.column("__fg_poly").to_pylist()
                    ]
                else:
                    values = codec.decode_columns(batch.select([0]), self.actor._project._blob)["value"]
                if "type_name" not in names or batch.column("type_name").null_count == n:
                    self.got = values, [None] * n
                else:
                    cols = [batch.column(k).to_pylist() for k in ERROR]
                    self.got = values, [e if e[0] is not None else None for e in zip(*cols)]
        return self.got[0][i], self.got[1][i]


class Future:
    __slots__ = ("_done", "_i", "_reply")

    def __init__(self, reply: "_Batch | _One", i: int):
        self._reply, self._i, self._done = reply, i, ()

    def result(self, timeout: float | None = None) -> Any:
        if timeout is not None and type(timeout) not in (int, float):
            typed(timeout=(timeout, int | float | None))
        if self._done:
            return self._done[0]
        reply, i = self._reply, self._i
        if i < 0:
            row = reply.project._decode(reply.reply.result(timeout))[0]
            value, error = row.get("value"), tuple(row.get(k) for k in ERROR)
            error = error if error[0] is not None else None
        elif (got := reply.got) is not None:
            value, error = got[0][i], got[1][i]
        else:
            value, error = reply.row(i, timeout)
        if error is not None:
            from fieldgraph.worker import remote_error

            raise remote_error(*error)
        self._done = (value,)
        return value
