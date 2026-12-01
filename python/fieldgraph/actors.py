"""Actor handles (contract/actors.md): calls of one method go to the actor in batches of up to
`BATCH` rows, one `ActorCall` each, so a call costs a list append here and one row of a loop in
the worker. A batch is sent when it is full, when another method is called, when a result or
`stop` needs it, and otherwise 1 ms after its first call. An actor with `resume=`, or a method
taking `*args`, `**kwargs` or keyword-only parameters, sends each call alone."""

import contextlib
import inspect
import threading
import time
from collections.abc import Callable
from typing import Any, Self

from fieldgraph import blob, codec, ir
from fieldgraph.bind import Op
from fieldgraph.handles import typed, worker_defs

BATCH = 4096  # calls per ActorCall
POSITIONAL = (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)


class Actor:
    def __init__(self, project, name: str, op: Op, idle: float | None):
        self._project, self._name, self._op, self._idle = project, name, op, idle
        self._sent: list[Future] = []  # since the last stop
        self._bundle: tuple[str, Any] | None = None
        self._open: tuple | None = None
        self._lock, self._called, self._watching = threading.RLock(), threading.Event(), False
        self._batch: _Batch | None = None  # the calls not sent yet, all of one method
        self._kick = threading.Event()  # the flusher sends a batch 1 ms after its first call
        self._flusher = False

    def __getattr__(self, method: str) -> Callable[..., "Future"]:
        if method.startswith("_") or not callable(getattr(self._op.fn, method, None)):
            raise AttributeError(method)
        static = inspect.getattr_static(self._op.fn, method)
        sig = inspect.signature(getattr(self._op.fn, method))
        if not isinstance(static, staticmethod | classmethod):  # an instance method: no self
            sig = sig.replace(parameters=list(sig.parameters.values())[1:])
        names, n = list(sig.parameters), len(sig.parameters)
        rows = (
            self._op.resume is None and n > 0 and all(p.kind in POSITIONAL for p in sig.parameters.values())
        )

        def call(*args, **kwargs) -> Future:
            if kwargs or len(args) != n:
                bound = sig.bind(*args, **kwargs)
                bound.apply_defaults()
                args = tuple(bound.arguments.values())
            with self._lock:
                if not rows:
                    self._send()
                    reply = self._call(method, codec.encode({k: [v] for k, v in zip(names, args)}))
                    self._sent.append(Future(reply, method, -1, self._project))
                    self._prune()
                    self._idle_after()
                    return self._sent[-1]
                b = self._batch
                if b is None or b.method != method:
                    self._send()
                    b = self._batch = _Batch(self, method, names)
                    self._wake()
                b.rows.append(args)
                f = Future(b, method, len(b.rows) - 1)
                if len(b.rows) >= BATCH:
                    self._send()
                return f

        self.__dict__[method] = call  # later calls skip `__getattr__`
        return call

    def _call(self, method: str, body) -> Any:
        """Sends one `ActorCall` (opening the session first); its reply handle."""
        if self._open is None:  # what `ActorOpen` sends, built once per session
            self._bundle = self._bundle or blob.bundle([self._op])
            graph = ir.actor_ir(self._name, self._op, self._project._lock)
            workers = worker_defs(self._project._workers)  # as `run` sends them
            self._open = graph, {self._bundle[0]: str(self._bundle[1])}, workers
        graph, blobs, workers = self._open
        return self._project._rt.actor_call(self._name, graph, method, body, self._idle, blobs, workers)

    def _send(self) -> None:
        """Sends the batch held, if any (under `_lock`)."""
        b, self._batch = self._batch, None
        if b is None:
            return
        b.reply = self._call(b.method, codec.encode(dict(zip(b.names, map(list, zip(*b.rows))))))
        self._sent[:] = [Future(b, b.method, len(b.rows) - 1)]  # calls answer in order: the last
        self._idle_after()

    def _wake(self) -> None:
        """Sends a new batch 1 ms after its first call unless something sent it already."""
        self._kick.set()
        if self._flusher:
            return
        self._flusher = True

        def flush() -> None:
            while True:
                self._kick.wait()
                time.sleep(0.001)
                with self._lock:
                    self._kick.clear()
                    self._send()

        threading.Thread(target=flush, daemon=True).start()

    def stop(self) -> None:
        with self._lock:
            self._send()
            if unsaved := self._unsaved():
                names = ", ".join(f._method for f in unsaved)
                raise RuntimeError(
                    f"actor {self._name}: calls after the last checkpoint would be lost: {names}"
                )
            self._stop()

    def _unsaved(self) -> list["Future"]:
        """Waits for the calls sent; with `resume=`, those after the last checkpoint reply."""
        for f in self._sent:
            with contextlib.suppress(Exception):  # a raised call is answered too
                f.result()
        if self._op.resume is None:
            return []
        from fieldgraph.worker import _resume_type

        state = _resume_type(self._op)
        done = [i for i, f in enumerate(self._sent) if f._done and isinstance(f._done[0], state)]
        return self._sent[done[-1] + 1 if done else 0 :]

    def _prune(self) -> None:
        """Drops answered calls `stop` no longer needs: all but the last, or before the last checkpoint."""
        from fieldgraph.worker import _resume_type

        state, cut = self._op.resume and _resume_type(self._op), 0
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
        """Stops the actor `idle` s after its last call is answered; one thread watches meanwhile."""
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
                with contextlib.suppress(Exception):  # a raised call is answered too
                    last is None or last.result()
                if self._called.wait(self._idle):
                    continue  # a call came within `idle`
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
    """Calls of one method sent as one `ActorCall`; its reply, decoded once for all of them."""

    __slots__ = ("actor", "got", "method", "names", "reply", "rows")

    def __init__(self, actor: Actor, method: str, names: list[str]):
        self.actor, self.method, self.names, self.rows = actor, method, names, []
        self.reply, self.got = None, None

    def row(self, i: int, timeout: float | None) -> tuple:
        if self.reply is None:
            with self.actor._lock:
                if self.actor._batch is self:
                    self.actor._send()
        if self.got is None:
            batch = self.reply.result(timeout)
            if "type_name" in batch.schema.names:  # the session failed every call of the batch
                error = "\n".join(str(c[0].as_py()) for c in batch.columns[:3])
                self.got = [None] * len(self.rows), [error] * len(self.rows)
                return self.got[0][i], self.got[1][i]
            values = self.actor._project._decode(batch.select([0]))
            errors = batch.column(1).to_pylist() if batch.num_columns > 1 else [None] * len(values)
            self.got = [r["value"] for r in values], errors
        return self.got[0][i], self.got[1][i]


class Future:
    __slots__ = ("_done", "_i", "_method", "_project", "_reply")

    def __init__(self, reply: Any, method: str, i: int = -1, project=None):
        self._reply, self._method, self._done, self._i, self._project = reply, method, (), i, project

    def result(self, timeout: float | None = None) -> Any:
        """The decoded reply; a remote exception is raised again (`worker.remote_error`)."""
        typed(timeout=(timeout, int | float | None))
        if not self._done:
            if self._i >= 0:  # a row of a batch
                value, error = self._reply.row(self._i, timeout)
                if error is not None:
                    from fieldgraph.worker import remote_error

                    raise remote_error(*error.split("\n", 2))
                self._done = (value,)
                return value
            row = self._project._decode(self._reply.result(timeout))[0]
            if row.get("error") is not None:  # a call of an actor without `resume=`
                row = dict(zip(("type_name", "message", "traceback"), row["error"].split("\n", 2)))
            if "type_name" in row:
                from fieldgraph.worker import remote_error

                raise remote_error(row["type_name"], row["message"], row["traceback"])
            self._done = (row["value"],)
        return self._done[0]
