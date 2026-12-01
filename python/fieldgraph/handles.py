"""Client handles: a `Job` over a run's state, a `Result` over a query's batches, and an `Actor`
(`p.actor`, contract/actors.md) whose calls go straight to the actor's node in order, each answered
by a `Future`. Each method is one call into the native runtime.

Actors: `stop()` waits for the replies of the calls sent. With `resume=`, calls answered after the last
checkpoint reply would lose their effect, so `stop()` raises naming them and keeps the actor
running: a `save`-like call and another `stop()` end it without losing anything. `idle=` is the
same stop, made by the handle once no call came for that long, and skipped while calls would be
lost; the next call starts the actor again from its log.
"""

import contextlib
import inspect
import json
import math
import threading
from collections.abc import Callable, Iterable, Iterator, Mapping
from typing import TYPE_CHECKING, Any, Self

import pyarrow as pa

from fieldgraph import blob, codec, ir
from fieldgraph.bind import Op

if TYPE_CHECKING:
    from fieldgraph.project import Project


class Job:
    def __init__(self, project: "Project", job_id: str):
        self._project, self.id, self._final = project, job_id, None

    @property
    def status(self) -> str:
        return self._final or self._ended(self._project._rt.job_status(self.id))

    def _ended(self, state: str) -> str:
        """`state`, cached on this handle once terminal: a terminal job's summary prints once."""
        if state not in ("queued", "running"):
            self._final = state
        return state

    def __repr__(self) -> str:
        return f"Job({self.id})"

    def wait(self, timeout: float | None = None) -> "Job":
        if self._final is None:
            self._ended(self._project._rt.wait(self.id, timeout))
        return self

    def cancel(self) -> None:
        self._project._rt.cancel(self.id)

    def progress(self) -> "Result":
        batches = list(self._project._rt.progress(self.id))
        return Result(lambda: iter(batches))

    def logs(self, *, op: Op | str | None = None, follow: bool = False) -> Iterator[str]:
        return self._project._rt.logs(self.id, op.name if isinstance(op, Op) else op, follow)

    def pin(self) -> None:
        self._project._rt.pin(self.id)


def sql_params(params: Any) -> Any:
    """`params` through JSON (dates and other values become strings), refusing values with no exact
    SQL literal: NaN, infinities and integers beyond 64 bits. The error names the parameter: `$n`
    of a sequence, `:name` of a mapping."""
    if isinstance(params, Mapping):
        named = [(f":{k}", v) for k, v in params.items()]
    else:
        named = [(f"${i}", v) for i, v in enumerate(params or (), 1)]
    for label, top in named:
        stack = [top]
        while stack:
            v = stack.pop()
            if isinstance(v, int) and not isinstance(v, bool) and not -(2**63) <= v < 2**64:
                raise ValueError(f"SQL parameter {label} of params = {v} does not fit 64 bits")
            if isinstance(v, float) and not math.isfinite(v):
                raise ValueError(f"SQL parameter {label} of params = {v} has no SQL literal")
            stack.extend(v.values() if isinstance(v, dict) else v if isinstance(v, (list, tuple)) else ())
    return json.loads(json.dumps(params, default=str))


class Result:
    def __init__(self, open_reader: Callable[[], Iterable[pa.RecordBatch]], query: str = ""):
        self._open, self._query = open_reader, query  # the query its errors name

    def __iter__(self) -> Iterator[pa.RecordBatch]:
        return iter(self._open())

    def to_arrow(self) -> pa.Table:
        return pa.Table.from_batches(list(self))

    def to_pandas(self):
        return self.to_arrow().to_pandas()

    def to_pylist(self) -> list[dict]:
        return self.to_arrow().to_pylist()


class Actor:
    def __init__(self, project, name: str, op: Op, idle: float | None):
        self._project, self._name, self._op, self._idle = project, name, op, idle
        self._sent: list[Future] = []  # since the last stop
        self._bundle: tuple[str, Any] | None = None
        self._lock, self._timer = threading.RLock(), None

    def __getattr__(self, method: str) -> Callable[..., "Future"]:
        if method.startswith("_") or not callable(getattr(self._op.fn, method, None)):
            raise AttributeError(method)
        static = inspect.getattr_static(self._op.fn, method)
        sig = inspect.signature(getattr(self._op.fn, method))
        if not isinstance(static, staticmethod | classmethod):  # an instance method: no self
            sig = sig.replace(parameters=list(sig.parameters.values())[1:])

        def call(*args, **kwargs) -> Future:
            bound = sig.bind(*args, **kwargs)
            bound.apply_defaults()
            row = codec.encode({k: [v] for k, v in bound.arguments.items()})
            graph = ir.actor_ir(self._name, self._op, self._project._lock)
            self._bundle = self._bundle or blob.bundle([self._op])
            blobs = {self._bundle[0]: str(self._bundle[1])}
            with self._lock:
                reply = self._project._rt.actor_call(self._name, graph, method, row, self._idle, blobs)
                self._sent.append(Future(self._project, reply, method))
                self._idle_after(self._sent[-1])
                return self._sent[-1]

        return call

    def stop(self) -> None:
        with self._lock:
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

    def _stop(self) -> None:
        if self._sent:
            self._project._rt.actor_stop(self._name)
            self._sent = []

    def _idle_after(self, last: "Future") -> None:
        """Stops the actor `idle` seconds after `last` is answered, if no call came meanwhile."""
        if self._timer is not None:
            self._timer.cancel()
        if self._idle is None:
            return

        def check() -> None:
            with self._lock:
                if self._sent and self._sent[-1] is last and not self._unsaved():
                    self._stop()

        def answered() -> None:
            with contextlib.suppress(Exception):  # a raised call is answered too
                last.result()
            with self._lock:
                if self._sent and self._sent[-1] is last:
                    self._timer = threading.Timer(self._idle, check)
                    self._timer.daemon = True
                    self._timer.start()

        threading.Thread(target=answered, daemon=True).start()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop()


class Future:
    def __init__(self, project, reply: Any, method: str):
        self._project, self._reply, self._method, self._done = project, reply, method, ()

    def result(self, timeout: float | None = None) -> Any:
        """The decoded reply; a remote exception is raised again (`worker.remote_error`)."""
        if not self._done:
            row = self._project._decode(self._reply.result(timeout))[0]
            if "type_name" in row:
                from fieldgraph.worker import remote_error

                raise remote_error(row["type_name"], row["message"], row["traceback"])
            self._done = (row["value"],)
        return self._done[0]
