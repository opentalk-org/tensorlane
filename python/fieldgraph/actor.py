"""Actor handles (`p.actor`, contract/actors.md): one handle drives an actor; its calls go straight
to the actor's node in order, each answered by a `Future`.

`stop()` waits for the replies of the calls sent. With `resume=`, calls answered after the last
checkpoint reply would lose their effect, so `stop()` raises naming them and keeps the actor
running: a `save`-like call and another `stop()` end it without losing anything. `idle=` is the
same stop, made by the handle once no call came for that long, and skipped while calls would be
lost; the next call starts the actor again from its log.
"""

import contextlib
import inspect
import threading
from collections.abc import Callable
from typing import Any, Self

from fieldgraph import blob, codec, ir
from fieldgraph.bind import Op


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
