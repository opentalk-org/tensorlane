"""Thin client actor handles: connects to a declared actor for RPC `.method(...).result()`."""

import contextlib
import threading
from collections.abc import Callable
from typing import Any, Self

from fieldgraph import _native, codec

ERROR = ("type_name", "message", "traceback")
_PLAIN = {type(None), bool, int, float, str}
Future = _native.Future


class Actor:
    """Handle to a declared actor; call methods as `actor.method(*args, **kwargs).result()`."""

    def __init__(
        self,
        conn,
        name: str,
        idle: float | None = 600.0,
        ir: bytes = b"",
        blobs: dict[str, str] | None = None,
        workers: list[dict] | None = None,
    ):
        self._conn, self._name, self._idle = conn, name, idle
        self._ir, self._blobs, self._workers = ir, blobs, workers
        self._lock = threading.RLock()
        self._open = False
        self._bound: list[str] = []

    def __repr__(self) -> str:
        return f"Actor({self._name})"

    def __getattr__(self, method: str) -> Callable[..., Any]:
        if method.startswith("_"):
            raise AttributeError(method)

        def call(*args: Any, **kwargs: Any) -> Any:
            if not kwargs and args and all(type(v) in _PLAIN for v in args):
                with self._lock:
                    self._open = True
                    reply = self._conn._rt.actor_call_plain(
                        self._name, self._ir, method, args, self._conn, self._idle, self._blobs, self._workers
                    )
                if reply is not None:
                    self._bind(method, call)
                    return reply
            cols: dict[str, list[Any]] = {f"_{i}": [v] for i, v in enumerate(args)}
            for k, v in kwargs.items():
                cols[k] = [v]
            body = codec.encode(cols) if cols else codec.encode({"_0": [None]})
            with self._lock:
                self._open = True
                reply = self._conn._rt.actor_call(
                    self._name, self._ir, method, body, self._conn, self._idle, self._blobs, self._workers
                )
            self._bind(method, call)
            return reply

        if self._open:
            bound = self._conn._rt.actor_method(self._name, method, self._conn, call)
            if bound is not None:
                self.__dict__[method] = bound
                self._bound.append(method)
                return bound
        self.__dict__[method] = call
        return call

    def _bind(self, method: str, fallback: Callable[..., Any]) -> None:
        bound = self._conn._rt.actor_method(self._name, method, self._conn, fallback)
        if bound is not None:
            self.__dict__[method] = bound
            self._bound.append(method)

    def stop(self) -> None:
        with self._lock:
            for m in self._bound:
                self.__dict__.pop(m, None)
            self._bound.clear()
            if self._open:
                self._conn._rt.actor_stop(self._name)
                self._open = False

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        with contextlib.suppress(Exception):
            self.stop()
