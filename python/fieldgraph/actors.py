"""Thin client actor handles: connects to a declared actor for RPC `.method(...).result()`."""

import contextlib
import threading
from collections.abc import Callable
from typing import Any, Self

from fieldgraph import codec

ERROR = ("type_name", "message", "traceback")
_PLAIN = {type(None), bool, int, float, str}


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

    def __repr__(self) -> str:
        return f"Actor({self._name})"

    def __getattr__(self, method: str) -> Callable[..., "Future"]:
        if method.startswith("_"):
            raise AttributeError(method)

        def call(*args: Any, **kwargs: Any) -> Future:
            if self._open and not kwargs and len(args) == 1 and type(args[0]) is int:
                reply = self._conn._rt.actor_call_int(self._name, method, args[0])
                if reply is not None:
                    return Future(self._conn, reply)
            if not kwargs and args and all(type(v) in _PLAIN for v in args):
                with self._lock:
                    self._open = True
                    reply = self._conn._rt.actor_call_plain(
                        self._name, self._ir, method, args, self._idle, self._blobs, self._workers
                    )
                if reply is not None:
                    return Future(self._conn, reply)
            cols: dict[str, list[Any]] = {f"_{i}": [v] for i, v in enumerate(args)}
            for k, v in kwargs.items():
                cols[k] = [v]
            body = codec.encode(cols) if cols else codec.encode({"_0": [None]})
            with self._lock:
                self._open = True
                reply = self._conn._rt.actor_call(
                    self._name, self._ir, method, body, self._idle, self._blobs, self._workers
                )
            return Future(self._conn, reply)

        self.__dict__[method] = call
        return call

    def stop(self) -> None:
        with self._lock:
            if self._open:
                self._conn._rt.actor_stop(self._name)
                self._open = False

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        with contextlib.suppress(Exception):
            self.stop()


class Future:
    """In-flight actor RPC reply."""

    __slots__ = ("_conn", "_done", "_reply")

    def __init__(self, conn, reply: Any):
        self._conn, self._reply, self._done = conn, reply, ()

    def result(self, timeout: float | None = None) -> Any:
        if timeout is not None and (isinstance(timeout, bool) or not isinstance(timeout, int | float)):
            raise TypeError(f"timeout is float | None, not {type(timeout).__name__}")
        if self._done:
            return self._done[0]
        fast, raw = self._reply.result_fast(timeout)
        if fast:
            self._done = (raw,)
            self._reply = None
            return raw
        row = self._conn._decode(raw)[0]
        err = tuple(row.get(k) for k in ERROR)
        if err[0] is not None:
            from fieldgraph.worker import remote_error

            raise remote_error(*err)
        val = row.get("value")
        self._done = (val,)
        self._reply = None
        return val
