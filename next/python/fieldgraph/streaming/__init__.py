"""Actors (design 3.11): `p.actor`, its handle `Actor` and the `Future` of each call."""

from __future__ import annotations

import inspect
import json
import re
import uuid
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

import cloudpickle
import pyarrow as pa

from fieldgraph.cache.keys import blake3_hex, value_hash
from fieldgraph.graph.ops import Op
from fieldgraph.graph.refs import CallNode, Table
from fieldgraph.tables import codec

if TYPE_CHECKING:
    from fieldgraph.project import Project

_HANDLE_METHODS = ("stop", "__enter__", "__exit__")
_IDLE = re.compile(r"(\d+(?:\.\d+)?)(s|m|h)")
_UNITS = {"s": 1, "m": 60, "h": 3_600}


def idle_s(idle: Any) -> float | None:
    """`idle=` in seconds ("90s", "10m", "2h"); None never stops on idle."""
    if idle is None:
        return None
    m = _IDLE.fullmatch(idle) if isinstance(idle, str) else None
    if m is None:
        raise ValueError(f"idle={idle!r}: a duration like '90s', '10m' or '2h', or None")
    return float(m.group(1)) * _UNITS[m.group(2)]


def check(project: Project, name: str, op: Any) -> None:
    """The errors of `p.actor`, raised before anything runs."""
    from fieldgraph.project import _check_name

    _check_name("actor", name)
    if not isinstance(op, Op):
        raise TypeError("p.actor takes an fg.op of a class")
    if not op._is_class:
        raise ValueError(f"op {op.name!r}: an actor's op wraps a class, not a function")
    for option, bad in (
        ("batch=", op._batch is not None),
        ("by=", op._by is not None),
        ("stream=", bool(op._stream)),
        ("concurrency > 1", op._concurrency > 1),
    ):
        if bad:
            raise ValueError(f"op {op.name!r}: an actor's op takes no {option}")
    cls = op._fn
    for method in _HANDLE_METHODS:
        if any(method in vars(c) for c in cls.__mro__ if c is not object):
            raise ValueError(
                f"op {op.name!r}: {cls.__qualname__} defines {method}, which belongs to the actor "
                "handle; rename the method"
            )
    for attr, member in inspect.getmembers(cls):
        if not attr.startswith("_") and (
            inspect.isgeneratorfunction(member) or inspect.isasyncgenfunction(member)
        ):
            raise ValueError(f"op {op.name!r}: method {attr} is a generator; an actor call returns one reply")
    other = project._tables.get(name)
    kind = project._runtime.table_kind(name)
    if other is not None or kind not in (None, "actor"):
        raise ValueError(f"table {name!r} exists and is not an actor's call log: name the actor differently")


class Actor:
    """Handle of p.actor. Any public method of the class is called through it."""

    def __init__(self, project: Project, name: str, op: Op, idle: float | None):
        self._project = project
        self._name = name
        self._op = op
        self._idle = idle
        self._link: Any = None
        # One driver per actor (F5b.25): the link numbers this handle's calls.
        self._handle = uuid.uuid4().hex
        # The bundle hash of the actor's job until its first answer writes the record.
        self._bundle: str | None = None

    def __getattr__(self, method: str) -> Callable[..., Future]:
        if method.startswith("_"):
            raise AttributeError(method)
        cls = self._op._fn
        raw = inspect.getattr_static(cls, method, None)
        if raw is None or not callable(getattr(cls, method)):
            raise AttributeError(f"actor {self._name!r}: {cls.__qualname__} has no method {method!r}")
        sig = inspect.signature(getattr(cls, method))
        if not isinstance(raw, staticmethod | classmethod):
            sig = sig.replace(parameters=list(sig.parameters.values())[1:])

        def call(*args: Any, **kwargs: Any) -> Future:
            try:
                arguments = dict(sig.bind(*args, **kwargs).arguments)
            except TypeError as e:
                raise TypeError(f"actor {self._name!r}: {method}: {e}") from None
            return self._call(method, arguments)

        call.__name__ = method
        return call

    def _call(self, method: str, arguments: dict[str, Any]) -> Future:
        # One row of column `args`; a Path argument is uploaded by this one `put_blobs`,
        # whose reply comes after its rows committed (no settle step, spec 3.33).
        field, arr = codec.encode("args", [arguments or None], self._project._put_blobs)
        batch = pa.RecordBatch.from_arrays([arr], schema=pa.schema([field]))
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, batch.schema) as w:
            w.write_batch(batch)
        h = value_hash([method, arguments])
        if self._link is None:
            self._open()
        return Future(self, self._link.call(method, sink.getvalue().to_pybytes(), h))

    def _open(self) -> None:
        """The link to the actor's job: one actor node writing the log `name`."""
        from fieldgraph.graph.spec import spec

        # The log's identity: calls of every version of the op share it, so a changed op
        # finds the log it rewinds (its call key holds the op key).
        key_base = blake3_hex(f"actor|{self._name}".encode())
        node = CallNode(self._op, "actor", [], {}, None, {}, fixed_base=key_base)
        log = Table(self._project, name=self._name, node=node)
        request, bundle, call_sites = spec(self._project, [log], name=self._name, idle_s=self._idle)
        self._bundle = bundle[0]
        self._link = self._project._actor_link(
            self._name, json.dumps(request), self._idle, self._handle, bundle, call_sites
        )

    def stop(self) -> None:
        """Stop the actor after the calls already sent and free its processes."""
        if self._link is not None:
            self._link.stop()

    def __enter__(self) -> Actor:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.stop()

    def __repr__(self) -> str:
        return f"Actor({self._name})"


class Future:
    """The reply of one actor call."""

    def __init__(self, actor: Actor, reply: Any):
        self._actor = actor
        self._reply = reply
        self._done = False
        self._value: Any = None

    def result(self, timeout: float | None = None) -> Any:
        """Wait for the reply and return it (files as Paths, like p.get)."""
        if not self._done:
            from fieldgraph.workers.worker import _record_value

            kind, reader = self._reply.result(timeout)
            actor = self._actor
            if actor._bundle is not None:
                # An answer shows `actor_open` ran with the bundle (spec 9.5).
                actor._project._uploaded.add(actor._bundle)
                actor._bundle = None
            batch = reader.read_all().combine_chunks().to_batches()[0]
            if kind == "raised":
                raise _exception(batch)
            self._value = _record_value(batch, actor._project._runtime.blob_path)
            self._done = True
        return self._value

    def __repr__(self) -> str:
        return f"Future({self._actor._name})"


def _exception(batch: pa.RecordBatch) -> BaseException:
    """The exception a method raised, rebuilt from the worker's record."""
    row = {k: v[0] for k, v in codec.decode_batch(batch, lambda h: h).items()}
    pickled = row.get("exception")
    if pickled:
        try:
            e = cloudpickle.loads(pickled)
            if isinstance(e, BaseException):
                return e
        except Exception:  # noqa: BLE001 - its class is not importable here
            pass
    return RuntimeError(f"{row.get('error_type')}: {row.get('message')}\n{row.get('traceback')}")
