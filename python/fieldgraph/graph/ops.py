"""`fg.op`, `fg.graph`, `fg.Batch`, `fg.secret`: wrapping functions as nodes. The shape of
a call comes from the function's signature and the arguments it is called with (design 3.1)."""

from __future__ import annotations

import collections.abc
import functools
import inspect
import json
import typing
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from fieldgraph.cache.keys import blake3_hex, reached, value_hash
from fieldgraph.graph.refs import CallNode, Column, GraphNode, Table, Value, capture

_STREAM_ORIGINS = {collections.abc.Iterator, collections.abc.Iterable, collections.abc.Generator,
                   collections.abc.AsyncIterator, collections.abc.AsyncIterable}


class Batch:
    def __init__(self, *, max_items: int = 32, max_cost: float | None = None,
                 cost: str | Callable[..., float] | None = None, max_wait_ms: int = 50) -> None:
        if not isinstance(max_items, int) or max_items < 1:
            raise ValueError("Batch(max_items=) must be a positive int")
        if max_cost is not None and max_cost <= 0:
            raise ValueError("Batch(max_cost=) must be positive")
        if max_cost is not None and cost is None:
            raise ValueError("Batch(max_cost=) needs cost= (a column name or a function of the row)")
        if cost is not None and not (isinstance(cost, str) or callable(cost)):
            raise TypeError("Batch(cost=) is a column name or a function")
        if max_wait_ms < 0:
            raise ValueError("Batch(max_wait_ms=) must be >= 0")
        self.max_items = max_items
        self.max_cost = max_cost
        self.cost = cost
        self.max_wait_ms = max_wait_ms

    def spec(self) -> dict[str, Any]:
        return {"max_items": self.max_items, "max_cost": self.max_cost,
                "cost_column": self.cost if isinstance(self.cost, str) else None,
                "cost_callable": callable(self.cost), "max_wait_ms": self.max_wait_ms}

    def __repr__(self) -> str:
        return f"Batch(max_items={self.max_items}, max_cost={self.max_cost}, cost={self.cost!r})"


class Secret:
    """Placeholder for a secret: resolved on the worker, only its name is hashed."""

    def __init__(self, name: str):
        if not isinstance(name, str) or not name:
            raise ValueError("fg.secret() takes a non-empty name")
        self.__fg_secret__ = name

    def __repr__(self) -> str:
        return f"secret({self.__fg_secret__!r})"


def secret(name: str) -> Any:
    """Argument placeholder resolved on the worker (env var or `fg secret set`)."""
    return Secret(name)


def _is_stream_annotation(a: Any) -> bool:
    origin = typing.get_origin(a) or a
    return origin in _STREAM_ORIGINS


_registry: dict[str, tuple[Any, str]] = {}


def _same_definition(a: Any, b: Any) -> bool:
    """Whether `b` is `a` redefined (same module and name), e.g. an edited function reloaded."""
    return (getattr(a, "__module__", None), getattr(a, "__qualname__", None)) == (
        getattr(b, "__module__", None), getattr(b, "__qualname__", None))


def _target(fn: Any) -> Callable[..., Any]:
    return fn.__call__ if isinstance(fn, type) else fn


class Op:
    """A wrapped function, async function, generator or class."""

    name: str

    def __init__(self, fn: Callable[..., Any], *, name: str | None, init: Mapping[str, Any] | None,
                 batch: Batch | None, by: str | None, key: str | None, stream: Sequence[str],
                 store: bool, concurrency: int, retries: int, timeout: float | None, resume: str | None):
        if not callable(fn):
            raise TypeError("fg.op wraps a function, async function, generator or class")
        self.fn = fn
        self.is_class = isinstance(fn, type)
        target = _target(fn)
        self.name = name or getattr(fn, "__qualname__", None) or repr(fn)
        if init is not None and not self.is_class:
            raise ValueError(f"op {self.name!r}: init= is only for classes")
        if batch is not None and not isinstance(batch, Batch):
            raise TypeError("batch= takes an fg.Batch")
        if concurrency < 1 or retries < 0 or (timeout is not None and timeout <= 0):
            raise ValueError("concurrency >= 1, retries >= 0 and timeout > 0 are required")
        if isinstance(stream, str):
            raise TypeError("stream= is a sequence of parameter names, e.g. stream=['rows']")
        sig = inspect.signature(target)
        params = list(sig.parameters.values())
        if self.is_class and params and params[0].name == "self":
            params = params[1:]
        try:
            hints = typing.get_type_hints(target)
        except Exception:
            hints = {}
        names = [p.name for p in params]
        for s in stream:
            if s not in names:
                raise ValueError(f"op {self.name!r}: stream= names unknown parameter {s!r}")
        self.params = params
        self.signature = sig.replace(parameters=params)
        self.streams = [p.name for p in params if p.name in stream or _is_stream_annotation(hints.get(p.name))]
        self.is_generator = inspect.isgeneratorfunction(target) or inspect.isasyncgenfunction(target)
        self.is_async = inspect.iscoroutinefunction(target) or inspect.isasyncgenfunction(target)
        if batch is not None and (self.is_generator or self.streams):
            raise ValueError(f"op {self.name!r}: batch= is for 1→1 ops only (no yield, no stream parameters)")
        if by is not None and not self.streams:
            raise ValueError(f"op {self.name!r}: by= needs a stream parameter")
        if resume is not None:
            if resume not in names:
                raise ValueError(f"op {self.name!r}: resume= names unknown parameter {resume!r}")
            if resume not in hints:
                raise ValueError(f"op {self.name!r}: resume= names {resume!r}, which has no type annotation")
            if not self.is_generator:
                raise ValueError(f"op {self.name!r}: resume= is for generators")
        if concurrency > 1 and not self.is_async:
            raise ValueError(f"op {self.name!r}: concurrency= is for async def functions")
        self.init = dict(init or {})
        self.batch = batch
        self.by = by
        self.key = key
        self.stream = list(stream)
        self.store = store
        self.concurrency = concurrency
        self.retries = retries
        self.timeout = timeout
        self.resume = resume
        self.hints = hints

        r = reached(fn, self.name)
        self.code_hash = r.code_hash
        self.packages = r.packages
        self.reaches = r.reaches
        init_hash = value_hash(self.init)
        shape_bits = json.dumps({"key": key, "stream": sorted(self.streams), "generator": self.is_generator,
                                 "class": self.is_class, "resume": resume, "init": init_hash}, sort_keys=True)
        self.op_key = blake3_hex(f"{self.code_hash}|{sorted(self.packages.items())}|{shape_bits}".encode())
        prev = _registry.get(self.name)
        if prev is not None and prev[1] != self.op_key and _same_definition(prev[0], fn) == (prev[0] is fn):
            raise ValueError(f"two different ops are named {self.name!r}; give one a distinct name=")
        _registry[self.name] = (fn, self.op_key)
        self.doc = inspect.getdoc(fn)

    def __repr__(self) -> str:
        return f"Op({self.name})"

    def spec(self) -> dict[str, Any]:
        return {
            "name": self.name, "op_key": self.op_key, "code_hash": self.code_hash, "packages": self.packages,
            "reaches": self.reaches, "init": repr(self.init) if self.init else "", "doc": self.doc,
            "is_class": self.is_class, "is_async": self.is_async, "is_generator": self.is_generator,
            "params": [{"name": p.name, "stream": p.name in self.streams} for p in self.params],
            "options": {"batch": self.batch.spec() if self.batch else None, "by": self.by, "key": self.key,
                        "store": self.store, "concurrency": self.concurrency, "retries": self.retries,
                        "timeout": self.timeout, "resume": self.resume},
        }

    def __call__(self, *args: Any, **kwargs: Any) -> Column | Table | Value:
        try:
            bound = self.signature.bind(*args, **kwargs)
        except TypeError as e:
            raise TypeError(f"op {self.name!r}: {e}") from None
        bound.apply_defaults()
        row_tables: list[Table] = []
        arg_specs: list[tuple[str, Any]] = []
        consts: dict[str, Any] = {}
        has_stream = has_value = False
        for p in self.params:
            if p.kind in (p.VAR_POSITIONAL, p.VAR_KEYWORD):
                raise TypeError(f"op {self.name!r}: *args/**kwargs parameters are not supported")
            v = bound.arguments.get(p.name)
            if isinstance(v, Column):
                if p.name in self.streams:
                    raise NotImplementedError("a Column passed to a stream parameter is not supported yet; pass the table")
                row_tables.append(v._table)
                arg_specs.append((p.name, v))
            elif isinstance(v, Table):
                if p.name in self.streams:
                    has_stream = True
                else:
                    row_tables.append(v)
                arg_specs.append((p.name, v))
            elif isinstance(v, Value):
                has_value = True
                arg_specs.append((p.name, v))
            else:
                if isinstance(v, list | tuple | dict) and _contains_ref(v):
                    raise NotImplementedError("Columns inside lists or dicts are not supported yet")
                consts[p.name] = v
        tables = {id(t): t for t in row_tables}
        if len(tables) > 1:
            names = sorted(str(t.name) for t in tables.values())
            raise ValueError(f"op {self.name!r}: all columns of one call come from one table (got {names})")
        row_table = next(iter(tables.values()), None)
        if self.is_generator:
            shape = ("expand_stream" if row_table else "stream") if has_stream else ("expand" if row_table else "source")
        else:
            shape = ("row_stream" if row_table else "reduce") if has_stream else ("row" if row_table else "value")
        if shape not in ("row", "expand", "source") or has_value:
            raise NotImplementedError(
                f"op {self.name!r}: {shape} calls{' with Value arguments' if has_value else ''} "
                "are not implemented yet (streaming calls, N→1 and Value inputs come next)")
        key_base = blake3_hex(("call|" + self.op_key + "|" + "|".join(
            f"{k}={value_hash(v)}" for k, v in sorted(consts.items())) + "|" + "|".join(
            f"{name}:{_arg_kind(v)}" for name, v in arg_specs)).encode())
        node = CallNode(self, shape, arg_specs, consts, row_table, key_base)
        if shape == "row":
            col = Column(row_table, f"~{node.id}", node)
            row_table._hidden[node.id] = node
            return col
        return Table(row_table._project if row_table is not None else _current_project(), node=node)


def _arg_kind(v: Any) -> str:
    if isinstance(v, Column):
        return "col:" + ".".join(v._fields)
    if isinstance(v, Table):
        return "rows"
    return "value"


def _contains_ref(v: Any) -> bool:
    items = v.values() if isinstance(v, dict) else v
    return any(isinstance(x, Column | Table | Value) or (isinstance(x, list | tuple | dict) and _contains_ref(x))
               for x in items)


_projects: list[Any] = []


def _current_project() -> Any:
    if not _projects:
        raise RuntimeError("create a project with fg.project() before calling a source op")
    return _projects[-1]


def op(fn: Callable[..., Any], *, name: str | None = None, init: Mapping[str, Any] | None = None,
       batch: Batch | None = None, by: str | None = None, key: str | None = "id", stream: Sequence[str] = (),
       store: bool = True, concurrency: int = 1, retries: int = 3, timeout: float | None = None,
       resume: str | None = None) -> Op:
    """Wrap a function, async function, generator or class; its signature decides its shape."""
    return Op(fn, name=name, init=init, batch=batch, by=by, key=key, stream=stream, store=store,
              concurrency=concurrency, retries=retries, timeout=timeout, resume=resume)


def graph(fn: Callable[..., Any]) -> Callable[..., Any]:
    """Decorator: a function wiring ops becomes one named node, e.g. a pipeline stage."""
    if not callable(fn):
        raise TypeError("@fg.graph decorates a function")

    @functools.wraps(fn)
    def call(*args: Any, **kwargs: Any) -> Any:
        with capture() as nodes:
            out = fn(*args, **kwargs)
        inner_keys = [getattr(n, "key_base", None) or getattr(n, "sql", None) or n.kind for n in nodes]
        key = blake3_hex(("graph|" + fn.__qualname__ + "|" + "|".join(str(k) for k in inner_keys)).encode())
        GraphNode(fn.__qualname__, list(nodes), key)
        return out

    return call
