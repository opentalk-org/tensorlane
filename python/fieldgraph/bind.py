"""Ops and lazy references (`definitions.md`); `ir.py` lowers them to IR. Nothing runs here."""

import base64
import contextlib
import dataclasses
import functools
import importlib
import inspect
import math
import pickle
import sys
import typing
import urllib.parse
from collections import abc
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Literal

from fieldgraph import blob, codec, walker
from fieldgraph.refs import WIRING, Column, Table, Value, _Node, _wired

_STREAMS = {abc.Iterable, abc.Iterator, abc.AsyncIterable, abc.AsyncIterator}
_PROFILES = (None, "io", "cpu", "gpu")
# 4*rows + 2*streams + yields -> shape
_SHAPES = ("value", "source", "reduce", "stream", "row", "expand", "row_stream", "expand_stream")


class Batch:
    def __init__(self, *, max_items: int = 32, max_cost=None, cost=None, max_wait_ms: int = 50) -> None:
        kinds = ((max_items, int), (max_wait_ms, int), (max_cost, int | float | None))
        if not all(isinstance(v, t) for v, t in [*kinds, (cost, str | Callable | None)]):
            raise TypeError("max_items, max_wait_ms are ints, max_cost a number, cost a column or callable")
        if max_items < 1 or max_wait_ms < 0 or (max_cost is not None and (max_cost <= 0 or cost is None)):
            raise ValueError("max_items >= 1, max_wait_ms >= 0, and max_cost > 0 needs cost")
        self.max_items, self.max_cost, self.cost, self.max_wait_ms = max_items, max_cost, cost, max_wait_ms

    def __repr__(self) -> str:
        return f"Batch(max_items={self.max_items}, max_cost={self.max_cost}, cost={self.cost!r}, max_wait_ms={self.max_wait_ms})"


@dataclasses.dataclass(frozen=True)
class _Secret:
    name: str

    def __fg_identity__(self) -> str:
        return f"secret:{self.name}"


def secret(name: str) -> Any:
    if not isinstance(name, str):
        raise TypeError("a secret name is a str")
    if not name:
        raise ValueError("a secret name is nonempty")
    return _Secret(name)


class Op:
    def __init__(
        self, fn, *, name, init, batch, by, key, stream, concurrency, retries, timeout, resume, profile
    ):
        if not callable(fn) or not isinstance(name, str | None) or not isinstance(resume, str | None):
            raise TypeError("fg.op wraps a callable fn; name and resume are str")
        if isinstance(stream, str) or not isinstance(stream, Sequence) or not isinstance(batch, Batch | None):
            raise TypeError("stream is a sequence of names, not a str; batch is a fg.Batch")
        is_class = isinstance(fn, type)
        target = fn.__call__ if is_class else fn
        params = list(inspect.signature(target).parameters.values())[is_class:]
        qual = _named(fn)[1]
        if any(p.kind is p.VAR_POSITIONAL for p in params):
            raise TypeError(f"{qual}: *args parameters are unsupported")
        names, hints = {p.name: p for p in params}, {}
        with contextlib.suppress(Exception):
            hints = typing.get_type_hints(target)
        is_s = lambda a: (typing.get_origin(a) or a) in _STREAMS
        auto = (p.name for p in params if p.name not in stream and is_s(hints.get(p.name, p.annotation)))
        streams = tuple(stream) + tuple(auto)
        yields = inspect.isgeneratorfunction(target) or inspect.isasyncgenfunction(target)
        is_async = inspect.iscoroutinefunction(target) or inspect.isasyncgenfunction(target)
        owner, empty = inspect.signature(fn).parameters if is_class else names, inspect.Parameter.empty
        for k, v in (("retries", retries), ("concurrency", concurrency)):
            if isinstance(v, bool) or not isinstance(v, int):
                raise TypeError(f"{k} is an int, not {type(v).__name__}")
        if timeout is not None and (isinstance(timeout, bool) or not isinstance(timeout, int | float)):
            raise TypeError(f"timeout is seconds as a number, not {type(timeout).__name__}")
        bad_resume = resume is not None and getattr(owner.get(resume), "annotation", empty) is empty
        checks = [
            (name == "", "the name is non-empty; name=None uses the function's"),
            (init is not None and not is_class, "init is for classes only"),
            (batch is not None and (yields or bool(streams)), "batch rules out yield and stream parameters"),
            (by is not None and not streams, "by needs a stream parameter"),
            (key != "id" and not yields, "key is for generators only"),
            (any(s not in names for s in stream), f"stream names unknown parameters: {stream}"),
            (concurrency < 1 or (concurrency > 1 and not is_async), "concurrency >= 1; above 1 needs async"),
            (retries < 1, "retries >= 1"),
            (timeout is not None and not 0 < timeout < math.inf, "timeout is finite and > 0"),
            (profile not in _PROFILES, f"profile is one of {_PROFILES}"),
            (bad_resume, f"resume names no annotated parameter: {resume!r}"),
        ]
        for bad, why in checks:
            if bad:
                raise ValueError(f"op {name or qual}: {why}")
        self.fn, self.name, self.init, self.batch, self.by = fn, name or qual, init, batch, by
        self.id_field, self.streams, self.concurrency, self.retries = key, streams, concurrency, retries
        self.timeout, self.resume, self.profile, self.params = timeout, resume, profile, params
        self.is_class, self.yields, self.signature = is_class, yields, inspect.Signature(params)
        if "<" in qual:
            _shippable(fn)
        form = ["class"] * is_class + ["expand" if yields else "row"] + [f"key={key}"] * yields
        form += [f"stream={','.join(streams)}"] * bool(streams) + [f"resume={resume}"] * (resume is not None)
        form += [f"by={by}"] * (by is not None) + [f"name={name}"] * (name is not None)
        self.form = " ".join(form).encode()

    @property
    def walk(self) -> walker.Walk:
        if (w := getattr(self, "_walk", None)) is None or any(g.get(n) is not v for g, n, v in w.read):
            w = self._walk = walker.walk(self.fn, None if self.init is None else dict(self.init))
        return w

    @property
    def entry(self) -> str:
        """`module:symbol` for the worker, then worker options and `pickle=` for unnamed callables."""
        mod_name, qual = _named(self.fn)
        mod = sys.modules[mod_name]
        reached = functools.reduce(lambda o, a: getattr(o, a, None), qual.split("."), mod) is self.fn
        name = qual if reached else next((k for k, v in vars(mod).items() if v is self or v is self.fn), None)
        options = {"resume": self.resume} if self.resume else {}
        if self.retries != 3:
            options["retries"] = self.retries
        if self.concurrency != 1:
            options["concurrency"] = self.concurrency
        own = qual if hasattr(self.fn, "__qualname__") else None
        if name is None or own is None:
            options["pickle"] = base64.urlsafe_b64encode(blob._dumps(self.fn)).decode()
        query = f"?{urllib.parse.urlencode(options)}" if options else ""
        return f"{mod_name}:{name or own or '<unnamed>'}{query}"

    @functools.cached_property
    def returns(self):
        try:
            hint = None if self.is_class or self.yields else typing.get_type_hints(self.fn).get("return")
        except Exception:  # noqa: BLE001 (an unresolvable annotation declares nothing)
            return None
        batched = self.batch is not None and typing.get_origin(hint) is list
        return codec.declared(typing.get_args(hint)[0] if batched else None if self.batch else hint)

    def key(self, lock: dict[str, str] | None, ranks: int = 1) -> bytes:
        form = self.form + (f" ranks={ranks}".encode() if ranks > 1 and self.streams and not self.by else b"")
        return walker.op_key(self.walk.code, walker.lock_bytes(self.walk.packages, lock), form)

    def __repr__(self) -> str:
        return f"Op({self.name})"

    def __call__(self, *args: Any, **kwargs: Any):
        bound = self.signature.bind(*args, **kwargs)
        bound.apply_defaults()
        values = {}
        for p in self.params:
            got = bound.arguments.get(p.name)
            values.update(sorted(got.items()) if p.kind is p.VAR_KEYWORD else {p.name: got})
        hashed, tables, streams = [], {}, False
        for name, v in values.items():
            if name in self.streams:
                if v is not None and not isinstance(v, Table | Column):
                    raise TypeError(f"{self.name}: stream argument {name!r} takes a Table or Column")
                streams |= v is not None
                hashed.append((name, "stream"))
            elif isinstance(v, Value):
                hashed.append((name, v))
            else:
                if isinstance(v, Table):
                    if v._of is None or not dataclasses.is_dataclass(v._of[2]):
                        raise TypeError(f"argument {name!r}: a Table binds per row only as .of(a dataclass)")
                    v = values[name] = {f.name: v[f.name] for f in dataclasses.fields(v._of[2])}
                cols = []
                hashed.append((name, _template(v, name, cols)))
                tables.update((id(c._table), c._table) for c in cols)
        if len(tables) > 1:
            raise ValueError(f"{self.name}: row inputs come from one table, not {len(tables)}")
        constants = walker.value_hash(hashed)
        params = {k: v if k in self.streams else _param(v, k) for k, v in values.items()}
        shape = _SHAPES[4 * bool(tables) + 2 * streams + self.yields]
        node = _Node(self, values, constants, shape, params, None, tuple(WIRING))
        table = next(iter(tables.values()), None)
        if self.batch is not None and callable(self.batch.cost) and table is not None:
            cost = Op(self.batch.cost, **{**_DEFAULTS, "name": f"{self.name}.cost"})
            takes = {p.name for p in cost.params}
            wide = any(p.kind is p.VAR_KEYWORD for p in cost.params)
            node.cost = cost(**{k: v for k, v in values.items() if wide or k in takes})
        if self.yields:
            return Table(None, node=node, over=table)
        if table is not None:
            return Column(table, None, node)
        _wired(value := Value(node))
        return value


def op(
    fn: Callable,
    *,
    name: str | None = None,
    init: Mapping[str, Any] | None = None,
    batch: Batch | None = None,
    by: str | None = None,
    key: str | None = "id",
    stream: Sequence[str] = (),
    concurrency: int = 1,
    retries: int = 3,
    timeout: float | None = None,
    resume: str | None = None,
    profile: Literal["io", "cpu", "gpu"] | None = None,
) -> Op:
    return Op(**locals())


_DEFAULTS = {k: p.default for k, p in inspect.signature(op).parameters.items() if k != "fn"}


@functools.cache
def load(entry: str) -> Op:
    """`Op.entry`'s op: `module:qualname`, then worker options; an unnamed callable in `pickle=`."""
    entry, _, query = entry.partition("?")
    options = dict(urllib.parse.parse_qsl(query))
    pickled = options.pop("pickle", None)
    for k in ("retries", "concurrency"):
        if k in options:
            options[k] = int(options[k])
    module, qualname = entry.split(":")
    module = codec.MAIN if module == "__main__" else module
    try:
        found = functools.reduce(getattr, qualname.split("."), importlib.import_module(module))
    except (AttributeError, ModuleNotFoundError):
        if pickled is None:
            raise
        found = pickle.loads(base64.urlsafe_b64decode(pickled))
    return found if isinstance(found, Op) else op(found, **options)


def _named(fn) -> tuple[str, str]:
    while isinstance(fn, functools.partial):
        fn = fn.func
    fn = fn if hasattr(fn, "__qualname__") else type(fn)
    return fn.__module__, fn.__qualname__


def _shippable(fn) -> None:
    cells = zip(fn.__code__.co_freevars, fn.__closure__ or (), strict=True) if hasattr(fn, "__code__") else ()
    for name, cell in cells:
        try:
            blob._dumps(cell.cell_contents)
        except Exception as e:  # noqa: BLE001 (any pickling failure names the variable)
            raise TypeError(
                f"{fn.__qualname__}: closure variable {name!r} cannot be pickled to ship it to workers "
                f"({type(e).__name__}: {e}); pass it by argument or init=, or define it at module level"
            ) from None


_COL = type("_Col", (), {"__fg_identity__": lambda _: "column"})()


def _template(v, name: str, cols: list):
    if isinstance(v, Column):
        cols.append(v)
        return _COL
    if isinstance(v, Table | Value):
        msg = f"argument {name!r}: a {type(v).__name__} may not be nested in a container or bound here"
        raise TypeError(msg)
    if isinstance(v, list | tuple):
        return type(v)(_template(x, name, cols) for x in v)
    if isinstance(v, dict):
        out = {k: _template(x, name, cols) for k, x in v.items()}
        if not all(isinstance(k, str) for k in v) and _refs(out):
            raise TypeError(f"argument {name!r}: a dict holding columns has str keys only")
        return out
    return v


def _refs(v) -> bool:
    items = v.values() if isinstance(v, dict) else v if isinstance(v, list | tuple) else ()
    return v is _COL or any(map(_refs, items))


@dataclasses.dataclass(frozen=True)
class Const:
    hash: str
    value: str


def _param(v, name: str):
    if isinstance(v, Column | Value | _Secret):
        return v
    if isinstance(v, list | tuple) and _refs(_template(v, name, [])):
        return [_param(x, name) for x in v]
    if isinstance(v, dict) and _refs(_template(v, name, [])):
        return {k: _param(x, name) for k, x in v.items()}
    try:
        batch = codec.encode({name: [v]})
    except (TypeError, ValueError, OSError) as e:
        from fieldgraph._native import PlanningError

        raise PlanningError(f"argument {name!r}: the codec cannot encode it ({e}); no pickle") from None
    return Const(walker.value_hash(v).hex(), codec.ipc(batch).hex())
