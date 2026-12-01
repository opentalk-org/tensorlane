"""Ops and the lazy references calling them returns (definitions.md); `ir.py` turns them into IR.

Wrapping an op validates its options and walks its code; calling it binds arguments (`**kwargs`
like named parameters), hashes and encodes the constants and returns a lazy Column, Table or
Value whose shape follows the callable's form and the bound references. Nothing runs here.
"""

import base64
import dataclasses
import functools
import importlib
import inspect
import math
import sys
import typing
import urllib.parse
from collections import abc
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Literal

from fieldgraph import codec, walker
from fieldgraph.refs import WIRING, Column, Table, Value, _Node, _wired

_STREAMS = {abc.Iterable, abc.Iterator, abc.AsyncIterable, abc.AsyncIterator}
_SHAPES = {  # (row inputs, stream inputs, yields) → shape
    (True, False, False): "row",
    (True, False, True): "expand",
    (False, True, False): "reduce",
    (False, True, True): "stream",
    (True, True, False): "row_stream",
    (True, True, True): "expand_stream",
    (False, False, False): "value",
    (False, False, True): "source",
}
_PROFILES = (None, "io", "cpu", "gpu")


def planning_error(message: str) -> Exception:
    """The native `PlanningError` (a ValueError) carrying `message`."""
    from fieldgraph._native import PlanningError

    return PlanningError(message)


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


def _is_stream(p: inspect.Parameter) -> bool:
    return (typing.get_origin(p.annotation) or p.annotation) in _STREAMS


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
        names = {p.name: p for p in params}
        streams = tuple(stream) + tuple(p.name for p in params if _is_stream(p) and p.name not in stream)
        yields = inspect.isgeneratorfunction(target) or inspect.isasyncgenfunction(target)
        is_async = inspect.iscoroutinefunction(target) or inspect.isasyncgenfunction(target)
        owner = inspect.signature(fn).parameters if is_class else names
        for k, v in (("retries", retries), ("concurrency", concurrency)):
            if isinstance(v, bool) or not isinstance(v, int):
                raise TypeError(f"{k} is an int, not {type(v).__name__}")
        if timeout is not None and (isinstance(timeout, bool) or not isinstance(timeout, int | float)):
            raise TypeError(f"timeout is seconds as a number, not {type(timeout).__name__}")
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
            (
                resume is not None
                and getattr(owner.get(resume), "annotation", inspect.Parameter.empty)
                is inspect.Parameter.empty,
                f"resume names no annotated parameter: {resume!r}",
            ),
        ]
        for bad, why in checks:
            if bad:
                raise ValueError(f"op {name or qual}: {why}")
        self.fn, self.name, self.init, self.batch, self.by = fn, name or qual, init, batch, by
        self.id_field, self.streams, self.concurrency, self.retries = key, streams, concurrency, retries
        self.timeout, self.resume, self.profile, self.params = timeout, resume, profile, params
        self.is_class, self.yields, self.signature = is_class, yields, inspect.Signature(params)
        if "<" in qual:  # a closure, nested function or lambda may ship pickled
            _shippable(fn)
        form = ["class"] * is_class + ["expand" if yields else "row"] + [f"key={key}"] * yields
        form += [f"stream={','.join(streams)}"] * bool(streams) + [f"resume={resume}"] * (resume is not None)
        form += [f"by={by}"] * (by is not None) + [f"name={name}"] * (name is not None)  # identity (fg.ops)
        self.form = " ".join(form).encode()

    @functools.cached_property
    def walk(self) -> walker.Walk:
        """The code it reaches, walked at first use (a run or submit), so names defined below the
        op in its module are found."""
        return walker.walk(self.fn, None if self.init is None else dict(self.init))

    @property
    def entry(self) -> str:
        """`module:symbol` for the worker: what its qualname reaches, else the attribute holding it;
        then `resume=`, and for a callable no name holds or a partial or callable object (whose
        making call a bundle blanks) `pickle=`, loaded when the import by name fails."""
        module_name, qual = _named(self.fn)
        module, path = sys.modules[module_name], qual.split(".")
        reached = functools.reduce(lambda o, a: getattr(o, a, None), path, module) is self.fn
        name = qual if reached else None
        for k, v in vars(module).items():
            if name is None and (v is self or v is self.fn):
                name = k
        options = {"resume": self.resume} if self.resume else {}
        own = qual if hasattr(self.fn, "__qualname__") else None  # a partial's qual names another
        if name is None or own is None:  # the call making a partial or object is blanked in a bundle
            import cloudpickle

            options["pickle"] = base64.urlsafe_b64encode(cloudpickle.dumps(self.fn)).decode()
        query = f"?{urllib.parse.urlencode(options)}" if options else ""
        return f"{module_name}:{name or own or '<unnamed>'}{query}"

    @functools.cached_property
    def returns(self):
        """The field its return annotation declares (batched: each item's); None if untyped."""
        try:
            hint = None if self.is_class or self.yields else typing.get_type_hints(self.fn).get("return")
        except Exception:  # noqa: BLE001 (an annotation that does not resolve declares nothing)
            return None
        batched = self.batch is not None and typing.get_origin(hint) is list
        return codec.declared(typing.get_args(hint)[0] if batched else None if self.batch else hint)

    def key(self, lock: dict[str, str] | None, ranks: int = 1) -> bytes:
        """The op key with package versions from the worker lock (None: this environment); a
        stream without `by` also keys its worker's rank group size (`count`)."""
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
                v = values[name] = _record(v, name) if isinstance(v, Table) else v
                cols = []
                hashed.append((name, _template(v, name, cols)))
                tables.update((id(c._table), c._table) for c in cols)
        if len(tables) > 1:
            raise ValueError(f"{self.name}: row inputs come from one table, not {len(tables)}")
        constants = walker.value_hash(hashed)
        params = {k: v if k in self.streams else _param(v, k) for k, v in values.items()}
        shape = _SHAPES[bool(tables), streams, self.yields]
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
    """The op of `Op.entry`: `module:qualname`, then its worker options; a callable no
    module-level name holds comes pickled in `pickle=`."""
    entry, _, query = entry.partition("?")
    options = dict(urllib.parse.parse_qsl(query))
    pickled = options.pop("pickle", None)
    module, qualname = entry.split(":")
    module = codec.MAIN if module == "__main__" else module  # its body's `__main__` guard stays off
    try:
        found = functools.reduce(getattr, qualname.split("."), importlib.import_module(module))
    except AttributeError:
        if pickled is None:
            raise
        import cloudpickle

        found = cloudpickle.loads(base64.urlsafe_b64decode(pickled))
    return found if isinstance(found, Op) else op(found, **options)


def _named(fn) -> tuple[str, str]:
    """The module and qualname naming `fn`: a partial's function's, a callable object's class's."""
    while isinstance(fn, functools.partial):
        fn = fn.func
    fn = fn if hasattr(fn, "__qualname__") else type(fn)
    return fn.__module__, fn.__qualname__


def _shippable(fn) -> None:
    """Fails naming the closure variable whose value cannot be pickled to ship `fn` to workers."""
    import cloudpickle

    cells = zip(fn.__code__.co_freevars, fn.__closure__ or (), strict=True) if hasattr(fn, "__code__") else ()
    for name, cell in cells:
        try:
            cloudpickle.dumps(cell.cell_contents)
        except Exception as e:  # noqa: BLE001 (any pickling failure names the variable)
            raise TypeError(
                f"{fn.__qualname__}: closure variable {name!r} cannot be pickled to ship it to workers "
                f"({type(e).__name__}: {e}); pass it by argument or init=, or define it at module level"
            ) from None


class _ColumnKind:
    def __fg_identity__(self) -> str:
        return "column"


def _template(v, name: str, cols: list):
    """`v` with each Column replaced by a marker; Columns found go to `cols`."""
    if isinstance(v, Column):
        cols.append(v)
        return _ColumnKind()
    if isinstance(v, Table | Value):
        raise TypeError(
            f"argument {name!r}: a {type(v).__name__} may not be nested in a container or bound here"
        )
    if isinstance(v, list | tuple):
        return type(v)(_template(x, name, cols) for x in v)
    if isinstance(v, dict):
        out = {k: _template(x, name, cols) for k, x in v.items()}
        if not all(isinstance(k, str) for k in v) and _refs(out):
            raise TypeError(f"argument {name!r}: a dict holding columns has str keys only")
        return out
    return v


def _record(t: Table, name: str) -> dict:
    """A `Table.of(T)` bound per row: a dict of T's fields as its columns, which reaches the call
    as a dict whether or not the worker can import T."""
    if t._of is None or not dataclasses.is_dataclass(t._of[2]):
        raise TypeError(f"argument {name!r}: a Table binds per row only as .of(a dataclass); pass columns")
    return {f.name: t[f.name] for f in dataclasses.fields(t._of[2])}


def _refs(v) -> bool:
    """Whether a bound template holds a column marker."""
    items = v.values() if isinstance(v, dict) else v if isinstance(v, list | tuple) else ()
    return isinstance(v, _ColumnKind) or any(map(_refs, items))


@dataclasses.dataclass(frozen=True)
class Const:
    """A call-site constant: its value digest, and the codec's IPC of a one-row column (K11)."""

    hash: str
    value: str


def _param(v, name: str):
    """A bound argument as an IR template: Columns, Values and secrets stay references, lists and
    dicts holding columns stay containers, anything else becomes a `Const`."""
    if isinstance(v, Column | Value | _Secret):
        return v
    if isinstance(v, list | tuple) and _refs(_template(v, name, [])):
        return [_param(x, name) for x in v]
    if isinstance(v, dict) and _refs(_template(v, name, [])):
        return {k: _param(x, name) for k, x in v.items()}
    try:
        batch = codec.encode({name: [v]})
    except (TypeError, ValueError, OSError) as e:
        raise planning_error(f"argument {name!r}: the codec cannot encode it ({e}); no pickle") from None
    return Const(walker.value_hash(v).hex(), codec.ipc(batch).hex())
