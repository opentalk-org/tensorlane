"""Ops and the lazy references calling them returns (definitions.md); `ir.py` turns them into IR.

Wrapping an op validates its options and walks its code; calling it binds arguments (`**kwargs`
like named parameters), hashes and encodes the constants and returns a lazy Column, Table or
Value whose shape follows the callable's form and the bound references. Nothing runs here.
"""

import dataclasses
import functools
import inspect
import sys
import typing
import urllib.parse
from collections import abc
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Literal

from fieldgraph import codec, walker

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
WIRING: list["Group"] = []  # the `fg.graph` calls running now, outermost first


@dataclasses.dataclass(eq=False)
class Group:
    """One `fg.graph` call: the tables, `(table, column)` assignments and values its wiring defined."""

    name: str
    members: list = dataclasses.field(default_factory=list)


def _wired(member) -> tuple["Group", ...]:
    for g in WIRING:
        g.members.append(member)
    return tuple(WIRING)


def planning_error(message: str) -> Exception:
    """The native `PlanningError` (a ValueError) carrying `message`."""
    from fieldgraph._native import PlanningError

    return PlanningError(message)


class Batch:
    def __init__(self, *, max_items: int = 32, max_cost=None, cost=None, max_wait_ms: int = 50) -> None:
        if not isinstance(max_items, int) or (
            cost is not None and not (isinstance(cost, str) or callable(cost))
        ):
            raise TypeError("max_items is an int; cost is a column name or a callable")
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
        if not callable(fn) or (name is not None and not isinstance(name, str)):
            raise TypeError("fg.op wraps a callable; name is a str")
        if isinstance(stream, str) or (batch is not None and not isinstance(batch, Batch)):
            raise TypeError("stream is a sequence of names, not a str; batch is a fg.Batch")
        is_class = isinstance(fn, type)
        target = fn.__call__ if is_class else fn
        params = list(inspect.signature(target).parameters.values())[is_class:]
        if any(p.kind is p.VAR_POSITIONAL for p in params):
            raise TypeError(f"{fn.__qualname__}: *args parameters are unsupported")
        names = {p.name: p for p in params}
        streams = tuple(stream) + tuple(p.name for p in params if _is_stream(p) and p.name not in stream)
        yields = inspect.isgeneratorfunction(target) or inspect.isasyncgenfunction(target)
        is_async = inspect.iscoroutinefunction(target) or inspect.isasyncgenfunction(target)
        owner = inspect.signature(fn).parameters if is_class else names
        checks = [
            (init is not None and not is_class, "init is for classes only"),
            (batch is not None and (yields or bool(streams)), "batch rules out yield and stream parameters"),
            (by is not None and not streams, "by needs a stream parameter"),
            (key != "id" and not yields, "key is for generators only"),
            (any(s not in names for s in stream), f"stream names unknown parameters: {stream}"),
            (concurrency < 1 or (concurrency > 1 and not is_async), "concurrency >= 1; above 1 needs async"),
            (retries < 1, "retries >= 1"),
            (timeout is not None and timeout <= 0, "timeout > 0"),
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
                raise ValueError(f"op {name or fn.__qualname__}: {why}")
        self.fn, self.name, self.init, self.batch, self.by = fn, name or fn.__qualname__, init, batch, by
        self.id_field, self.streams, self.concurrency, self.retries = key, streams, concurrency, retries
        self.timeout, self.resume, self.profile, self.params = timeout, resume, profile, params
        self.is_class, self.yields, self.signature = is_class, yields, inspect.Signature(params)
        self.walk = walker.walk(fn, None if init is None else dict(init))
        form = ["class"] * is_class + ["expand" if yields else "row"] + [f"key={key}"] * yields
        form += [f"stream={','.join(streams)}"] * bool(streams) + [f"resume={resume}"] * (resume is not None)
        form += [f"by={by}"] * (by is not None)
        self.form = " ".join(form).encode()

    @property
    def entry(self) -> str:
        """`module:symbol` for the worker: what its qualname reaches (a script's bundle blanks the
        calls that make Ops), else the attribute holding this Op; then `?resume=`, the one option
        the worker needs that the call does not carry."""
        module, path = sys.modules[self.fn.__module__], self.fn.__qualname__.split(".")
        reached = functools.reduce(lambda o, a: getattr(o, a, None), path, module) is self.fn
        name = (
            self.fn.__qualname__
            if reached
            else next((k for k, v in vars(module).items() if v is self), path[-1])
        )
        options = f"?{urllib.parse.urlencode({'resume': self.resume})}" if self.resume else ""
        return f"{self.fn.__module__}:{name}{options}"

    @functools.cached_property
    def returns(self):
        """The field its return annotation declares (batched: each item's); None if untyped."""
        try:
            hint = None if self.is_class or self.yields else typing.get_type_hints(self.fn).get("return")
        except Exception:  # noqa: BLE001 (an annotation that does not resolve declares nothing)
            return None
        batched = self.batch is not None and typing.get_origin(hint) is list
        return codec.declared(typing.get_args(hint)[0] if batched else None if self.batch else hint)

    def key(self, lock: dict[str, str] | None) -> bytes:
        """The op key with package versions from the worker lock (None: this environment)."""
        return walker.op_key(self.walk.code, walker.lock_bytes(self.walk.packages, lock), self.form)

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
                cols = []
                hashed.append((name, _template(v, name, cols)))
                tables.update((id(c._table), c._table) for c in cols)
        if len(tables) > 1:
            raise ValueError(f"{self.name}: row inputs come from one table, not {len(tables)}")
        constants = walker.value_hash(hashed)
        params = {k: v if k in self.streams else _param(v, k) for k, v in values.items()}
        node = _Node(
            self, values, constants, _SHAPES[bool(tables), streams, self.yields], params, None, tuple(WIRING)
        )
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


@dataclasses.dataclass(eq=False)
class _Node:
    op: Op
    args: dict[str, Any]
    constants: bytes
    shape: str
    params: dict[str, Any]
    cost: "Column | None" = None
    groups: tuple[Group, ...] = ()


def _dunder(name: str) -> None:
    if name.startswith("__") and name.endswith("__"):
        raise AttributeError(name)


class _Ref:
    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError(f"{type(self).__name__} references are read-only")

    def _set(self, **attrs) -> None:
        for k, v in attrs.items():
            object.__setattr__(self, k, v)


class Column(_Ref):
    def __init__(self, table, name: str | None, node: _Node | None = None, fields: tuple[str, ...] = ()):
        self._set(_table=table, _name=name, _node=node, _fields=fields)

    def __getattr__(self, field: str) -> "Column":
        _dunder(field)
        return Column(self._table, self._name, self._node, (*self._fields, field))

    def __bool__(self) -> bool:
        raise TypeError("a Column is lazy; read it with p.sql or p.get")

    def __repr__(self) -> str:
        return f"Column({getattr(self._table, 'name', None)}.{'.'.join([self._name or '?', *self._fields])})"


class Value(_Ref):
    def __init__(self, node: _Node, fields: tuple[str, ...] = (), table=None):
        self._set(_node=node, _fields=fields, _table=table)

    def __getattr__(self, field: str) -> "Value":
        _dunder(field)
        return Value(self._node, (*self._fields, field), self._table)

    def __bool__(self) -> bool:
        raise TypeError("a Value is lazy; read it with p.get")

    def __fg_identity__(self) -> str:
        return f"value:{self._node.op.name}:{self._node.constants.hex()}:{'.'.join(self._fields)}"

    def __repr__(self) -> str:
        return f"Value({self._node.op.name})"


class Table(_Ref):
    def __init__(
        self,
        project,
        *,
        name: str | None = None,
        node: _Node | None = None,
        editable: bool = False,
        existing: bool = False,
        over: "Table | None" = None,
    ):
        self._set(_project=project, name=name, _node=node, _editable=editable, _existing=existing)
        self._set(_columns={}, _view=None, _params={}, _over=over, _writers={}, _of=None, _frozen=None)
        self._set(_groups=_wired(self))

    def _change(self) -> None:
        if self._frozen:
            raise ValueError(
                f"graph {self._frozen} cannot add, replace or delete columns of {self!r}, an input"
            )

    def __getattr__(self, column: str) -> Column:
        _dunder(column)
        return self._columns[column] if column in self._columns else Column(self, column)

    def __getitem__(self, column: str) -> Column:
        return self.__getattr__(column)

    def __setitem__(self, column: str, value: Column) -> None:
        if not isinstance(column, str) or not isinstance(value, Column):
            raise TypeError("t[name] = a Column of a row op")
        self._change()
        named = any(c._node is value._node for c in self._columns.values())
        if (
            column.startswith("_")
            or value._fields
            or value._node is None
            or value._table is not self
            or named
        ):
            raise ValueError(
                f"{column!r}: name a direct row-op Column of this table, once, without a leading _"
            )
        self._columns[column] = Column(self, column, value._node)
        _wired((self, column))

    def __delitem__(self, column: str) -> None:
        self._change()
        self._columns.pop(column, None)
        self._project._rt.delete_recipe(self.name, column)

    def rename(self, old: str, new: str) -> None:
        self._change()
        self._project._rt.rename_column(self.name, old, new)
        if old in self._columns:
            self._columns[new] = Column(self, new, self._columns.pop(old)._node)

    def of(self, type_: type) -> "Table":
        if not isinstance(type_, type):
            raise TypeError("Table.of takes a type")
        t = Table(self._project)
        t._set(_of=(self, codec.type_tag(type_)))
        return t

    def append(self, rows) -> None:
        self._project._edit("append", self, list(rows))

    def update(self, row_id: str, **values: Any) -> None:
        if not values:
            raise ValueError("update needs at least one value")
        self._project._edit("update", self, row_id, values)

    def delete(self, row_id: str) -> None:
        self._project._edit("delete", self, row_id)

    @property
    def result(self) -> Value:
        sources = [s for s, _ in self._writers.values() if isinstance(s, Table)]
        node = self._node or (sources[0]._node if len(sources) == 1 == len(self._writers) else None)
        if node is None or node.shape not in ("source", "stream") or node.op.by is not None:
            raise ValueError(
                f"{self!r}.result: only one source or stream call (no expansion, no by=) returns"
            )
        return Value(node, table=self if self._node is not None else sources[0])

    def __repr__(self) -> str:
        return f"Table({self.name})"
