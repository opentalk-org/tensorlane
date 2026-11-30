"""Ops, lazy references and the graph IR they bind to (crates/fg-logic `ir.rs`).

Wrapping an op validates its options and walks its code; calling it binds arguments (`**kwargs`
like named parameters), hashes the constants and returns a lazy Column, Table or Value whose shape
follows the callable's form and the bound references (definitions.md). Nothing runs here.
"""

import dataclasses
import functools
import inspect
import json
import sys
import typing
from collections import abc
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Literal

from fieldgraph import walker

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
    def __init__(self, fn, *, name, init, batch, by, key, stream, concurrency, retries, timeout, resume, profile):  # fmt: skip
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
        self.fn, self.name, self.init, self.batch, self.by, self.id_field = (
            fn,
            name or fn.__qualname__,
            init,
            batch,
            by,
            key,
        )
        self.streams, self.concurrency, self.retries, self.timeout, self.resume = (
            streams,
            concurrency,
            retries,
            timeout,
            resume,
        )
        self.params, self.is_class, self.yields, self.profile = params, is_class, yields, profile
        self.signature = inspect.Signature(params)
        self.walk = walker.walk(fn, None if init is None else dict(init))
        form = ["class"] * is_class + ["expand" if yields else "row"] + [f"key={key}"] * yields
        form += [f"stream={','.join(streams)}"] * bool(streams) + [f"resume={resume}"] * (resume is not None)
        self.form = " ".join(form).encode()

    @property
    def entry(self) -> str:
        """`module:symbol` for the worker: the module attribute holding this Op, else the function."""
        found = (k for k, v in vars(sys.modules[self.fn.__module__]).items() if v is self)
        return f"{self.fn.__module__}:{next(found, self.fn.__qualname__)}"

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
        node = _Node(self, values, walker.value_hash(hashed), _SHAPES[bool(tables), streams, self.yields])
        if self.yields:
            return Table(None, node=node)
        table = next(iter(tables.values()), None)
        return Column(table, None, node) if table is not None else Value(node)


def op(fn: Callable, *, name: str | None = None, init: Mapping[str, Any] | None = None, batch: Batch | None = None,
       by: str | None = None, key: str | None = "id", stream: Sequence[str] = (), concurrency: int = 1,
       retries: int = 3, timeout: float | None = None, resume: str | None = None,
       profile: Literal["io", "cpu", "gpu"] | None = None) -> Op:  # fmt: skip
    return Op(**locals())


def graph(fn: Callable) -> Callable:
    if not callable(fn):
        raise TypeError("fg.graph wraps a callable")

    @functools.wraps(fn)
    def run(*args, **kwargs):
        passed = [a for a in [*args, *kwargs.values()] if isinstance(a, Table)]
        before = [set(t._columns) for t in passed]
        out = fn(*args, **kwargs)
        added = [(t, set(t._columns) - b) for t, b in zip(passed, before, strict=True)]
        for t, names in added:
            for n in names:
                del t._columns[n]
        if any(names for _, names in added):
            raise ValueError(f"graph {fn.__qualname__} added columns to tables passed in: {added}")
        return out

    run._fg_graph = True
    return run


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


@dataclasses.dataclass(eq=False)
class _Node:
    op: Op
    args: dict[str, Any]
    constants: bytes
    shape: str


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
    def __init__(self, project, *, name: str | None = None, node: _Node | None = None, editable: bool = False,
                 existing: bool = False):  # fmt: skip
        self._set(_project=project, name=name, _node=node, _editable=editable, _existing=existing)
        self._set(_columns={}, _view=None)

    def __getattr__(self, column: str) -> Column:
        _dunder(column)
        return self._columns[column] if column in self._columns else Column(self, column)

    def __getitem__(self, column: str) -> Column:
        return self.__getattr__(column)

    def __setitem__(self, column: str, value: Column) -> None:
        if not isinstance(column, str) or not isinstance(value, Column):
            raise TypeError("t[name] = a Column of a row op")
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

    def __delitem__(self, column: str) -> None:
        self._columns.pop(column, None)
        self._project._rt.delete_recipe(self.name, column)

    def rename(self, old: str, new: str) -> None:
        self._project._rt.rename_column(self.name, old, new)
        if old in self._columns:
            self._columns[new] = Column(self, new, self._columns.pop(old)._node)

    def of(self, type_: type) -> "Table":
        if not isinstance(type_, type):
            raise TypeError("Table.of takes a type")
        raise NotImplementedError("Table.of arrives with typed yields in MVP 3")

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
        return Value(self._node, table=self)

    def __repr__(self) -> str:
        return f"Table({self.name})"


_NAMES = {"Column": 0, "Writer": 1, "View": 2, "Value": 3, "Rows": 4, "Actor": 5}
_TARGETS = {"Column": 0, "Table": 1, "Value": 2}
_EXEC = {"retries": 0, "timeout_ms": None, "concurrency": 1, "batch": None, "profile": None}


def _tagged(kind: str, *fields: str):
    return {kind: {"table": fields[0], "column": fields[1]}} if kind == "Column" else {kind: fields[0]}


def _json(v) -> bytes:
    return json.dumps(v, separators=(",", ":"), ensure_ascii=False).encode()


def graph_ir(targets: list, lock: dict[str, str] | None) -> bytes:
    """The canonical bytes of fg-logic's `GraphSpec` for the targets: serde_json of the nodes as
    `[name, node]` pairs and of the targets, both in the order of the Rust enums' derived `Ord`;
    parameters and dict templates by name."""
    nodes, listed = {}, set()

    def param(table: str, v) -> dict:
        """A column or value with its field path, a template holding columns, or a constant digest."""
        if isinstance(v, Column):
            return {"Column": {"column": arg(table, v), "fields": list(v._fields)}}
        if isinstance(v, Value):
            return {"Value": {"value": v._node.op.name, "fields": list(v._fields)}}
        if isinstance(v, list | tuple) and _refs(_template(v, "", [])):
            return {"List": [param(table, x) for x in v]}
        if isinstance(v, dict) and _refs(_template(v, "", [])):
            return {"Map": {k: param(table, x) for k, x in sorted(v.items())}}
        return {"Constant": {"hash": walker.value_hash(v).hex(), "value": ""}}

    def params(table: str, node: _Node) -> dict:
        return {k: param(table, v) for k, v in sorted(node.args.items())}

    def arg(table: str, c: Column) -> str:
        """The column an argument names; an unnamed one is an unstored prerequisite, named by its recipe."""
        if c._name is not None:
            return c._name
        n, ps = c._node, params(table, c._node)
        name = "_" + walker.derive(b"fg-unstored", n.op.key(lock), n.constants, _json(ps)).hex()
        column(table, name, n, "Unstored", ps)
        return name

    def column(table: str, name: str, node: _Node, store: str, ps: dict | None = None) -> None:
        o = node.op
        op = {"name": o.name, "op_key": o.key(lock).hex(), "lang": "python", "entry": o.entry, "exec": _EXEC}
        ps = params(table, node) if ps is None else ps
        nodes["Column", table, name] = {"Column": {"op": op, "params": ps, "constants": node.constants.hex(), "store": store}}  # fmt: skip

    for t in targets:
        table = t if isinstance(t, Table) else t._table
        named = table._columns.items() if isinstance(t, Table) else [(t._name, table._columns[t._name])]
        for name, c in named:
            column(table.name, name, c._node, "Stored")
        if isinstance(t, Table) and table._view is not None:
            nodes["View", table.name] = {"View": {"sql": table._view, "params": _json(table._params).decode()}}  # fmt: skip
        listed.add(("Table", table.name) if isinstance(t, Table) else ("Column", table.name, t._name))
    pairs = [[_tagged(*n), nodes[n]] for n in sorted(nodes, key=lambda n: (_NAMES[n[0]], *n[1:]))]
    order = sorted(listed, key=lambda n: (_TARGETS[n[0]], *n[1:]))
    return _json({"nodes": pairs, "targets": [_tagged(*n) for n in order]})
