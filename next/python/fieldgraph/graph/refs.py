"""Refs: the lazy handles the API returns (`Table`, `Column`, `Value`) and the nodes behind
them. Defining refs runs nothing; `p.run` sends the nodes they reach."""

from __future__ import annotations

import itertools
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from fieldgraph.graph.ops import Op
    from fieldgraph.project import Project

_ids = itertools.count(1)


def new_id() -> str:
    return f"n{next(_ids)}"


class Node:
    """A node of the graph: an op call site, a SQL view, an `of` selection or a graph."""

    def __init__(self, kind: str):
        self.id = new_id()
        self.kind = kind
        _capture(self)


class CallNode(Node):
    def __init__(
        self,
        op: Op,
        shape: str,
        args: list[tuple[str, Any]],
        consts: dict[str, Any],
        row_table: Table | None,
        hashes: dict[str, str],
        fixed_base: str | None = None,
    ):
        super().__init__("call")
        self.op = op
        self.shape = shape
        self.args = args
        self.consts = consts
        self.row_table = row_table
        # The plain arguments' hashes in the client's env.
        self.hashes = hashes
        self.fixed_base = fixed_base

    # Keys are computed when read: the op's env (its worker's) may be set after the call.
    def key_rest_for(self, envs: Mapping[str, str | None] | None = None) -> str | None:
        return None if self.fixed_base is not None else self.op._key_rest(self, envs)

    def key_base_for(self, envs: Mapping[str, str | None] | None = None) -> str:
        if self.fixed_base is not None:
            return self.fixed_base
        from fieldgraph.cache.keys import blake3_hex

        env = envs.get(self.op.name, self.op._env) if envs is not None else self.op._env
        return blake3_hex(f"call|{self.op._op_key_for(env)}|{self.key_rest_for(envs)}".encode())

    @property
    def key_rest(self) -> str | None:
        """What key_base hashes after the op key: a run that keeps an op's earlier code
        (keep=) keys its cells with that code's key instead."""
        return self.key_rest_for()

    @property
    def key_base(self) -> str:
        return self.key_base_for()


class ViewNode(Node):
    def __init__(self, sql: str, params: Mapping[str, Any], store: bool, inputs: list[str]):
        super().__init__("view")
        self.sql = sql
        self.params = dict(params)
        self.store = store
        self.inputs = inputs


class OfNode(Node):
    def __init__(self, base: Table, type_name: str, fields: list[str] | None, schema: str | None):
        super().__init__("of")
        self.base = base
        self.type_name = type_name
        self.fields = fields
        # The columns the type's annotations declare (`codec.declared_schema`).
        self.schema = schema


class GraphNode(Node):
    def __init__(
        self,
        name: str,
        inner: list[Node],
        key: str,
        doc: str | None = None,
        tables: list[Table] | None = None,
    ):
        super().__init__("graph")
        self.name = name
        self.inner = inner
        self.key = key
        self.doc = doc
        # Tables created inside: editable ones and those with copying writers are steps too.
        self.tables = tables or []
        for n in inner:
            _graph_index.setdefault(n.id, []).append(self)


_graph_index: dict[str, list[GraphNode]] = {}


def graphs_containing(node: Node) -> list[GraphNode]:
    return _graph_index.get(node.id, [])


_captures: list[list[Node | Table]] = []


def _capture(node: Node | Table) -> None:
    for c in _captures:
        c.append(node)


class capture:
    """Collect the nodes created inside a `with` block (an `@fg.graph` call)."""

    def __enter__(self) -> list[Node | Table]:
        self.nodes: list[Node | Table] = []
        _captures.append(self.nodes)
        return self.nodes

    def __exit__(self, *exc: object) -> None:
        # By identity: a nested graph's list holds the same nodes as its caller's so far.
        _captures[:] = [c for c in _captures if c is not self.nodes]


class Column:
    """A typed column of some table. Attribute access selects struct fields."""

    def __init__(self, table: Table, name: str, node: CallNode | None = None, fields: tuple[str, ...] = ()):
        object.__setattr__(self, "_table", table)
        object.__setattr__(self, "_name", name)
        object.__setattr__(self, "_node", node)
        object.__setattr__(self, "_fields", fields)

    def __getattr__(self, field: str) -> Column:
        if field.startswith("__"):
            raise AttributeError(field)
        return Column(self._table, self._name, self._node, (*self._fields, field))

    def __repr__(self) -> str:
        path = ".".join((self._name, *self._fields))
        return f"Column({self._table.name or '<unnamed>'}.{path})"

    def __bool__(self) -> bool:
        raise TypeError("a Column is a lazy reference; use p.sql or p.get to read values")


class Value:
    """A single lazy value: a 1-row table (N→1 output, a call result)."""

    def __init__(self, node: Node, fields: tuple[str, ...] = (), table: Table | None = None):
        object.__setattr__(self, "_node", node)
        object.__setattr__(self, "_fields", fields)
        object.__setattr__(self, "_table", table)

    def __getattr__(self, field: str) -> Value:
        if field.startswith("__"):
            raise AttributeError(field)
        return Value(self._node, (*self._fields, field), self._table)

    def __fg_identity__(self) -> str:
        return f"value:{getattr(self._node, 'key_base', self._node.id)}:{'.'.join(self._fields)}"

    def __repr__(self) -> str:
        return f"Value({self._node.id}{''.join('.' + f for f in self._fields)})"

    def __bool__(self) -> bool:
        raise TypeError("a Value is a lazy reference; use p.get to read it")


class Table:
    """An ordered, versioned table. Every row has _id and a position (_pos)."""

    def __init__(
        self,
        project: Project,
        *,
        name: str | None = None,
        node: Node | None = None,
        editable: bool = False,
        existing: bool = False,
    ):
        object.__setattr__(self, "_project", project)
        object.__setattr__(self, "_name", name)
        # Its name was given by a run, from its call site (`anonymous_name`).
        object.__setattr__(self, "_anonymous", False)
        object.__setattr__(self, "_node", node)
        object.__setattr__(self, "_editable", editable)
        object.__setattr__(self, "_existing", existing)
        object.__setattr__(self, "_columns", {})
        object.__setattr__(self, "_hidden", {})
        object.__setattr__(self, "_index", [])
        object.__setattr__(self, "_doc", None)
        # `disk_cache=` of the p.table / p.view naming it: machines keep its files and blobs.
        object.__setattr__(self, "_disk_cache", False)
        if editable:
            _capture(self)
        # `store=` of the p.table / p.view naming it: where it is kept (a URI) or whether.
        object.__setattr__(self, "_store", None)
        # A table filled with `p.table(name, X)`: writer name → Writer; None for every other.
        object.__setattr__(self, "_writers", None)
        # An op's output that writes into a named table: that table, which it stands for.
        object.__setattr__(self, "_writes_into", None)

    @property
    def name(self) -> str | None:
        return self._name

    def __getattr__(self, column: str) -> Column:
        if column.startswith("__"):
            raise AttributeError(column)
        return self[column]

    def __getitem__(self, column: str) -> Column:
        if not isinstance(column, str):
            raise TypeError("column names are strings")
        if self._writes_into is not None:
            return self._writes_into[column]
        return Column(self, column, self._columns.get(column))

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("use t['column'] = op(...) to name a computed column")

    def __setitem__(self, column: str, value: Column) -> None:
        """Name a computed column (a persistent recipe on this table)."""
        if self._writes_into is not None:
            self._writes_into[column] = value
            return
        if not isinstance(value, Column) or value._node is None or value._fields:
            raise TypeError("t[name] = … takes the Column returned by calling a 1→1 op")
        if value._table is not self:
            raise ValueError(f"that column is computed on table {value._table.name!r}, not {self.name!r}")
        if column.startswith("_"):
            raise ValueError("column names starting with '_' are reserved for system columns")
        node = value._node
        for name, n in list(self._columns.items()):
            if n is node and name != column:
                raise ValueError(f"this column is already named {name!r}")
        self._hidden.pop(node.id, None)
        self._columns[column] = node

    def __delitem__(self, column: str) -> None:
        """Remove a computed column's recipe (cached values stay until GC), or drop an input column on an editable table."""
        if column not in self._columns and self.name is None:
            raise KeyError(column)
        self._columns.pop(column, None)
        if self.name is not None:
            self._project._runtime.delete_recipe(self.name, column)
            self._project._recipes.pop(self.name, None)

    def rename(self, old: str, new: str) -> None:
        """Rename a column in place (metadata-only; cached values stay valid)."""
        if self.name is None:
            raise TypeError("only named tables can rename columns")
        self._project._runtime.rename_column(self.name, old, new)
        if old in self._columns:
            self._columns[new] = self._columns.pop(old)
        self._project._recipes.pop(self.name, None)

    def of(self, type_: type) -> Table:
        """Yields of exactly this type (not its subclasses); its fields (dict: keys) become columns."""
        import dataclasses

        from fieldgraph.tables.codec import class_name, declared_schema

        if not isinstance(type_, type):
            raise TypeError("of() takes a type")
        if type_ is dict:
            name, fields = "dict", None
        else:
            name = class_name(type_)
            fields = [f.name for f in dataclasses.fields(type_)] if dataclasses.is_dataclass(type_) else None
        return Table(self._project, node=OfNode(self, name, fields, declared_schema(type_)))

    def _require_editable(self) -> str:
        if not self._editable or self.name is None:
            raise TypeError("only editable tables (p.table with literal rows or None) can be edited")
        return self.name

    def append(self, rows: Iterable[Mapping | Any]) -> None:
        self._project._append(self._require_editable(), rows)

    def update(self, row_id: str, **values: Any) -> None:
        self._project._update(self._require_editable(), row_id, values)

    def delete(self, row_id: str) -> None:
        self._project._delete(self._require_editable(), row_id)

    @property
    def result(self) -> Value:
        """Return value of the one generator call that produced this table."""
        node = self._node
        if self._writers is not None and len(self._writers) == 1:
            [w] = self._writers.values()
            node = w.node
        if not isinstance(node, CallNode) or node.shape not in ("source", "stream"):
            raise TypeError(".result exists only on a table produced by one generator call")
        if node.op._by is not None:
            raise TypeError(
                f"op {node.op.name!r} runs by={node.op._by!r}: one call per process, so no single .result"
            )
        return Value(node, table=self)

    def __repr__(self) -> str:
        return f"Table({self.name or '<unnamed>'})"

    def __bool__(self) -> bool:
        return True


class Writer:
    """One writer of a table filled with `p.table(name, X)`: the node yielding its rows, or
    the table whose rows it copies (with `column` as `value`, for a writer that is a column)."""

    def __init__(
        self, node: CallNode | OfNode | None = None, table: Table | None = None, column: Column | None = None
    ):
        self.node = node
        self.table = table
        self.column = column

    def call(self) -> CallNode | None:
        """The call whose yields are its rows."""
        node = self.node.base._node if isinstance(self.node, OfNode) else self.node
        return node if isinstance(node, CallNode) else None

    def declared(self) -> str | None:
        """The row type its rows declare (hex Arrow IPC schema), if any."""
        if isinstance(self.node, OfNode):
            return self.node.schema
        return self.node.op._yield_schema if isinstance(self.node, CallNode) else None
