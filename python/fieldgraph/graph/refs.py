"""Refs: the lazy handles the API returns (`Table`, `Column`, `Value`) and the nodes behind
them. Defining refs runs nothing; `p.run` sends the nodes they reach."""

from __future__ import annotations

import itertools
import re
from collections.abc import Iterable, Iterator, Mapping, MutableMapping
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
        key_base: str,
    ):
        super().__init__("call")
        self.op = op
        self.shape = shape
        self.args = args
        self.consts = consts
        self.row_table = row_table
        self.key_base = key_base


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
        # Tables created inside: those given sources are steps of the graph too.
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
        object.__setattr__(self, "_node", node)
        object.__setattr__(self, "_editable", editable)
        object.__setattr__(self, "_existing", existing)
        object.__setattr__(self, "_columns", {})
        object.__setattr__(self, "_hidden", {})
        object.__setattr__(self, "_filled_by", None)
        object.__setattr__(self, "_index", [])
        object.__setattr__(self, "_doc", None)
        # `disk_cache=` of the p.table / p.view naming it: machines keep its files and blobs.
        object.__setattr__(self, "_disk_cache", False)
        if editable:
            _capture(self)
        # p.table(name, op(t.x)): its `value` column, run whenever the table is.
        object.__setattr__(self, "_value", None)
        # `store=` of the p.table / p.view naming it: where it is kept (a URI) or whether.
        object.__setattr__(self, "_store", None)
        # A table with sources (`t.sources`); None for every other table.
        object.__setattr__(self, "_sources", None)
        # The table this one holds the rows of a source for, when only that names it.
        object.__setattr__(self, "_source_of", None)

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
        return Column(self, column, self._columns.get(column))

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("use t['column'] = op(...) to name a computed column")

    def __setitem__(self, column: str, value: Column) -> None:
        """Name a computed column (a persistent recipe on this table)."""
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
        """Remove a column's recipe; cached values stay until GC."""
        if column not in self._columns and self.name is None:
            raise KeyError(column)
        self._columns.pop(column, None)
        if self.name is not None:
            self._project._runtime.delete_recipe(self.name, column)

    @property
    def sources(self) -> Sources:
        """Tables whose rows are rows of this one (docs/design.md 3.3)."""
        if self._sources is None:
            if not self._editable or self.name is None:
                raise TypeError(
                    "only a table named by p.table(name) without a source takes sources; "
                    f"{self!r} has its rows from its definition"
                )
            object.__setattr__(self, "_sources", Sources(self))
        return self._sources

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


_SOURCE_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]*")


def _declared(t: Table) -> str | None:
    """The row type a source's op declares (hex Arrow IPC schema), if any."""
    node = t._node
    if isinstance(node, OfNode):
        return node.schema
    if isinstance(node, CallNode):
        return node.op._yield_schema
    return None


class Sources(MutableMapping[str, Table]):
    """The sources of a table (`t.sources`): name → the table, view or op output whose rows
    are rows of it, with `_id` "name:<_id>" and `_source` the name. Each is its own
    definition: assigning a name replaces that source only, and `del` removes it with its
    rows."""

    def __init__(self, table: Table):
        self._table = table
        # The sources this script defines, in the order it defined them.
        self._defined: dict[str, Table] = {}

    def _stored(self) -> dict[str, str]:
        if self._table._editable:
            return {}
        return dict(self._table._project._runtime.sources(self._table.name))

    def __getitem__(self, name: str) -> Table:
        if name in self._defined:
            return self._defined[name]
        stored = self._stored()
        if name not in stored:
            raise KeyError(name)
        project = self._table._project
        return project._tables.get(stored[name]) or Table(project, name=stored[name], existing=True)

    def __setitem__(self, name: str, source: Table) -> None:
        table = self._table
        if not isinstance(name, str) or not _SOURCE_NAME.fullmatch(name):
            raise ValueError(
                f"{table.name}.sources[{name!r}]: a source name is letters, digits, '_' and '-', "
                "not starting with '_' or '-'"
            )
        if not isinstance(source, Table):
            raise TypeError(
                f"{table.name}.sources[{name!r}] = … takes a Table: a table, a view or an op's output"
            )
        if source is table or _reaches(source, table):
            raise ValueError(f"{table.name}.sources[{name!r}]: that table has {table.name} among its sources")
        declared = _declared(source)
        if declared is not None:
            for other, t in self._defined.items():
                theirs = _declared(t)
                if other == name or theirs is None:
                    continue
                from fieldgraph import _native

                conflict = _native.type_conflict(theirs, declared)
                if conflict is not None:
                    column, a, b = conflict
                    raise TypeError(
                        f"{table.name}: column {column} is {a} in source {other!r} and {b} in source {name!r}"
                    )
        if table._editable:
            found = table._project.sql(f'SELECT count(*) AS n FROM "{table.name}"').to_pylist()
            if found and found[0]["n"]:
                raise ValueError(
                    f"{table.name}.sources[{name!r}]: {table.name} is an editable table with rows; "
                    f"make them a source of their own (p.table('{table.name}_rows', rows))"
                )
            object.__setattr__(table, "_editable", False)
        if source.name is None:
            object.__setattr__(source, "_name", f"_{table.name}~{name}")
            object.__setattr__(source, "_source_of", table.name)
        self._defined[name] = source

    def __delitem__(self, name: str) -> None:
        defined = self._defined.pop(name, None)
        if name in self._stored():
            self._table._project._runtime.delete_source(self._table.name, name)
        elif defined is None:
            raise KeyError(f"{self._table.name} has no source {name!r}")

    def __iter__(self) -> Iterator[str]:
        stored = self._stored()
        yield from stored
        yield from (n for n in self._defined if n not in stored)

    def __len__(self) -> int:
        return len(set(self._stored()) | set(self._defined))

    def __repr__(self) -> str:
        return f"Sources({self._table.name}: {', '.join(self)})"


def _reaches(t: Table, target: Table) -> bool:
    """Whether `target` is among `t`'s sources, at any depth."""
    if t._sources is None:
        return False
    return any(s is target or _reaches(s, target) for s in t._sources._defined.values())
