"""The lazy references an op call returns (definitions.md): `Column`, `Value` and `Table`, each
over the `_Node` of the call that makes it, and the `fg.graph` calls (`Group`) that wired them.
Assigning, renaming or deleting a column changes only this handle; `ir.py` turns them into IR.
"""

import dataclasses
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any

from fieldgraph import codec

if TYPE_CHECKING:
    from fieldgraph.bind import Op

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


@dataclasses.dataclass(eq=False)
class _Node:
    op: "Op"
    args: dict[str, Any]
    constants: bytes
    shape: str
    params: dict[str, Any]
    cost: "Column | None" = None
    groups: tuple[Group, ...] = ()


def _reads(node: "_Node | None", table, column: str) -> bool:
    """Whether `node` reads `table`'s column `column`, itself or through unnamed prerequisites."""
    stack = [] if node is None else list(node.args.values())
    while stack:
        v = stack.pop()
        if isinstance(v, list | tuple | dict):
            stack.extend(v.values() if isinstance(v, dict) else v)
        elif isinstance(v, Column) and v._table is table and v._name == column:
            return True
        elif isinstance(v, Column) and v._name is None and v._node is not None:
            stack.extend(v._node.args.values())
    return False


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
        self._set(_groups=_wired(self), _dest=None)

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
        if _reads(value._node, self, column):
            raise ValueError(f"{column!r}: a column cannot be computed from itself")
        if (
            not column
            or column.startswith("_")
            or value._fields
            or value._node is None
            or value._table is not self
            or named
        ):
            raise ValueError(
                f"{column!r}: name a direct row-op Column of this table, once, without a leading _"
            )
        from fieldgraph import ir

        self._columns[column] = Column(self, column, value._node)
        try:  # refused now, as a table op is (a missing input), never first at run
            self._project._rt.check(ir.source(self._columns[column])[2])
        except BaseException:
            del self._columns[column]
            raise
        _wired((self, column))

    def __delitem__(self, column: str) -> None:
        self._change()
        local = self._columns.pop(column, None)
        try:
            self._project._rt.delete_recipe(self.name, column)
        except KeyError:
            if local is None:  # a definition never sent is undone here alone
                raise

    def rename(self, old: str, new: str) -> None:
        self._change()
        self._project._rt.rename_column(self.name, old, new)
        if old in self._columns:
            self._columns[new] = Column(self, new, self._columns.pop(old)._node)

    def of(self, type_: type) -> "Table":
        if not isinstance(type_, type):
            raise TypeError(f"Table.of takes a type_, not {type(type_).__name__}")
        from fieldgraph import ir

        (t := Table(self._project))._set(_of=(self, codec.type_tag(type_), type_))
        t._set(name=ir.source(t)[0])  # its view's derived name, which SQL reads (K13)
        return t

    def append(self, rows) -> None:
        if not isinstance(rows, Iterable):
            raise TypeError(f"append takes rows, an iterable of rows, not {type(rows).__name__}")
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
