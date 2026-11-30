"""The canonical bytes of fg-logic's `GraphSpec` (crates/fg-logic `ir.rs`) for bound references.

serde_json of the nodes as `[name, node]` pairs and of the targets, both in the order of the Rust
enums' derived `Ord`; parameters, dict templates and struct fields in serde's order. Only targets
and what has no name of its own enter: unstored prerequisites (named by their recipe), unnamed
op-output tables (`Rows`, named by their call site) and `Table.of` views. Other producers are
read, not run.
"""

import json

from fieldgraph import walker
from fieldgraph.bind import Column, Const, Op, Table, Value, _Node, _param, _Secret

_NAMES = {"Column": 0, "Writer": 1, "View": 2, "Value": 3, "Rows": 4, "Actor": 5}
_TARGETS = {"Column": 0, "Table": 1, "Value": 2}


def _json(v) -> bytes:
    return json.dumps(v, separators=(",", ":"), ensure_ascii=False).encode()


def _tagged(kind: str, *fields: str):
    if kind == "Column":
        return {kind: {"table": fields[0], "column": fields[1]}}
    return {kind: {"table": fields[0], "source": fields[1]}} if kind == "Writer" else {kind: fields[0]}


def exec_spec(o: Op, cost: str | None) -> dict:
    """`Exec`: how the op runs, never keyed. A callable cost is an unstored column (K12)."""
    b = o.batch
    batch = b and {"max_items": b.max_items, "max_cost": None if b.max_cost is None else float(b.max_cost),
                   "cost": cost if callable(b.cost) else b.cost, "max_wait_ms": b.max_wait_ms}  # fmt: skip
    timeout = None if o.timeout is None else round(o.timeout * 1000)
    return {"retries": o.retries, "timeout_ms": timeout, "concurrency": o.concurrency, "batch": batch,
            "profile": o.profile}  # fmt: skip


class _Graph:
    def __init__(self, lock: dict[str, str] | None):
        self.lock, self.nodes, self.targets = lock, {}, set()

    def op(self, node: _Node, cost: str | None = None) -> dict:
        o = node.op
        return {"name": o.name, "op_key": o.key(self.lock).hex(), "lang": "python", "entry": o.entry,
                "exec": exec_spec(o, cost)}  # fmt: skip

    def param(self, table: str | None, v, keyed: bool = False) -> dict:
        """A bound argument: a column or value with its field path, a result, a secret, a template
        holding columns, or a constant (`keyed`: its digest only, as names hash it)."""
        if isinstance(v, Column):
            return {"Column": {"column": self.column(table, v), "fields": list(v._fields)}}
        if isinstance(v, Value) and v._table is not None:
            return {"Result": {"table": self.table(v._table), "fields": list(v._fields)}}
        if isinstance(v, Value):
            return {"Value": {"value": v._node.op.name, "fields": list(v._fields)}}
        if isinstance(v, _Secret):
            return {"Secret": v.name}
        if isinstance(v, Const):
            return {"Constant": {"hash": v.hash} if keyed else {"hash": v.hash, "value": v.value}}
        if isinstance(v, list):
            return {"List": [self.param(table, x, keyed) for x in v]}
        return {"Map": {k: self.param(table, x, keyed) for k, x in sorted(v.items())}}

    def stream(self, v: Table | Column) -> dict:
        if isinstance(v, Table):
            return {"Stream": {"table": self.table(v), "column": None, "fields": []}}
        table = self.table(v._table)
        return {"Stream": {"table": table, "column": self.column(table, v), "fields": list(v._fields)}}

    def params(self, table: str | None, node: _Node, keyed: bool = False) -> dict:
        streams = node.op.streams
        return {k: self.stream(v) if k in streams else self.param(table, v, keyed)
                for k, v in sorted(node.params.items()) if not (k in streams and v is None)}  # fmt: skip

    def derived(self, tag: bytes, node: _Node, table: str | None) -> str:
        """The name of an unnamed node, with constants by digest only (K11). An unstored column is
        its recipe (op key); an op-output table is its call site (input table, op name and
        arguments), so a code edit continues the same chain."""
        keyed = _json(self.params(table, node, keyed=True))
        who = node.op.key(self.lock) if tag == b"fg-unstored" else f"{table or ''}\0{node.op.name}".encode()
        return "_" + walker.derive(tag, who, node.constants, keyed).hex()

    def column(self, table: str, c: Column) -> str:
        """The column an argument names; an unnamed one is an unstored prerequisite."""
        if c._name is not None:
            return c._name
        name = self.derived(b"fg-unstored", c._node, table)
        self.add_column(table, name, c._node, "Unstored")
        return name

    def add_column(self, table: str, name: str, node: _Node, store: str) -> None:
        cost = None if node.cost is None else self.column(table, node.cost)
        body = {"op": self.op(node, cost), "params": self.params(table, node),
                "constants": node.constants.hex(), "store": store}  # fmt: skip
        self.nodes["Column", table, name] = {"Column": body}

    def table(self, t: Table) -> str:
        """A table's name; an unnamed op output or `Table.of` view enters under a derived one."""
        if t.name is not None:
            return t.name
        if t._of is not None:
            src, tag = self.table(t._of[0]), t._of[1]
            name = "_" + walker.derive(b"fg-of", src.encode(), tag.encode()).hex()
            sql = f"SELECT * FROM {src} WHERE __fg_type = '{tag}'"  # K13
            self.nodes["View", name] = {"View": {"sql": sql, "params": "{}"}}
            return name
        node, over = t._node, t._over and self.table(t._over)
        name = self.derived(b"fg-rows", node, over)
        body = {"op": self.op(node), "params": self.params(over, node), "constants": node.constants.hex(),
                "over": over, "id_field": node.op.id_field or "", "by": node.op.by}  # fmt: skip
        self.nodes["Rows", name] = {"Rows": body}
        return name

    def target(self, t: Column | Table | Value) -> None:
        if isinstance(t, Value) and t._table is None:
            node = t._node
            body = {"op": self.op(node), "params": self.params(None, node), "constants": node.constants.hex()}
            self.nodes["Value", node.op.name] = {"Value": body}
            self.targets.add(("Value", node.op.name))
            return
        if isinstance(t, Column):
            table = self.table(t._table)
            self.add_column(table, t._name, t._table._columns[t._name]._node, "Stored")
            self.targets.add(("Column", table, t._name))
            return
        t = t if isinstance(t, Table) else t._table
        name = self.table(t)
        for column, c in t._columns.items():
            self.add_column(name, column, c._node, "Stored")
        if t._view is not None:
            self.nodes["View", name] = {"View": {"sql": t._view, "params": _json(t._params).decode()}}
        for source, (ref, column) in t._writers.items():
            self.table(ref) if isinstance(ref, Table) else self.column(self.table(ref._table), ref)
            self.nodes["Writer", name, source] = {"Writer": {"column": column}}
        self.targets.add(("Table", name))

    def encode(self) -> bytes:
        pairs = [[_tagged(*n), self.nodes[n]] for n in sorted(self.nodes, key=lambda n: (_NAMES[n[0]], *n[1:]))]  # fmt: skip
        order = sorted(self.targets, key=lambda n: (_TARGETS[n[0]], *n[1:]))
        return _json({"nodes": pairs, "targets": [_tagged(*n) for n in order]})


def graph_ir(targets: list, lock: dict[str, str] | None) -> bytes:
    """The IR of `p.run` and `p.diagram` over the targets."""
    g = _Graph(lock)
    for t in targets:
        g.target(t)
    return g.encode()


def source(ref: Table | Column) -> tuple[str, str | None]:
    """A writer's source table and column (None: the source's rows)."""
    g = _Graph(None)
    if isinstance(ref, Table):
        return g.table(ref), None
    table = g.table(ref._table)
    return table, g.column(table, ref)


def actor_ir(name: str, op: Op, lock: dict[str, str] | None) -> bytes:
    """The IR of `ActorOpen`: one Actor node whose params are the class's init arguments."""
    g = _Graph(lock)
    init = dict(op.init or {})
    node = _Node(op, init, walker.value_hash(sorted(init.items())), "actor", {})
    node.params = {k: _param(v, k) for k, v in init.items()}
    body = {"op": g.op(node), "params": g.params(None, node), "constants": node.constants.hex()}
    g.nodes["Actor", name] = {"Actor": body}
    return g.encode()
