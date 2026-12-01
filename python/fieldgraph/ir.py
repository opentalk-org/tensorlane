"""The canonical bytes of fg-logic's `GraphSpec` (crates/fg-logic `ir.rs`) for bound references.

serde_json of the nodes as `[name, node]` pairs and of the targets, both in the order of the Rust
enums' derived `Ord`; parameters, dict templates and struct fields in serde's order. Only targets
and what has no name of its own enter: unstored prerequisites (named by their recipe), unnamed
op-output tables (`Rows`, named by their call site) and `Table.of` views. Other producers are
read, not run.
"""

import dataclasses
import functools
import itertools
import json
from collections.abc import Callable

from fieldgraph import refs, walker
from fieldgraph.bind import Const, Op, _param, _Secret
from fieldgraph.refs import Column, Table, Value, _Node

_NAMES = {"Column": 0, "Writer": 1, "View": 2, "Value": 3, "Rows": 4, "Actor": 5}
_TARGETS = {"Column": 0, "Table": 1, "Value": 2}


def _order(n: tuple) -> tuple:
    return (_NAMES[n[0]], *n[1:])


def graph(fn: Callable) -> Callable:
    """`fg.graph`: each call is one group, `<qualname>#<k>` for the k-th call; tables passed in
    are read-only while the wiring function runs (api-consistency §2)."""
    if not callable(fn):
        raise TypeError(f"fg.graph wraps a callable fn, not {type(fn).__name__}")
    calls = itertools.count(1)

    @functools.wraps(fn)
    def run(*args, **kwargs):
        passed = [a for a in [*args, *kwargs.values()] if isinstance(a, Table) and not a._frozen]
        for t in passed:
            t._set(_frozen=fn.__qualname__)
        refs.WIRING.append(refs.Group(f"{fn.__qualname__}#{next(calls)}"))
        try:
            return fn(*args, **kwargs)
        finally:
            refs.WIRING.pop()
            for t in passed:
                t._set(_frozen=None)

    run._fg_graph = True
    return run


def _json(v) -> bytes:
    return json.dumps(v, separators=(",", ":"), ensure_ascii=False).encode()


def _tagged(kind: str, *fields: str):
    if kind == "Column":
        return {kind: {"table": fields[0], "column": fields[1]}}
    return {kind: {"table": fields[0], "source": fields[1]}} if kind == "Writer" else {kind: fields[0]}


def exec_spec(o: Op, cost: str | None) -> dict:
    """`Exec`: how the op runs, never keyed. A callable cost is an unstored column (K12)."""
    b = o.batch
    batch = b and {
        "max_items": b.max_items,
        "max_cost": None if b.max_cost is None else float(b.max_cost),
        "cost": cost if callable(b.cost) else b.cost,
        "max_wait_ms": b.max_wait_ms,
    }
    timeout = None if o.timeout is None else round(o.timeout * 1000)
    return {
        "retries": o.retries,
        "timeout_ms": timeout,
        "concurrency": o.concurrency,
        "batch": batch,
        "profile": o.profile,
    }


# The worker lock and rank group size each op node keys with
Locks = Callable[[_Node], tuple[dict[str, str] | None, int]] | None


class _Graph:
    def __init__(self, lock: Locks):
        self.lock, self.nodes, self.targets = lock, {}, set()
        self.groups, self.wired, self.ops, self.deep = {}, set(), {}, False  # `deep`: see `column`
        self.unstored: dict[tuple[str, int], str] = {}  # (table, node id) → derived name: each is walked once

    def add(self, name: tuple, body: dict, groups: tuple[refs.Group, ...]) -> None:
        """A node; one an `fg.graph` defined brings its group's other members along (not run)."""
        self.nodes[name] = body
        for g in groups:
            self.groups.setdefault(g.name, set()).add(name)
            if id(g) not in self.wired:
                self.wired.add(id(g))
                for m in g.members:
                    self.define(m)

    def define(self, m) -> None:
        if isinstance(m, Table):
            self.define_table(m)
        elif isinstance(m, Value):
            self.value(m._node)
        elif m[1] in m[0]._columns:
            self.add_column(self.table(m[0]), m[1], m[0]._columns[m[1]]._node, "Stored")

    def key(self, node: _Node) -> bytes:
        return node.op.key(*(self.lock(node) if self.lock else (None, 1)))

    def op(self, node: _Node, cost: str | None = None) -> dict:
        o, key = node.op, self.key(node)
        self.ops[o.name] = o, key
        spec = {
            "name": o.name,
            "op_key": key.hex(),
            "lang": "python",
            "entry": o.entry,
            "exec": exec_spec(o, cost),
        }
        if o.is_class and o.init:  # sent once per worker process as its `Init`
            spec["init"] = {k: self.param(None, _param(v, k)) for k, v in sorted(o.init.items())}
        return spec

    def param(self, table: str | None, v, keyed: bool = False) -> dict:
        """A bound argument: a column or value with its field path, a result, a secret, a template
        holding columns, or a constant (`keyed`: its digest only, as names hash it)."""
        if isinstance(v, Column):
            return {"Column": {"column": self.column(table, v), "fields": list(v._fields)}}
        if isinstance(v, Value) and v._table is not None:
            return {"Result": {"table": self.table(v._table), "fields": list(v._fields)}}
        if isinstance(v, Value):  # its node joins the graph: a consumer in the job waits for it
            return {"Value": {"value": self.value(v._node), "fields": list(v._fields)}}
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
        return {
            k: self.stream(v) if k in streams else self.param(table, v, keyed)
            for k, v in sorted(node.params.items())
            if not (k in streams and v is None)
        }

    def derived(self, tag: bytes, node: _Node, table: str | None, dest: str | None = None) -> str:
        """The name of an unnamed node, with constants by digest only (K11). An unstored column is
        its recipe (op key); an op-output table is its call site (input table, the table it writes
        or else the op name, and arguments), so a code edit or a renamed function continues the
        same chain."""
        keyed = _json(self.params(table, node, keyed=True))
        site = f"\0>{dest}" if dest is not None else f"\0{node.op.name}"
        who = self.key(node) if tag == b"fg-unstored" else f"{table or ''}{site}".encode()
        return "_" + walker.derive(tag, who, node.constants, keyed).hex()

    def column(self, table: str, c: Column) -> str:
        """The column an argument names, with this handle's definition of it (the planner reads it as
        stored, or refuses it as changed upstream); an unnamed one is an unstored prerequisite.
        Its chain enters deepest first, so a long one never recurses its length (a 500-step graph)."""
        if not self.deep:  # a failed graph is dropped, so no `finally`
            self.deep = True
            for d in reversed(_chain(c)):
                self.column(table, d)
            self.deep = False
        if c._name is not None:
            own = c._table._columns.get(c._name)
            if own is not None and ("Column", table, c._name) not in self.nodes:
                self.add_column(table, c._name, own._node, "Stored")
            return c._name
        if (name := self.unstored.get((table, id(c._node)))) is None:
            name = self.unstored[(table, id(c._node))] = self.derived(b"fg-unstored", c._node, table)
            self.add_column(table, name, c._node, "Unstored")
        return name

    def add_column(self, table: str, name: str, node: _Node, store: str) -> None:
        cost = None if node.cost is None else self.column(table, node.cost)
        body = {
            "op": self.op(node, cost),
            "params": self.params(table, node),
            "constants": node.constants.hex(),
            "store": store,
        }
        self.add(("Column", table, name), {"Column": body}, node.groups)

    def table(self, t: Table) -> str:
        """A table's name; an unnamed op output or `Table.of` view enters under a derived one."""
        if t._of is not None:
            src, (_, tag, kind) = self.table(t._of[0]), t._of
            name = "_" + walker.derive(b"fg-of", src.encode(), tag.encode()).hex()
            fields = [f.name for f in dataclasses.fields(kind)] if dataclasses.is_dataclass(kind) else None
            quoted = ('"' + f.replace('"', '""') + '"' for f in fields or [])
            cols = "*" if fields is None else ", ".join(["_id", *quoted])
            sql = f"SELECT {cols} FROM {src} WHERE __fg_type = '{tag}'"  # K13
            self.add(("View", name), {"View": {"sql": sql, "params": "{}"}}, t._groups)
            return name
        if t.name is not None:  # with its writers and its SQL: a reader of an unlisted one reads it
            if t._view is not None:
                body = {"View": {"sql": t._view, "params": _json(t._params).decode()}}
                self.add(("View", t.name), body, t._groups)
            for source, (ref, column) in t._writers.items():
                if ("Writer", t.name, source) not in self.nodes:  # entered first: a feedback loop ends
                    self.add(("Writer", t.name, source), {"Writer": {"column": column}}, t._groups)
                    self.table(ref) if isinstance(ref, Table) else self.column(self.table(ref._table), ref)
            return t.name
        node, over = t._node, t._over and self.table(t._over)
        name = self.derived(b"fg-rows", node, over, t._dest)
        body = {
            "op": self.op(node),
            "params": self.params(over, node),
            "constants": node.constants.hex(),
            "over": over,
            "id_field": node.op.id_field or "",
            "by": node.op.by,
        }
        self.add(("Rows", name), {"Rows": body}, t._groups)
        return name

    def value(self, node: _Node) -> str:
        body = {"op": self.op(node), "params": self.params(None, node), "constants": node.constants.hex()}
        self.add(("Value", node.op.name), {"Value": body}, node.groups)
        return node.op.name

    def define_table(self, t: Table) -> str:
        name = self.table(t)
        for column, c in t._columns.items():
            self.add_column(name, column, c._node, "Stored")
        return name

    def target(self, t: Column | Table | Value) -> None:
        if isinstance(t, Value) and t._table is None:
            self.targets.add(("Value", self.value(t._node)))
        elif isinstance(t, Column):
            table, c = self.table(t._table), t._table._columns.get(t._name)
            if c is not None:  # else a stored column this handle did not define: its stored recipe runs
                self.add_column(table, t._name, c._node, "Stored")
            self.targets.add(("Column", table, t._name))
        else:
            self.targets.add(("Table", self.define_table(t if isinstance(t, Table) else t._table)))

    def encode(self) -> bytes:
        pairs = [[_tagged(*n), self.nodes[n]] for n in sorted(self.nodes, key=_order)]
        order = sorted(self.targets, key=lambda n: (_TARGETS[n[0]], *n[1:]))
        out = {"nodes": pairs, "targets": [_tagged(*n) for n in order]}
        if self.groups:  # `fg.graph` groups, by name; members in Name order
            groups = sorted(self.groups.items())
            out["groups"] = [[k, list(itertools.starmap(_tagged, sorted(v, key=_order)))] for k, v in groups]
        return _json(out)


def _chain(c: Column) -> list[Column]:
    """The columns `c` reads through its ops' arguments, transitively, `c` first."""
    out, todo = {}, [c]
    while todo:
        if isinstance(v := todo.pop(), list | tuple | dict):
            todo += v.values() if isinstance(v, dict) else v
        elif isinstance(v, Column) and id(v) not in out:
            out[id(v)] = v
            own = v._table._columns.get(v._name, v)._node  # a named one: this handle's definition
            todo += [*own.params.values(), own.cost] if own is not None else []
    return list(out.values())


def graph_ir(targets: list, lock: Locks, ops: list[tuple[Op, bytes]] | None = None) -> bytes:
    """The IR of `p.run` and `p.diagram` over the targets; `ops` collects the ops it runs and
    their keys."""
    g = _Graph(lock)
    for t in targets:
        g.target(t)
    (ops if ops is not None else []).extend(g.ops.values())
    return g.encode()


def source(ref: Table | Column) -> tuple[str, str | None, bytes, list]:
    """A writer's source table and column (None: the source's rows), the graph that makes it and
    the ops it reached (their code is the writer's bundle)."""
    g = _Graph(None)
    table = g.table(ref if isinstance(ref, Table) else ref._table)
    column = None if isinstance(ref, Table) else g.column(table, ref)
    return table, column, g.encode(), list(g.ops.values())


def actor_ir(name: str, op: Op, lock: Locks) -> bytes:
    """The IR of `ActorOpen`: one Actor node whose params are the class's init arguments."""
    g = _Graph(lock)
    init = dict(op.init or {})
    node = _Node(op, init, walker.value_hash(sorted(init.items())), "actor", {})
    node.params = {k: _param(v, k) for k, v in init.items()}
    body = {"op": g.op(node), "params": g.params(None, node), "constants": node.constants.hex()}
    g.nodes["Actor", name] = {"Actor": body}
    return g.encode()
