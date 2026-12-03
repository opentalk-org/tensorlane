"""Canonical `GraphSpec` JSON (crates/fg-logic `ir.rs`): targets and nameless prerequisites in Rust `Ord`."""

import dataclasses
import functools
import itertools
import json
import re
from collections.abc import Callable

from fieldgraph import refs, walker
from fieldgraph.bind import Const, Op, _param, _Secret
from fieldgraph.refs import Column, Table, Value, _Node

_NAMES = {"Column": 0, "Writer": 1, "View": 2, "Value": 3, "Rows": 4, "Actor": 5}
_TARGETS = {"Column": 0, "Table": 1, "Value": 2}
Locks = Callable[[_Node], tuple[dict[str, str] | None, int]] | None


def _order(n: tuple) -> tuple:
    return (_NAMES[n[0]], *n[1:])


def graph(fn: Callable) -> Callable:
    """`fg.graph`: call k is group `<qualname>#<k>`; its input tables are read-only."""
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
    b, to = o.batch, None if o.timeout is None else round(o.timeout * 1000)
    c = b and (cost if callable(b.cost) else b.cost)
    mc = None if not b or b.max_cost is None else float(b.max_cost)
    batch = b and {"max_items": b.max_items, "max_cost": mc, "cost": c, "max_wait_ms": b.max_wait_ms}
    ex = {"retries": o.retries, "timeout_ms": to, "concurrency": o.concurrency}
    return ex | {"batch": batch, "profile": o.profile}


class _Graph:
    def __init__(self, lock: Locks, expand_views: bool = True):
        self.lock, self.nodes, self.targets, self.expand_views = lock, {}, set(), expand_views
        self.groups, self.wired, self.ops, self.deep, self.unstored = {}, set(), {}, False, {}

    def add(self, name: tuple, body: dict, groups: tuple[refs.Group, ...]) -> None:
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
        spec = {"name": o.name, "op_key": key.hex(), "lang": "python", "entry": o.entry}
        spec["exec"] = exec_spec(o, cost)
        if o.is_class and o.init:
            spec["init"] = {k: self.param(None, _param(v, k)) for k, v in sorted(o.init.items())}
        return spec

    def param(self, table: str | None, v, keyed: bool = False) -> dict:
        if isinstance(v, Column):
            return {"Column": {"column": self.column(table, v), "fields": list(v._fields)}}
        if isinstance(v, Value) and v._table is not None:
            return {"Result": {"table": self.table(v._table), "fields": list(v._fields)}}
        if isinstance(v, Value):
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
        s = node.op.streams
        p = lambda k, v: self.stream(v) if k in s else self.param(table, v, keyed)
        return {k: p(k, v) for k, v in sorted(node.params.items()) if not (k in s and v is None)}

    def derived(self, tag: bytes, node: _Node, table: str | None, dest: str | None = None) -> str:
        keyed = _json(self.params(table, node, keyed=True))
        site = f"\0>{dest}" if dest is not None else f"\0{node.op.name}"
        who = self.key(node) if tag == b"fg-unstored" else f"{table or ''}{site}".encode()
        return "_" + walker.derive(tag, who, node.constants, keyed).hex()

    def column(self, table: str, c: Column) -> str:
        if not self.deep:
            self.deep = True
            for d in reversed(_chain(c)):
                self.column(table, d)
            self.deep = False
        if c._name is not None:
            own = c._table._columns.get(c._name)
            if own is not None and ("Column", table, c._name) not in self.nodes:
                self.add_column(table, c._name, own._node, "Stored")
            return c._name
        for col_name, col in c._table._columns.items():
            if col._node is c._node:
                if ("Column", table, col_name) not in self.nodes:
                    self.add_column(table, col_name, col._node, "Stored")
                return col_name
        if (name := self.unstored.get((table, id(c._node)))) is None:
            name = self.unstored[(table, id(c._node))] = self.derived(b"fg-unstored", c._node, table)
            self.add_column(table, name, c._node, "Unstored")
        return name

    def add_column(self, table: str, name: str, node: _Node, store: str) -> None:
        cost = None if node.cost is None else self.column(table, node.cost)
        op, ps = self.op(node, cost), self.params(table, node)
        body = {"op": op, "params": ps, "constants": node.constants.hex(), "store": store}
        self.add(("Column", table, name), {"Column": body}, node.groups)

    def table(self, t: Table) -> str:
        if t._of is not None:
            src, (_, tag, kind) = self.table(t._of[0]), t._of
            name = "_" + walker.derive(b"fg-of", src.encode(), tag.encode()).hex()
            fields = [f.name for f in dataclasses.fields(kind)] if dataclasses.is_dataclass(kind) else None
            quoted = ('"' + f.replace('"', '""') + '"' for f in fields or [])
            cols = "*" if fields is None else ", ".join(["_id", *quoted])
            sql = f"SELECT {cols} FROM {src} WHERE __fg_type = '{tag}'"
            self.add(("View", name), {"View": {"sql": sql, "params": "{}"}}, t._groups)
            return name
        if t.name is not None:
            if t._view is not None and ("View", t.name) not in self.nodes:
                v = {"View": {"sql": t._view, "params": _json(t._params).decode()}}
                self.add(("View", t.name), v, t._groups)
                if self.expand_views:
                    toks = set(re.findall(r"[A-Za-z_]\w*", t._view))
                    star = "*" in t._view
                    tables = getattr(t._project, "_tables", None) or {}
                    for tok in toks:
                        ref = tables.get(tok)
                        if ref is not None and ref is not t:
                            self.table(ref)
                            for col, c in ref._columns.items():
                                if (star or col in toks) and ("Column", ref.name, col) not in self.nodes:
                                    self.add_column(ref.name, col, c._node, "Stored")
            for src, (ref, column) in t._writers.items():
                if ("Writer", t.name, src) not in self.nodes:
                    self.add(("Writer", t.name, src), {"Writer": {"column": column}}, t._groups)
                    self.table(ref) if isinstance(ref, Table) else self.column(self.table(ref._table), ref)
            return t.name
        node, over = t._node, t._over and self.table(t._over)
        name = self.derived(b"fg-rows", node, over, t._dest)
        body = {"op": self.op(node), "params": self.params(over, node), "constants": node.constants.hex()}
        body |= {"over": over, "id_field": node.op.id_field or "", "by": node.op.by}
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
            if c is not None:
                self.add_column(table, t._name, c._node, "Stored")
            self.targets.add(("Column", table, t._name))
        else:
            self.targets.add(("Table", self.define_table(t if isinstance(t, Table) else t._table)))

    def encode(self) -> bytes:
        pairs = [[_tagged(*n), self.nodes[n]] for n in sorted(self.nodes, key=_order)]
        order = sorted(self.targets, key=lambda n: (_TARGETS[n[0]], *n[1:]))
        out = {"nodes": pairs, "targets": [_tagged(*n) for n in order]}
        if self.groups:
            groups = sorted(self.groups.items())
            out["groups"] = [[k, list(itertools.starmap(_tagged, sorted(v, key=_order)))] for k, v in groups]
        return _json(out)


def _chain(c: Column) -> list[Column]:
    out, todo = {}, [c]
    while todo:
        if isinstance(v := todo.pop(), list | tuple | dict):
            todo += v.values() if isinstance(v, dict) else v
        elif isinstance(v, Column) and id(v) not in out:
            out[id(v)] = v
            own = v._table._columns.get(v._name, v)._node
            todo += [*own.params.values(), own.cost] if own is not None else []
    return list(out.values())


def graph_ir(targets: list, lock: Locks, ops: list[tuple[Op, bytes]] | None = None) -> bytes:
    g = _Graph(lock)
    for t in targets:
        g.target(t)
    (ops if ops is not None else []).extend(g.ops.values())
    return g.encode()


def source(ref: Table | Column) -> tuple[str, str | None, bytes, list]:
    g = _Graph(None, expand_views=False)
    table = g.table(ref if isinstance(ref, Table) else ref._table)
    column = None if isinstance(ref, Table) else g.column(table, ref)
    return table, column, g.encode(), list(g.ops.values())


def actor_ir(name: str, op: Op, lock: Locks) -> bytes:
    g, init = _Graph(lock), dict(op.init or {})
    node = _Node(op, init, walker.value_hash(sorted(init.items())), "actor", {})
    node.params = {k: _param(v, k) for k, v in init.items()}
    body = {"op": g.op(node), "params": g.params(None, node), "constants": node.constants.hex()}
    g.nodes["Actor", name] = {"Actor": body}
    return g.encode()
