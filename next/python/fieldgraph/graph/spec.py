"""The `GraphSpec` sent at `p.run`: every node, table and op the targets reach."""

from __future__ import annotations

import socket
from typing import TYPE_CHECKING, Any

from fieldgraph.graph.ops import Op
from fieldgraph.graph.refs import (
    CallNode,
    Column,
    GraphNode,
    Node,
    OfNode,
    Table,
    Value,
    ViewNode,
    graphs_containing,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fieldgraph.project import Project


def anonymous_name(node: Node, envs: Mapping[str, str | None] | None = None) -> str:
    """Stable name of an unnamed table: the same call site gives the same table every run."""
    if isinstance(node, CallNode):
        base = node.key_base_for(envs)
        return f"_t_{node.op.name}_{base[:12]}".replace(".", "_").replace("<", "").replace(">", "")
    if isinstance(node, OfNode):
        b = node.base
        base = b.name if b.name else anonymous_name(b._node, envs)
        return f"_of_{base}_{node.type_name.split(':')[-1]}".replace(".", "_")
    return f"_t_{node.id}"


def _named_twin(node: Node, envs: Mapping[str, str | None] | None = None) -> CallNode | None:
    """The named column computing what an unnamed per-row call inside a graph computes (the
    same op over the same arguments of the same table): the graph lists that column instead
    of computing every cell again."""
    if (
        not isinstance(node, CallNode)
        or node.row_table is None
        or node.shape not in ("row", "row_stream")
        or not graphs_containing(node)
    ):
        return None
    columns = node.row_table._columns.values()
    if any(x is node for x in columns):
        return None
    return next((x for x in columns if isinstance(x, CallNode) and _same_call(x, node, envs)), None)


def _same_call(a: CallNode, b: CallNode, envs: Mapping[str, str | None] | None = None) -> bool:
    env_a = envs.get(a.op.name, a.op._env) if envs is not None else a.op._env
    env_b = envs.get(b.op.name, b.op._env) if envs is not None else b.op._env
    if (a.op._op_key_for(env_a), a.key_base_for(envs), a.shape, len(a.args)) != (
        b.op._op_key_for(env_b),
        b.key_base_for(envs),
        b.shape,
        len(b.args),
    ):
        return False
    return all(pa == pb and _same_ref(va, vb) for (pa, va), (pb, vb) in zip(a.args, b.args, strict=True))


def _same_ref(a: Any, b: Any) -> bool:
    if isinstance(a, Column) and isinstance(b, Column):
        return a._table is b._table and a._node is b._node and (a._name, a._fields) == (b._name, b._fields)
    return a is b


class Builder:
    def __init__(self, project: Project, envs: Mapping[str, str | None] | None = None):
        self.project = project
        self.envs: dict[str, str | None] = dict(project._op_envs() if envs is None else envs)
        self.ops: dict[str, Op] = {}
        self.nodes: dict[str, dict[str, Any]] = {}
        self.node_objs: dict[str, Node] = {}
        self.tables: dict[str, dict[str, Any]] = {}
        self.table_objs: dict[str, Table] = {}
        # Tables this build named from their call sites.
        self.named: list[Table] = []

    def table_name(self, t: Table) -> str:
        if t.name is None:
            object.__setattr__(t, "_name", anonymous_name(t._node, self.envs))
            object.__setattr__(t, "_anonymous", True)
            self.named.append(t)
        return t.name

    def add_table(self, t: Table) -> str:
        if t._writes_into is not None:
            return self.add_table(t._writes_into)
        name = self.table_name(t)
        if name in self.tables:
            return name
        if t._existing:
            self.tables[name] = {
                "name": name,
                "source": "existing",
                "columns": [],
                "named": True,
                "disk_cache": t._disk_cache,
            }
        elif t._writers is not None:
            writers: list[dict[str, Any]] = []
            self.tables[name] = {
                "name": name,
                "source": "writers",
                "writers": writers,
                "columns": [],
                "named": True,
                "index": t._index,
                "doc": t._doc,
                "disk_cache": t._disk_cache,
            }
            self.table_objs[name] = t
            for n, w in t._writers.items():
                if w.node is not None:
                    writers.append({"name": n, "rows": "node", "node": self.add_node(w.node)})
                    continue
                table = self.add_table(w.table)
                column = None if w.column is None else self.column_name(w.column)
                writers.append({"name": n, "rows": "table", "table": table, "column": column})
        elif t._node is None:
            self.tables[name] = {
                "name": name,
                "source": "editable",
                "columns": [],
                "named": True,
                "index": t._index,
                "doc": t._doc,
                "disk_cache": t._disk_cache,
            }
        else:
            self.tables[name] = {
                "name": name,
                "source": "node",
                "node": t._node.id,
                "columns": [],
                "named": not name.startswith("_"),
                "index": t._index,
                "doc": t._doc,
                "disk_cache": t._disk_cache,
            }
        self.table_objs[name] = t
        if t._node is not None:
            self.add_node(t._node)
        # A store=False view keeps no rows, so its columns are cached like unnamed ones.
        stored = not (isinstance(t._node, ViewNode) and not t._node.store)
        for col, node in t._columns.items():
            self.tables[name]["columns"].append({"name": col, "node": node.id, "stored": stored})
            self.add_node(node)
        return name

    def add_hidden(self, t: Table, node: CallNode) -> None:
        name = self.add_table(t)
        cols = self.tables[name]["columns"]
        if not any(c["node"] == node.id for c in cols):
            cols.append({"name": f"~{node.id}", "node": node.id, "stored": False})

    def column_name(self, c: Column) -> str:
        if c._node is not None:
            node = _named_twin(c._node, self.envs) or c._node
            table = c._table._writes_into or c._table
            named = [n for n, x in table._columns.items() if x is node]
            if named:
                self.add_node(node)
                return named[0]
            self.add_hidden(table, c._node)
            self.add_node(c._node)
            return f"~{c._node.id}"
        return c._name

    def add_node(self, node: Node) -> str:
        twin = _named_twin(node, self.envs)
        if twin is not None:
            return self.add_node(twin)
        if node.id in self.nodes:
            return node.id
        self.nodes[node.id] = {}
        self.node_objs[node.id] = node
        if isinstance(node, CallNode):
            prev = self.ops.get(node.op.name)
            env = self.envs.get(node.op.name, node.op._env)
            if prev is not None and prev is not node.op and prev._op_key_for(self.envs.get(prev.name, prev._env)) != node.op._op_key_for(env):
                raise ValueError(f"two different ops are named {node.op.name!r}; give one a distinct name=")
            self.ops[node.op.name] = node.op
            for v in node.op._init_values.values():
                if v._table is not None:
                    self.add_table(v._table)
                self.add_node(v._node)
            args = []
            for param, v in node.args:
                if isinstance(v, Column) and param in node.op._streams:
                    t = self.add_table(v._table)
                    args.append(
                        {
                            "param": param,
                            "arg": "stream",
                            "table": t,
                            "column": self.column_name(v),
                            "fields": list(v._fields),
                        }
                    )
                elif isinstance(v, Column):
                    t = self.add_table(v._table)
                    args.append(
                        {
                            "param": param,
                            "arg": "column",
                            "table": t,
                            "column": self.column_name(v),
                            "fields": list(v._fields),
                        }
                    )
                elif isinstance(v, Table):
                    t = self.add_table(v)
                    kind = "stream" if param in node.op._streams else "rows"
                    args.append({"param": param, "arg": kind, "table": t})
                elif isinstance(v, Value):
                    if v._table is not None:
                        self.add_table(v._table)
                    args.append({"param": param, "arg": "value", "node": self.add_node(v._node)})
            for param, v in node.consts.items():
                secret = getattr(v, "__fg_secret__", None)
                if secret is not None:
                    args.append({"param": param, "arg": "secret", "name": secret})
                else:
                    h = node.hashes[param]
                    args.append({"param": param, "arg": "const", "hash": h, "text": _text(v, h)})
            row_table = self.add_table(node.row_table) if node.row_table is not None else None
            self.nodes[node.id] = {
                "id": node.id,
                "kind": "call",
                "op": node.op.name,
                "shape": node.shape,
                "key_base": node.key_base_for(self.envs),
                "key_rest": node.key_rest_for(self.envs),
                "args": args,
                "row_table": row_table,
            }
            # Named `t.of(T)` tables of this call's yields: running the call fills them.
            for t in list(self.project._all_tables()):
                if (isinstance(t._node, OfNode) and t._node.base._node is node) or any(
                    isinstance(w.node, OfNode) and w.call() is node for w in (t._writers or {}).values()
                ):
                    self.add_table(t)
        elif isinstance(node, ViewNode):
            for t in node.inputs:
                if t.startswith("fg."):
                    continue
                obj = self.project._tables.get(t)
                if obj is None:
                    obj = Table(self.project, name=t, existing=True)
                self.add_table(obj)
            self.nodes[node.id] = {
                "id": node.id,
                "kind": "view",
                "sql": node.sql,
                "params": node.params,
                "store": node.store,
                "inputs": node.inputs,
            }
        elif isinstance(node, OfNode):
            base = self.add_table(node.base)
            self.nodes[node.id] = {
                "id": node.id,
                "kind": "of",
                "table": base,
                "type_name": node.type_name,
                "fields": node.fields,
                "schema": node.schema,
            }
        elif isinstance(node, GraphNode):
            inner = []
            for n in node.inner:
                inner.append(self.add_node(n))
                self.add_outputs(n)
            for t in node.tables:
                if t._writers is not None and any(w.node is None for w in t._writers.values()):
                    # The node the coordinator makes of its writers that copy tables
                    # (crates/store/src/sql/writers.rs).
                    inner.append(f"{self.add_table(t)}:sources")
            self.nodes[node.id] = {
                "id": node.id,
                "kind": "graph",
                "name": node.name,
                "key": node.key,
                "inner": list(dict.fromkeys(inner)),
                "doc": node.doc,
            }
        for g in graphs_containing(node):
            self.add_node(g)
        return node.id

    def add_outputs(self, n: Node) -> None:
        """Make sure a graph's inner node has its table (or column) in the spec."""
        for t in list(self.project._all_tables()):
            if t._node is n or any(w.node is n for w in (t._writers or {}).values()):
                self.add_table(t)
            for node in t._columns.values():
                if node is n:
                    self.add_table(t)
            if isinstance(n, CallNode) and n.id in t._hidden and _named_twin(n, self.envs) is None:
                self.add_hidden(t, n)

    def targets(self, refs: Sequence[Any]) -> list[dict[str, Any]]:
        # Every stored recipe joins its table before any table goes into the spec, which
        # copies a table's columns once. A listed table gets every current recipe of its
        # columns.
        self.project._stored_columns(
            [
                r._writes_into or r
                for r in refs
                if isinstance(r, Table) and (r._writes_into or r).name is not None
            ]
        )
        return [self.target(ref) for ref in [self.stored(ref) for ref in refs]]

    def stored(self, ref: Any) -> Any:
        """A listed column the script does not define, as its stored recipe defines it."""
        if isinstance(ref, Column) and ref._node is None and ref._table.name is not None and not ref._fields:
            stored = self.project._stored_column(ref._table, ref._name)
            return ref if stored is None else stored
        return ref

    def target(self, ref: Any) -> dict[str, Any]:
        if isinstance(ref, Table):
            name = self.add_table(ref)
            return {"target": "table", "table": name}
        if isinstance(ref, Column):
            if ref._node is None:
                raise ValueError(f"{ref!r} is not a computed column; list its table instead")
            name = self.add_table(ref._table)
            col = self.column_name(ref)
            if col.startswith("~"):
                return {"target": "node", "node": self.add_node(ref._node)}
            return {"target": "column", "table": name, "column": col}
        if isinstance(ref, Value):
            if ref._table is not None:
                self.add_table(ref._table)
            return {"target": "node", "node": self.add_node(ref._node)}
        if isinstance(ref, Op):
            raise TypeError(
                f"p.run takes the Column, Table or Value an op call returned, not the op {ref.name!r}"
            )
        raise TypeError(f"p.run takes Columns, Tables and Values, not {type(ref).__name__}")

    def named_ops(self) -> set[str]:
        """Ops with an output named anywhere in the project: a named table, a column of
        one, or a named `t.of(T)` of the op's yields."""
        named: set[str] = set()
        for t in [*self.project._tables.values(), *self.table_objs.values()]:
            if t.name is None or t.name.startswith("_"):
                continue
            for w in (t._writers or {}).values():
                node = w.call() or (w.column._node if w.column is not None else None)
                if isinstance(node, CallNode):
                    named.add(node.op.name)
            node = t._node.base._node if isinstance(t._node, OfNode) else t._node
            if isinstance(node, CallNode):
                named.add(node.op.name)
            if not (isinstance(t._node, ViewNode) and not t._node.store):
                named.update(n.op.name for n in t._columns.values() if isinstance(n, CallNode))
        return named

    def location(self, t: Table) -> str | None:
        """The store root holding `t` (`None`: the project's store): its `store=` URI, else
        that of the table whose yields it selects."""
        if isinstance(t._store, str):
            return self.project._location(t._store, t.name)
        node = t._node
        if isinstance(node, OfNode):
            return self.location(node.base)
        return None

    def op_locations(self) -> dict[str, str | None]:
        """Where each op's cache entries go: the one store root of its stored outputs (its
        table, its `t.of(T)` tables, its named columns)."""
        found: dict[str, set[str | None]] = {}
        for name, entry in self.tables.items():
            t = self.table_objs.get(name)
            if t is None:
                continue
            loc = self.location(t)
            node = t._node.base._node if isinstance(t._node, OfNode) else t._node
            ops = [node.op] if isinstance(node, CallNode) else []
            for w in (t._writers or {}).values():
                call = w.call() or (w.column._node if w.column is not None else None)
                if isinstance(call, CallNode):
                    ops.append(call.op)
            ops += [
                self.node_objs[c["node"]].op
                for c in entry["columns"]
                if c["stored"] and isinstance(self.node_objs.get(c["node"]), CallNode)
            ]
            for o in ops:
                found.setdefault(o.name, set()).add(loc)
        out: dict[str, str | None] = {}
        for o in self.ops.values():
            locs = found.get(o.name, set())
            if len(locs) > 1:
                where = ", ".join(sorted(loc or "the project's store" for loc in locs))
                raise ValueError(
                    f"op {o.name!r} writes to several stores ({where}): an op's outputs and its "
                    "cache are in one store"
                )
            out[o.name] = next(iter(locs), None)
        return out

    def spec(self) -> dict[str, Any]:
        workers = self.project._worker_specs(set(self.ops))
        listed = {o for w in self.project._workers.values() for o in w["ops"]}
        count = {o: w["count"] for w in workers for o in w["ops"] if o in listed}
        # A DDP group runs on its own ranks, never inside its reader. An op listed only
        # through a fused graph runs inside that graph's processes.
        stored = self.named_ops() | {
            n.op.name
            for n in self.node_objs.values()
            if isinstance(n, CallNode)
            and n.shape in ("stream", "reduce")
            and n.op._by is None
            and count.get(n.op.name, 1) > 1
        }
        for name, entry in self.tables.items():
            t = self.table_objs.get(name)
            entry["location"] = self.location(t) if t is not None else None
        located = self.op_locations()
        return {
            "ops": [
                {**o._spec(o._stores(o.name in stored), env=self.envs.get(o.name, o._env)), "location": located[o.name]}
                for o in self.ops.values()
            ],
            "nodes": list(self.nodes.values()),
            "tables": list(self.tables.values()),
            "workers": workers,
        }


def _text(v: Any, h: str) -> str:
    """A plain argument as `ArgValue::Const.text` (crates/protocol/src/graph.rs)."""
    r = v if isinstance(v, str) else repr(v)
    return r if len(r) <= 200 else f"{r[:180]}...#{h[:16]}"


def spec(
    project: Project,
    targets: Sequence[Column | Table | Value],
    *,
    refresh: Sequence[Op] = (),
    keep: Sequence[Op] = (),
    limit: int | None = None,
    follow: bool = False,
    name: str | None = None,
    slices: Mapping[str, dict] | None = None,
    idle_s: float | None = None,
) -> tuple[dict, tuple[str, bytes], bytes]:
    """The run request of a job over `targets` (a `RunRequest`), the code bundle (hash, tar)
    and the call-site pickle that rides `submit` as a body row. 0 requests."""
    from fieldgraph.cache.keys import git_state
    from fieldgraph.graph import ops as _ops
    from fieldgraph.project import _graph_ops
    from fieldgraph.workers import bundle as _bundle

    envs = project._op_envs()
    b = Builder(project, envs)
    target_specs = b.targets(targets)
    graph = b.spec()
    for t in b.table_objs.values():
        if t.name and t.name.startswith("_") and t not in project._anonymous:
            project._anonymous.append(t)
    graphs = _graph_ops()
    for w in project._workers.values():
        for o in w["ops"]:
            if o not in _ops._registry and o not in graphs:
                raise ValueError(f"p.worker({w['name']!r}) names unknown op {o!r}")
    index: dict[str, list[dict[str, str]]] = {}
    docs: dict[str, str | None] = {}
    stores: dict[str, str] = {}
    for tname, t in b.table_objs.items():
        if t._index:
            # plan gap: the JSON spelling of `IndexKind` (signatures-base `IndexSpec{column, kind: BTree|Zone}`) is not given; serde's default variant name is used.
            index[tname] = [{"column": c, "kind": "BTree"} for c in t._index]
        if t._doc is not None:
            docs[tname] = t._doc
        if isinstance(t._store, str):
            stores[tname] = t._store
    commit, dirty = git_state()
    root = _bundle.project_root().resolve()
    bundle = project._bundles.hash(root)
    code, call_sites = _bundle.code_ref(b.node_objs, root)
    request = {
        "graph": graph,
        "targets": target_specs,
        "follow": follow,
        "refresh": [r.name for r in refresh],
        "slices": dict(slices or {}),
        "keep": [k.name for k in keep],
        "limit": limit,
        "name": name,
        "git_commit": commit,
        "git_dirty_hash": dirty,
        "bundle": bundle[0],
        "client_host": socket.gethostname(),
        "code": code,
        "idle_ms": None if idle_s is None else int(idle_s * 1000),
        "index": index,
        "docs": docs,
        "stores": stores,
    }
    return request, bundle, call_sites
