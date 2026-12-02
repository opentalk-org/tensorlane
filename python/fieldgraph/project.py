"""Projects: entry-point validation (definitions.md, workers.md), then one call
into the native runtime (`fieldgraph._native`, loaded on first use) per operation."""

import inspect
import itertools
import json
import os
import re
import socket
import weakref
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any

from fieldgraph import blob, codec, ir
from fieldgraph.actors import Actor
from fieldgraph.bind import Op
from fieldgraph.handles import Conn, Job, Result, paths, sql_params, typed, worker_defs
from fieldgraph.refs import Column, Table, Value

_DOCKER = re.compile(r"docker://[^@\s]+@sha256:[0-9a-f]{64}")
_IDLE = re.compile(r"(\d+)([smh])")
_NOW = re.compile(r"\b(now\s*\(|current_timestamp)", re.IGNORECASE)


class RecipeConflict(Exception):
    """Two running jobs define different recipes for one column."""


class VersionGone(Exception):
    """The version a query or view names was removed by retention and `fg gc`."""


class PermissionDenied(Exception):
    """The token does not give access to that organization, project, job, table or blob."""


def _name(name, what: str = "name") -> str:
    typed(**{what: (name, str)})
    if not name or "." in name or name.startswith("_"):
        raise ValueError(f"{what} {name!r}: nonempty, no '.', no leading '_'")
    return name


def _placement(store, index, doc) -> None:
    if isinstance(index, str) or not isinstance(index, Sequence) or not isinstance(store, bool | str | None):
        raise TypeError("index is a sequence of column names; store is None, True or a URI")
    if store is False or store == "" or len(set(index)) != len(index) or "" in index:
        raise ValueError("store is not False or empty; index names are distinct and nonempty")
    if doc is not None and not (isinstance(doc, str) and doc.strip()):
        raise ValueError("doc is None or nonblank text")


def project(name: str, *, store: str | None = None, cluster: str | None = None) -> "Project":
    typed(name=(name, str), store=(store, str | None), cluster=(cluster, str | None))
    if name in ("", ".", "..") or any(c in name for c in "/\\\0"):
        raise ValueError(f"project name {name!r}: a file name, not '.' or '..', without '/', '\\' or NUL")
    p = Project(name, store, cluster=cluster)
    _ = p._conn._rt  # opening creates the store and cache
    return p


class Project:
    def __init__(self, name: str, store: str | None, *, cluster: str | None = None):
        self._conn = Conn(name, store, cluster)  # what Tables and Actors hold: never this Project
        weakref.finalize(self, self._conn.close)  # when nothing names it, or at exit
        self.name, self._store, self._cluster, self._workers = name, store, cluster, self._conn._workers
        self._tables: dict[str, Table] = {}
        self._actors: dict[str, Actor] = {}
        self._sent: dict[tuple[str, str], object] = {}  # (table, column) → the node a run last submitted

    def __repr__(self) -> str:
        return f"Project({self.name})"

    def table(
        self,
        name: str,
        source: Iterable[Mapping | Any] | Table | Column | None = None,
        *,
        store: bool | str | None = None,
        index: Sequence[str] = (),
        doc: str | None = None,
        disk_cache: bool | None = None,
    ) -> Table:
        _name(name, "table name")
        _placement(store, index, doc)
        kinds = isinstance(source, Iterable | Table | Column | None) and isinstance(disk_cache, bool | None)
        if isinstance(source, Value) or not kinds:
            raise TypeError("a table source is rows, a Table, a Column or None; disk_cache is a bool")
        t, writes = self._tables.get(name), isinstance(source, Table | Column)
        rows = source is not None and not writes and t is not None and t._editable  # keeps its local columns
        if t is None or not (writes or rows or (t._writers and source is None)):
            t = self._tables[name] = Table(self._conn, name=name, editable=not writes)
        elif writes:  # a declared table given a writer stays one object: a loop's readers see it
            t._set(_editable=False)
        options = {"store": store, "index": list(index), "doc": doc, "disk_cache": disk_cache}
        if isinstance(source, Table | Column):
            if isinstance(source, Table) and source._node is not None and source._dest is None:
                source._set(_dest=name)  # the op output is named by the table it writes (ir.derived)
            src, column, graph, ops = ir.source(source)
            blobs = dict([blob.bundle([o for o, _ in ops])]) if ops else {}  # a copy of rows ships none
            try:
                self._conn._rt.define_writer(name, src, column, options, graph, paths(blobs))
            finally:
                for f in blobs.values():
                    os.unlink(f)
            t._writers[src] = (source, column)
        elif source is None:
            self._conn._rt.declare(name, options)
        else:
            blobs = {}
            self._conn._rt.sync(name, codec.encode_rows(list(source), blobs), paths(blobs), options)
        return t

    def view(
        self,
        name: str,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        store: bool | str = True,
        index: Sequence[str] = (),
        doc: str | None = None,
        disk_cache: bool = False,
    ) -> Table:
        _name(name, "view name")
        _placement(None if store is False else store, index, doc)  # a view may be unstored
        typed(sql=(sql, str), disk_cache=(disk_cache, bool))
        if not sql.strip() or (store is False and (index or disk_cache)):
            raise ValueError("a view's sql is nonempty; with store=False it takes no index and no disk_cache")
        if store is not False and _NOW.search(sql):
            raise ValueError("a stored view cannot read now() or current_timestamp")
        t = Table(self._conn, name=name)
        t._set(_view=sql, _params=sql_params(params or {}))
        from fieldgraph import _native

        if _native.view_reads_itself(name, sql, json.dumps(t._params)):
            raise ValueError(f"view {name!r} reads itself")
        if store is False:
            self._conn._rt.define_view(name, sql, t._params)
        return t

    def worker(
        self,
        name: str,
        *,
        ops: Sequence[Op | Callable | str],
        env: str | None = None,
        cpu: float = 1,
        gpu: float = 0,
        memory: str = "4GB",
        count: int = 1,
        hosts: str | Sequence[str] = "*",
    ) -> None:
        typed(name=(name, str), ops=(ops, Sequence), env=(env, str | None), cpu=(cpu, int | float))
        typed(gpu=(gpu, int | float), memory=(memory, str), count=(count, int), hosts=(hosts, str | Sequence))
        if any(not (isinstance(o, Op | str) or callable(o)) for o in ops):
            raise TypeError("worker ops are Ops, graph wrappers, functions or op names")
        # A plain function names the op it makes by default (`fg.op(fn)` is named fn.__qualname__).
        ops = [
            o if isinstance(o, Op | str) or getattr(o, "_fg_graph", False) else o.__qualname__ for o in ops
        ]
        if (
            count < 1
            or cpu < 0
            or gpu < 0
            or (env is not None and env.startswith("docker://") and not _DOCKER.fullmatch(env))
        ):
            raise ValueError(
                "count >= 1, cpu >= 0, gpu >= 0; docker envs are docker://<image>@sha256:<digest>"
            )
        hosts = [hosts] if isinstance(hosts, str) else list(hosts)
        self._workers[name] = {
            "ops": list(ops),
            "env": env,
            "cpu": cpu,
            "gpu": gpu,
            "memory": memory,
            "count": count,
            "hosts": hosts,
        }

    def run(
        self,
        *targets: Column | Table | Value,
        follow: bool = False,
        refresh: Sequence[Op] | Mapping[Op, Table] = (),
        keep: Sequence[Op] = (),
        limit: int | None = None,
        name: str | None = None,
    ) -> "Job":
        if not targets:
            raise ValueError("run needs at least one target")
        typed(follow=(follow, bool), refresh=(refresh, Sequence | Mapping), keep=(keep, Sequence))
        typed(name=(name, str | None))
        sliced = isinstance(refresh, Mapping)
        if (
            any(not isinstance(t, Column | Table | Value) for t in targets)
            or (limit is not None and (isinstance(limit, bool) or not isinstance(limit, int)))
            or any(not isinstance(o, Op) for o in [*refresh, *keep])
            or (sliced and any(not isinstance(v, Table) or v._view is None for v in refresh.values()))
        ):
            raise TypeError("targets are refs; limit is an int; refresh and keep hold Ops; slices are views")
        for t in targets:
            if isinstance(t, Column) and t._name is None and t._node is not None:
                args = ", ".join(f"{k}={v!r}" for k, v in t._node.args.items())
                raise ValueError(f"{t._node.op.name}({args}) runs once named: t['y'] = …, then p.run(t.y)")
        if (limit is not None and limit < 1) or (not sliced and set(refresh) & set(keep)):
            raise ValueError("limit is positive; refresh and keep cannot name one op")
        pairs = refresh.items() if sliced else ()
        slices = [{"op": o.name, "sql": v._view, "params": json.dumps(v._params)} for o, v in pairs]
        options = {"follow": follow, "slices": slices, "keep": [o.name for o in keep], "limit": limit}
        options |= {"name": name, "refresh": [] if sliced else [o.name for o in refresh]}
        meta = {"targets": [repr(t) for t in targets], "client_host": socket.gethostname()}
        git = blob.git_state()  # its processes run while the graph and bundle build
        graph = ir.graph_ir([*targets, *self._yields(targets)], self._conn._lock, ops := [])
        blobs = dict([blob.bundle([o for o, _ in ops])]) if ops else {}  # SQL runs ship no code
        try:
            meta["bundle"] = next(iter(blobs), None)
            meta["ops"] = list({(key, o.name): _op_row(o, key) for o, key in ops}.values())
            meta["git_commit"], meta["git_dirty_hash"] = git()
            for node, _ in json.loads(graph)["nodes"]:  # what this run submits is no longer pending
                col = node.get("Column", {})
                t = self._tables.get(col.get("table"))
                if t is not None and col["column"] in t._columns:
                    self._sent[col["table"], col["column"]] = t._columns[col["column"]]._node
            return Job(
                self._conn, self._conn._rt.run(graph, worker_defs(self._workers), options, meta, paths(blobs))
            )
        finally:
            for f in blobs.values():  # the runtime read it during the call
                os.unlink(f)

    def _yields(self, targets) -> list[Table]:
        """Named tables writing the yields of a listed `.result`'s call: listing it fills them."""
        calls = [v._table for v in targets if isinstance(v, Value) and v._table is not None]
        writes = lambda t: any(_source(w) in calls for w, _ in t._writers.values())
        return list(filter(writes, self._tables.values()))

    def diagram(self, *targets: Column | Table | Value) -> dict:
        if not targets:
            raise ValueError("diagram needs at least one target")
        if any(not isinstance(t, Column | Table | Value) for t in targets):
            raise TypeError("diagram targets are Columns, Tables or Values")
        return self._conn._rt.diagram(ir.graph_ir(list(targets), self._conn._lock))

    def job(self, id: str) -> "Job":
        self._conn._rt.job_status(id)
        return Job(self._conn, id)

    def drop(self, name: str) -> None:
        self._conn._rt.drop(name)

    def rename(self, old: str, new: str) -> Table:
        self._conn._rt.rename(old, _name(new, "new table name"))
        return Table(self._conn, name=new, existing=True)

    def gc(self, target: str | None = None) -> dict:
        return self._conn._rt.gc(target)

    def sql(self, query: str, params: Sequence[Any] | Mapping[str, Any] | None = None) -> "Result":
        typed(query=(query, str))
        params, pending, conn = sql_params(params), self._pending(), self._conn  # not self: see Conn
        return Result(lambda: conn._rt.sql(query, params, **pending), query)

    def _pending(self) -> dict:
        """`pending=`: the IR (as `run` sends it) of this handle's columns no run has submitted and its
        `Table.of` views, which SQL and `get` read as recipes with no cells yet (definitions.md)."""
        tables, sent = self._tables.values(), self._sent
        refs = []
        for t in tables:
            refs += [c for n, c in t._columns.items() if sent.get((t.name, n)) is not c._node]
            refs += t._ofs.values()
        return {"pending": ir.graph_ir(refs, self._conn._lock)} if refs else {}

    def get(self, ref: Value | Column | str) -> Any:
        typed(ref=(ref, Value | Column | str))  # a str is a blob hash
        if isinstance(ref, str):
            return self._conn._blob(ref, self._conn._rt.get_blob(ref)[0])
        if isinstance(ref, Value):
            name = ir.source(ref._table)[0] if ref._table is not None else ref._node.op.name
            return self._conn._decode(self._conn._rt.get_value(name, list(ref._fields)))[0]["value"]
        if ref._name is None or ref._table.name is None or ref._fields:
            raise ValueError(f"p.get reads a whole stored named column, not {ref!r}; select parts with p.sql")
        got = self._conn._rt.get_column(ref._table.name, ref._name, **self._pending())
        rows = (self._conn._decode(b.select([0]).rename_columns(["value"])) for b in got.to_batches())
        return [r["value"] for r in itertools.chain.from_iterable(rows)]

    def actor(self, name: str, op: Op, *, idle: str | None = "10m") -> "Actor":
        _name(name, "actor name")
        typed(idle=(idle, str | None))
        if not isinstance(op, Op) or not op.is_class:
            raise TypeError("an actor wraps a class op")
        cls, public = op.fn, [m for m in dir(op.fn) if not m.startswith("_")]
        generators = [
            m
            for m in public
            if inspect.isgeneratorfunction(getattr(cls, m)) or inspect.isasyncgenfunction(getattr(cls, m))
        ]
        reserved = [m for m in ("stop", "__enter__", "__exit__") if m in vars(cls)]
        if op.batch or op.by or op.streams or op.concurrency > 1 or generators or reserved:
            raise ValueError(
                f"an actor takes no batch, by, stream, concurrency > 1, generator methods "
                f"{generators} or stop/__enter__/__exit__ {reserved}"
            )
        m = None if idle is None else _IDLE.fullmatch(idle)
        if idle is not None and m is None:
            raise ValueError(f"idle {idle!r}: nonnegative seconds, minutes or hours, as '90s', '10m', '2h'")
        if name in self._tables or name in self._actors:
            raise ValueError(f"{name!r} names a table or an actor of this handle")
        self._actors[name] = Actor(self._conn, name, op, m and int(m[1]) * {"s": 1, "m": 60, "h": 3600}[m[2]])
        return self._actors[name]


def _op_row(o: Op, key: bytes) -> dict:
    """The `fg.ops` row of an op this run submits under `key`, from its walk."""
    w, lists = o.walk, ("packages", "reaches")
    row = {"name": o.name, "op_key": key.hex(), "code_hash": w.code.hex(), "doc": inspect.getdoc(o.fn)}
    return {**row, **{k: json.dumps(list(getattr(w, k))) for k in lists}, "returns": o.returns}


def _source(ref: Table | Column) -> Table:
    """The table a writer copies, through column writers and `Table.of`."""
    t = ref if isinstance(ref, Table) else ref._table
    return t._of[0] if t._of is not None else t
