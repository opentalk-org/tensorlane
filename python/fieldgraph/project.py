"""Projects, jobs and results: entry-point validation (definitions.md, workers.md), then one call
into the native runtime (`fieldgraph._native`, loaded on first use) per operation."""

import functools
import inspect
import json
import os
import pathlib
import re
import socket
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import Any, Self

import pyarrow as pa

from fieldgraph import blob, codec, ir, walker
from fieldgraph.bind import Column, Op, Table, Value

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
    if not isinstance(name, str):
        raise TypeError(f"a {what} is a str")
    if not name or "." in name or name.startswith("_"):
        raise ValueError(f"{what} {name!r}: nonempty, no '.', no leading '_'")
    return name


def _placement(store, index, doc) -> None:
    if isinstance(index, str) or not isinstance(store, bool | str | None):
        raise TypeError("index is a sequence of column names; store is None, True or a URI")
    if store is False or store == "" or len(set(index)) != len(index) or "" in index:
        raise ValueError("store is not False or empty; index names are distinct and nonempty")
    if doc is not None and not (isinstance(doc, str) and doc.strip()):
        raise ValueError("doc is None or nonblank text")


def project(name: str, *, store: str | None = None, cluster: str | None = None) -> "Project":
    if not isinstance(name, str):
        raise TypeError("a project name is a str")
    if not name or "/" in name:
        raise ValueError(f"project name {name!r}: nonempty, without '/'")
    p = Project(name, store, cluster=cluster)
    _ = p._rt  # opening creates the store and cache
    return p


class Project:
    def __init__(self, name: str, store: str | None, *, cluster: str | None = None):
        self.name, self._store, self._cluster, self._workers, self._tables = name, store, cluster, {}, {}
        self._sent: dict[tuple[str, str], object] = {}  # (table, column) → the node a run last submitted

    @functools.cached_property
    def _rt(self):
        from fieldgraph import _native

        if self._cluster:
            ca = os.environ.get("FG_CA") or str(pathlib.Path.home() / ".fieldgraph" / "ca.pem")
            if not os.path.exists(ca):
                raise FileNotFoundError(f"cluster CA {ca} (FG_CA or ~/.fieldgraph/ca.pem)")
            return _native.Client(self.name, self._cluster, self._store)
        return _native.Runtime(self.name, self._store)

    def __repr__(self) -> str:
        return f"Project({self.name})"

    def _edit(self, kind: str, table: Table, *args) -> None:
        """`append(rows)`, `update(id, values)` or `delete(id)`, encoded here."""
        blobs = {}
        if kind == "append" and args[0]:
            self._rt.append(table.name, codec.encode_rows(args[0], blobs), _paths(blobs))
        elif kind == "update":
            self._rt.update(table.name, args[0], codec.encode_rows([args[1]], blobs), _paths(blobs))
        elif kind == "delete":
            self._rt.delete(table.name, args[0])

    def _decode(self, batch: pa.RecordBatch) -> list[dict]:
        return codec.decode(batch, lambda h, at: pathlib.Path(self._rt.get_blob(h)))

    def table(self, name: str, source: Iterable[Mapping | Any] | Table | Column | None = None, *,
              store: bool | str | None = None, index: Sequence[str] = (), doc: str | None = None,
              disk_cache: bool | None = None) -> Table:  # fmt: skip
        _name(name, "table name")
        _placement(store, index, doc)
        if isinstance(source, Value) or not isinstance(disk_cache, bool | None):
            raise TypeError("a table source is rows, a Table, a Column or None; disk_cache is a bool")
        t = self._tables.get(name)
        if t is None or not (t._writers and (source is None or isinstance(source, Table | Column))):
            t = self._tables[name] = Table(self, name=name, editable=not isinstance(source, Table | Column))
        options = {"store": store, "index": list(index), "doc": doc, "disk_cache": disk_cache}
        if isinstance(source, Table | Column):
            src, column = ir.source(source)
            self._rt.define_writer(name, src, column, options)
            t._writers[src] = (source, column)
        elif source is None:
            self._rt.declare(name, options)
        else:
            blobs = {}
            self._rt.sync(name, codec.encode_rows(list(source), blobs), _paths(blobs), options)
        return t

    def view(self, name: str, sql: str, *, params: Mapping[str, Any] | None = None, store: bool | str = True,
             index: Sequence[str] = (), doc: str | None = None, disk_cache: bool = False) -> Table:  # fmt: skip
        _name(name, "view name")
        _placement(store, index, doc)
        if not isinstance(sql, str) or not sql.strip():
            raise ValueError("a view's SQL is a nonempty string")
        if store is False and (index or disk_cache):
            raise ValueError("a view with store=False takes no index and no disk_cache")
        if store is not False and _NOW.search(sql):
            raise ValueError("a stored view cannot read now() or current_timestamp")
        t = Table(self, name=name)
        t._set(_view=sql, _params=json.loads(json.dumps(params or {}, default=str)))
        if store is False:
            self._rt.define_view(name, sql, t._params)
        return t

    def worker(self, name: str, *, ops: Sequence[Op | Callable | str], env: str | None = None, cpu: float = 1,
               gpu: float = 0, memory: str = "4GB", count: int = 1, hosts: str | Sequence[str] = "*") -> None:  # fmt: skip
        if any(not (isinstance(o, Op | str) or getattr(o, "_fg_graph", False)) for o in ops):
            raise TypeError("worker ops are Ops, graph wrappers or op names")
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
        self._workers[name] = {"ops": list(ops), "env": env, "cpu": cpu, "gpu": gpu, "memory": memory,
                               "count": count, "hosts": hosts}  # fmt: skip

    def _lock(self, node) -> dict[str, str] | None:
        """The package versions of the worker that runs `node`'s op, when its `env` is a project
        directory (its `uv.lock`, as the node builds it); None: this environment. The narrowest
        listing wins (an op before an `fg.graph`), then the worker name."""
        groups = {g.name.rpartition("#")[0] for g in node.groups}
        listed = sorted((getattr(e, "_fg_graph", False), name, w["env"]) for name, w in self._workers.items()
                        for e in w["ops"] if (e.__qualname__ in groups if getattr(e, "_fg_graph", False)
                                              else (e.name if isinstance(e, Op) else e) == node.op.name))  # fmt: skip
        env = listed[0][2] if listed else None
        if env is None or env.startswith("docker://"):
            return None
        try:
            return walker.lock_versions(pathlib.Path(env) / "uv.lock")
        except (OSError, ValueError):  # an env that does not build fails its job, naming the env
            return None

    def run(self, *targets: Column | Table | Value, follow: bool = False,
            refresh: Sequence[Op] | Mapping[Op, Table] = (), keep: Sequence[Op] = (), limit: int | None = None,
            name: str | None = None) -> "Job":  # fmt: skip
        if not targets:
            raise ValueError("run needs at least one target")
        sliced = isinstance(refresh, Mapping)
        if (
            any(not isinstance(t, Column | Table | Value) for t in targets)
            or (limit is not None and (isinstance(limit, bool) or not isinstance(limit, int)))
            or any(not isinstance(o, Op) for o in [*refresh, *keep])
            or (sliced and any(not isinstance(v, Table) or v._view is None for v in refresh.values()))
        ):
            raise TypeError("targets are refs; limit is an int; refresh and keep hold Ops; slices are views")
        if (limit is not None and limit < 1) or (not sliced and set(refresh) & set(keep)):
            raise ValueError("limit is positive; refresh and keep cannot name one op")
        slices = [{"op": o.name, "sql": v._view, "params": json.dumps(v._params)} for o, v in refresh.items()] if sliced else []  # fmt: skip
        options = {"follow": follow, "refresh": [] if sliced else [o.name for o in refresh],
                   "slices": slices, "keep": [o.name for o in keep], "limit": limit, "name": name}  # fmt: skip
        meta = {"targets": [repr(t) for t in targets], "client_host": socket.gethostname()}
        graph = ir.graph_ir([*targets, *self._yields(targets)], self._lock, ops := [])
        meta["bundle"], path = blob.bundle([o for o, _ in ops])
        meta["ops"] = list({key: _op_row(o, key) for o, key in ops}.values())
        meta["git_commit"], meta["git_dirty_hash"] = blob.git_state()
        for node, _ in json.loads(graph)["nodes"]:  # what this run submits is no longer pending
            col = node.get("Column", {})
            t = self._tables.get(col.get("table"))
            if t is not None and col["column"] in t._columns:
                self._sent[col["table"], col["column"]] = t._columns[col["column"]]._node
        return Job(
            self, self._rt.run(graph, _workers(self._workers), options, meta, {meta["bundle"]: str(path)})
        )

    def _yields(self, targets) -> list[Table]:
        """Named tables writing the yields of a listed `.result`'s call: listing it fills them."""
        calls = [v._table for v in targets if isinstance(v, Value) and v._table is not None]
        return [t for t in self._tables.values() if any(_source(w) in calls for w, _ in t._writers.values())]

    def diagram(self, *targets: Column | Table | Value) -> dict:
        if not targets:
            raise ValueError("diagram needs at least one target")
        if any(not isinstance(t, Column | Table | Value) for t in targets):
            raise TypeError("diagram targets are Columns, Tables or Values")
        return self._rt.diagram(ir.graph_ir(list(targets), self._lock))

    def job(self, id: str) -> "Job":
        self._rt.job_status(id)
        return Job(self, id)

    def drop(self, name: str) -> None:
        self._rt.drop(name)

    def rename(self, old: str, new: str) -> Table:
        self._rt.rename(old, _name(new, "table name"))
        return Table(self, name=new, existing=True)

    def gc(self, target: str | None = None) -> dict:
        return self._rt.gc(target)

    def sql(self, query: str, params: Sequence[Any] | Mapping[str, Any] | None = None) -> "Result":
        if isinstance(params, str):
            raise TypeError("params is a sequence or a mapping")
        params, pending = json.loads(json.dumps(params, default=str)), self._pending()
        return Result(lambda: self._rt.sql(query, params, **pending))

    def _pending(self) -> dict:
        """`pending=`: the IR (as `run` sends it) of the columns assigned on this handle that no run
        has submitted, which SQL and `get` read as recipes with no cells yet (definitions.md)."""
        refs = [c for t in self._tables.values() for name, c in t._columns.items() if self._sent.get((t.name, name)) is not c._node]  # fmt: skip
        return {"pending": ir.graph_ir(refs, self._lock)} if refs else {}

    def get(self, ref: Value | Column | str) -> Any:
        if not isinstance(ref, Value | Column | str):
            raise TypeError("p.get takes a Value, a Column or a blob hash")
        if isinstance(ref, str):
            return pathlib.Path(self._rt.get_blob(ref))
        if isinstance(ref, Value):
            name = ir.source(ref._table)[0] if ref._table is not None else ref._node.op.name
            return self._decode(self._rt.get_value(name, list(ref._fields)))[0]["value"]
        if ref._name is None or ref._table.name is None:
            raise ValueError("p.get reads a stored named column, not an unnamed expression")
        got = self._rt.get_column(ref._table.name, ref._name, **self._pending())
        return [r["value"] for b in got.to_batches() for r in self._decode(_column_batch(b))]

    def actor(self, name: str, op: Op, *, idle: str | None = "10m") -> "Actor":
        _name(name, "actor name")
        if not isinstance(op, Op) or not op.is_class:
            raise TypeError("an actor wraps a class op")
        cls, public = op.fn, [m for m in dir(op.fn) if not m.startswith("_")]
        generators = [m for m in public if inspect.isgeneratorfunction(getattr(cls, m)) or inspect.isasyncgenfunction(getattr(cls, m))]  # fmt: skip
        reserved = [m for m in ("stop", "__enter__", "__exit__") if m in vars(cls)]
        if op.batch or op.by or op.streams or op.concurrency > 1 or generators or reserved:
            raise ValueError(f"an actor takes no batch, by, stream, concurrency > 1, generator methods "
                             f"{generators} or stop/__enter__/__exit__ {reserved}")  # fmt: skip
        m = None if idle is None else _IDLE.fullmatch(idle)
        if idle is not None and m is None:
            raise ValueError(f"idle {idle!r}: nonnegative seconds, minutes or hours, as '90s', '10m', '2h'")
        return Actor(self, name, op, m and int(m[1]) * {"s": 1, "m": 60, "h": 3600}[m[2]])


def _op_row(o: Op, key: bytes) -> dict:
    """The `fg.ops` row of an op this run submits under `key`, from its walk."""
    w = o.walk
    return {"name": o.name, "op_key": key.hex(), "code_hash": w.code.hex(), "doc": inspect.getdoc(o.fn),
            "packages": json.dumps(list(w.packages)), "reaches": json.dumps(list(w.reaches))}  # fmt: skip


class Job:
    def __init__(self, project: Project, job_id: str):
        self._project, self.id, self._final = project, job_id, None

    @property
    def status(self) -> str:
        return self._final or self._ended(self._project._rt.job_status(self.id))

    def _ended(self, state: str) -> str:
        """`state`, cached on this handle once terminal: a terminal job's summary prints once."""
        if state not in ("queued", "running"):
            self._final = state
        return state

    def __repr__(self) -> str:
        return f"Job({self.id})"

    def wait(self, timeout: float | None = None) -> "Job":
        if self._final is None:
            self._ended(self._project._rt.wait(self.id, timeout))
        return self

    def cancel(self) -> None:
        self._project._rt.cancel(self.id)

    def progress(self) -> "Result":
        batches = list(self._project._rt.progress(self.id))
        return Result(lambda: iter(batches))

    def logs(self, *, op: Op | str | None = None, follow: bool = False) -> Iterator[str]:
        return self._project._rt.logs(self.id, op.name if isinstance(op, Op) else op, follow)

    def pin(self) -> None:
        self._project._rt.pin(self.id)


class Result:
    def __init__(self, open_reader: Callable[[], Iterable[pa.RecordBatch]]):
        self._open = open_reader

    def __iter__(self) -> Iterator[pa.RecordBatch]:
        return iter(self._open())

    def to_arrow(self) -> pa.Table:
        return pa.Table.from_batches(list(self))

    def to_pandas(self):
        return self.to_arrow().to_pandas()

    def to_pylist(self) -> list[dict]:
        return self.to_arrow().to_pylist()


class Actor:
    def __init__(self, project: Project, name: str, op: Op, idle: float | None):
        self._project, self._name, self._op, self._idle, self._opened = project, name, op, idle, False

    def __getattr__(self, method: str) -> Callable[..., "Future"]:
        if method.startswith("_") or not callable(getattr(self._op.fn, method, None)):
            raise AttributeError(method)
        static = inspect.getattr_static(self._op.fn, method)
        sig = inspect.signature(getattr(self._op.fn, method))
        if not isinstance(static, staticmethod | classmethod):  # an instance method: no self
            sig = sig.replace(parameters=list(sig.parameters.values())[1:])

        def call(*args, **kwargs) -> Future:
            bound = sig.bind(*args, **kwargs)
            bound.apply_defaults()
            row = codec.encode({k: [v] for k, v in bound.arguments.items()})
            graph = ir.actor_ir(self._name, self._op, self._project._lock)
            self._opened = True
            return Future(self._project, self._project._rt.actor_call(self._name, graph, method, row, self._idle))  # fmt: skip

        return call

    def stop(self) -> None:
        if self._opened:
            self._project._rt.actor_stop(self._name)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop()


class Future:
    def __init__(self, project: Project, reply: Any):
        self._project, self._reply, self._done = project, reply, ()

    def result(self, timeout: float | None = None) -> Any:
        """The decoded reply; a remote exception is raised again (`worker.remote_error`)."""
        if not self._done:
            row = self._project._decode(self._reply.result(timeout))[0]
            if "type_name" in row:
                from fieldgraph.worker import remote_error

                raise remote_error(row["type_name"], row["message"], row["traceback"])
            self._done = (row["value"],)
        return self._done[0]


def _source(ref: Table | Column) -> Table:
    """The table a writer copies, through column writers and `Table.of`."""
    t = ref if isinstance(ref, Table) else ref._table
    return t._of[0] if t._of is not None else t


def _paths(blobs: dict) -> dict[str, str]:
    return {h: str(p) for h, p in blobs.items()}


def _workers(workers: dict) -> list[dict]:
    """Worker definitions as `Rpc::Run` takes them: ops by name."""

    def entry(o) -> dict:
        if getattr(o, "_fg_graph", False):
            return {"op": o.__qualname__, "graph": o.__qualname__}
        return {"op": o.name if isinstance(o, Op) else o, "graph": None}

    return [{"name": n, **w, "ops": [entry(o) for o in w["ops"]]} for n, w in workers.items()]


def _column_batch(batch: pa.RecordBatch) -> pa.RecordBatch:
    """One batch of `get_column` as `value`, keeping its field's codec tag."""
    field, chunk = batch.schema.field(0), batch.column(0)
    meta = field.metadata or {}
    if (
        codec.TAG not in meta
        and pa.types.is_struct(chunk.type)
        and [f.name for f in chunk.type] == ["data", "shape"]
    ):
        meta = {**meta, codec.TAG: b"tensor:numpy"}  # a computed column's runs keep no top-level tag yet
    if codec.TAG not in meta and chunk.type == codec.BLOB:
        meta = {**meta, codec.TAG: b"blob"}
    return pa.RecordBatch.from_arrays(
        [chunk], schema=pa.schema([field.with_name("value").with_metadata(meta)])
    )
