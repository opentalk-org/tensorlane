"""Projects, jobs and results: entry-point validation (definitions.md, workers.md), then one call
into the native runtime (`fieldgraph._native`, loaded on first use) per operation."""

import functools
import json
import re
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import Any, Self

import pyarrow as pa

from fieldgraph import codec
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
        self.name, self._store, self._cluster, self._workers = name, store, cluster, {}

    @functools.cached_property
    def _rt(self):
        from fieldgraph import _native

        if self._cluster:
            return _native.Client(self.name, self._cluster, self._store)
        return _native.Runtime(self.name, self._store)

    def __repr__(self) -> str:
        return f"Project({self.name})"

    def _edit(self, kind: str, table: Table, *args) -> None:
        getattr(self._rt, kind)(table.name, *args)

    def table(self, name: str, source: Iterable[Mapping | Any] | Table | Column | None = None, *,
              store: bool | str | None = None, index: Sequence[str] = (), doc: str | None = None,
              disk_cache: bool | None = None) -> Table:  # fmt: skip
        _name(name, "table name")
        _placement(store, index, doc)
        if isinstance(source, Value) or not isinstance(disk_cache, bool | None):
            raise TypeError("a table source is rows, a Table, a Column or None; disk_cache is a bool")
        t = Table(self, name=name, editable=not isinstance(source, Table | Column))
        options = {"store": store, "index": list(index), "doc": doc, "disk_cache": disk_cache}
        if isinstance(source, Table | Column):
            self._rt.define_writer(name, source, options)
        elif source is None:
            self._rt.declare(name, options)
        else:
            blobs = {}
            self._rt.sync(name, codec.encode_rows(list(source), blobs), blobs, options)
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

    def run(self, *targets: Column | Table | Value, follow: bool = False,
            refresh: Sequence[Op] | Mapping[Op, Table] = (), keep: Sequence[Op] = (), limit: int | None = None,
            name: str | None = None) -> "Job":  # fmt: skip
        from fieldgraph.bind import graph_ir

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
        options = {"follow": follow, "refresh": refresh, "keep": list(keep), "limit": limit, "name": name}
        return Job(self, self._rt.run(graph_ir(list(targets), None), self._workers, options))

    def diagram(self, *targets: Column | Table | Value) -> dict:
        from fieldgraph.bind import graph_ir

        if not targets:
            raise ValueError("diagram needs at least one target")
        return self._rt.diagram(graph_ir(list(targets), None))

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
        params = json.loads(json.dumps(params, default=str))
        return Result(lambda: self._rt.sql(query, params))

    def get(self, ref: Value | Column | str) -> Any:
        if not isinstance(ref, Value | Column | str):
            raise TypeError("p.get takes a Value, a Column or a blob hash")
        return self._rt.get(ref)

    def actor(self, name: str, op: Op, *, idle: str | None = "10m") -> "Actor":
        _name(name, "actor name")
        if not isinstance(op, Op) or not op.is_class:
            raise TypeError("an actor wraps a class op")
        if op.batch or op.by or op.streams or op.concurrency > 1:
            raise ValueError("an actor takes no batch, by, stream or concurrency > 1")
        m = None if idle is None else _IDLE.fullmatch(idle)
        if idle is not None and m is None:
            raise ValueError(f"idle {idle!r}: nonnegative seconds, minutes or hours, as '90s', '10m', '2h'")
        return Actor(self, name, op, m and int(m[1]) * {"s": 1, "m": 60, "h": 3600}[m[2]])


class Job:
    def __init__(self, project: Project, job_id: str):
        self._project, self.id = project, job_id

    @property
    def status(self) -> str:
        return self._project._rt.job_status(self.id)

    def __repr__(self) -> str:
        return f"Job({self.id})"

    def wait(self, timeout: float | None = None) -> "Job":
        self._project._rt.wait(self.id, timeout)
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
        self._project, self._name, self._op, self._idle = project, name, op, idle

    def __getattr__(self, method: str) -> Callable[..., "Future"]:
        if method.startswith("_") or not callable(getattr(self._op.fn, method, None)):
            raise AttributeError(method)
        return lambda *args, **kwargs: Future(
            self, self._project._rt.actor_call(self._name, method, args, kwargs)
        )

    def stop(self) -> None:
        self._project._rt.actor_stop(self._name)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop()


class Future:
    def __init__(self, actor: Actor, reply: Any):
        self._actor, self._reply = actor, reply

    def result(self, timeout: float | None = None) -> Any:
        return self._reply.result(timeout)
