"""`fg.project`, `Project`, `Job` and `Result`: the client; it holds no table data (but `p.get`)."""

from __future__ import annotations

import json
import os
import pathlib
import re
import socket
import sys
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any

import pyarrow
import pyarrow as pa

if TYPE_CHECKING:
    import pandas

from fieldgraph import _native
from fieldgraph import streaming as _actors
from fieldgraph.cache.keys import blake3_hex, reached
from fieldgraph.graph import ops as _ops
from fieldgraph.graph.ops import Op
from fieldgraph.graph.refs import CallNode, Column, OfNode, Table, Value, ViewNode, Writer, _capture
from fieldgraph.graph.spec import Builder, spec
from fieldgraph.streaming import Actor
from fieldgraph.tables import codec
from fieldgraph.workers import bundle as _bundle


def _register_project(name: str, store: str | None, cluster: str | None) -> None:
    """Record opened projects in ~/.fieldgraph/registry.json so metrics-viewer finds them."""
    if os.environ.get("FG_NO_REGISTRY") == "1":
        return
    try:
        reg_dir = pathlib.Path.home() / ".fieldgraph"
        reg_dir.mkdir(parents=True, exist_ok=True)
        reg_path = reg_dir / "registry.json"
        data: dict[str, Any] = {"projects": {}, "clusters": {}}
        if reg_path.exists():
            try:
                loaded = json.loads(reg_path.read_text())
                if isinstance(loaded, dict):
                    data["projects"] = dict(loaded.get("projects") or {})
                    data["clusters"] = dict(loaded.get("clusters") or {})
            except Exception:
                pass
        if cluster is not None:
            entry: dict[str, Any] = {
                "mode": "cluster",
                "cluster": cluster,
                "updated": time.time(),
            }
            if store is not None:
                entry["store"] = store if "://" in store else os.path.abspath(os.path.expanduser(store))
            ca = os.environ.get("FG_CA")
            if ca:
                entry["ca"] = os.path.abspath(os.path.expanduser(ca))
        else:
            assert store is not None
            entry = {
                "mode": "store",
                "store": store if "://" in store else os.path.abspath(os.path.expanduser(store)),
                "updated": time.time(),
            }
        data["projects"][name] = entry
        tmp = reg_dir / f".registry.{os.getpid()}.{time.time_ns()}.tmp"
        tmp.write_text(json.dumps(data, indent=2) + "\n")
        os.replace(tmp, reg_path)
    except Exception:
        pass


def project(name: str, *, store: str | None = None, cluster: str | None = None) -> Project:
    """Open or create a project."""
    if not isinstance(name, str) or not name or "/" in name:
        raise ValueError("a project name is a non-empty string without '/'")
    if cluster is not None:
        p = Project(name, store, cluster=cluster)
        _register_project(name, store, cluster)
    else:
        resolved = store if store is not None else str(pathlib.Path.home() / ".fieldgraph" / name)
        p = Project(name, resolved)
        _register_project(name, resolved, None)
    _ops._projects.append(p)
    return p


class Result:
    """Streamed query result. Iterating yields pyarrow.RecordBatch."""

    def __init__(self, open_reader: Callable[[], pa.RecordBatchReader]):
        self._open = open_reader

    def __iter__(self) -> Iterator[pyarrow.RecordBatch]:
        yield from self._open()

    def to_arrow(self) -> pyarrow.Table:
        return self._open().read_all()

    def to_pandas(self) -> pandas.DataFrame:
        return self.to_arrow().to_pandas()

    def to_pylist(self) -> list[dict]:
        return self.to_arrow().to_pylist()


_FINAL = frozenset({"succeeded", "partial", "failed", "cancelled"})


class Job:
    """A run of `p.run`: its id, status, progress and logs."""

    id: str

    def __init__(self, project: Project, job_id: str):
        self._project = project
        self.id = job_id
        self._summarized = False
        self._done: dict[str, Any] | None = None

    def _state(self) -> dict[str, Any]:
        if self._done is not None:
            return self._done
        st = self._project._runtime.status(self.id)
        if st["status"] in _FINAL:
            self._done = st
        return st

    @property
    def status(self) -> str:
        return self._state()["status"]

    @property
    def _error(self) -> str | None:
        return self._state()["error"]

    def wait(self, timeout: float | None = None) -> Job:
        st = self._project._runtime.wait(self.id, timeout)
        status = st["status"]
        if status in _FINAL:
            self._done = st
        if status in ("partial", "failed") and not self._summarized:
            self._summarized = True
            self._summarize_failures(status)
        return self

    def _summarize_failures(self, status: str) -> None:
        """Per op with failed rows: rows computed, cached and failed, on stderr."""
        data = self._project._runtime.progress(self.id) or {}
        ops = data.get("ops") or {}
        failed = {op: c for op, c in sorted(ops.items()) if c["failed"]}
        if not failed:
            return
        lines = [f"job {self.id} {status}: rows failed"]
        for op, c in failed.items():
            lines.append(f"  {op}: {c['done']} computed, {c['cached']} cached, {c['failed']} failed")
        lines.append(f"  {data.get('error')}")
        lines.append(
            f"  all: SELECT op, message, count(*) FROM fg.errors WHERE job = '{self.id}' GROUP BY 1, 2"
        )
        print("\n".join(lines), file=sys.stderr)

    def cancel(self) -> None:
        self._project._runtime.cancel(self.id)

    def progress(self) -> Result:
        """Per op: rows done, cached, pending, failed; throughput; workers."""
        data = self._project._runtime.progress(self.id) or {}
        # plan gap: the unit of `started`/`finished` in the progress reply is not stated; the catalog's job rows hold microseconds (`now_micros`), so microseconds are assumed.
        started, finished = data.get("started"), data.get("finished")
        elapsed = None
        if started is not None:
            end = finished / 1e6 if finished is not None else time.time()
            elapsed = (end - started / 1e6) or None
        rows = []
        for op, p in sorted((data.get("ops") or {}).items()):
            pending = max(0, p["rows_in"] - p["done"] - p["cached"] - p["failed"])
            rate = (p["done"] / elapsed) if elapsed else 0.0
            workers = p.get("workers")
            if workers is None:
                workers_map = data.get("workers")
                if isinstance(workers_map, Mapping):
                    workers = workers_map.get(op)
            if workers is None:
                workers = self._project._op_worker_count(op)
            rows.append({**{k: p[k] for k in ("rows_in", "done", "cached")}, "op": op, "pending": pending,
                         "failed": p["failed"], "throughput": rate, "workers": int(workers)})
        ints = ("rows_in", "done", "cached", "pending", "failed")
        schema = pa.schema([("op", pa.string()), *[(k, pa.int64()) for k in ints],
                            ("throughput", pa.float64()), ("workers", pa.int64())])
        table = pa.Table.from_pylist(rows, schema=schema)
        return Result(lambda: table.to_reader())

    def logs(self, *, op: Op | str | None = None, follow: bool = False) -> Iterator[str]:
        """Worker stdout/stderr lines, optionally for one op."""
        name = op.name if isinstance(op, Op) else op
        last = None
        while True:
            finished = self.status not in ("queued", "running")
            # Each poll reads only lines after the last one seen, never the whole log.
            q = "SELECT time, line FROM fg.logs WHERE job = ?" + (" AND op = ?" if name else "")
            params: list[Any] = [self.id] + ([name] if name else [])
            if last is not None:
                q += " AND time > ?"
                params.append(last)
            q += " ORDER BY time"
            for r in self._project.sql(q, params).to_pylist():
                last = r["time"]
                yield r["line"]
            if not follow or finished:
                return
            self._project._runtime.wait(self.id, 0.2)

    def pin(self) -> None:
        """Keep this job's outputs and history regardless of retention."""
        self._project._runtime.pin(self.id)

    def __repr__(self) -> str:
        return f"Job({self.id}, {self.status})"


def _run_worker(link: Any) -> None:
    """A test-mode worker slot: the worker loop over an in-process link (spec 9.4)."""
    from fieldgraph.workers.worker import Worker

    Worker(link).run()


class Project:
    name: str

    def __init__(self, name: str, store: str | None, *, cluster: str | None = None):
        self.name = name
        cache = (
            pathlib.Path(os.environ.get("XDG_CACHE_HOME", pathlib.Path.home() / ".cache"))
            / "fieldgraph"
            / name
        )
        cache.mkdir(parents=True, exist_ok=True)
        self._cluster = cluster
        if cluster is not None:
            token, ca = _credentials()
            self._runtime = _native.Client(name, cluster, ca, token, str(cache))
            if store is not None:  # a client-owned bucket (`fg store set`)
                self._runtime.use_store(store)
            where = f"{cluster}|{name}"
        else:
            self._runtime = _native.Runtime(name, store, str(cache), _run_worker)
            where = self._runtime.store_uri
        self._tables: dict[str, Table] = {}
        self._anonymous: list[Table] = []
        self._declared: set[str] = set()
        # Call sites by the blob hash of a job's pickled sites; a job's code never changes.
        self._job_sites: dict[str, dict[str, Any]] = {}
        # Per table name: the `stored_recipes` reply, fetched once per process.
        self._recipes: dict[str, list[dict[str, Any]]] = {}
        self._workers: dict[str, dict[str, Any]] = {}
        self._bundles = _bundle.Bundles()
        self._uploaded = _UploadedBundles(cache, where)
        # Store roots named by `store=`, as the runtime keeps them (None: the project's own).
        self._locations: dict[str, str | None] = {}
        if cluster is None:
            self._register({"name": "default", "env": None, "cpu": 1.0, "gpu": 0.0, "memory": "4GB", "ops": []})

    def _register(self, w: dict[str, Any]) -> None:
        """Test mode records its worker processes itself (node runtimes record theirs)."""
        keys = ("name", "env", "cpu", "gpu", "memory", "ops")
        spec = {k: w[k] for k in keys} | {"process": str(os.getpid()), "host": socket.gethostname()}
        self._runtime.register_worker(json.dumps(spec | {"transport": "direct"}))

    def __repr__(self) -> str:
        return f"Project({self.name})"

    def _location(self, store: str, table: str) -> str | None:
        """The store root a `store=` URI names (None: the project's own); opened on first use."""
        if store in self._locations:
            return self._locations[store]
        if self._cluster is not None and "://" not in store and not os.path.isabs(store):
            raise ValueError(f"store={store!r}: on a cluster a local store path is absolute")
        try:
            at = self._runtime.open_store(table, store)
        except Exception as e:
            raise ValueError(f"store={store!r}: {e}") from None
        self._locations[store] = at
        return at

    def _all_tables(self) -> Iterable[Table]:
        yield from self._tables.values()
        yield from self._anonymous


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
        """Name a table: literal rows, None, or a writer of its rows (docs/design.md 3.3)."""
        _check_name("table", name)
        if store is False:
            raise ValueError(
                f"p.table({name!r}, store=False): a named table is stored; "
                "leave an op's output unnamed to keep it unstored"
            )
        if not (store is None or store is True or (isinstance(store, str) and store)):
            raise TypeError(f"p.table({name!r}): store= is True, None or a store URI")
        if disk_cache is not None and not isinstance(disk_cache, bool):
            raise TypeError(f"p.table({name!r}): disk_cache= is True, False or None")
        columns = _index_columns(name, index)
        _check_doc(name, doc)
        prev = self._tables.get(name)
        t = self._named_table(name, source, store, disk_cache, columns)
        if store is not None:
            object.__setattr__(t, "_store", store)
        elif prev is not None and t is not prev:
            object.__setattr__(t, "_store", prev._store)
        if index:
            object.__setattr__(t, "_index", columns)
        elif prev is not None and t is not prev:
            object.__setattr__(t, "_index", prev._index)
        if doc is not None:
            object.__setattr__(t, "_doc", doc)
        elif prev is not None and t is not prev:
            object.__setattr__(t, "_doc", prev._doc)
        return t

    def _named_table(
        self,
        name: str,
        source: Iterable[Mapping | Any] | Table | None,
        store: bool | str | None,
        disk_cache: bool | None,
        index: list[str],
    ) -> Table:
        prev = self._tables.get(name)
        eff_store = store if isinstance(store, str) else (prev._store if prev is not None and store is None and isinstance(prev._store, str) else None)
        location = self._location(eff_store, name) if isinstance(eff_store, str) else None

        def declare(disk: bool | None) -> tuple[str | None, bool]:
            # An editable `TableSpec`; the coordinator answers what the project has (no set_index).
            table_spec: dict[str, Any] = {"name": name, "source": "editable", "columns": [], "named": True,
                                          "index": index, "location": location}
            if disk is not None:
                table_spec["disk_cache"] = disk
            return self._runtime.declare(json.dumps(table_spec))

        if source is None:
            if name in self._tables and self._tables[name]._writers is not None:
                t = self._tables[name]
                if disk_cache is not None:
                    object.__setattr__(t, "_disk_cache", disk_cache)
                return t
            if name in self._tables and not self._tables[name]._editable:
                raise ValueError(f"table {name!r} already has a source")
            eff_disk = disk_cache if disk_cache is not None else (prev._disk_cache if prev is not None else None)
            kind, kept = declare(eff_disk)
            if kind is not None:
                # An op's output or view the project has, read as committed (a loop may fill it).
                t = Table(self, name=name, existing=True)
            else:
                t = Table(self, name=name, editable=True)
            object.__setattr__(t, "_disk_cache", kept if disk_cache is not None or prev is None else prev._disk_cache)
            self._tables[name] = t
            self._declared.add(name)
            return t
        if isinstance(source, Table | Column):
            return self._add_writer(name, source, disk_cache)
        if isinstance(source, Value):
            raise TypeError("p.table(name, source) takes rows, a Table or a Column, not a Value")
        rows = [_row_dict(r) for r in source]
        # The id check and `unfit` run over every row before any request leaves (C8).
        batch = _encode_rows(rows, self._put_blobs)
        _, kept = declare(bool(disk_cache))
        self._runtime.sync_literal(name, batch)
        t = Table(self, name=name, editable=True)
        object.__setattr__(t, "_disk_cache", kept)
        self._tables[name] = t
        return t

    def _add_writer(self, name: str, source: Table | Column, disk_cache: bool | None) -> Table:
        """`p.table(name, X)`: X writes rows of `name`; a writer of the same name is replaced."""
        writer_name, writer = _writer(name, source)
        t = self._tables.get(name)
        if t is None or t._writers is None:
            if t is not None and t._editable and name not in self._declared:
                raise ValueError(
                    f"p.table({name!r}, …): {name} is an editable table with rows in this script; "
                    f"give its rows a table of their own (p.table('{name}_rows', rows)) and add that"
                )
            if t is None:
                t = Table(self, name=name)
                self._tables[name] = t
            # A table declared by name (a feedback loop's, or the project's) gets its rows here.
            object.__setattr__(t, "_editable", False)
            object.__setattr__(t, "_existing", False)
            object.__setattr__(t, "_writers", {})
            self._declared.discard(name)
        if writer.table is t or (writer.table is not None and _writes(writer.table, t)):
            raise ValueError(f"p.table({name!r}, …): that reads {name} itself")
        _check_types(name, t._writers, writer_name, writer)
        t._writers.pop(writer_name, None)
        t._writers[writer_name] = writer
        if writer.node is not None and isinstance(source, Table) and source is not t:
            # Columns named on these rows before the table was (in a @fg.graph) are its columns.
            for column, node in source._columns.items():
                if t._columns.get(column, node) is not node:
                    raise ValueError(f"p.table({name!r}, …): column {column!r} is defined twice")
                t._columns[column] = node
            for node_id, hidden in source._hidden.items():
                t._hidden.setdefault(node_id, hidden)
            source._columns.clear()
            source._hidden.clear()
            object.__setattr__(source, "_writes_into", t)
        if writer.node is None:
            _capture(t)  # its copying writers run as a node of the enclosing @fg.graph
        if disk_cache is not None:
            object.__setattr__(t, "_disk_cache", disk_cache)
        return t

    def _append(self, table: str, rows: Iterable[Mapping | Any]) -> None:
        recs = [_row_dict(r) for r in rows]
        if recs:
            self._runtime.append(table, _encode_rows(recs, self._put_blobs))

    def _update(self, table: str, row_id: str, values: Mapping[str, Any]) -> None:
        if not values:
            raise ValueError("update() needs at least one column value")
        rec = {"id": row_id, **values}
        self._runtime.update(table, _encode_rows([rec], self._put_blobs))

    def _delete(self, table: str, row_id: str) -> None:
        self._runtime.delete(table, [str(row_id)])

    def _put_blobs(self, paths: list[pathlib.Path], hashes: list[str | None]) -> list[str]:
        """The files of one batch in one call (spec 5.59); a None hash: a packed directory."""
        for p in paths:
            if not p.exists():
                raise FileNotFoundError(f"file {p} does not exist")
        return self._runtime.put_blobs([str(p) for p in paths], hashes)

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
        """A SQL node over other tables."""
        _check_doc(name, doc)
        if not isinstance(disk_cache, bool):
            raise TypeError(f"p.view({name!r}): disk_cache= is True or False")
        if disk_cache and store is False:
            raise ValueError(f"view {name!r}: disk_cache= keeps stored rows; a store=False view keeps none")
        if not (isinstance(store, bool) or (isinstance(store, str) and store)):
            raise TypeError(f"p.view({name!r}): store= is True, False or a store URI")
        if isinstance(store, str):
            self._location(store, name)
        _check_name("view", name)
        columns = _index_columns(name, index)
        if columns and not store:
            raise ValueError(f"view {name!r}: index= indexes stored rows; a store=False view keeps none")
        if not isinstance(sql, str) or not sql.strip():
            raise ValueError("p.view needs a SQL query")
        if store and _uses_now(sql):
            raise ValueError(f"view {name!r} uses now(), which is not reproducible: make it store=False")
        if _native.selects_id(sql) is False:
            raise ValueError(f"view {name!r} must select a unique _id (`*` includes it)")
        inputs = _native.referenced_tables(sql)
        params = _sql_params(dict(params or {}))
        if not store:
            self._runtime.define_view(name, sql, json.dumps(params), False)
        t = Table(self, name=name, node=ViewNode(sql, params, store is not False, inputs))
        object.__setattr__(t, "_store", store)
        object.__setattr__(t, "_disk_cache", disk_cache)
        object.__setattr__(t, "_index", columns)
        object.__setattr__(t, "_doc", doc)
        self._tables[name] = t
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
        """Define a kind of worker process."""
        if count < 1 or cpu < 0 or gpu < 0:
            raise ValueError("count >= 1, cpu >= 0 and gpu >= 0 are required")
        if (
            env is not None
            and env.startswith("docker://")
            and not re.fullmatch(r"docker://[^@\s]+@sha256:[0-9a-f]{64}", env)
        ):
            raise ValueError(
                f"env={env!r}: a docker env names its image by digest, docker://<image>@sha256:<64 hex>"
            )
        names = []
        for o in ops:
            if isinstance(o, Op):
                o._env = env
                names.append(o.name)
            elif isinstance(o, str):
                names.append(o)
            elif callable(o) and hasattr(o, "__fg_graph__"):
                names.append(o.__fg_graph__)
            else:
                raise TypeError("p.worker(ops=) takes Ops, graphs or op names")
        self._workers[name] = {
            "name": name,
            "ops": names,
            "env": env,
            "cpu": float(cpu),
            "gpu": float(gpu),
            "memory": memory,
            "count": count,
            "hosts": [hosts] if isinstance(hosts, str) else list(hosts),
        }

    def _op_worker_count(self, op_name: str) -> int:
        """Configured worker process count for `op_name` (narrowest listing wins; default 1)."""
        graphs = _graph_ops()
        best: tuple[int, str, int] | None = None
        for w in self._workers.values():
            for o in w["ops"]:
                inner = graphs.get(o, {o})
                if op_name in inner:
                    cand = (len(inner), w["name"], int(w["count"]))
                    if best is None or cand[:2] < best[:2]:
                        best = cand
        return best[2] if best is not None else 1

    def _op_envs(self) -> dict[str, str | None]:
        """The env of the worker serving each op a worker lists (the narrowest listing)."""
        graphs = _graph_ops()
        best: dict[str, tuple[int, str, str | None]] = {}
        for w in self._workers.values():
            for o in w["ops"]:
                inner = graphs.get(o, {o})
                for name in inner:
                    prev = best.get(name)
                    if prev is not None and prev[0] == len(inner) and prev[2] != w["env"]:
                        raise ValueError(
                            f"op {name!r} is served by workers {prev[1]!r} and {w['name']!r}, "
                            "whose envs differ: its key follows one env"
                        )
                    if prev is None or (len(inner), w["name"]) < prev[:2]:
                        best[name] = (len(inner), w["name"], w["env"])
        return {name: env for name, (_, _, env) in best.items()}

    def _worker_specs(self, ops: set[str]) -> list[dict[str, Any]]:
        """Worker definitions listing only this run's ops; graphs fused; narrowest listing wins."""
        graphs = _graph_ops()
        owner: dict[str, tuple[int, str]] = {}
        for w in self._workers.values():
            for o in w["ops"]:
                inner = graphs.get(o, {o})
                for name in inner & ops:
                    best = owner.get(name)
                    if best is None or (len(inner), w["name"]) < best:
                        owner[name] = (len(inner), w["name"])
        out = []
        for w in self._workers.values():
            served: list[str] = []
            for o in w["ops"]:
                for name in sorted(graphs[o]) if o in graphs else [o]:
                    if name in ops and owner[name][1] == w["name"] and name not in served:
                        served.append(name)
            out.append({**w, "ops": served, "fused": any(o in graphs for o in w["ops"])})
        return out


    def run(
        self,
        *targets: Column | Table | Value,
        follow: bool = False,
        refresh: Sequence[Op] | Mapping[Op, Table] = (),
        keep: Sequence[Op] = (),
        limit: int | None = None,
        name: str | None = None,
    ) -> Job:
        """Run the nodes that produced the targets; nothing else runs."""
        if not targets:
            raise ValueError("p.run needs at least one target")
        if limit is not None and (not isinstance(limit, int) or limit < 1):
            raise ValueError("limit= is a positive int")
        slices: dict[str, dict] = {}
        if isinstance(refresh, Mapping):
            for op, view in refresh.items():
                node = getattr(view, "_node", None)
                if not isinstance(op, Op) or not isinstance(node, ViewNode):
                    raise TypeError("refresh={op: slice} maps Ops to views of row _ids (p.view)")
                slices[op.name] = {"sql": node.sql, "params": _sql_params(node.params)}
            refresh = ()
        for name_, ops in (("refresh", refresh), ("keep", keep)):
            for r in ops:
                if not isinstance(r, Op):
                    raise TypeError(f"{name_}= takes Ops")
        request, bundle, call_sites = spec(
            self, targets, refresh=refresh, keep=keep, limit=limit, follow=follow, name=name, slices=slices
        )
        return Job(self, self._submit(request, bundle, call_sites))

    def _submit(self, request: dict[str, Any], bundle: tuple[str, bytes], call_sites: bytes) -> str:
        """Spec 9.5: bundle only when unrecorded; record after a job id; one BundleMissing retry."""
        if self._cluster is None:
            for w in request["graph"]["workers"]:
                self._register(w)
        hash_, tar = bundle
        text = json.dumps(request)
        send = not self._uploaded.has(hash_)
        for attempt in range(2):
            if send:
                self._runtime.upload_bundle(hash_, tar)
            try:
                job = self._runtime.submit(text, call_sites)
            except _native.BundleMissing:
                if attempt:
                    raise
                send = True
                continue
            self._uploaded.add(hash_)
            return job
        raise AssertionError("unreachable")

    def diagram(self, *targets: Column | Table | Value) -> dict:
        """The nodes that produce the targets as `fg graph` prints them; runs nothing."""
        if not targets:
            raise ValueError("p.diagram needs at least one target")
        b = Builder(self)
        b.targets(targets)
        return json.loads(self._runtime.diagram(json.dumps(b.spec()), 2))

    def job(self, id: str) -> Job:
        """Attach to an existing job."""
        self._runtime.status(id)
        return Job(self, id)

    def drop(self, name: str) -> None:
        """Remove a table or view from the definitions; see the API stub."""
        self._runtime.drop(name)
        self._tables.pop(name, None)
        self._declared.discard(name)
        self._anonymous = [t for t in self._anonymous if t.name != name]
        self._recipes.pop(name, None)
        for k in [k for k in self._recipes if k.startswith(f"{name}.")]:
            self._recipes.pop(k, None)
        for k, recs in list(self._recipes.items()):
            if any(r.get("job") == name for r in recs):
                self._recipes.pop(k, None)

    def rename(self, old: str, new: str) -> Table:
        """Rename a table or view in storage and catalog; returns the renamed Table."""
        self._runtime.rename_table(old, new)
        self._tables.pop(old, None)
        if old in self._declared:
            self._declared.discard(old)
            self._declared.add(new)
        self._recipes.pop(old, None)
        self._recipes.pop(new, None)
        for k in [k for k in self._recipes if k.startswith(f"{old}.")]:
            self._recipes.pop(k, None)
        return self.table(new)

    def gc(self, target: str | None = None) -> dict:
        """Remove old data now, as `fg gc`; see the API stub."""
        return self._runtime.gc(target)

    def sql(self, query: str, params: Sequence[Any] | Mapping[str, Any] | None = None) -> Result:
        """Read-only query over committed data, streamed back."""
        if params is not None and not isinstance(params, Sequence | Mapping) or isinstance(params, str):
            raise TypeError("params is a list or a dict")
        values = (
            None
            if params is None
            else _sql_params(list(params) if isinstance(params, Sequence) else dict(params))
        )
        envs = self._op_envs()
        # The recipes defined here: a column no job has computed yet reads as NULL.
        recipes: dict[str, Any] = {
            f"{t.name}.{c}": {
                "base": n.key_base_for(envs),
                "op": n.op.name,
                "key": n.op._op_key_for(envs.get(n.op.name, n.op._env)),
                "rest": n.key_rest_for(envs),
            }
            for t in self._all_tables()
            if t.name is not None and not (isinstance(t._node, ViewNode) and not t._node.store)
            for c, n in t._columns.items()
            if isinstance(n, CallNode)
        }
        # Tables defined here with a declared row type have its columns before their first rows.
        for t in self._all_tables():
            if t.name is not None and t._writers is not None and len(t._writers) == 1:
                [w] = t._writers.values()
                if (schema := w.declared()) is not None:
                    op = w.node.op.name if isinstance(w.node, CallNode) else None
                    recipes[t.name] = {"schema": schema, "op": op}
        text = json.dumps(recipes)
        return Result(lambda: self._runtime.sql(query, values, text))

    def get(self, ref: Value | Column | str) -> Any:
        """Bring a value to the client. Blobs inside come back as local Paths."""
        if isinstance(ref, str):
            return pathlib.Path(self._runtime.blob_path(ref))
        if isinstance(ref, Value):
            node = ref._node
            if not isinstance(node, CallNode | _bundle._ValueNode):
                raise TypeError("p.get(Value) takes a call result")
            data = self._runtime.call_result(node.key_base)
            if data is None:
                raise LookupError("that value has not been computed (run the call that produces it first)")
            batch = pa.ipc.open_stream(data).read_all().to_batches()[0]
            value = codec.decode(batch.column(0), batch.schema.field(0), self._runtime.blob_path)[0]
            for f in ref._fields:
                value = value[f] if isinstance(value, Mapping) else getattr(value, f)
            return value
        if isinstance(ref, Column):
            table = ref._table.name
            if table is None:
                raise LookupError("that column's table has never run")
            col = ref._name
            if ref._node is not None:
                named = [n for n, x in ref._table._columns.items() if x is ref._node]
                if not named:
                    raise LookupError(
                        "unnamed columns are not stored; name it with t['col'] = ... or read it in a node"
                    )
                col = named[0]
            quoted = '"' + col.replace('"', '""') + '"'
            t = self._runtime.sql(f'SELECT {quoted} FROM "{table}" ORDER BY _pos', None, "{}").read_all()
            arr, field = t.column(0).combine_chunks(), t.schema.field(0)
            for f in ref._fields:
                arr, field = arr.field(f), field.type.field(f)
            return codec.decode(arr, field, self._runtime.blob_path)
        raise TypeError("p.get takes a Value, a Column or a blob hash")

    def actor(self, name: str, op: Op, *, idle: str | None = "10m") -> Actor:
        """A long-lived instance of a class op, driven by method calls (design 3.11)."""
        seconds = _actors.idle_s(idle)
        _actors.check(self, name, op)
        return Actor(self, name, op, seconds)

    def _actor_link(
        self,
        name: str,
        op_json: str,
        idle_s: float | None,
        handle: str,
        bundle: tuple[str, bytes],
        call_sites: bytes,
    ) -> Any:
        # `_native` sends the bundle with `actor_open` when unrecorded (spec 9.5).
        return self._runtime.actor(
            name, op_json, idle_s, handle, bundle, not self._uploaded.has(bundle[0]), call_sites
        )


    def _recipes_of(self, table: str) -> list[dict[str, Any]]:
        found = self._recipes.get(table)
        if found is None:
            found = self._recipes[table] = list(self._runtime.stored_recipes(table))
        return found

    def _stored_columns(self, tables: list[Table]) -> None:
        """Define on each table every current-recipe column the script does not define."""
        for table in tables:
            for r in self._recipes_of(table.name):
                if r["column"] not in table._columns and r["job"]:
                    self._recipe_column(table, r["column"], r)

    def _stored_column(self, table: Table, column: str) -> Column | None:
        """`table[column]` rebuilt from its current recipe; None when it has none."""
        found = [r for r in self._recipes_of(table.name) if r["column"] == column]
        if not found or not found[0]["job"]:
            return None
        return self._recipe_column(table, column, found[0])

    def _recipe_column(self, table: Table, column: str, recipe: dict[str, Any]) -> Column:
        """`table[column]` as the job of `recipe` computed it."""
        job = recipe["job"]
        node = recipe["node"]
        if isinstance(node, str):
            try:
                parsed = json.loads(node)
            except ValueError:
                parsed = None
            if isinstance(parsed, dict):
                node = parsed
            else:
                graph = json.loads(self._runtime.job_graph(job))
                found_node = next((n for n in graph.get("nodes", []) if n.get("id") == node), None)
                if found_node is None:
                    raise ValueError(
                        f"{table.name}.{column}: node {node!r} not found in job {job}; declare the column in the script"
                    )
                node = found_node
        call_site = recipe.get("call_site")
        try:
            site = self._sites(job, call_site)[node["id"]]
        except (ValueError, ImportError, AttributeError, KeyError, FileNotFoundError, OSError) as e:
            # Fallback if coordinator returned a non-entry call_site hash (pre-Wave-2 `StoredRecipe`).
            try:
                entry = json.loads(self._runtime.job_code(job)).get("entry")
                if not entry or entry == call_site:
                    raise e
                site = self._sites(job, entry)[node["id"]]
            except Exception as e2:  # noqa: BLE001
                raise ValueError(
                    f"{table.name}.{column}: cannot load its op from job {job} ({e2}); declare the column in the script"
                ) from None
        if site.op._init_values:
            raise ValueError(
                f"{table.name}.{column}: its op takes init Values, which a stored recipe does not rebuild; "
                f"declare the column in the script (its code: job {job})"
            )
        now, then = reached(site.op._fn, site.op.name), site.op._reached
        if now.code_hash != then.code_hash or now.packages != then.packages:
            # A step whose code is behind, as the coordinator reports one (design 3.4).
            n = recipe.get("rows") or 0
            raise _native.PlanningError(
                f"{table.name}.{column}: op {site.op.name!r} changed since job {job} computed it "
                f"(up to {n} row{'' if n == 1 else 's'}); define the column in the "
                "script to run the code as it is now"
            )
        site.op._reached, site.op._code_hash = now, now.code_hash
        kwargs = dict(site.consts)
        for a in node["args"]:
            if a["arg"] != "const":
                kwargs[a["param"]] = self._stored_arg(table, a, job)
        pos = [kwargs.pop(p.name) for p in site.op._params if p.kind == p.POSITIONAL_ONLY and p.name in kwargs]
        table[column] = site.op(*pos, **kwargs)
        return table[column]

    def _stored_arg(self, table: Table, arg: dict[str, Any], job: str) -> Any:
        """An argument of a stored call: the committed tables and columns it read."""
        kind = arg["arg"]
        if kind in ("column", "rows", "stream"):
            name = arg["table"]
            t = (
                table
                if name == table.name
                else self._tables.get(name) or Table(self, name=name, existing=True)
            )
            column = arg.get("column")
            if column is None:
                return t
            ref = t[column]
            for f in arg.get("fields", []):
                ref = getattr(ref, f)
            return ref
        if kind == "secret":
            return _ops.secret(arg["name"])

        raise ValueError(
            f"{table.name}: a stored recipe reading a {kind} is not rebuilt; "
            f"declare it in the script (its code: job {job})"
        )

    def _sites(self, job: str, call_site: str | None) -> dict[str, Any]:
        """The call sites of `job` from its pickled-sites blob, loaded with this `sys.path`."""
        if call_site is None:
            raise ValueError(f"job {job} stored no code (it ran before jobs stored their call sites)")
        sites = self._job_sites.get(call_site)
        if sites is not None:
            return sites
        with open(self._runtime.blob_path(call_site), "rb") as f:
            sites = self._job_sites[call_site] = _bundle.load_sites(f)
        return sites


class _UploadedBundles:
    """On-disk record of bundle hashes uploaded to one place: cluster and project, or store (UA091)."""

    def __init__(self, cache: pathlib.Path, where: str):
        self._path = cache / "uploaded" / blake3_hex(where.encode())
        try:
            self._hashes = set(self._path.read_text().split())
        except OSError:
            self._hashes = set()

    def has(self, hash: str) -> bool:
        return hash in self._hashes

    def add(self, hash: str) -> None:
        if hash in self._hashes:
            return
        self._hashes.add(hash)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        with open(self._path, "a") as f:
            f.write(hash + "\n")


def _credentials() -> tuple[str | None, str]:
    """Token and CA: FG_TOKEN / FG_CA, else ~/.fieldgraph/credentials, else ~/.fieldgraph/ca.pem."""
    home = pathlib.Path.home() / ".fieldgraph"
    creds: dict[str, Any] = {}
    f = home / "credentials"
    if f.exists():
        creds = json.loads(f.read_text())
    token = os.environ.get("FG_TOKEN") or creds.get("token")
    ca_path = os.environ.get("FG_CA")
    if ca_path:
        ca = pathlib.Path(ca_path).read_text()
    elif creds.get("ca"):
        ca = creds["ca"]
    elif (home / "ca.pem").exists():
        ca = (home / "ca.pem").read_text()
    else:
        raise FileNotFoundError("no cluster CA: set FG_CA to the cluster's ca.pem (printed by `fg server`)")
    return token, ca


def _writer(name: str, source: Table | Column) -> tuple[str, Writer]:
    """The writer `source` is, and its name: the table it reads."""
    if isinstance(source, Column):
        if source._fields:
            raise TypeError(f"p.table({name!r}, column): a column, not a field of one")
        t = source._table
        if t.name is None or t.name.startswith("_"):
            raise ValueError(f"p.table({name!r}, column): the column's table has no name; name it first")
        return t.name, Writer(table=t, column=source)
    node = source._node
    if isinstance(node, OfNode):
        base = node.base._writes_into or node.base
        name_of = base.name if base.name is not None and not base.name.startswith("_") else None
        if name_of is None and isinstance(base._node, CallNode):
            name_of, _ = _writer(name, base)
        return name_of or node.type_name.split(":")[-1], Writer(node=node)
    if isinstance(node, CallNode):
        for _, v in node.args:
            t = v._table if isinstance(v, Column) else v if isinstance(v, Table) else None
            if t is not None and t._writes_into is not None:
                t = t._writes_into
            if t is not None and t.name is not None and not t.name.startswith("_"):
                return t.name, Writer(node=node)
        return node.op.name, Writer(node=node)
    if source.name is None:
        raise ValueError(
            f"p.table({name!r}, t): that table has no name; name it with p.table or p.view first"
        )
    return source.name, Writer(table=source)


def _writes(t: Table, target: Table) -> bool:
    """Whether `t`'s rows come, through writers, from `target`."""
    return any(
        w.table is target or (w.table is not None and _writes(w.table, target))
        for w in (t._writers or {}).values()
    )


def _check_types(name: str, writers: dict[str, Writer], writer_name: str, writer: Writer) -> None:
    """Two writers whose rows declare one column with types that do not unify fail here."""
    mine = writer.declared()
    if mine is None:
        return
    for other, w in writers.items():
        theirs = w.declared()
        if other == writer_name or theirs is None:
            continue
        conflict = _native.type_conflict(theirs, mine)
        if conflict is not None:
            column, a, b = conflict
            raise TypeError(
                f"{name}: column {column} is {a} in writer {other!r} and {b} in writer {writer_name!r}"
            )


def _graph_ops() -> dict[str, set[str]]:
    """Graph name → the names of the ops inside its calls."""
    from fieldgraph.graph.refs import _graph_index

    out: dict[str, set[str]] = {}
    for gs in _graph_index.values():
        for g in gs:
            out.setdefault(g.name, set()).update(n.op.name for n in g.inner if isinstance(n, CallNode))
    return out


def _sql_params(params: Any) -> Any:
    """SQL parameters as JSON values; a datetime or date becomes its str."""
    return json.loads(json.dumps(params, default=str))


def _check_doc(name: str, doc: str | None) -> None:
    if not (doc is None or (isinstance(doc, str) and doc.strip())):
        raise TypeError(f"{name!r}: doc= is a non-empty str")


def _check_name(kind: str, name: Any) -> None:
    """One name rule for tables, views and actors (F5b.6)."""
    if not isinstance(name, str) or not name or name.startswith("_") or "." in name:
        if kind == "actor":
            raise ValueError("actor names are table names: non-empty, no '.', not starting with '_'")
        raise ValueError(f"{kind} names are non-empty, contain no '.', and do not start with '_'")


def _index_columns(table: str, index: Sequence[str]) -> list[str]:
    """`index=` as a list of distinct column names; their types are checked against the table's."""
    if isinstance(index, str) or not all(isinstance(c, str) and c for c in index):
        raise TypeError(f"{table!r}: index= is a sequence of column names, e.g. index=['key']")
    columns = list(index)
    if len(set(columns)) != len(columns):
        raise ValueError(f"{table!r}: index= names a column twice")
    return columns


def _uses_now(sql: str) -> bool:
    lowered = sql.lower().replace(" ", "")
    return "now()" in lowered or "current_timestamp" in lowered


def _row_dict(r: Any) -> dict[str, Any]:
    if isinstance(r, Mapping):
        d = dict(r)
    else:
        _, d = codec.as_record(r)
    return d


def _encode_rows(
    rows: list[dict[str, Any]], put_blobs: Callable[[list[pathlib.Path], list[str | None]], list[str]]
) -> pa.RecordBatch:
    ids = []
    for i, r in enumerate(rows):
        if "id" not in r or r["id"] is None:
            raise ValueError(f"row {i} has no 'id': editable rows get their _id from their id field")
        ids.append(str(r["id"]))
    first = {"_id": pa.array(ids, pa.string())}
    return codec.encode_records(rows, put_blobs, first)
