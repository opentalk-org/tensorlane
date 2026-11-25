"""`fg.project`, `Project`, `Job` and `Result`: the client. It sends graphs and receives
status, logs and query results; it never holds table data (`p.get` is the exception)."""

from __future__ import annotations

import json
import os
import pathlib
import re
import socket
import sys
import time
from collections.abc import Iterable, Iterator, Mapping, Sequence
from typing import Any

import pandas
import pyarrow as pa

from fieldgraph import _native
from fieldgraph import streaming as _actors
from fieldgraph.cache import keys as _keys
from fieldgraph.cache.keys import blake3_hex, git_state, reached
from fieldgraph.graph import ops as _ops
from fieldgraph.graph.ops import Op
from fieldgraph.graph.refs import CallNode, Column, OfNode, Table, Value, ViewNode, Writer, _capture
from fieldgraph.graph.spec import Builder
from fieldgraph.streaming import Actor
from fieldgraph.tables import codec
from fieldgraph.workers import bundle as _bundle
from fieldgraph.workers.inprocess import InProcessWorker


def project(name: str, *, store: str | None = None, cluster: str | None = None) -> Project:
    """Open or create a project."""
    if not isinstance(name, str) or not name or "/" in name:
        raise ValueError("a project name is a non-empty string without '/'")
    if cluster is not None:
        p = Project(name, store, cluster=cluster)
    else:
        p = Project(name, store if store is not None else str(pathlib.Path.home() / ".fieldgraph" / name))
    _ops._projects.append(p)
    return p


class Result:
    """Streamed query result. Iterating yields pyarrow.RecordBatch."""

    def __init__(self, open_reader: Any):
        self._open = open_reader

    def __iter__(self) -> Iterator[pa.RecordBatch]:
        yield from self._open()

    def to_arrow(self) -> pa.Table:
        return self._open().read_all()

    def to_pandas(self) -> pandas.DataFrame:
        return self.to_arrow().to_pandas()

    def to_pylist(self) -> list[dict]:
        return self.to_arrow().to_pylist()


class Job:
    """A run of `p.run`: its id, status, progress and logs."""

    id: str

    def __init__(self, project: Project, job_id: str):
        self._project = project
        self.id = job_id
        self._summarized = False

    @property
    def status(self) -> str:
        return self._project._runtime.status(self.id)[0]

    @property
    def _error(self) -> str | None:
        return self._project._runtime.status(self.id)[1]

    def wait(self, timeout: float | None = None) -> Job:
        status = self._project._runtime.wait(self.id, timeout)
        if status in ("partial", "failed") and not self._summarized:
            self._summarized = True
            self._summarize_failures(status)
        return self

    def _summarize_failures(self, status: str) -> None:
        """Per op with failed rows: rows computed, cached and failed, on stderr."""
        data = json.loads(self._project._runtime.progress(self.id) or "{}")
        failed = {op: c for op, c in sorted(data.items()) if c["failed"]}
        if not failed:
            return
        lines = [f"job {self.id} {status}: rows failed"]
        for op, c in failed.items():
            lines.append(f"  {op}: {c['done']} computed, {c['cached']} cached, {c['failed']} failed")
        lines.append(f"  {self._error}")
        lines.append(
            f"  all: SELECT op, message, count(*) FROM fg.errors WHERE job = '{self.id}' GROUP BY 1, 2"
        )
        print("\n".join(lines), file=sys.stderr)

    def cancel(self) -> None:
        self._project._runtime.cancel(self.id)

    def progress(self) -> Result:
        """Per op: rows done, cached, pending, failed; throughput; workers."""
        data = json.loads(self._project._runtime.progress(self.id) or "{}")
        info = self._project.sql("SELECT started, finished FROM fg.jobs WHERE id = ?", [self.id]).to_pylist()
        elapsed = None
        if info and info[0]["started"] is not None:
            end = info[0]["finished"]
            start = info[0]["started"]
            elapsed = ((end.timestamp() if end else time.time()) - start.timestamp()) or None
        rows = []
        for op, p in sorted(data.items()):
            pending = max(0, p["rows_in"] - p["done"] - p["cached"] - p["failed"])
            rows.append(
                {
                    "op": op,
                    "rows_in": p["rows_in"],
                    "done": p["done"],
                    "cached": p["cached"],
                    "pending": pending,
                    "failed": p["failed"],
                    "throughput": (p["done"] / elapsed) if elapsed else 0.0,
                    "workers": 1,
                }
            )
        schema = pa.schema(
            [
                ("op", pa.string()),
                ("rows_in", pa.int64()),
                ("done", pa.int64()),
                ("cached", pa.int64()),
                ("pending", pa.int64()),
                ("failed", pa.int64()),
                ("throughput", pa.float64()),
                ("workers", pa.int64()),
            ]
        )
        table = pa.Table.from_pylist(rows, schema=schema)
        return Result(lambda: table.to_reader())

    def logs(self, *, op: Op | str | None = None, follow: bool = False) -> Iterator[str]:
        """Worker stdout/stderr lines, optionally for one op."""
        name = op.name if isinstance(op, Op) else op
        seen = 0
        while True:
            finished = self.status not in ("queued", "running")
            q = "SELECT line FROM fg.logs WHERE job = ?" + (" AND op = ?" if name else "") + " ORDER BY time"
            lines = [
                r["line"] for r in self._project.sql(q, [self.id, name] if name else [self.id]).to_pylist()
            ]
            yield from lines[seen:]
            seen = len(lines)
            if not follow or finished:
                return
            self._project._runtime.wait(self.id, 0.2)

    def pin(self) -> None:
        """Keep this job's outputs and history regardless of retention."""
        self._project._runtime.pin(self.id)

    def __repr__(self) -> str:
        return f"Job({self.id}, {self.status})"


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
        else:
            self._worker = InProcessWorker(self, self._processes)
            self._runtime = _native.Runtime(name, store, str(cache), self._worker)
        self._tables: dict[str, Table] = {}
        self._anonymous: list[Table] = []
        self._declared: set[str] = set()
        # Call sites of each job, unpickled from its code (`job_code`); a job's code never changes.
        self._job_sites: dict[str, dict[str, Any]] = {}
        self._job_graphs: dict[str, dict[str, Any]] = {}
        self._workers: dict[str, dict[str, Any]] = {}
        self._bundles = _bundle.Bundles()
        # Store roots named by `store=`, as the runtime keeps them (None: the project's own).
        self._locations: dict[str, str | None] = {}
        if cluster is None:
            self._runtime.register_worker(
                "default", str(os.getpid()), socket.gethostname(), None, 1.0, 0.0, "4GB", [], "direct"
            )

    def __repr__(self) -> str:
        return f"Project({self.name})"

    def _location(self, store: str) -> str | None:
        """The store root a `store=` URI names, as the runtime keeps it (`None`: the
        project's own store). The first use creates it if needed; it must be writable."""
        if store in self._locations:
            return self._locations[store]
        if self._cluster is not None and "://" not in store and not os.path.isabs(store):
            raise ValueError(f"store={store!r}: on a cluster a local store path is absolute")
        try:
            at = self._runtime.open_store(store)
        except Exception as e:
            raise ValueError(f"store={store!r}: {e}") from None
        self._locations[store] = at
        return at

    def _all_tables(self) -> Iterable[Table]:
        yield from self._tables.values()
        yield from self._anonymous

    # ── tables ──────────────────────────────────────────────────────────────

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
        """Name a table: literal rows (editable), None (empty editable), or a writer of its
        rows: an op's output Table, a table or view, or a Column (docs/design.md 3.3)."""
        if not isinstance(name, str) or not name or name.startswith("_") or "." in name:
            raise ValueError("table names are non-empty, contain no '.', and do not start with '_'")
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
        t = self._named_table(name, source, store, disk_cache)
        object.__setattr__(t, "_store", store)
        object.__setattr__(t, "_index", columns)
        object.__setattr__(t, "_doc", doc)
        self._runtime.set_index(name, columns)
        return t

    def _named_table(
        self,
        name: str,
        source: Iterable[Mapping | Any] | Table | None,
        store: bool | str | None,
        disk_cache: bool | None,
    ) -> Table:
        location = self._location(store) if isinstance(store, str) else None
        if source is None:
            if name in self._tables and self._tables[name]._writers is not None:
                return self._tables[name]
            if name in self._tables and not self._tables[name]._editable:
                raise ValueError(f"table {name!r} already has a source")
            kind, kept = self._runtime.declare(name, location, disk_cache)
            if kind is not None:
                # An op's output or a view the project has: read as committed, its definition
                # kept; a later p.table(name, source) in this script fills it (a loop).
                t = Table(self, name=name, existing=True)
            else:
                t = Table(self, name=name, editable=True)
            object.__setattr__(t, "_disk_cache", kept)
            self._tables[name] = t
            self._declared.add(name)
            return t
        if isinstance(source, Table | Column):
            return self._add_writer(name, source, disk_cache)
        if isinstance(source, Value):
            raise TypeError("p.table(name, source) takes rows, a Table or a Column, not a Value")
        rows = [_row_dict(r) for r in source]
        batch = _encode_rows(rows, self._put_blob)
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, batch.schema) as w:
            w.write_batch(batch)
        _, kept = self._runtime.declare(name, location, bool(disk_cache))
        self._runtime.sync_literal(name, batch, blake3_hex(sink.getvalue().to_pybytes()))
        t = Table(self, name=name, editable=True)
        object.__setattr__(t, "_disk_cache", kept)
        self._tables[name] = t
        return t

    def _add_writer(self, name: str, source: Table | Column, disk_cache: bool | None) -> Table:
        """`p.table(name, X)`: X writes rows of `name`, as the writer named after the table it
        reads; a writer of that name defined before is replaced."""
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
            # Columns named on these rows before the table was (inside a @fg.graph that
            # returns them) are the table's columns.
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
        object.__setattr__(t, "_disk_cache", bool(disk_cache))
        return t

    def _append(self, table: str, rows: Iterable[Mapping | Any]) -> None:
        recs = [_row_dict(r) for r in rows]
        if recs:
            self._runtime.append(table, _encode_rows(recs, self._put_blob))

    def _update(self, table: str, row_id: str, values: Mapping[str, Any]) -> None:
        if not values:
            raise ValueError("update() needs at least one column value")
        rec = {"id": row_id, **values}
        self._runtime.update(table, _encode_rows([rec], self._put_blob))

    def _delete(self, table: str, row_id: str) -> None:
        self._runtime.delete(table, str(row_id))

    def _put_blob(self, p: pathlib.Path) -> str:
        if not p.exists():
            raise FileNotFoundError(f"file {p} does not exist")
        return self._runtime.put_blob(str(p))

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
            self._location(store)
        if not isinstance(name, str) or not name or name.startswith("_") or "." in name:
            raise ValueError("view names are non-empty, contain no '.', and do not start with '_'")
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
            self._runtime.define_view(name, sql, json.dumps(params))
        t = Table(self, name=name, node=ViewNode(sql, params, store is not False, inputs))
        object.__setattr__(t, "_store", store)
        object.__setattr__(t, "_disk_cache", disk_cache)
        object.__setattr__(t, "_index", columns)
        object.__setattr__(t, "_doc", doc)
        self._runtime.set_index(name, columns)
        self._tables[name] = t
        return t

    def _processes(self, op: str) -> int:
        """Processes of the worker serving `op` (1 for the implicit default worker)."""
        return next((w["count"] for w in self._workers.values() if op in w["ops"]), 1)

    def worker(
        self,
        name: str,
        *,
        ops: Sequence[Op | Any | str],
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
        """Worker definitions, each listing only the ops of this run. A graph listed in
        `ops=` is fused: the worker serves every op inside it, nested graphs included. An op
        listed more narrowly on another worker (by name, or through a graph nested inside)
        runs there instead: the narrowest listing wins."""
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

    # ── runs ────────────────────────────────────────────────────────────────

    def run(
        self,
        *targets: Column | Table | Value,
        follow: bool = False,
        refresh: Sequence[Op] | Mapping[Op, Table] = (),
        keep: Sequence[Op] = (),
        limit: int | None = None,
        name: str | None = None,
    ) -> Job:
        """Run the nodes that produced the targets (a table: its rows and every current
        column). Nothing else runs."""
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
        request = self._run_request(
            targets, follow=follow, refresh=refresh, keep=keep, limit=limit, name=name,
            slices=slices,
        )
        return Job(self, self._runtime.submit(request))

    def diagram(self, *targets: Column | Table | Value) -> dict:
        """The nodes that produce the targets as `fg graph` prints them, without running
        anything."""
        import json

        if not targets:
            raise ValueError("p.diagram needs at least one target")
        b = Builder(self)
        b.targets(targets)
        return json.loads(self._runtime.diagram(json.dumps(b.spec())))

    def _run_request(
        self,
        targets: Sequence[Column | Table | Value],
        *,
        follow: bool = False,
        refresh: Sequence[Op] = (),
        keep: Sequence[Op] = (),
        limit: int | None = None,
        name: str | None = None,
        idle_ms: int | None = None,
        slices: Mapping[str, dict] | None = None,
    ) -> str:
        """The JSON run request of a job over `targets`."""
        envs = self._op_envs()
        b = Builder(self)
        target_specs = b.targets(targets)
        changed = [o for o in b.ops.values() if o._env != envs.get(o.name)]
        if changed:
            # Keys follow the env of each op's worker: build again with them.
            for o in changed:
                o._env = envs.get(o.name)
            for t in b.named:
                object.__setattr__(t, "_name", None)
                object.__setattr__(t, "_anonymous", False)
            b = Builder(self)
            target_specs = b.targets(targets)
        spec = b.spec()
        for t in b.table_objs.values():
            if t.name and t.name.startswith("_") and t not in self._anonymous:
                self._anonymous.append(t)
        for w in self._workers.values():
            for o in w["ops"]:
                if o not in _ops._registry and o not in _graph_names():
                    raise ValueError(f"p.worker({w['name']!r}) names unknown op {o!r}")
        for w in spec["workers"]:
            if self._cluster is not None:
                continue  # node runtimes record the processes they start
            self._runtime.register_worker(
                w["name"],
                str(os.getpid()),
                socket.gethostname(),
                w["env"],
                w["cpu"],
                w["gpu"],
                w["memory"],
                w["ops"],
                "direct",
            )
        commit, dirty = git_state()
        root = _bundle.project_root().resolve()
        request = {
            "graph": spec,
            "targets": target_specs,
            "follow": follow,
            "refresh": [r.name for r in refresh],
            "slices": dict(slices or {}),
            "keep": [k.name for k in keep],
            "limit": limit,
            "name": name,
            "git_commit": commit,
            "git_dirty_hash": dirty,
            "bundle": self._bundles.hash(self._runtime, root),
            "client_host": socket.gethostname(),
            "idle_ms": idle_ms,
            "keys_v2": not _keys.LEGACY_ONLY,
        }
        request["code"] = _bundle.code_ref(self._runtime, b.node_objs, root)
        return json.dumps(request)

    def actor(self, name: str, op: Op, *, idle: str | None = "10m") -> Actor:
        """A long-lived instance of a class op, driven by method calls (design 3.11)."""
        ms = _actors.idle_ms(idle)
        _actors.check(self, name, op)
        return Actor(self, name, op, ms)

    def _actor_link(self, name: str, request: str, handle: str) -> Any:
        return self._runtime.actor(name, request, handle, socket.gethostname())

    def job(self, id: str) -> Job:
        """Attach to an existing job."""
        self._runtime.status(id)
        return Job(self, id)

    def _stored_columns(self, tables: list[Table]) -> None:
        """Define on each of `tables` every column with a current recipe that the script does
        not define."""
        if not tables:
            return
        names = list(dict.fromkeys(t.name for t in tables))
        found = self.sql(
            'SELECT table_name, "column", job FROM fg.recipes'
            f' WHERE table_name IN ({", ".join("?" * len(names))}) AND current ORDER BY "column"',
            names,
        ).to_pylist()
        for table in tables:
            for r in found:
                if r["table_name"] == table.name and r["column"] not in table._columns and r["job"]:
                    self._recipe_column(table, r["column"], r["job"])

    def _stored_column(self, table: Table, column: str) -> Column | None:
        """`table[column]` as its current recipe defines it, rebuilt from the job that defined
        it: the op unpickled from that job's code, called on the same arguments. None when
        the column has no current recipe."""
        found = self.sql(
            'SELECT job FROM fg.recipes WHERE table_name = ? AND "column" = ? AND current',
            [table.name, column],
        ).to_pylist()
        if not found or found[0]["job"] is None:
            return None
        return self._recipe_column(table, column, found[0]["job"])

    def _recipe_column(self, table: Table, column: str, job: str) -> Column:
        """`table[column]` as job `job` computed it."""
        graph = self._job_graphs.get(job)
        if graph is None:
            graph = self._job_graphs[job] = json.loads(self._runtime.job_graph(job))
        [spec] = [t for t in graph["tables"] if t["name"] == table.name]
        [node_id] = [c["node"] for c in spec["columns"] if c["name"] == column]
        [node] = [n for n in graph["nodes"] if n["id"] == node_id]
        try:
            site = self._sites(job)[node_id]
        except (ValueError, ImportError, AttributeError) as e:
            raise ValueError(
                f"{table.name}.{column}: cannot load its op from job {job} ({e}); declare the column in the script"
            ) from None
        if site.op._init_values:
            raise ValueError(
                f"{table.name}.{column}: its op takes init Values, which a stored recipe does not rebuild; "
                f"declare the column in the script (its code: job {job})"
            )
        now, then = reached(site.op._fn, site.op.name), site.op._reached
        # A job of an earlier release stored no code hash under today's labels.
        same = (
            now.code_hash == then.code_hash
            if then.code_hash
            else now.legacy_code_hash == then.legacy_code_hash
        )
        if not same or now.packages != then.packages:
            # A step whose code is behind, as the coordinator reports one (design 3.4).
            found = self.sql("SELECT rows FROM fg.tables WHERE name = ?", [table.name]).to_pylist()
            n = (found[0]["rows"] if found else None) or 0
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
        table[column] = site.op(**kwargs)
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

    def _sites(self, job: str) -> dict[str, Any]:
        """The call sites of `job`, from the code its run request stored, loaded as a worker
        on the client's host loads them: the job's import paths first, then the pickle."""
        sites = self._job_sites.get(job)
        if sites is not None:
            return sites
        code = self._runtime.job_code(job)
        if code is None:
            raise ValueError(f"job {job} stored no code (it ran before jobs stored their call sites)")
        ref = json.loads(code)
        for path in reversed(ref["paths"]):
            if path not in sys.path and pathlib.Path(path).is_dir():
                sys.path.insert(0, path)
        with open(self._runtime.blob_path(ref["entry"]), "rb") as f:
            sites = self._job_sites[job] = _bundle.load_sites(f)
        return sites

    def gc(self, target: str | None = None) -> dict:
        """Remove old data now, as `fg gc`; see the API stub."""
        import json

        return json.loads(self._runtime.gc(target))

    def drop(self, name: str) -> None:
        """Remove a table or view from the definitions; see the API stub."""
        self._runtime.drop_table(name)
        self._tables.pop(name, None)
        self._declared.discard(name)

    def sql(self, query: str, params: Sequence[Any] | Mapping[str, Any] | None = None) -> Result:
        """Read-only query over committed data, streamed back."""
        if params is not None and not isinstance(params, Sequence | Mapping) or isinstance(params, str):
            raise TypeError("params is a list or a dict")
        payload = (
            None
            if params is None
            else json.dumps(_sql_params(list(params) if isinstance(params, Sequence) else dict(params)))
        )
        # The recipes defined here: a column no job has computed yet reads as NULL. An op
        # whose cells an earlier code keeps (keep=) reads under that code's recipe instead.
        recipes = {
            f"{t.name}.{c}": {"base": n.key_base, "op": n.op.name, "key": n.op._op_key, "rest": n.key_rest}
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
        return Result(lambda: self._runtime.sql(query, payload, json.dumps(recipes) if recipes else None))

    def get(self, ref: Value | Column | str) -> Any:
        """Bring a value to the client. Blobs inside come back as local Paths."""
        if isinstance(ref, str):
            return pathlib.Path(self._runtime.kept_blob_path(ref))
        if isinstance(ref, Value):
            node = ref._node
            if not isinstance(node, CallNode | _bundle._ValueNode):
                raise TypeError("p.get(Value) takes a call result")
            data = self._runtime.call_result(node.key_base)
            if data is None:
                raise LookupError("that value has not been computed (run the call that produces it first)")
            batch = pa.ipc.open_stream(data).read_all().to_batches()[0]
            value = codec.decode(batch.column(0), batch.schema.field(0), self._runtime.kept_blob_path)[0]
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
            t = self._runtime.sql(f'SELECT {quoted} FROM "{table}" ORDER BY _pos', None).read_all()
            arr, field = t.column(0).combine_chunks(), t.schema.field(0)
            for f in ref._fields:
                arr, field = arr.field(f), field.type.field(f)
            return codec.decode(arr, field, self._runtime.kept_blob_path)
        raise TypeError("p.get takes a Value, a Column or a blob hash")


def _credentials() -> tuple[str | None, str]:
    """The token and cluster CA (PEM): `FG_TOKEN` / `FG_CA` (a PEM file), else
    `~/.fieldgraph/credentials` (JSON with `token` and `ca`), else `~/.fieldgraph/ca.pem`."""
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


def _graph_names() -> set[str]:
    return set(_graph_ops())


def _graph_ops() -> dict[str, set[str]]:
    """Graph name → the names of the ops inside its calls."""
    from fieldgraph.graph.refs import _graph_index

    out: dict[str, set[str]] = {}
    for gs in _graph_index.values():
        for g in gs:
            out.setdefault(g.name, set()).update(n.op.name for n in g.inner if isinstance(n, CallNode))
    return out


def _sql_params(params: Any) -> Any:
    """SQL parameters as JSON values; a value JSON has no type for (a datetime, a date) is
    its `str`, which SQL compares and casts like the literal."""
    return json.loads(json.dumps(params, default=str))


def _check_doc(name: str, doc: str | None) -> None:
    if not (doc is None or (isinstance(doc, str) and doc.strip())):
        raise TypeError(f"{name!r}: doc= is a non-empty str")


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


def _encode_rows(rows: list[dict[str, Any]], put_blob: Any) -> pa.RecordBatch:
    ids = []
    for i, r in enumerate(rows):
        if "id" not in r or r["id"] is None:
            raise ValueError(f"row {i} has no 'id': editable rows get their _id from their id field")
        ids.append(str(r["id"]))
    first = {"_id": pa.array(ids, pa.string())}
    return codec.encode_records(rows, put_blob, first)
