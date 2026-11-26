"""Fieldgraph end-user API, frozen surface (see docs/design.md).

Model (docs/design.md section 1):
1. One kind of data: an ordered, versioned table. A column is a projection of a table, a
   single value is a 1-row table.
2. One kind of node: a function (Python or SQL) from input tables to an output table.
3. Versions are data: every committed state of a table is addressable in SQL
   (FOR VERSION AS OF '<job or call>').
4. One run rule: p.run runs the listed nodes; they read unlisted steps as stored, at the
   version committed when the job starts, and listed nodes and listed editable tables
   live. Nothing upstream runs unasked; a step whose code changed since it computed its
   rows fails the run. Editable tables are read at their latest version. A feedback loop
   runs as one node.
5. Results depend only on what was read, never on how it ran. Options that only affect
   speed or placement (batch, by, concurrency, store, workers, fusion) never change results;
   `count` on a streaming op without `by` is a group size (like a DDP world size) and part
   of its key. Reads of live inputs are recorded (_cursor).

Stability rule: names and meanings below never change. Evolution is additive only: new
keyword-only options, new methods, new columns in system tables. Every option is
keyword-only, and unknown keywords are errors, so additions never break existing code.
"""
from typing import Any, Callable, Iterable, Iterator, Mapping, Sequence, TypeVar

import pyarrow
import pandas

T = TypeVar("T")


# ── module level ────────────────────────────────────────────────────────────────

def project(name: str, *, store: str | None = None, cluster: str | None = None) -> "Project":
    """Open or create a project.

    name: the project, within the organization of the cluster token (an owner token names
    "org.project"; a cluster without tokens and test mode use the organization "local").
    store: object store/dir for tables and blobs (None = ~/.fieldgraph/<name>).
    cluster: coordinator address "fg://host:port" (None = start a local one on this machine;
    with a local `store`, everything runs in-process: test mode, same semantics).
    Credentials for a shared cluster come from FG_TOKEN or ~/.fieldgraph/credentials.
    """


def op(fn: Callable, *,
       name: str | None = None,          # stable readable name; default fn.__qualname__; unique per project
       init: Mapping[str, Any] | None = None,   # class only: __init__ kwargs, once per worker process; may hold Values
       batch: "Batch | None" = None,     # 1→1 ops only: receive lists, return a list of equal length
       by: str | None = None,            # stream ops: all rows with equal values of this column go to the same process
       key: str | None = "id",           # field of yielded records used as _id; missing field or None = parent _id + index
       stream: Sequence[str] = (),       # parameter names to treat as streams (for unannotated functions)
       concurrency: int = 1,             # async def only: calls in flight per worker process
       retries: int = 3,                 # attempts per row/call before it is recorded as an error
       timeout: float | None = None,     # seconds per row/batch/call attempt
       resume: str | None = None,        # generator: annotated parameter replaced by its last yielded value of that type
       ) -> "Op":
    """Wrap a function, async function, generator or class. Its signature decides its shape:

    def f(x: A) -> B                          1→1   calling it gives a Column
    def f(x: A) -> Iterator[B]  (yield)       1→N   calling it gives a Table (rows get _parent)
    def f(xs: Iterable[A]) -> Iterator[B]     N→M   calling it gives a Table
    def f(xs: Iterable[A]) -> B               N→1   calling it gives a Value
    def f(x: A, xs: Iterable[C]) -> B         1→1   a Column; the stream is read in full per row
    def f(x: A, xs: Iterable[C]) -> Iterator[B]  1→N  a Table; the stream is read in full per row
    (inside a feedback loop, streams are read live instead of in full)
    Any function that yields is a generator; if it also returns, .result is the return value.
    Each iter() over a stream parameter is a new pass from the start.
    Classes: same rules applied to __call__; an instance's close(), if any, runs before its
    worker process exits (5 min after its project's last job on the node). Errors: batch with yield or stream params;
    by without a stream param; resume naming an unannotated param; duplicate names.
    The op's version is automatic: the code it reaches plus the versions of the packages
    that code imports (from the env's uv.lock). Formatting, comments and code no op
    reaches never change it; code reached only dynamically (getattr, eval) gives a warning.
    """


def graph(fn: Callable) -> Callable:
    """Decorator: a function wiring ops becomes one named node, e.g. a pipeline stage.

    Refs in, refs out (a Column, Table, Value, or a dict/tuple of them). It may create and
    name its own tables and columns, but never adds columns to tables passed in; the caller
    names results. Running one of its outputs runs the steps inside that it reads, stored
    or not, and no others. Served by one worker = fused: same results and storage, steps
    hand data over in memory.
    """


class Batch:
    def __init__(self, *, max_items: int = 32, max_cost: float | None = None,
                 cost: str | Callable[..., float] | None = None,   # column name or fn(**row)
                 max_wait_ms: int = 50) -> None: ...


def secret(name: str) -> Any:
    """Argument placeholder resolved on the worker (env var or `fg secret set`).

    Never stored, logged or hashed; only its name enters cache keys and history.
    """


# ── project ─────────────────────────────────────────────────────────────────────

class Project:
    name: str

    def table(self, name: str, source: "Iterable[Mapping | Any] | Table | Column | None" = None, *,
              store: bool | str | None = None,
              index: Sequence[str] = (), doc: str | None = None,
              disk_cache: bool | None = None) -> "Table":
        """Name a table. source = literal rows (an editable table; _id from their `id`),
        None (an empty editable table filled by append; a table or view the project already
        has under that name, as it is defined), or a writer of its rows: an op's output
        Table, a table or view, or a Column (the rows of its table with it as `value`).
        Each call with a writer adds it; the table holds the rows of every writer. A writer
        is named by the table it reads (an op's first table or column argument; an op
        reading no table: the op's name); one of the same name replaces it, and writers
        other scripts added stay. A writer's rows have _id "<writer>:<id>" and
        _source = writer; a copied row's _parent is the _id it copies; columns match by name, a missing one is NULL, and types that do
        not unify fail, naming both writers. Rows are in the order writers were first
        added, each writer's rows in its own order. p.run(t) runs every writer the script
        defines and every column (docs/design.md 3.3).
        A table declared with None can later be given a writer under the same name; nodes
        that read it before then form a feedback loop (docs/design.md 3.10).
        An op's outputs are stored, cached and versioned exactly when one is named (a table,
        a column of a stored table, a t.of(T)), or the op has resume=, is a DDP group or an
        actor; an unnamed output runs inside whoever reads it (docs/design.md 4).
        store: a URI keeps the table, its blobs, and the outputs and cache of the op it names
        in that store root instead of the project's (False is an error: a named table is
        stored). Placement only: moving a table keeps its results and cache (docs/design.md 8).
        disk_cache: True: machines keep its data files and the blobs it names on local disk
        for later reads; other downloads pass through (docs/design.md 7). Placement only.
        A definition (rows, a writer) sets it, False when None; p.table(name)
        keeps the setting given before unless one is given.
        index: columns that get a BTREE for exact lookups (`WHERE col = x`); every other
        number, string, boolean or timestamp column has a zone map. Speed only: changing it
        builds or drops indexes and never changes a key or a result (docs/design.md 8).
        doc: what the table holds, shown in fg.tables (an op's output defaults to the op's
        docstring). In no key; None keeps the doc given before."""

    def view(self, name: str, sql: str, *, params: Mapping[str, Any] | None = None,
             store: bool | str = True, index: Sequence[str] = (),
             doc: str | None = None, disk_cache: bool = False) -> "Table":
        """A SQL node: any SQL (DataFusion dialect) over other tables, including
        `t FOR VERSION AS OF '<job or call>'`. Must select a unique _id; `*` means _id plus
        user columns. Stored and versioned like any node. Filters, projections, UNION ALL,
        joins on _id/_parent and joins against a fixed version stream; GROUP BY, DISTINCT,
        windows, ORDER BY, joins of two live inputs and a live input on the inner side of
        an outer join (except a listed editable table, read once complete) compute when
        inputs are complete.
        :name placeholders are bound from params (values enter the cache key).
        System tables (fg.jobs, fg.errors, ...) are ordinary inputs. External Iceberg/Delta/
        Parquet tables are readable with a snapshot: `FOR VERSION AS OF <snapshot>`.
        `project.table` reads a table of another project of the organization, and
        `org.project.table` one another organization shares (fg share), read-only.
        index: as for p.table; a view with index= stores its rows. store: as for p.table, or
        False: computed for its readers, never kept, with its columns. doc, disk_cache: as
        for p.table (disk_cache needs stored rows)."""

    def worker(self, name: str, *, ops: Sequence["Op | Callable | str"], env: str | None = None,
               cpu: float = 1, gpu: float = 0, memory: str = "4GB", count: int = 1,
               hosts: str | Sequence[str] = "*") -> None:
        """Define a kind of worker process. ops: Op objects, graphs or op names (for ops
        created inside a graph). Ops on no worker run on the implicit CPU 'default' worker.
        count: processes; for a streaming op without `by`, one call with `count` ranks (DDP).
        A @graph listed here runs fused in each process.
        env: a directory with pyproject.toml + uv.lock, relative to the client project (a uv
        environment of third-party packages; project code ships in the job bundle), a
        "docker://<image>@sha256:..." image, or None (the client project's lockfile). The
        same env runs as a process, a Docker container or a k3s pod, chosen per machine
        (`fg node --runtime`), with the same keys."""

    def run(self, *targets: "Column | Table | Value", follow: bool = False,
            refresh: Sequence["Op"] | Mapping["Op", "Table"] = (), keep: Sequence["Op"] = (),
            limit: int | None = None, name: str | None = None) -> "Job":
        """Run the nodes that produced the targets. Nothing else runs. A Table is the whole
        dataset: the node producing its rows and every current column. A Column is its op.

        Listed nodes stream into each other. Everything they read from unlisted nodes is
        read as stored, at the version committed when the job starts (recorded in
        fg.jobs.inputs): nothing upstream runs unasked. Editable tables are read at their
        latest version; a listed one, or any in a continuous job, live (rows written during
        the job flow in). Unstored nodes run inside whoever reads them. Within each node,
        only rows/calls whose cache key is missing compute; streaming calls continue, rewind
        or start new (docs/design.md 3.5).
        A listed column this script did not define, or such a column of a listed table, runs
        its current recipe as the job that defined it stored it (its op and arguments); it
        fails if that op's code changed since.
        follow: a continuous job: listed nodes keep consuming new rows, on the cluster,
        across client exit and restarts, until job.cancel(); never-ending sources make
        schedules and sensors. refresh: ignore cache for these
        ops; {op: slice}: only on the slice's rows (a p.view of _ids, evaluated when the job
        starts), with the cells that read them, other rows hit (a streaming, N→1 or 1→N op
        refreshes whole); the replaced cache entries go, so another table holding them
        misses when it runs; with keep=[op], its other rows keep their cells. keep: these ops' code changed without changing results (e.g. made faster): their
        rows computed by the code they last ran with stay cached, in this and later runs,
        until their code changes again (fg.ops.keeps); a DDP group op cannot be kept. limit: at most N rows from each root the run reads (listed sources, editable
        tables; dev runs); a run without limit never reads its sample (docs/design.md 3.9).
        Feedback loops: listing any node runs the whole loop; it ends when its returning
        calls have returned (docs/design.md 3.10).
        Planning errors: a step upstream whose definition here differs from the one that
        computed its stored rows, that holds a limit= sample, or a stored column of a table
        with rows that no job computed, naming each step, an upper
        bound of the rows to redo and the run that fixes it (FOR VERSION AS OF reads and
        steps reading no table are exempt); a listed editable table read only by unlisted
        nodes; a node waiting for complete input downstream of a followed node; a listed
        node reading a listed table both directly and via an unlisted per-row node."""

    def diagram(self, *targets: "Column | Table | Value") -> dict:
        """The nodes p.run(*targets) would run, as `fg graph` prints them, without running
        anything: no job, no worker, no model loads. A dict: `boxes` (a table or view box
        per table, an op box per call; the tables already committed show their first rows),
        `edges` and `groups` (one per @fg.graph call). The metrics viewer draws them."""

    def job(self, id: str) -> "Job":
        """Attach to an existing job."""

    def drop(self, name: str) -> None:
        """Remove a table or view from the definitions: it leaves fg.tables, its recipes and
        the ops writing it stop being current, and an empty version becomes its latest, so the
        name starts clean. Earlier versions stay readable (FOR VERSION AS OF) until retention
        and `fg gc`. A table a writer reads leaves with that writer's rows, from every table
        it writes into. Fails while a current table or view reads it other than as a writer,
        or while a running job reads or writes it.
        name a job id: its history goes (fg.jobs, fg.calls, fg.logs, fg.errors, fg.edges,
        its graph and code), and its versions are VersionGone, pinned or not; fails while it
        is queued or running, or while a current definition or a table's latest version
        comes from it.
        name "cache:<op>": the op's cache entries go; its next readers compute again."""

    def rename(self, old: str, new: str) -> "Table":
        """Rename a table or view in storage and catalog, returning the renamed Table.
        Fails while any job runs, while a current view or table reads `old`, or if `new`
        already exists."""

    def gc(self, target: str | None = None) -> dict:
        """Remove old data now, as `fg gc` does. target None: retention now: versions and
        cache entries older than FG_RETENTION (default 7d), and the history of jobs nothing
        kept needs, except what pinned or running jobs need. target a table or view: every
        version of it but the latest and those of pinned or running jobs goes now, as with
        no window; "cache:<op>": that op's cache; a job id: the job is dropped first (as
        p.drop) and this is done for every table it wrote. Returns the report: jobs_collected,
        jobs_forgotten, versions_removed, bytes_removed, cache_entries_removed,
        blobs_removed, copies_removed, workers_removed, columns_dropped."""

    def sql(self, query: str, params: Sequence[Any] | Mapping[str, Any] | None = None) -> "Result":
        """Read-only query over committed data, streamed back (time travel: FOR VERSION AS OF).
        Names tables as p.view does. Never starts computation; missing values are NULL;
        blobs come back as hashes."""

    def get(self, ref: "Value | Column | str") -> Any:
        """Explicitly bring a value to the client (e.g. a final checkpoint). Blobs inside
        are downloaded into the local cache and returned as Paths. A str is a blob hash."""

    def actor(self, name: str, op: "Op", *, idle: str | None = "10m") -> "Actor":
        """A long-lived instance of a class op, driven by method calls from the client
        (docs/design.md 3.11). Starts nothing: the first call starts it. Calls run in order;
        every call and its reply are rows of the table `name` (the call log), so a rerun
        script gets logged replies back without running them, and a diverging call rewinds.
        With the op's worker at count=k it is one DDP group: every call runs on all k ranks,
        rank 0 replies. idle: stop after this long without a call ("90s", "10m", "2h"),
        freeing its processes; None never stops on idle. Placement only, in no key.
        Errors here: an op that is not a class; batch, by, stream or
        concurrency > 1 on it; a public generator method; a public `stop`, `__enter__` or
        `__exit__` on the class; a malformed idle; a name already used by a table that is
        not an actor's call log."""


# ── refs ────────────────────────────────────────────────────────────────────────

class Column:
    """A typed column of some table. Attribute access selects struct fields."""
    def __getattr__(self, field: str) -> "Column": ...


class Table:
    """An ordered, versioned table. Every row has _id and a position (_pos)."""
    name: str | None

    def __getattr__(self, column: str) -> Column: ...
    def __getitem__(self, column: str) -> Column: ...
    def __setitem__(self, column: str, value: Column) -> None:
        """Name a computed column (a persistent recipe on this table)."""
    def __delitem__(self, column: str) -> None:
        """Remove a computed column's recipe (cached values stay until GC), or drop an input column on an editable table."""
    def rename(self, old: str, new: str) -> None:
        """Rename a column in place (metadata-only; cached values stay valid)."""
    def of(self, type_: type) -> "Table":
        """Yields of exactly this type; its fields (dict: keys) become columns."""

    # Editable tables only (p.table with literal rows or None):
    def append(self, rows: Iterable[Mapping | Any]) -> None: ...
    def update(self, row_id: str, **values: Any) -> None: ...
    def delete(self, row_id: str) -> None: ...

    @property
    def result(self) -> "Value":
        """Return value of the one generator call that produced this table (an error for
        tables made by many calls). If that call is in the same job, consumers wait for it;
        otherwise its committed value is read."""


class Value:
    """A single lazy value: a 1-row table (N→1 output, a call result)."""
    def __getattr__(self, field: str) -> "Value": ...


class Op:
    name: str
    def __call__(self, *args: Any, **kwargs: Any) -> "Column | Table | Value": ...


# ── jobs and results ────────────────────────────────────────────────────────────

class Job:
    id: str
    status: str            # "queued" | "running" | "succeeded" | "partial" | "failed" | "cancelled"
                           # partial: some rows failed (fg.errors); failed: also when every row
                           # of an op failed

    def wait(self, timeout: float | None = None) -> "Job":
        """Return once the job ended (or after `timeout` seconds). A job that ended with
        failed rows prints, per op, its rows computed, cached and failed to stderr."""
    def cancel(self) -> None: ...
    def progress(self) -> "Result":
        """Per op: rows done, cached, pending, failed; throughput; workers."""
    def logs(self, *, op: "Op | str | None" = None, follow: bool = False) -> Iterator[str]:
        """Worker stdout/stderr lines, optionally for one op."""
    def pin(self) -> None:
        """Keep this job's outputs and history regardless of retention."""


class Actor:
    """Handle of p.actor. Any public method of the class is called through it."""
    def __getattr__(self, method: str) -> Callable[..., "Future"]:
        """t.method(*args, **kwargs) sends the call and returns its Future at once; it
        blocks only while the handle's bounded queue of unanswered calls is full."""
    def stop(self) -> None:
        """Stop the actor after the calls already sent and free its processes; a later
        call restarts it from its last `resume=` value (any user type), replaying the
        logged calls after it."""
    def __enter__(self) -> "Actor": ...
    def __exit__(self, *exc: Any) -> None:
        """Calls stop()."""


class Future:
    """The reply of one actor call."""
    def result(self, timeout: float | None = None) -> Any:
        """Wait for the reply and return it (files as Paths, like p.get). Re-raises the
        method's exception; raises TimeoutError after `timeout` seconds, leaving the call
        running."""


class Result:
    """Streamed query result. Iterating yields pyarrow.RecordBatch."""
    def __iter__(self) -> Iterator[pyarrow.RecordBatch]: ...
    def to_arrow(self) -> pyarrow.Table: ...
    def to_pandas(self) -> pandas.DataFrame: ...
    def to_pylist(self) -> list[dict]: ...


class RecipeConflict(Exception):
    """Two running jobs define different recipes for one column."""


class VersionGone(Exception):
    """The version a query or view names was removed by retention and `fg gc`."""


class PermissionDenied(Exception):
    """The token does not give access to that organization, project, job, table or blob."""


# ── system tables (SQL), columns frozen; new columns may be added ───────────────
#
# fg.jobs      id, name, status, submitted, started, finished, git_commit, git_dirty_hash,
#              bundle (blob hash of the job's packed project source; p.get(bundle) reads it),
#              client_host, targets, pinned,
#              inputs (list of {node, table/value, version} read from unlisted nodes)
# fg.calls     id, job, op, op_key, call_key, partition, worker, attempt, started, finished,
#              status, rows_in, rows_out, rows_cached, cursor, gpu_seconds,
#              wait_s, blob_s, worker_s, transfer_s, bytes_in, bytes_out (a per-row batch:
#              seconds waiting for a worker, fetching blobs, in the worker, in transfer;
#              Arrow bytes in and out; NULL for other calls),
#              args (map<utf8, utf8> of the call site's arguments: args['lr'])
# fg.ops       name, op_key, code_hash, packages, reaches ("name=hash" per qualified name
#              followed), init, args, defined_in_job, doc (from the docstring), current
#              (the latest version of its name, and it still writes what it wrote),
#              keeps (the op_key whose cached rows this version uses: p.run(keep=))
# fg.errors    job, op, call, _id, attempts, error_type, message, traceback, time (one row
#              per failed row or call, after its last attempt)
# fg.logs      job, op, worker, process, time, stream ("stdout" | "stderr"), line
# fg.workers   name, process, host, env, cpu, gpu, memory, ops, transport, started, alive,
#              status ("starting" | "running" | "waiting" | "exited"),
#              reason (why it waits or exited, e.g. "memory: needs 24 GB, 10 GB free on gpu-1")
# fg.recipes   table_name, column, op_key, job, defined, current (the column's latest recipe,
#              not removed by del)
# fg.versions  table_name, version, job (that committed it; NULL for an edit outside a
#              job), committed, rows (rows the commit wrote): every version of each table,
#              read one with FOR VERSION AS OF '<job>'; _id is "table@version"
# fg.tables    name, kind ("editable" | "op" | "view"), doc, op (whose yields are its rows),
#              columns (list of {name, type, op, doc}), rows, bytes, defined_in_job (NULL for
#              an editable table no job named yet), defined, project, org, shared
#              (organizations it is shared with; "public": every one): each named table and
#              view of the current definitions
# fg.edges     job, upstream (the table, view or value read; NULL for a box nothing flows into),
#              downstream (the box written: a table name, or as `fg graph` titles an unnamed
#              one), op (the op or view moving rows along it; NULL for .of(T)), label (the
#              shape, call and worker notes `fg graph <job>` gives the op's box;
#              ["SQL"] for a view), rows_in (rows the op has read),
#              queued (rows it has read and not finished), read (rows its stage read from
#              storage: a rerun reads only what changed); rows_in, queued and read are the
#              op's, live while the job runs, NULL before it reads; starved_s, saturated_s,
#              blocked_s (seconds the op's stage waited for input, for a free lane, for
#              its readers)
# fg.projects  name (within its organization), org, store, created, opened (when a client
#              last connected); _id is "org.name"
# fg.nodes     id, host (as in fg.workers.host), labels, cpu, gpu, memory (the machine's),
#              budget (fg node --memory), started, alive,
#              leases (list of {org, project, job, generation, lo, hi}: a job's home, lo/hi NULL,
#              or a partition lease over partitions lo..hi), version (the fieldgraph it runs)
#              fg.projects and fg.nodes show the projects of the caller's organization and the
#              nodes serving it; every project and node for a cluster without tokens, test
#              mode, or an owner token
# Every table has: _id, _pos (order), _job (job that committed the row; NULL for rows that
#   p.table, append, update and delete write outside a job).
# Op-output tables also have: _parent (1→N), _call (producing call), _cursor (input read positions).
# Tables with sources also have: _source (the name of the source a row comes from).
# Stored tables are Lance datasets readable without fieldgraph (docs/design.md 8, reading contract).
#
# ── CLI ─────────────────────────────────────────────────────────────────────────
#
# fg server [--store URL]                 coordinator
# fg node --connect fg://host:port [--runtime process|docker|k3s]
#                                         node runtime (one per machine; starts defined workers)
# fg worker start --connect fg://host:port NAME
#                                         start one worker process by hand
# fg worker stop NAME                     stop worker NAME's processes on every node now
# fg secret set NAME                      store a secret for fg.secret(NAME)
# fg secret rm NAME                       remove it; calls that name it fail as if never set
# fg project rm P                         remove project P: its tables, caches, blobs, secrets
#                                         and system table rows; fails while a job of it runs
#                                         (node disk caches age out on their own)
# fg sql "SELECT ..."                     query from a shell
# fg gc [TARGET]                          apply retention now; TARGET (a table or view,
#                                         cache:<op>, or a job, dropped first) with no window:
#                                         every version of it but the latest and those of
#                                         pinned or running jobs goes now
# fg graph [--store DIR | --cluster URL] [--project P] [JOB] [--rows N]
#                                         the project's graph as JSON (what the metrics
#                                         viewer draws), each op's latest run (null: never
#                                         ran); with JOB, what that job ran, its status,
#                                         error and per-op counters
# fg wait JOB [--timeout S]               wait until JOB ends; print its status as JSON;
#                                         exit 0 succeeded, 1 failed or cancelled, 2 running,
#                                         3 partial
# fg ui [--store DIR | --cluster URL] [--project P] [--port N]
#                                         the same graph as a page on 127.0.0.1, with live
#                                         counters, estimated rows/s and cache hits per op
# fg token create (--org O | --node [--org O] --hosts H [--policy F] | --owner)
#                                         credentials (shared clusters): a client of every
#                                         project of O; a node for O, or for every organization;
#                                         --owner: a client of every organization that sees the
#                                         whole cluster
# fg token revoke ID                      the token (fgt_ID_…) and its node certificates stop
#                                         working for new connections
# fg node --policy FILE                   ops and envs this host accepts
# fg node --memory SIZE|PERCENT          the node's memory budget (buffers and workers)
# fg node --check                        list this machine's missing system dependencies
#                                         (C compiler, Python headers, open-file limit, nvrtc
#                                         when it has GPUs); exit 1 when one is missing
# fg store set ORG --role ARN             use a client-owned bucket as the organization's store
# fg store unset ORG                      use the cluster's store again; the bucket keeps its data
# fg share P.T --to ORG|public [--revoke] let organization ORG (public: every one) read table T
#                                         of project P in SQL as <org>.P.T; --revoke takes it back
# fg update VERSION|latest                the cluster runs fieldgraph VERSION (owner token): the
#                                         coordinator installs it and restarts; each node does once
#                                         it holds no work, and gets no new work until then
