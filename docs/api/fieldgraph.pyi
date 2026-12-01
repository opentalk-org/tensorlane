"""Fieldgraph Python API.

Signatures describe the current implementation. Required additions (including profile,
Project.cancel, and resource overrides) are specified in docs/design.md and must land
with matching runtime support; they are not accepted parameters in this stub.

Tables are ordered and versioned. Columns and Values are lazy references.
Calling an Op builds a graph; Project.run submits selected work. Unlisted stored
producers are read at their selected committed versions, not run automatically.
Unstored dependencies, graph groups, and feedback loops expand target selection.

Results are cached by the op definition and data read. Placement and batching do
not invalidate per-cell results. Streaming count without by is a rank-group size
and affects identity. Jobs commit incrementally; failure/cancellation is not rollback.

See docs/contract/README.md for behavior, examples, and limitations. Signatures
below describe the public surface; public API changes require owner approval."""

from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import Any, Literal, TypeVar

import pandas
import pyarrow

T = TypeVar("T")

# ── module level ────────────────────────────────────────────────────────────────

def project(name: str, *, store: str | None = None, cluster: str | None = None) -> Project:
    """Open or create a project; name must be nonempty and contain no '/'.

    Without cluster, run locally in this process; store defaults to ~/.fieldgraph/<name>.
    With cluster, connect to that coordinator; a supplied store selects project storage.
    Opening creates a local cache and can contact storage/the cluster. Cluster credentials
    use FG_TOKEN or ~/.fieldgraph/credentials; CA selection is FG_CA, credentials' ca,
    then ~/.fieldgraph/ca.pem. Names are organization-scoped; an owner can use org.project."""

def op(
    fn: Callable,
    *,
    name: str | None = None,  # stable readable name; default fn.__qualname__; unique per project
    init: Mapping[str, Any]
    | None = None,  # class only: __init__ kwargs, once per worker process; may hold Values
    batch: Batch | None = None,  # 1→1 ops only: receive lists, return a list of equal length
    by: str | None = None,  # stream ops: all rows with equal values of this column go to the same process
    key: str
    | None = "id",  # field of yielded records used as _id; missing field or None = parent _id + index
    stream: Sequence[str] = (),  # parameter names to treat as streams (for unannotated functions)
    concurrency: int = 1,  # async def only: calls in flight per worker process
    retries: int = 3,  # attempts per row/call before it is recorded as an error
    timeout: float | None = None,  # seconds per row/batch/call attempt
    resume: str
    | None = None,  # generator: annotated parameter replaced by its last yielded value of that type
    profile: Literal["io", "cpu", "gpu"]
    | None = None,  # placement hint for implicit workers; never enters the op key
) -> Op:
    """Wrap a callable without running it; use fg.op(fn, options...) or bare @fg.op.

    Shape depends on the callable and arguments bound when the returned Op is called:
    row inputs: normal return -> Column, yield -> Table;
    stream inputs only: normal return -> Value, yield -> Table;
    row plus stream inputs: Column/Table, with a stream pass per row outside feedback;
    constants/Values only: normal return -> Value, yield -> source Table.
    Iterable/iterator annotations and stream= mark streams. Each iter() starts a new pass.
    A generator's eligible Table.result refers to its return value, separate from yields.

    init is class-only. batch forbids yield/stream parameters; by needs a stream.
    concurrency > 1 requires async; retries is total attempts including the first (>= 1).
    timeout must be positive. resume names an annotated generator parameter, or a class
    constructor parameter for actor state. Nondefault key requires a generator.
    Wrapping/binding validates options and hashes reached code and relevant packages.
    Dynamic dependencies can produce warnings. Class cleanup runs on orderly teardown;
    abrupt process death cannot guarantee close(). See docs/contract/definitions.md."""

def graph(fn: Callable) -> Callable:
    """Wrap a Python wiring function as a graph group.

    Calling the wrapper runs the wiring function immediately and returns its result.
    Selecting an output includes its dependencies within the group. Newly added computed
    column names on passed-in tables are removed and rejected; replacement of an existing
    column and arbitrary Python side effects are not prevented. Co-located graph steps
    can pass data in memory. See docs/contract/definitions.md."""

class Batch:
    def __init__(
        self,
        *,
        max_items: int = 32,
        max_cost: float | None = None,
        cost: str | Callable[..., float] | None = None,  # column name or fn(**row)
        max_wait_ms: int = 50,
    ) -> None:
        """Configure per-row batching. max_items is a positive int; max_cost is positive
        and requires cost when supplied. cost is a column name or callable; max_wait_ms >= 0.
        OOM or wholly failed batches can split; successful siblings are retained.
        Batch composition does not enter cell keys."""

def secret(name: str) -> Any:
    """Create a placeholder for a nonempty secret name; resolve its value on workers.
    Only the name enters cache identity/history. Rotation alone does not invalidate
    cached outputs. User functions can still expose a resolved value by returning/logging it."""

# ── project ─────────────────────────────────────────────────────────────────────

class Project:
    name: str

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
        """Name editable rows, reopen a table, or define a writer; return a Table.

        Literal rows are collected in Python, encoded, and synchronized immediately. Each
        needs a non-null id; _id is its string form. Identical literals preserve the version.
        None declares an editable table or reopens existing output/view data. Table/Column
        sources add a writer definition; a Value is rejected. Columns write as value.
        Writer names derive from the first table/column input or source op name. The same
        writer name replaces that writer; other writers remain. Writer rows have qualified
        ids and _source. Incompatible schemas and direct self-copy chains fail.
        A name-only declaration can later acquire writers; literal rows declared in this
        script cannot simply be replaced with a writer definition. Computation waits for run.

        Names are nonempty, contain no '.', and do not start with '_'. store is None, True,
        or a nonempty URI/path; False is rejected. Cluster per-table local paths are absolute.
        disk_cache is bool or None; reopening preserves the setting unless supplied.
        index is a sequence of distinct nonempty column names, not a string; an empty index
        argument does not clear a previous in-memory index list. doc is None or nonblank text.
        Store/index/cache placement does not change result identity. See docs/contract/storage.md."""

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
        """Define a SQL node and return its lazy Table. Must select unique _id values.

        store=True defers computation to a run. store=False registers the view immediately
        and computes for its readers; index and disk_cache=True are rejected with store=False.
        A store URI selects its storage root. Stored now()/current_timestamp queries are
        rejected. params binds :name values after JSON conversion; values affect identity.
        Filters/projections and supported joins stream; complete-input operations depend on
        the selected live/fixed input plan. Stored external reads require a snapshot.
        SQL reads are read-only; cross-project/organization names require access/sharing.
        See docs/contract/sql.md for time travel, live queries, and errors."""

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
        """Save a worker definition without starting processes. The same name replaces it.

        ops accepts Ops, graph wrappers, or op-name strings. Unassigned ops use default workers.
        count >= 1, cpu >= 0, gpu >= 0; hosts is a pattern or sequence of patterns. A narrower
        op/graph listing wins; equally narrow assignments with different envs are rejected.
        env is an environment directory, docker://<image>@sha256:<64 lowercase hex>, or None
        for the client environment. Project functions ship separately from dependencies.
        For a stream without by, count is one rank group's size and affects identity.
        Process/docker/k3s mode is selected on the node. See docs/contract/workers.md."""

    def run(
        self,
        *targets: Column | Table | Value,
        follow: bool = False,
        refresh: Sequence[Op] | Mapping[Op, Table] = (),
        keep: Sequence[Op] = (),
        limit: int | None = None,
        name: str | None = None,
    ) -> Job:
        """Submit selected targets and return a Job after obtaining its id.

        At least one target is required. A column selects its op; a table selects its row
        production and current computed columns; a Value selects its call. Unstored inputs,
        graph groups, typed-yield projections, and feedback loops expand selection as needed.
        Unlisted stored producers do not execute. Fixed input versions are recorded in
        fg.jobs.inputs. Listed inputs stream; editable inputs are live when listed, followed,
        or handled as limited roots. Stored column recipes can reopen from saved definitions.

        follow keeps consuming live inputs until cancellation/failure. refresh contains Ops
        that this job runs; mapping form requires views selecting string _ids. keep applies
        to every op shape (per-row, expansion, stream, by=, rank group, actor) with an earlier
        different stored key for the same output. Sequence refresh and keep cannot name the same op; sliced refresh
        has separate handling. Kept key mappings persist for the corresponding new definition.
        limit is a positive int capping root reads, not every output count. Full runs reject
        stored samples as complete inputs. name labels the job.

        Planning rejects incompatible recipes, stale producing definitions, missing computed
        inputs, unread listed editable tables, incompatible writers, and completion waits
        under unsuitable live/loop inputs. New rows alone do not run unlisted producers.
        Outputs commit incrementally; cancellation/failure can leave committed results.
        See docs/contract/execution.md and docs/contract/cache.md."""

    def diagram(self, *targets: Column | Table | Value) -> dict:
        """Draw selected targets with two preview rows, without submitting a job or starting
        model workers. Requires targets; can read metadata/previews and fail graph validation.
        Returns graph boxes, edges, groups, and preview data as a dict."""

    def job(self, id: str) -> Job:
        """Check the job id and attach to it without submitting new work."""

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

    def rename(self, old: str, new: str) -> Table:
        """Rename a table/view and return a reopened handle under the new name.
        Rejects active jobs/publication, missing source, occupied destination, invalid names,
        and dependent views/source tables. Previously held Python references are not renamed.
        Storage and catalog updates are not a whole-operation rollback transaction."""

    def gc(self, target: str | None = None) -> dict:
        """Remove old data now, as `fg gc` does. target None: retention now: versions and
        cache entries older than FG_RETENTION (default 7d), and the history of jobs nothing
        kept needs, except what pinned or running jobs need. target a table or view: every
        version of it but the latest and those of pinned or running jobs goes now, as with
        no window; "cache:<op>": that op's cache; a job id: the job is dropped first (as
        p.drop) and this is done for every table it wrote. Returns the report: jobs_collected,
        jobs_forgotten, versions_removed, bytes_removed, cache_entries_removed,
        blobs_removed, copies_removed, workers_removed, columns_dropped."""

    def sql(self, query: str, params: Sequence[Any] | Mapping[str, Any] | None = None) -> Result:
        """Return a read-only query Result over committed data; never starts op computation.

        Parameter validation/conversion and local recipe capture happen now. Query execution
        starts when the Result is consumed. Each consumption starts a new query, so it can
        observe newer data. Sequences bind positional parameters; mappings bind named ones.
        Non-JSON parameter values are converted to strings. Missing/incompatible computed
        cells can read as NULL; unknown tables/columns can fail. Blobs are hashes.
        Use ORDER BY _pos for table order. See docs/contract/sql.md."""

    def get(self, ref: Value | Column | str) -> Any:
        """Materialize a committed Value, entire stored Column, or blob hash on the client.

        Value reads do not run their producer; an uncomputed result raises LookupError.
        Column reads return decoded values in _pos order and require a stored named column;
        they apply the same local recipe visibility as sql(). A string is a blob hash,
        returned as pathlib.Path. Nested blobs are downloaded and decoded as local paths."""

    def actor(self, name: str, op: Op, *, idle: str | None = "10m") -> Actor:
        """Create a lazy handle to a class instance that keeps state across method calls.

        Validates metadata but starts execution on the first call. Calls run in order and
        are recorded with replies in the named log table. Matching histories reuse replies;
        divergence rewinds. Replay can execute functions again, including external side effects.
        count=k runs each call on all ranks; rank zero replies. idle accepts nonnegative
        seconds/minutes/hours strings such as '90s', '10m', '2h'; None disables idle stopping.
        Rejects non-class ops, batch/by/explicit stream/concurrency > 1, public generator
        methods, class stop/__enter__/__exit__, and conflicting table names/local handles.
        See docs/contract/actors.md."""

# ── refs ────────────────────────────────────────────────────────────────────────

class Column:
    """A lazy typed column reference. Attribute access projects struct fields; it does
    not validate stored columns or read values. Truth testing raises TypeError."""
    def __getattr__(self, field: str) -> Column: ...

class Table:
    """A lazy ordered-table reference. _pos is a list of positions. Truth testing returns
    True regardless of row count; use SQL to inspect data. Attributes select columns."""

    name: str | None

    def __getattr__(self, column: str) -> Column: ...
    def __getitem__(self, column: str) -> Column: ...
    def __setitem__(self, column: str, value: Column) -> None:
        """Name a direct row-op Column on this same table; field projections and reserved
        underscore names are rejected. One expression cannot be named twice. Changes the local
        definition without computing it; persisted recipes are recorded through execution."""
    def __delitem__(self, column: str) -> None:
        """Remove a computed column's recipe (cached values stay until GC), or drop an input column on an editable table."""
    def rename(self, old: str, new: str) -> None:
        """Rename a column in place (metadata-only; cached values stay valid)."""
    def of(self, type_: type) -> Table:
        """Yields of exactly this type; its fields (dict: keys) become columns."""

    # Editable tables only (p.table with literal rows or None):
    def append(self, rows: Iterable[Mapping | Any]) -> None:
        """Collect and encode the iterable, then append immediately. Empty input is a no-op.
        Only named editable tables accept edits; records require non-null id values."""
    def update(self, row_id: str, **values: Any) -> None:
        """Update one editable row immediately; at least one value is required.
        A missing row fails without creating a version."""
    def delete(self, row_id: str) -> None:
        """Delete one editable row immediately. A missing row fails without a version change."""

    @property
    def result(self) -> Value:
        """Lazy return value of one source/stream generator call. Rejects expansion, multiple
        writers, and by-partitioned calls. Consumers in the same job wait for the return;
        otherwise they read its committed value."""

class Value:
    """A lazy call-result reference. Attribute access projects fields; truth testing
    raises TypeError. Use p.get to materialize the committed value."""
    def __getattr__(self, field: str) -> Value: ...

class Op:
    name: str
    def __call__(self, *args: Any, **kwargs: Any) -> Column | Table | Value:
        """Bind arguments and defaults and return a lazy Column, Table, or Value.
        Row inputs must belong to one table object; streams take Table/Column refs.
        *args parameters are unsupported; **kwargs binds like named parameters. Nested
        list/tuple/dict arguments may contain Columns, but not Tables or Values. No user function runs here."""

# ── jobs and results ────────────────────────────────────────────────────────────

class Job:
    id: str
    status: str  # "queued" | "running" | "succeeded" | "partial" | "failed" | "cancelled"
    # partial: some rows failed (fg.errors); failed: also when every row
    # of an op failed
    def wait(self, timeout: float | None = None) -> Job:
        """Wait until terminal state or timeout and return this same Job. Timeout does not
        raise TimeoutError or cancel the job. Inspect status. Failed/partial row summaries
        print to stderr once per handle; user row exceptions are recorded in fg.errors."""
    def cancel(self) -> None:
        """Request cancellation. Does not roll back committed output; use wait for completion."""
    def progress(self) -> Result:
        """Capture current per-op counters as a Result: op, rows_in, done, cached, pending,
        failed, throughput, workers. pending=max(0, rows_in-done-cached-failed); throughput is
        done divided by elapsed job seconds, not an instantaneous rate."""
    def logs(self, *, op: Op | str | None = None, follow: bool = False) -> Iterator[str]:
        """Yield stdout/stderr lines in timestamp order, optionally for one op.
        follow polls until terminal state. Later arrivals at the last-seen timestamp can be
        missed because the cursor advances by timestamp."""
    def pin(self) -> None:
        """Keep this job's outputs and history regardless of retention."""

class Actor:
    """Handle of p.actor. Any public method of the class is called through it."""
    def __getattr__(self, method: str) -> Callable[..., Future]:
        """Return a callable for a public class method. Calling it binds/encodes arguments,
        opens the actor if needed, and returns Future. Upload/connection work can block;
        64 unanswered calls and a retained-argument budget also impose backpressure."""
    def stop(self) -> None:
        """Stop the actor after the calls already sent and free its processes; a later
        call restarts it from its last `resume=` value (any user type), or fresh without
        `resume=`. Raises when calls answered since the last checkpoint would be lost."""
    def __enter__(self) -> Actor: ...
    def __exit__(self, *exc: Any) -> None:
        """Calls stop()."""

class Future:
    """The reply of one actor call."""
    def result(self, timeout: float | None = None) -> Any:
        """Wait for a reply and return decoded values with blobs as local Paths.
        Cache successful results on this Future. Re-raise the remote exception when possible,
        otherwise RuntimeError with its details. TimeoutError leaves the call running."""

class Result:
    """A reader-backed result. Iteration yields pyarrow.RecordBatch.
    SQL results open a new query on each consumption; progress results retain a snapshot.
    Conversion helpers materialize all rows in client memory."""
    def __iter__(self) -> Iterator[pyarrow.RecordBatch]: ...
    def to_arrow(self) -> pyarrow.Table:
        """Materialize all rows as a pyarrow.Table."""
    def to_pandas(self) -> pandas.DataFrame:
        """Materialize all rows and convert to pandas.DataFrame."""
    def to_pylist(self) -> list[dict]:
        """Materialize all rows as a list of dictionaries."""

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
#              inputs (list of {node, table, version, value} read from unlisted nodes)
# fg.calls     id, job, op, op_key, call_key, partition, worker, attempt, started, finished,
#              status, rows_in, rows_out, rows_cached, cursor, gpu_seconds,
#              wait_s, blob_s, worker_s, transfer_s, bytes_in, bytes_out (a per-row batch:
#              seconds waiting for a worker, fetching blobs, in the worker, in transfer;
#              Arrow bytes in and out; NULL for other calls),
#              args (map<utf8, utf8> of the call site's arguments: args['lr'])
# fg.ops       name, op_key, code_hash, packages, reaches ("name=hash" per qualified name
#              followed), init, args, defined_in_job, doc (from the docstring), current
#              (latest by name, with a current recipe or no recipe ownership),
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
#              job), committed, rows (rows attributed to the version): job/edit/restore user-table versions,
#              read one with FOR VERSION AS OF '<job>'; _id is "table@version"
# fg.tables    name, kind ("editable" | "op" | "view"), doc, op (first recorded writer name when available),
#              columns (list of {name, type, op, doc}), rows, bytes, defined_in_job (job of the latest current recipe,
#              NULL when unavailable), defined, project, org, shared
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
#              leases (list of {org, project, job, generation, sets: [{set, lo, hi}]}), version (the fieldgraph it runs)
#              fg.projects and fg.nodes show the projects of the caller's organization and the
#              nodes serving it; every project and node for a cluster without tokens, test
#              mode, or an owner token
# Data tables have: _id, _pos (list<int64> order), _job (job that committed the row; NULL for rows that
#   p.table, append, update and delete write outside a job).
# Op-output tables also have: _parent (1→N), _call (producing call), _cursor (input read positions).
# Tables with sources also have: _source (the name of the source a row comes from).
# Stored tables are Lance datasets readable without fieldgraph.
# System tables expose _id and _pos but do not uniformly have _job; see
# docs/contract/system-tables.md for types, nullability, and nested fields.
#
# ── CLI ─────────────────────────────────────────────────────────────────────────
#
# fg server [--store URL]
# fg node [--connect ADDRESS] [--runtime process|docker|k3s] [--policy FILE]
#         [--memory SIZE|PERCENT] [--check]
# fg worker start NAME --connect ADDRESS
# fg worker stop NAME                    refuses workers held by jobs
# fg project rm PROJECT                  refuses queued/running jobs
# fg secret set NAME                     reads value from stdin
# fg secret rm NAME
# fg sql QUERY                           FG_SQL_FORMAT=table|csv|json (default table)
# fg gc [TARGET]                         retention or targeted collection
# fg graph [JOB] [--store DIR | --cluster URL] [--project P] [--rows N]
#                                        graph JSON; default preview rows = 2
# fg wait JOB [--store DIR | --cluster URL] [--project P] [--timeout SECONDS]
#                                        JSON job/status/error; exits 0 succeeded,
#                                        1 failed/cancelled, 2 running, 3 partial
# fg token create [--org O] [--node] [--owner] [--hosts H] [--policy FILE]
#                                        client/node/owner grant combinations validated
# fg token revoke ID
# fg share TABLE --to ORG|public [--revoke]
# fg store set TARGET [--org O] [--role ARN] [--endpoint URL] [--region R]
#                     [--access-key K] [--secret-key-stdin] [--allow-http] [--default]
#                                        TARGET: organization role or store URI prefix
# fg store ls [--org O]                   JSON entries, without secret keys
# fg store unset TARGET [--org O]         registration removed; bucket data stays
# fg update VERSION|latest               owner-authorized cluster update
#
# Project/location defaults: FG_PROJECT, FG_CLUSTER, FG_STORE; credentials: FG_TOKEN,
# FG_CA or local credentials. --store and --cluster conflict on graph/wait.
# node --check exits 1 for missing dependencies. SQL output collects query batches.
# See docs/contract/cli.md for command behavior.
