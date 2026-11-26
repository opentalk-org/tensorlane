# Fieldgraph — simple design

A streaming dataflow of ordered, versioned tables. Python and SQL nodes turn tables into
tables, results are cached per cell, SQL runs over everything, and jobs record their own
history. Rows flow through the whole pipeline as soon as they exist, from scraping to
training. Schedules, sensors, alerts and checks are built from the same tables and nodes,
and the stored tables are an open format that other tools read directly. Every component
is a process speaking one protocol; the transport underneath is chosen per connection.

Status: partly implemented. Test mode (`fg.project(store=<dir>)`, everything in one process)
runs editable tables, per-row (1→1) and 1→N ops, sources, views (row-local ones stream,
set-based ones wait, or in a continuous job run again each time the editable tables they
read settle; stored views are kept up to date from version diffs), tables with several writers
(`p.table(name, X)` per writer, named by the table it reads; op writers commit straight into
the table, table writers are copied from their own diffs), external
Iceberg/Delta/Parquet snapshots, the per-cell cache, versions and time travel, zone maps and
`index=` BTREEs, system tables, dynamic batching in the node runtime, async ops, classes
with `init` Values, `@fg.graph`
(fusion is recorded; in test mode every step already runs in one process), unstored
per-row ops, tables kept in other store roots (`store=` a URI), sealed secrets, `fg sql`, retention applied every hour and by `fg gc`, `fg graph`, `fg wait`, `fg ui`, `fg.tables` with `doc=`, `current` on `fg.ops` and `fg.recipes`, `p.drop`, where a per-row call's time goes (`fg.calls`) and where each stage waits (`fg.edges`), stored columns run by a script that does not define them, streaming calls (N→M, N→1, value calls,
per-row ops with a stream; hit, continue, rewind, resume, skipped rows), `by=` and DDP groups
(ranks are threads in test mode; ops load from the job's pickled call sites, as workers do), live editable tables, `follow=True` within one process,
the run rule (a listed table is the whole dataset; upstream steps are read as stored, and one whose
code changed, that holds a `limit=` sample, or that no job computed, fails planning; `limit=` caps every root a run reads),
feedback loops, and actors (`p.actor`: method calls run at once in order on a class
instance or a DDP group, a call log replayed and rewound, recovery through `resume=`, idle
stop, `stop()` and `with`). A local cluster (`fg server`, `fg node`, `fg worker`;
`fg.project(cluster=...)`) runs per-row, 1→N and source ops with Python worker processes
over shared memory, Unix sockets and TCP with TLS, uv envs, placement by host labels,
restarts and re-leases, cluster updates through `fg update` (`docs/features/workers.md`); continuous jobs survive node runtime
and coordinator restarts, and DDP groups restart whole. Shared clusters have tokens, mutual
TLS for nodes, the organization boundary (organization tokens; projects group tables, ops and
jobs inside one organization), SQL over the other projects of the organization
(`project.table`), read-only shares of single tables to other organizations (`fg share`,
`org.project.table`, read on an operator node), worker environments without the node's
cloud credentials, operator nodes that run process workers only under a host policy, host
policies and client-owned stores per organization (`docs/features/auth.md`). Scale-out runs
per-row ops over committed tables, and over a new table a source of the same job fills as
it commits, as partition leases across node runtimes, commits through per-machine commit
logs that the coordinator fences by lease generation, and an empty catalog is rebuilt from those logs
(`docs/features/partitions.md`); `by=` keys hash to 4096 buckets, each one call that moves
with its state. Blobs are packed into `store/blobs.lance`, one fragment per commit.
Scale-out is measured on up to 4 simulated machines on one 6-core host (network, mount and
UTS namespaces with shaped links, `benches/cluster_sim.py`); never on separate hardware,
and never at 10–100 machines. `by=` buckets and DDP ranks run on processes of every node;
the home node runs their stage, feeds their streams and commits their yields. A job's 1→1
ops can run in partition leases that push their rows to the home node's streaming calls and
views before they commit; client queries, uploads and downloads run on a node runtime the
coordinator picks, except queries of catalog-backed system tables only (`fg.jobs`,
`fg.ops`, …), which the coordinator answers.
- [api/fieldgraph.pyi](api/fieldgraph.pyi): the frozen end-user API, the single source of truth.
- [minimal.py](../examples/minimal.py): a minimal program.
- [tour/](../examples/tour/tour.py): a shop's graph over four tables plus a section per feature; it asserts every result, in test mode or on a local cluster.
- [pipeline.py](../examples/speech/pipeline.py): the full speech pipeline.
- [rl.py](../examples/speech/rl.py): async actor-learner RL, a pipeline with a feedback loop.
- [architecture.md](architecture.md): diagrams and use cases line by line.
- [`examples/speech/library/`](../examples/speech/library): the real node code.

Two constraints shape every section: the API never grows to fix a use case, and the runtime
stays simple enough to optimize. A fix that needs either is dropped and listed in section 10.

## 1 Model

Five rules. Everything else follows from them, and a new use case must be expressible
with them, not with new features.

1. **One kind of data: an ordered, versioned table.**
   - Every row has `_id` and a position `_pos`.
   - A column is a projection of a table, and a single value is a 1-row table.
   - Function outputs, yields, SQL results, checkpoints, metrics and the system's own
     records (`fg.jobs`, `fg.errors`, …) are all tables.
2. **One kind of node: a function from input tables to an output table.** It is written in
   Python (`fg.op`) or SQL (`p.view`, any SQL). An `@fg.graph` groups nodes into one node.
3. **Versions are data.** Every committed state of a table is a version. It is addressable
   in SQL as `t FOR VERSION AS OF '<job or call>'`, and every job records what it read.
4. **One run rule.** `p.run` runs the listed nodes and nothing else.
   - A listed table is the whole dataset: the node producing its rows and every current
     column. A listed column is that column, not the table's other columns.
   - Listed nodes read each other live (streaming); so do they read listed editable tables.
   - Unlisted steps are read as stored, at the version committed when the job starts.
     Nothing upstream runs unasked, and a step whose definition changed since it computed
     its rows fails the run before it starts (section 3.4).
   - Editable tables are read at their latest version; a continuous job reads them live.
   - The nodes of a feedback loop run together, as one node (section 3.10).
5. **Results depend only on what was read, never on how it ran.**
   - A node starts as early as its kind allows: row-local nodes per row, streaming
     functions per row in order, set-based SQL when its inputs are complete (in a
     continuous job, over editable tables, at each version they settle at).
   - Placement and speed options (`batch`, `by`, `concurrency`, `store`, workers, fusion)
     never change results. The one exception is `count` on a streaming op without `by=`:
     it is a group size, like a DDP world size, so it is part of that op's key.
   - What a node read from a live input depends on when it read it; that is recorded
     (`_cursor`), so the result is reproducible from the record.

## Requirements → API

| Requirement | API | Mechanism |
| --- | --- | --- |
| Store metrics | generator `yield`, `t.of(T)` | Yields are rows; `of` selects one type with its fields as columns |
| Store checkpoints | `yield` a value with `Path`s, `p.get` | Files upload before the yield commits; `p.get` downloads |
| History: job, checkpoint, step, config, code, data | `fg.jobs` (incl. `inputs`, `bundle`), `fg.calls`, `fg.ops`, `_job`, `_call`, `_cursor`, `FOR VERSION AS OF`, `job.pin`, `p.get` | Code hash, args, env, git commit; every job's exact source as a blob, uncommitted edits included (section 6); versions read by every job; read positions per yield |
| Serve data with SQL | `p.view`, `p.sql`, `fg sql`, `Result` | Any SQL (DataFusion) over committed data, including time travel |
| Open data | none (storage format) | Tables are Lance datasets with a published reading contract (section 8) |
| Smart cache | automatic; `store=`, `refresh=` | Per-cell keys; op versions come from the code each op reaches and the packages it imports (section 4) |
| Local / other machines / parallel | `p.worker`, `fg.project(cluster=)` | Partitions; same machine first, then network (sections 6–7) |
| Any Python function, stateless or stateful | `fg.op`: function, async, generator, class | Signature decides shape; classes load once per process |
| Run jobs | `p.run`, `Job`, `p.job` | Runs exactly the listed nodes; `progress`, `logs`, `cancel` |
| Schedules, sensors, alerts | source ops, `follow=True`, views over system tables | Continuous jobs (section 3.4); recipes in section 9 |
| Data checks | columns, views, N→1 ops | Row checks filter; a failing gate stops what depends on it (section 9) |
| Human in the loop | editable tables | Editable tables are read at their latest version; listed ones, and any in a continuous job, live (section 3.4) |
| Ultrafast, Rust where it can be | none (implementation) | Rust coordinator, node runtime, protocol, Lance, DataFusion, BLAKE3; Python only in user functions |
| Resilient to failures | `retries=`, `timeout=`, `resume=` | Idempotent commits with read positions; generator resume; continuous jobs survive restarts |
| Batching, dynamic batching, collating | `fg.Batch`; streaming functions | Dynamic cost-sorted batches for 1→1 ops; collating is `Iterator → Iterator` |
| Smart reprocess, process more, streaming | automatic; `follow=` | Only new or changed rows compute; listed nodes stream |
| Training emits any outputs, no training features | generator + `resume=` | Trainer = generator |
| Training streams its data | stream params (`Iterable`), `stream=` | Rows in table order; each `iter()` is a new pass |
| 10–100 machines, 50M–1B rows | none (implementation) | No per-row central state (section 7) |
| Stream-first, full pipeline | list the stages in one `p.run` | Listed nodes stream into each other; stored outputs buffer on disk, unstored ones block when full |
| Generalization, no predefined fields | none | One table kind, one node kind; no training/metric/audio types |
| 1→1, 1→N, N→M, N→1 | function signature | Section 3.1 |
| Group nodes as one input → output | `@fg.graph` | One node; fused when one worker serves it |
| Workers: processes on one protocol, efficient transport | `p.worker`, `fg worker start` / `fg worker stop` CLI | FGP over in-process / shared memory / Unix socket / TCP with TLS (QUIC is not implemented); workers in any language |
| Run as plain processes, Docker or k3s | `p.worker(env=)` + `fg node --runtime` | One uv lockfile per env, built once per machine from a shared uv cache (section 7) |
| Client never materializes data | `p.get` and an actor's `Future.result` are the only explicit exceptions | Client sends graphs, receives status and query results |
| Libraries of nodes | Python packages exporting ops and graphs | Op keys follow the code and package versions each op uses |
| Long-lived nodes driven from outside (agents, environments, client-run training loops) | `p.actor`, `Future` | A class instance as a streaming call over its call log (section 3.11) |
| Credentials | `fg.secret` | Resolved on the worker; never stored or hashed |
| Shared clusters | `fg token`, `fg node --policy`, `fg store set`, `fg share` | Per-organization isolation, host policies, read-only shares of single tables across organizations (section 6) |
| Tests | `fg.project(store=<dir>)` | In-process mode with production semantics (section 3.9) |
| Run only some stages; finetune; new-data-only; batch plans | rules 3–4 + SQL | Section 9 |
| Control what is cached | `p.table` names, `store=` on ops and views, `job.pin`, `p.gc` / `fg gc` | Named outputs are stored, unnamed ones run inside their readers (section 4) |
| Control where data is kept | `store=` a URI on `p.table`, `p.view` and ops | A table, its blobs and its op's cache live in that store root; placement only (section 8) |

## 2 API

The complete surface, with exact signatures, is [api/fieldgraph.pyi](api/fieldgraph.pyi):

| Object | Names |
| --- | --- |
| `fg` | `project`, `op`, `graph`, `Batch`, `secret` |
| `Project` | `table`, `view`, `drop`, `rename`, `gc`, `worker`, `run`, `diagram`, `job`, `sql`, `get`, `actor` |
| `Table` | `t.col` / `t["col"]`, `t["col"] = …`, `del t["col"]`, `rename`, `of`, `result`; editable: `append`, `update`, `delete` |
| `Column` / `Value` | field access `.field` |
| `Op` | call, `name` |
| `Actor` | method calls `t.<method>(…)`, `stop`, `with` |
| `Future` | `result` |
| `Job` | `id`, `status`, `wait`, `cancel`, `progress`, `logs`, `pin` |
| `Result` | iterate Arrow batches, `to_arrow`, `to_pandas`, `to_pylist` |
| SQL | `FOR VERSION AS OF`; system tables `fg.jobs`, `fg.calls`, `fg.ops`, `fg.errors`, `fg.logs`, `fg.workers` (with each process's `status` and `reason`), `fg.recipes`, `fg.versions` (every version of each table with the job that committed it), `fg.tables` (each table and view with its doc, columns, types, ops, rows, bytes, project, organization and shares), `fg.edges` (each input of each table and value of a job's graph, with each op's live `rows_in`, `queued`, the rows its stage read from storage (`read`) and the seconds its stage waited), `fg.projects`, `fg.nodes` (node runtimes and the leases they hold); per-row `_id`, `_pos`, `_job`, `_parent`, `_call`, `_cursor`, `_source`; external Iceberg/Delta/Parquet snapshots; `project.table` of the organization and shared `org.project.table` |
| CLI | `fg server`, `fg node` (`--runtime process\|docker\|k3s`, `--memory`), `fg worker start` / `stop`, `fg secret set` / `rm`, `fg project rm`, `fg sql`, `fg gc [TARGET]`, `fg graph`, `fg wait`, `fg ui` (`--listen`), `fg token create` (`--org`, `--node`, `--owner`) / `revoke`, `fg store set` / `ls` / `unset`, `fg share` (`--to`, `--revoke`), `fg update` |
| Errors | Exception classes `RecipeConflict`, `VersionGone`, `PermissionDenied` |

**Stability rule.**
- Names and meanings are frozen. Changes are additive only: new keyword-only options, new
  methods, new system-table columns.
- Options are keyword-only, and unknown keywords are errors.
- The FGP wire protocol and the internals in sections 6–7 may change; the storage layout is
  frozen as the reading contract (section 8).

## 3 Semantics

### 3.1 Shape comes from the signature

| Function | Input | Output | Shape | Calling the op gives |
| --- | --- | --- | --- | --- |
| `def f(x: A) -> B` | one row | `return` | 1→1 | a `Column` |
| `def f(x: A) -> Iterator[B]` (yields) | one row | many | 1→N | a `Table`; rows get `_parent` |
| `def f(xs: Iterable[A]) -> Iterator[B]` (yields) | a stream | many | N→M | a `Table` |
| `def f(xs: Iterable[A]) -> B` | a stream | `return` | N→1 | a `Value` |
| `def f(x: A, xs: Iterable[C]) -> B` | one row + a stream | `return` | 1→1 | a `Column`; the stream is read in full for each row |
| `def f(x: A, xs: Iterable[C]) -> Iterator[B]` (yields) | one row + a stream | many | 1→N | a `Table`; the stream is read in full for each row |

A function with no table input that yields is a **source**: one call produces the table.
Sources that never end (a clock, a poller) feed continuous jobs (section 3.4). Inside a
feedback loop, "in full" becomes "live": the stream delivers rows as they are committed
(section 3.10).

**How the parts are recognized.**
- **Streams.** A parameter annotated `Iterator[...]` / `Iterable[...]` is a stream; for
  unannotated functions use `stream=("examples",)`.
- **Passes.** Each `iter()` over a stream parameter is a new pass from the start, so a
  trainer can loop over `examples` for several epochs and over `validation` at every
  checkpoint. A pass over a live input ends when its producer finishes (in a continuous
  job, only the first pass streams; later passes read what was committed when they start).
- **Generators.** Any function that yields is a generator, whatever its annotation
  (`Generator[Y, None, R]` is the precise one). If it also returns, it gives a `Table` of
  its yields, and `.result` is the return value.
- **Lists.** A returned `list` is one value, never rows.

**Classes** follow the same rules for `__call__`, with `__init__(**init)` run once per
worker process. A `Value` inside `init` (e.g. a trained model) is resolved before the
process loads, and its version enters the op key.

**`async def`** works for any shape, with `concurrency=N` calls in flight per process.

**Execution hints:**
- **`batch=`**, for 1→1 ops only: the function gets lists of at most `max_items` (dynamic,
  sorted by `cost`) and returns a list of equal length; plain arguments stay single values.
- **`by="k"`**, for streaming ops only: all rows with the same `k` go to the same call, in
  table order. One call reads every key of its bucket (section 7), interleaved, so per-key
  state is keyed by `k`: a dict from `k` to its counter, quota or set of seen values.

**Errors at definition time:**
- `batch` combined with yield or stream parameters
- `by` without a stream parameter
- `resume=` naming a parameter without a type annotation
- `Batch(cost="x")` naming a parameter annotated `list[T]` whose `T` is not a number

`Batch(cost="x")` naming a column of the table the op reads is checked when a job is
planned, before any op runs: the column must exist and be numeric. When that table is
live, written in the job or gains the column in it, the check comes at its first batch.

Two different ops with the same `name` are rejected when a job is planned (section 3.4).

**Warnings at definition time:** code the op reaches only dynamically (`getattr` with a
computed name, `importlib.import_module`, `eval`), which its key cannot follow (section 4).

**Descriptions.** An op's docstring, its dataclass field docs and SQL comments are its
description in the catalog (`fg.ops.doc`, `fg.recipes`); ops take no separate parameter.
A view has a row in `fg.ops` under its name once a job runs it; its leading `--` comment
lines are its `doc`. A table or view takes `doc=`, since an editable table has no code to
describe it; it is in no key, and `fg.tables.doc` shows it, else the docstring of the op
whose yields are the table's rows.

**Current definitions.** The catalog keeps every job's definitions, so earlier versions
stay readable. The current ones are what the next script builds on:
- A named table or view is current as the latest job defining it left it, without the
  columns `del` removed.
- A recipe is current when it is its column's latest and not a removal.
- An op is current when it is the latest recorded version of its name, and that name
  still writes what it wrote.
- `fg.tables` lists the current tables and views. `fg.ops` and `fg.recipes` mark rows
  with `current`.
- `p.table(name)` reopens a table or view the project has as it is defined; columns
  defined on it join that definition.
- `p.drop(name)` removes a table or view from the current definitions. An empty version
  becomes its latest, so the name starts clean; earlier versions stay readable until
  retention. It fails while a current definition or a running job reads the table.
- `p.drop(job_id)` removes a job's history now, as retention would (below), pinned or not.
  It fails while the job is queued or running, or while a current definition or a table's
  latest version comes from it. `p.drop("cache:<op>")` empties the op's cache.

**Running a stored recipe.** A script that lists a column it does not define, such as
`p.run(p.table("clips").text)`, or a table with such a column, runs the column's current
recipe:
- The client loads the op from the call sites of the job that defined the column
  (section 6) and calls it on the same arguments.
- The op key is the stored one, so rows computed before are cache hits; only new rows run.
- The run fails at definition time, naming the job, when the op's code or packages
  changed since, when the op takes `init` Values or reads a `Value`, or when the job
  stored no call sites. The script then defines the column itself.

### 3.2 Arguments

| Argument | Meaning |
| --- | --- |
| Plain value | Constant; hashed by value |
| `Column` (also inside lists/dicts) | Per-row values; all columns of one call come from one table |
| `Table` to a stream parameter | The table's rows, in table order |
| `Table` to a plain parameter | Each row as one record (e.g. a `Checkpoint` rebuilt from `t.of(Checkpoint)`) |
| `Value` / `t.result` | A single value; live if its call is listed in the job, else its committed value |
| `fg.secret("NAME")` | Resolved on the worker; never stored, logged or hashed |

**Hashing.**
- `Path`s are hashed by content, cached per path, size and mtime within the client process:
  a file rewritten with its size and mtime restored keeps its old hash.
- Callables passed as values are hashed by their code plus constructor values. Objects that
  need a model should be ops or `init` values, so nothing loads on the client.
- External things must carry their version in an argument (section 4).

### 3.3 Tables: IDs, order, versions, editing

**IDs.**
- Yielded records use their `key` field (default `id`) as `_id`. Records without that field
  get `_parent:index` (1→N) or `_call:index` (streaming calls), so metrics and checkpoints
  need no id.
- A SQL node must select a unique `_id`; unions namespace it (`'yt:' || _id`). In SQL, `*`
  means `_id` plus user columns, never the other system columns.
- A duplicate `_id` is an error: in literal rows at `p.table`; in an op's output it fails
  the job, recorded in `fg.errors` (`DuplicateId`).

**Order (`_pos`).** Every table version is an ordered sequence, and a row's position never
depends on timing, batching or placement:

| Table | Order |
| --- | --- |
| Literal or appended | Append order |
| Yielded by one call | Yield order |
| Computed column | Part of its table: same rows, same order |
| Output of a 1→N op | Its parent's position, then index |
| SQL with `ORDER BY` | That order |
| Row-local SQL without `ORDER BY` | Inherits input positions; `UNION ALL` interleaves its inputs in commit order |
| A table with writers | The order writers were first added, then each writer's own order |
| Set-based SQL without `ORDER BY` | Unspecified; add `ORDER BY` when order matters |

- Readers of a stream get rows in this order. Reading the same version again gives the same
  order, so order-dependent functions (first-come quotas, collators) are deterministic for
  that version.
- `UNION ALL` of independent inputs is the one place where timing picks the order, and a
  table's writers that a job runs reach its readers in that job the same way. Add
  `ORDER BY` if, say, which duplicate dedup keeps must not depend on it.
- A row that fails all its attempts is one row of `fg.errors`, with its last error and its
  number of `attempts`. Its output cells are NULL,
  and so are the cells computed from them, which `job.progress()` counts as failed for
  their ops; the row stays in its table and in views over it. A failed cell has no cache
  entry, so the next run computes it again. A failed 1→N parent has no children.
- **Status.** A job that runs to its end with no failed row is `succeeded`. With failed
  rows it is `partial`: every other row is committed, and the next run computes only the
  failed ones. It is `failed` when an op had rows and every one of them failed (the
  model of a column that cannot load); its error names those ops, and `fg.errors` holds
  their rows. `job.wait()` on a `partial` or `failed` job with failed rows prints to
  stderr, per op with failed rows, its rows computed, cached and failed, and the
  `fg.errors` query that says why.
- A failed row is sent again after a backoff (100 ms, doubling, and at least half as long
  as the failed attempt took) that holds no worker process, so the other rows pass the
  failing one between its attempts, with any `count`. Per-row readers wait at most one
  attempt (up to `timeout`; set it on slow ops), not `retries × timeout`. Ordered readers
  wait for the row's last attempt: at most `retries × (timeout + backoff)`, with the
  backoff above.

**Versions.**
- Each commit of a node's output creates a new version. Versions share unchanged data:
  storage grows with new or changed rows, not with the number of runs (section 8).
- `t FOR VERSION AS OF '<id>'`, in a view or in `p.sql`:
  - a finished job id: the version that job read, or for its outputs, the version when it
    finished
  - a call id (`fg.calls.id`): exactly the rows that call read, up to its final cursor.
    The row of a hit is not a call: its id is an error here, and its `call_key` names the
    call it reused
  - a running job or call is an error.

**Editing.**
- Literal or empty tables are editable with `append`, `update` and `delete`, from any
  client: a script, a notebook, a labelling app. A change is a new version. Derived nodes
  see it in the next job, or during a job that lists the table (section 3.4).
- Rows that `p.table`, `append`, `update` and `delete` write outside a job have `_job`
  NULL. Their commit is still a version of the table (Lance records its time), and
  `_id NOT IN (SELECT _id FROM t FOR VERSION AS OF :job)` selects the rows added since a
  job read `t`.
- Computed tables are never edited directly. Keep corrections in an editable table and
  join them in SQL.

**Writers.** `p.table(name, X)` adds `X` as a writer of the table `name`: an op's output,
a table or view, or a column. Calling it again adds another writer; the table holds the
rows of all of them.
- A writer is named by the table it reads: an op's output by the table of its first
  table or column argument (an op reading no table by the op's name), a table or view by
  its own name, a column by its table's name. A writer of the same name replaces the
  earlier one, so defining a writer again (another op over `lj`) replaces only `lj`'s rows.
  Two scripts adding writers of other names never conflict: rows of a writer this script
  does not define stay as committed.
- A row of writer `w` has `_id` `"w:<its id>"` and `_source` `w`, with one writer too, so
  adding a writer never changes ids. `_source` exists only on tables with writers and, like
  every system column, is not in `*`. `WHERE _source = 'lj'` selects one writer's rows.
- A column writer `p.table("clips", synth(v.text))` writes the rows of `v` with the op's
  result as `value`. Over a `store=False` view, only `clips` and the op's cache are stored.
- A row a writer copies (from a table, view or column) has `_parent` = the `_id` of the
  row it copies, as a 1→N child has its parent's; so `c._parent = v._id` joins it back.
- `_pos` is `[rank] ++` the writer row's `_pos`. A writer gets the next rank when first
  added, so a new writer never moves existing rows; one added again after `p.drop` gets a
  new rank.
- Columns match by name; a column a writer lacks is NULL. Types that do not unify fail
  before any op runs, naming both writers: from declared row types at definition, else
  from the tables' stored types.
- `t["mos"] = mos(t.audio)` computes for the rows of every writer, present and future. A
  writer's own column of that name is left out: the table's recipe defines it.
  `p.run(t)` runs every writer this script defines and every column.
- One copy per row: an op writer commits its rows into the table itself. A writer that is
  a table, a view or a column copies that table's rows (`blobs.lance` hashes are shared,
  so files are not), maintained from its input's version diff like a stored view's.
- In a job, the table's readers get the rows of the writers it does not run as committed,
  then those of the writers it runs as they commit: in rank order when a reader reads in
  order, else in arrival order. A streaming call that read them in arrival order starts
  over in the next run instead of continuing (3.5).
- `p.drop("lj")` drops `lj` and the rows of writer `lj` from every table it writes into.
  A queued or running job writing them refuses it, naming the job.
- A table with writers can be a writer of another table: `_id` nests (`"outer:inner:id"`).
  An editable table with rows takes no writers; give its rows a table of their own and add
  that.

**Yield tables.** `t.of(T)` rows are the yields whose type is exactly `T` (not its
subclasses), with `T`'s fields as columns (`dict` yields: their keys). The raw call table
has `type` and the yields' fields as columns.
A `t.of(T)` table with no rows, and the table of a generator annotated `Iterator[T]`,
already has the columns `T`'s annotations fix, typed as rows of `T` would store them; a
field annotated `Any`, a bare `np.ndarray` or a torch tensor gets its column with its first
rows. It has them while its first job runs, and `p.sql` of the script defining it sees
them before any job has run it. Querying a column of a table whose op yielded no rows and whose row type is not
declared (`dict`, no annotation) fails with an error saying so.
`.result` exists only on a table produced by one call.

**Recipes.**
- Assigning `t["col"] = …` defines a recipe; unnamed columns still compute when consumed.
- Recipes are versioned. A job pins the recipe versions it was submitted with, and
  `fg.recipes` records changes. Rows not yet computed under the current recipe read as
  NULL, never as the old recipe's value.
- Types unify within one recipe: dict records whose keys differ from row to row share one
  struct. A recipe whose values have another type, such as a dataclass that gains a field
  or a field that changes from int to str, gives the column its type when its first cells
  commit. The cells of other recipes then read as NULL.
- `p.sql` reads the recipes the client defined: a column no job has computed yet reads as
  NULL. The catalog learns a recipe when a job that holds it is planned; other readers
  (`fg sql`, other clients) see the column from then on.
- Two running jobs may not define different recipes for the same column (`RecipeConflict`).

### 3.4 What a run computes

**The rule.** `p.run(*targets)` runs the nodes that produced the targets, and nothing else.
- A node is one op or one SQL node. A `@fg.graph` call groups nodes; it is listed
  through its outputs (below).
- A table target is the whole dataset. Listing a table lists the node producing its rows
  and every current column of it: the columns the script defines and, for each other column
  with a current recipe, that recipe (section 3.1). The per-cell cache makes the rows and
  cells already computed hits. An op output or view the script reopens by name
  (`p.table(name)`) keeps its rows as committed and runs its columns.
- Listing a column lists the node computing it, not the table's other columns.
- A `t.of(T)` table is produced by the call whose yields it selects: listing it runs that
  call.
- Listed nodes stream into each other.
- A listed editable table is read live: rows appended, updated or deleted during the job
  reach its readers. Listing one runs nothing by itself, so a listed editable table that
  nodes of the script read, none of them listed, fails the run when it is planned, naming
  those nodes. Listed alone, it records its version under the job.
- A listed node inside a `@fg.graph` call lists the nodes of the same outermost graph call
  that it reads, stored or not, transitively. Nested graphs count as the outermost call:
  listing an inner graph's output runs the steps of other inner graphs it reads. Steps of
  the graph that the listed outputs do not read do not run (section 3.6).
- **Nothing upstream runs unasked.** Whatever listed nodes read from unlisted nodes is read
  as stored, at the version committed when the job starts, and recorded in
  `fg.jobs.inputs`. Rows another job commits later are not seen. A step whose input has rows
  it has not processed yet (its data is behind) is read as it is.
- **Nothing stale is read silently.** A step upstream of the listed nodes, through any
  chain of unlisted steps, whose code is behind fails the run when it is planned, before
  anything runs. Its code is behind when:
  - its definition differs from the one that computed its stored rows (an edited op, other
    constant arguments, other SQL): its definition in the script, or, for a step the script
    does not define (a table it reopens by name or only names in SQL), its current
    definition (section 3.1);
  - a job that did not complete (failed, cancelled or still running) computed part of it
    with other code than the job before it: its rows hold both;
  - the code that computed it is not known: it is recorded per job and step, derived from
    the graph the job ran when no record exists, and missing only when neither exists.

  So does a step holding the sample of a run with `limit=` (section 3.9), unless this run
  has a `limit=` too, a stored column of a table with rows that no job computed, and the rows
  of a named table that no writer has computed. The error is the planning error, and it names:
  - each such step (`table` for its rows, `table.column` for a column) and what changed,
    with the job that computed what it holds;
  - an upper bound of the rows to redo: the rows of the tables the step reads;
  - the run that fixes it: those steps, the unlisted steps between them and the targets,
    and the targets, as in `p.run(samples.n, train, model)`.
- Exempt from the code check, and read as stored:
  - reads pinned with `FOR VERSION AS OF` (section 3.7): pinning on purpose is SQL;
  - roots: steps that read no table (crawls, downloads, literal sources). A source runs
    only when it is listed (its table a target, or a step a listed stage output reads), so a
    code change in it never pulls new rows unasked;
  - feedback loops and actors, which keep their own rules (sections 3.10, 3.11).
- **Editable tables are roots**, read at their latest version: in a job, the version
  committed when it starts; in a continuous job, live, as a listed one is. So is one the
  script reopens by name, or that a reopened definition reads (a stored recipe's argument,
  a table's source).
- A node that is not stored (an unnamed op output, or a `store=False` view; section 4) has no
  committed version, so it runs as part of whichever node reads it, directly or through `t.of(T)` over its yields. An unstored streaming call read
  only through `t.of(T)` tables is a hit while those tables hold the yields of the last call
  with its call key and no others; the hit replays their rows to readers in the job.
- Inside each listed node, only rows/calls without a cache entry compute (section 4).

**Continuous jobs (`follow=True`).** Listed nodes keep consuming new rows instead of
finishing.
- They run on the cluster, not in the client: a continuous job survives the client exiting
  and coordinator or node restarts, and each call restarts from its last yield and recorded
  read positions. `job.cancel()` stops it.
- A never-ending source makes a schedule (a clock that yields a row per tick) or a sensor
  (a poller that yields new files or events); everything listed downstream runs for each new
  row. Views over the system tables turn the same mechanism into alerts (section 9).

**Waiting.** `p.run` returns the `Job` without waiting. `job.wait()` returns it once the job
has ended; on a job that already ended it returns at once. `job.wait(timeout)` returns after
at most `timeout` seconds, with the job still running if it has not ended; it never cancels
the job. A job failed by an error has a row in `fg.errors` with that error, under the op it
came from, or the table when no op produces it (`op` empty when neither caused it, as
when its client's process exits); a job failed because every row of an op failed has the
rows' errors (section 3.3).

**Calls.** Each row of `fg.calls` is one call:
- a per-row batch that computes: `rows_in` its rows, `rows_cached` its hits, `rows_out`
  the rows with a value. Its failed rows are sent again within the call, so its `attempt`
  is 1; rows that failed every attempt are in `fg.errors`.
- all of a job's batches of one op whose cells all hit, as one row with their counts
  summed. So an unchanged rerun adds one row per listed op, not one per batch: run history
  grows with the number of ops and reruns, never with the rows.
- a 1→N parent row that computes, in that row's partition. The job's parents that hit are
  one row: `rows_in` and `rows_cached` the parents, `rows_out` their children.
- each attempt of a streaming call, and a source call. A call that hits is one row with its
  `call_key`, `rows_in` 0, `rows_cached` 1 and `rows_out` the yields it replays; the
  buckets of a `by=` op that hit are one row, `call_key` NULL, `rows_cached` the buckets.
- a feedback loop, as one row with `op` `loop` and the loop's key as `call_key` (section
  3.10): `rows_out` 1 when it ran, `rows_cached` 1 when it was a hit.
- `gpu_seconds` is 0: GPU time is not measured.
- A per-row batch that computes says where its time went, in seconds: `wait_s` waiting
  for a free worker process (or the op's `batch=` queue), `blob_s` fetching its input
  blobs onto the worker's machine, `worker_s` in the worker (reading the batch, the
  function, writing the reply) and `transfer_s` the rest of the round trip (framing,
  copies, network; 0 in test mode, which calls the worker directly). `bytes_in` and
  `bytes_out` are the Arrow bytes of its input and its values. Other calls leave them
  NULL, and so does a worker that does not report `worker_s` (and so `transfer_s`). The
  waits of chunks in flight at once add up: their sum can pass the job's wall time.
- `args` is each argument of the call's call site, as a `map<utf8, utf8>` (`args['lr']`,
  `GROUP BY args['config']`): a plain value as itself when it is a string, else as its
  Python repr (past 200 characters cut, ending with the start of its hash); a column as
  `table.column`; a table as its name; a `Value` as the id of the call that returned it
  (`JOIN fg.calls v ON c.args['model'] = v.id`); a secret as `secret('NAME')`, never its
  value. A feedback loop's row has NULL `args`.

**Where a stage waits.** `fg.edges` has, per op, the seconds its stage waited while the
job ran: `starved_s` for input, `saturated_s` for a free lane (every chunk it may run at
once is running), `blocked_s` for its readers to take its output. Ops computing columns
of one table share one stage, so they show the same numbers. The op that limits a job has
the highest `saturated_s` and a low `starved_s`; `fg.calls` then says whether its time is
in the worker, waiting for one, blobs or transfer.
- Rows of `fg.calls`, `fg.errors` and `fg.logs` commit with the outputs they describe, and
  every commit interval (section 7) while none commit, so a running job's calls, errors
  and logs show about two intervals after they happen on a cluster (the run's flush, then
  the node's commit log; 5.4 s at a 3 s interval measured on a local cluster) and one in
  test mode.

**Rejected when the job is planned** (instead of hanging or mixing live and stale rows):
- two different ops with the same `name` in the job (wrap one class twice with distinct
  `name=`)
- in a continuous job, a node that waits for complete input (N→1, `.result`, set-based SQL,
  a per-row op with a stream parameter) downstream of a followed node, directly or through
  other views (a set-based `store=False` view computed for a listed reader counts); the
  error names the node and the live table and says to run it in a batch run. A stored
  set-based view whose live inputs are all editable tables is not rejected: it runs again
  each time they settle (section 3.7). Set-based views over inputs that are not live run
  in a continuous job. To join against an editable table as it was, pin it with
  `FOR VERSION AS OF`.
- a step upstream whose code is behind, or that holds a sample of a run with `limit=`
  (above)
- a listed editable table whose readers in the script are all unlisted
- a listed node that reads a listed table's rows both directly and through an unlisted
  per-row node; list the middle node too
- a step placed on a host whose policy rejects it (section 6)

**Example: `p.run(tts_eval)`**, where `tts_eval` evaluates each checkpoint row on the test
set:
1. **Plan.** Only the eval op runs. Checkpoints and the test set are unlisted, so they are
   read at their versions committed at job start.
2. **Keys.** For each checkpoint row: row key = hash(eval op key, checkpoint hash, the test
   set's identity, section 3.5).
3. **Probe.** Hits are skipped.
4. **Run.** Misses run: new checkpoints, changed eval code or config, or a changed test set.
5. **Empty inputs.** If there are no checkpoint rows, nothing runs and `progress` shows 0
   input rows.

### 3.5 Streaming calls

One rule decides what a listed streaming call does:

| Situation | Result |
| --- | --- |
| Same call key, finished before | Hit: nothing runs (for an unstored call, only through its `t.of(T)` tables, section 3.4) |
| Same op key and args, `resume=` set, the previous call read each stream once to its end, and its inputs only grew since | **Continue** from its last yield, reading only the new rows |
| As above, but a row it already read was updated or deleted | **Rewind** to its last yield whose cursor is before that row, then continue |
| As above, but it read rows in arrival order (live inputs interleaved, section 3.3) | **Rewind** to its start |
| Anything else | A new call |

- **Call key** = hash(op key, plain args, identity of each input). A listed input's
  identity is its node's key, computed the same way. An unlisted input whose committed
  rows and columns are still what a succeeded job's listed nodes wrote has those nodes'
  keys as its identity, the same as when listed; any other unlisted input's identity is
  its committed version. So the key is known before the run, rerunning an unchanged
  pipeline is all hits, and a step hits whether its input is listed or not.
- **Who continues** depends on how the function reads, not on a flag:

  | Function | New input rows |
  | --- | --- |
  | Reads its stream once and never ends, with `resume=` (dedup, quotas, pollers, online learning) | **Continues** over the new rows |
  | Reads several passes or stops at `steps` (epoch trainers) | **New call**: retrains on all data, so the model depends on the data, not on when it arrived |
  | Finetune | An explicit second call from `base.result` (section 9) |
- Readers in the same job of a call that continues or rewinds get the yields it keeps,
  then its new ones.
- **Failure.** With `resume=`, the call continues from its last yield. Without it, the call
  restarts and its yields are replaced. A streaming call that fails at the same input row
  `retries` times records that row in `fg.errors` and skips it; the row counts as failed
  (section 3.3, Status). A call that fails `retries` times at no row fails the job.
- **Parallel streaming.**
  - With `by=`, a worker with `count=N` runs N processes, each owning a disjoint set of keys.
  - Without `by=`, `count=N` makes one call with N ranks (a DDP group). Rows are dealt to
    ranks in stream order (rank r gets rows r, r+N, r+2N, …). Every rank gets the same
    number of rows per pass, so the last `rows mod N` rows of a pass go to no rank (as
    with `drop_last`): a pass of fewer rows than ranks gives every rank, rank 0 included,
    no rows. Rank 0's yields are the call's yields, and one cursor covers the
    group. Ranks get `torch.distributed`
    env vars. If the group stops making progress, the whole group restarts from its last
    yield.

### 3.6 Grouping nodes: `@fg.graph`

- **Calling.** A decorated function wiring nodes is called like an op. It returns a
  `Column`, `Table`, `Value`, or a dict/tuple of them.
- **Stages.** Running an output of a graph call runs the steps inside it that the output
  reads, directly or through other steps, stored or not (section 3.4). The graph is the
  unit for pipeline stages: listing its outputs brings their upstream steps up to date.
  - A step whose result no listed output reads does not run. Return it to run it with the
    stage, or list it by name.
  - A returned table is a table target: listing it runs every column named on it
    (section 3.4).
  - A listed op still fills its named yields (`t.of(T)` tables, a trainer's metrics).
- **No hidden columns.** It may create and name its own tables and columns, but never adds
  columns to tables passed in; the caller names its outputs.
- **Identity.** It is one named node in lineage. Its version is the hash of its inner keys.
- **Fused.** `p.worker(..., ops=[g])` runs the whole graph in each process of that worker,
  handing data between steps in memory. Fusion is placement only: what is stored and cached
  is the same as unfused. All inner ops must work in that one `env`. `fg.workers` shows
  fusion: each process of that worker lists every inner op in `ops`. No system table
  records the in-memory hand-off between inner steps.
- **Nested.** A graph may call graphs; it is function composition:
  - the outer graph's nodes are its own and every node of the graphs it calls, and each
    graph call is its own node in lineage (`fg.ops` lists both);
  - table names are project-wide at every depth, and each graph keeps the no-hidden-columns
    rule for the tables passed to it: an outer graph may name columns on a table an inner
    graph created and returned;
  - a worker serving the outer graph fuses everything nested inside it. An inner graph or
    op listed on another worker runs there instead: the narrowest listing wins;
  - `fg graph` marks a box made inside nested graphs `@graph outer › inner`.

### 3.7 SQL

- **Any SQL** in the DataFusion dialect is allowed in `p.view`, plus `FOR VERSION AS OF`
  and DataFusion's built-in functions (no user-defined SQL functions, section 10). A view
  is a node like any op: stored, cached and versioned. With `store=False`, it is
  recomputed when read. A stored view reads empty until its first commit: half-computed
  rows never show.
- **Inputs.** Project tables; the system tables (`fg.jobs`, `fg.calls`, `fg.errors`,
  `fg.logs`, …), of which `fg.calls`, `fg.errors` and `fg.logs` stream in continuous jobs
  like any table (the others are read once); and external Iceberg,
  Delta or Parquet tables at a named snapshot (`FROM iceberg.db.events FOR VERSION AS OF
  8812`), read through DataFusion table providers with the snapshot id as their version.
- **Other projects.** `project.table` names a table or view of another project of the
  caller's organization; `org.project.table` names one that another organization shares
  with it (`fg share`, section 6). Both are read-only.
  - The table reads as its own project reads it: that project's recipes, views and
    versions. `FOR VERSION AS OF '<job>'` resolves among that project's jobs.
  - A job reading it records `{"node", "table": "project.table", "version"}` in
    `fg.jobs.inputs`: the table's latest version when the job starts. The job does not tag
    that version, so the owning project's GC may remove it; a later read at it fails with
    `VersionGone`.
  - SQL never creates a project: naming one no client opened fails with `no project "x"
    in organization "aa"`.
  - Test mode and `fg sql` on a store hold one project, so `project.table` fails there.
  - A fork of another organization's table is a view: `p.view("clips", "SELECT _id, x
    FROM acme.speech.clips")`.
- **Streams:** filter, project, `UNION ALL`, and joins of one live input with inputs read
  at a fixed version (an unlisted input, an unlisted editable table, an external snapshot,
  or `FOR VERSION AS OF`), which are lookups, whatever the join type.
  `NOT IN (SELECT _id FROM t FOR VERSION AS OF …)` is such a lookup. Of two live inputs,
  only inner joins stream: on `_parent = _id`, or on `_id` with one input upstream of the
  other (a view of `t` joined back to `t`). Only the side an outer, anti or semi join keeps
  whole streams: a live input on its inner side (`samples s LEFT JOIN fixes f`, `NOT IN
  (SELECT _id FROM reviews)`) is a listed editable table read as a lookup once complete; in a
  follow job, when every live input is an editable table, the view runs at each settled set
  and re-runs only over the `_id`s the edits changed (joined on `_id`, or the driving table's
  own). Anything else makes the view wait.
- **Waits for complete inputs:** `GROUP BY`, `DISTINCT`, aggregates, window functions,
  `ORDER BY`, `LIMIT`, subqueries over a live input, a live input on the inner side of an
  outer, anti or semi join (other than a finite job's listed editable table), other joins of
  two live inputs, and joins of more than two
  (`crates/store/src/sql/classify.rs`). This is rule 5: correct either way, only the start time
  differs. For per-key logic that must stream, use a streaming function with `by=`, and
  have it yield whole rows instead of joining its output back.
  The node runtime writes a set-based result batch by batch to local disk, then commits it
  once. Its query spills like every query (section 7, "Memory"). A duplicate `_id`
  anywhere in the result fails the view before anything is committed.
- **Set-based views in a continuous job.** Editable tables are live in a continuous job, so
  a set-based view over them never has complete inputs. A stored one runs again each time
  they settle instead:
  - an editable table settles when its table stage has computed and committed the cells of
    every edit it has seen, and every version since the last one it has seen is a job's
    (an edit committed that it has not seen yet waits for the next round); the view runs at
    those versions, so a new row never shows with a cell of the job not yet computed;
  - versions that settle while the view runs are taken together by its next run;
  - each run commits a whole version of the view (rows that did not change keep their
    `_job` and `_pos`);
  - nodes reading the view in the job get what an edit of an editable table gives them:
    the rows gone or changed as deletes, then the changed rows.
  Corrections joined in SQL (section 3.3) are such a view: `coalesce(f.text, s.text)`
  over a `LEFT JOIN` of the samples and the editable table of fixes. Over other live
  inputs (outputs of nodes in the job, growing system tables), or with `store=False`, the
  view is rejected when planned (section 3.4).
- **`params`** are bound values: they enter the cache key, and the SQL text stays fixed.
  Switching back to an earlier value is a hit while that run's version is kept: its rows
  are committed again, and the query does not run.
- **Time and unversioned reads.** A view using `now()`, or reading an external table
  without a snapshot, is not reproducible; it must be `store=False`. The planning error
  for a stored view names the external table's current snapshot, to pin it with
  `FOR VERSION AS OF`.
- **Columns of a `store=False` view** are computed for the readers in the job that runs
  them and are not stored: `p.sql` reads the view's own SQL, which has no such column.
  Store the view to query its columns.
- **Other engines** (e.g. ClickHouse) run through a plain op that yields rows. The query's
  data version must be one of its arguments (section 4).

### 3.8 Workers

- Workers are defined in code with `p.worker`, and clusters differ only by host labels.
- Ops on no worker run on the implicit CPU `default` worker.
- `ops=` may name ops created inside a graph by their `name`; unknown names are an error at
  `p.run`.
- **`env=`** names how a worker's Python environment is made:
  - a directory with `pyproject.toml` and `uv.lock`, relative to the client project: a uv
    environment holding third-party packages only (project code travels in the code bundle),
    the usual case
  - `"docker://<image>@sha256:…"`: a ready-made image, for system dependencies uv cannot
    install
  - `None`: the client project's own lockfile

  The same `env` runs as a plain process, a Docker container or a k3s pod, chosen per
  machine (section 7), and gives the same keys in all three.
- An op whose workers resolve different versions of the packages it imports is an error
  (its key would depend on routing).
- A worker is any process speaking FGP (section 6), so ops can be written in other
  languages; their reached code and dependency versions enter the op key as for Python.

### 3.9 The client and tests

- Defining nodes and workers runs nothing.
- The client never holds table data. It sends graphs and receives status, logs and `p.sql`
  results, streamed, with blobs as hashes.
- `p.get` is the explicit way to bring a value (and its files) to the client; an actor's
  `Future.result` brings back that call's reply (section 3.11).
- `limit=N` caps the rows a run takes from each root it reads, whatever the targets, for
  dev runs: the first N rows of each listed source call, and of each editable table a
  listed node reads (in `_pos` order; every stream over it, each pass of a stream and every
  view over it reads the same N rows). Its sample is never what a run without `limit` reads:
  - a run without `limit` that reads a step holding a limited run's sample fails when
    planned, naming the step and the run that completes it (section 3.4);
  - the cells the limited run computed are hits of that run;
  - calls that read a whole input (N→1, N→M), the cells of a per-row op with a stream
    parameter, and views over a capped table have another key for each limit, so the full
    run computes them.
- **Test mode.** `fg.project(name, store=<local dir>)` without `cluster` runs the
  coordinator, node runtime and workers in-process (direct-call transport) with the same
  semantics, so pipelines are tested under pytest on the code path production uses.

### 3.10 Feedback loops

Some pipelines feed a node's output back into an earlier node: RL players read the newest
policy that the trainer, downstream of them, yields; self-play; active learning; agents.

**Writing one.** Declare a table by name, read it, and fill it later with the same name
(a sketch: `...` stands for the other arguments; [rl.py](../examples/speech/rl.py) is the
whole program):

```python illustrative
ckpts = p.table("policy_ckpts")                                   # declared, no source
episodes = p.table("episodes", player(players, checkpoints=ckpts, ...))
run = trainer(batcher(episodes, size=256), ...)
p.table("policy_ckpts", run.of(Checkpoint))                       # fills it: closes the loop
```

A table declared without a source is editable until a source is assigned; then it is that
node's output. A loop needs no other syntax, and a loop written through SQL names is the
same thing: a view that passes a table through unchanged (`SELECT * FROM policy_ckpts`)
adds nothing to the loop's key.

**Rules.** The nodes on a loop are one node:
- **Run.** Listing any node of a loop runs the whole loop. Inside it, stream reads are live,
  including the stream parameter of a per-row op.
- **End.** The loop ends when every call in it that returns has returned (e.g. the trainer
  at `steps`); calls that never return (players) are then cancelled. In a continuous job it
  runs until cancelled.
- **Cache.** The loop has one key: hash(its op keys and args, identities of its inputs from
  outside the loop). Same key and finished: a hit. Otherwise it runs. Nothing inside a loop
  is cached across runs on its own.
- **Resume.** Committed rows stay. Each streaming call resumes by its own `resume=` (a
  trainer from its last checkpoint and read position, re-reading rows committed after it);
  calls without `resume=` restart.
- **Determinism.** What a node inside read and when depends on timing. It is recorded
  (`_cursor`, plus whatever the function yields, e.g. the policy step of each episode), not
  predicted.
- **Rejected when planned:** a node inside a loop that waits for complete input from the
  loop (N→1, `.result`, set-based SQL); it would wait forever.

### 3.11 Actors

Status: implemented in test mode and on a local cluster (direct calls to the node, relayed
calls on simulated machines, DDP groups over 2 nodes). Measured on one machine only
(`benches/actor_calls.py`).

An actor is a long-lived instance of a class op, driven by method calls from the client,
outside the graph: a trainer stepped by the client's own loop, an environment an agent
steps, the tools an LLM agent calls. Signatures are in the stub (`Project.actor`, `Actor`,
`Future`). An illustration (`LoRATrainer`, `BASE` and `batches` are the user's):

```python illustrative
lora = fg.op(LoRATrainer, init={"base": BASE, "rank": 32}, resume="state")
p.worker("lora", ops=[lora], gpu=1, count=8, hosts="gpu")

with p.actor("lora", lora) as t:
    for step, batch in enumerate(batches):
        t.forward_backward(batch)                  # a Future; the call queues on the node
        loss = t.optim_step(lr=1e-4).result()      # waits for this reply only
        if step % 100 == 0:
            t.save()                               # returns a State, the user's own type
```

**An actor is a streaming call over a table.** It adds no rule:
- **The call log** is the table `<name>`: one row per call, in call order, with `method`,
  `args` and `reply` (structs, encoded like a raw yield table's `value`, section 3.3), and
  `_id` (the call's index), `_pos`, `_job`, `_call`. `args` holds the arguments by
  parameter name (`args.lr`); `reply` holds the record of the return value (`type` and its
  fields, `value` for a plain value). It commits like any output. SQL reads it, and nodes
  read it as an unlisted input at its committed version. Columns unify across calls as in
  any table; a value whose type does not unify with what the column holds (a str where an
  earlier call returned an int) is kept whole for replay, and SQL reads its fields as NULL.
- **The instance** is one streaming call of the op over the log. It reads the call rows in
  order and runs `getattr(instance, method)(*args, **kwargs)`; the return value is that
  row's `reply`. Its call key is hash(op key, identity of the log). `count` is in the op key,
  as for any streaming op without `by=` (rule 5).
- **Arguments** follow section 3.2: plain values by value, `Path`s by content (uploaded as
  blobs), a `Table` or `Value` resolved on the worker at its committed version, with that
  version in the call's hash.
- **Recovery** follows the generic resume rule (section 5). `resume=` on the op names an
  annotated `__init__` parameter; the last reply of that parameter's type replaces it. The
  type is any user type: model weights, an environment's state, a dict. A row whose reply
  has that type commits before its Future resolves. A restart runs `__init__` with the
  last `resume=` value in place of that `init` value, then runs the logged calls after it
  again, in order (catch-up), as a streaming call restarts at the read positions of its last
  yield. Without `resume=`, a restart runs `__init__` with `init` and replays every logged
  call in order. Catch-up rebuilds state only; the logged replies stay.

**Replay.** A handle numbers its calls from 0, and call k is compared with log row k by
hash(method, args):

| Call k | Result |
| --- | --- |
| Equal to row k, same op key as the log | Hit: the logged reply returns, nothing runs |
| Beyond the end of the log | Runs, after catch-up if the instance is not at k |
| Different from row k | **Rewind**: rows from k on are dropped (a new version of `<name>`; the old one stays readable with `FOR VERSION AS OF`), the instance restores from the last `resume=` value before k, catches up to k−1 and runs the call |
| Any call under a changed op key (code, packages, `init`, `count`) | A rewind at row 0: the log starts over |

A script rerun after a crash therefore fast-forwards through its logged calls and computes
from its first new one. A fresh instance for the same calls takes a new name.

**One driver.** One handle drives an actor at a time. A call from a second handle while the
first is connected fails, naming the first handle's client.

**DDP groups.** With the op's worker at `count=k`, the actor is one group of k processes,
one instance each, created once; ranks get the `torch.distributed` env vars and are placed
as in section 3.5. A streaming call deals its rows to ranks; an actor sends every call to
every rank, in the same order. Each rank takes its share of the arguments
(`batch[RANK::WORLD_SIZE]`) or reads its part of a `Table` argument. Rank 0's return value
is the reply. A rank that dies restarts the whole group (section 3.5).

**Execute first, log behind.**
- The client sends `Request actor_call` to the node holding rank 0, whose address the coordinator gives
  when the actor starts, with a one-time data ticket for the client's project (as for the
  client's data connection, section 6). The connection is TLS, and the organization boundary
  holds as for every message.
- The node runs the call at once on every rank (ranks on other machines through their
  node), and rank 0's reply returns as `Reply` on the same connection. Only a reply of the
  `resume=` type, or one holding files (which the client reads from the store), waits for a
  commit.
- A client that cannot reach the node (another network, hosted training) opens the same
  connection through the coordinator's relay (section 6, "Client data"); large arguments
  and replies travel as blobs through the store on both paths.
- The node appends each call with its reply to the log and commits it with its other
  outputs (section 7: every ~10 s, or sooner at 64 MB).
- A method call returns its Future at once, and the node runs calls one at a time in order.
  A handle has at most 64 unanswered calls; the next method call blocks until one is
  answered.

**Durability window and resend.**
- The calls since the last commit are the durability window. The client keeps each call
  (method and arguments, blobs as hashes) until the node reports its row committed. Those
  bytes are bounded like a commit (64 MB); when they are full, the next method call blocks.
- When a rank, its process or its machine dies, the coordinator starts the actor again (on
  another node if needed). It restores from the last committed `resume=` value and catches
  up through the committed log. The client resends its kept calls in order: the ones the
  log holds are hits, the rest run, and their Futures resolve from the new run.
  The user sees latency, not an error, unless the actor restarts more than 8 times in a
  row without answering or stays unreachable for 180 s: then its unanswered Futures fail.
- A method that raises restarts nothing: the Future re-raises the exception, the row is
  logged with a NULL `reply` and the error in `fg.errors`, and the instance keeps its state.
  `retries=` is the attempts per call: an attempt ends when its process dies or the call
  exceeds `timeout=`, and the actor restarts. After `retries` attempts the call fails its
  Future, `fg.errors` records it once, and catch-up skips it.
- A client that dies leaves the node committing what ran. If the client and the node die
  together, the window is lost; rerunning the script replays the committed calls and
  computes the rest.

**Lifecycle.**
- `p.actor` starts nothing (section 3.9); the first call starts it. It is a job named
  `<name>` in `fg.jobs`, with one call in `fg.calls` whose `cursor` is the log position; each
  restart is a new attempt, and output lines go to `fg.logs`. A running actor is a job on
  its nodes, so the worker idle time (`docs/features/workers.md`) never stops its processes.
- It stops after `idle` without a call, never with `idle=None`; on `t.stop()`, after the
  calls already sent; at the end of a `with` block; or on `job.cancel()` of its job, which
  fails the calls in flight. Stopping ends its job and exits its processes, which frees
  their GPUs.
- The next call starts a new job: the instance restores from the last `resume=` value and
  catches up (a continue, section 3.5). Without `resume=`, that catch-up reruns every
  logged call.
- `idle` is placement and is in no key.
- `stop`, `__enter__` and `__exit__` belong to the handle, so a class that defines them is
  an error at `p.actor`, naming the method. The other errors at `p.actor` are listed in the
  stub.

**Actor or streaming op.**

| Use | When |
| --- | --- |
| A streaming op with the loop inside (sections 3.5, 3.10) | The loop is a function of tables: a trainer over a dataset, players and a trainer in a feedback loop. It is cached as a whole, resumes on the cluster and needs no client |
| An actor | The client owns the loop: training written against a step API, an environment stepped by an outside agent, tools an LLM calls. Each step is one round trip, and each call is a logged row |

Limits are in section 10.

## 4 Cache contract

**Keys.** Caching is per cell: one entry per computed column per row.
- **Op key** = hash(the code the op reaches, the versions of the packages that code
  imports, `init` values, the options that change results). Plain args are not in it; they
  enter the call key (section 3.5) and the cell key. An op's version is
  never written by hand: it changes exactly when its code or packages do.
  - **Code the op reaches.** Starting from the function, or the whole body of a class, the
    client follows every global name it uses, including imports inside functions:
    functions and classes of the project and local libraries are followed recursively;
    module-level and class-level constants are hashed by value (a dict of functions is
    followed into each function); closures, defaults and decorators are followed the same
    way. Each piece is hashed as normalized syntax, so comments, docstrings, formatting and
    the names of local variables do not count (parameter names do).
    Editing code no op reaches changes no key.
  - **State is not code.** A module- or class-level name assigned a literal
    (`LIMIT = 2`, `_MASKS = {}`) is keyed by that literal, so a cache the program fills
    while it runs keeps the key. A name a function rebinds with `global` (`model = None`
    set by `load()`) is keyed by its module-level assignment only. Values that change
    results at run time are arguments.
  - **Packages.** Names from installed packages (`torch`, `nemo`, `transformers`) record
    the package; its version comes from the env of the op's worker and stands for the
    package's code: the env's `uv.lock` (`env=None`: the client's), or, for a `docker://`
    env, the image digest for every package the op reaches (an op reaching none keeps its
    key across images). A package the env's lock lacks is a planning error. Code is
    labelled by qualified name, never by module path, and the module of a
    `from <project module> import` is left out (its names are followed), so a moved
    package keeps its keys. A package from git keeps its version across commits, so its commit (the
    lockfile's `source`, else the installed `direct_url.json`) is part of it. A package function or class the op reaches directly (an op over
    `mylib.score`) also records its qualified name, so two functions of one package never
    share a key. Unrelated packages, system
    libraries, drivers and CUDA are not in the key; their effect on numerics is treated like
    other non-determinism (below). A tool whose version changes results is an argument
    (validity rule 1).
  - **Options.** `key=`, `stream=` and the function's shape change results and are in the
    key. Placement options (`batch`, `concurrency`, `by`, `count` with `by`, `retries`,
    `timeout`, workers, fusion, a table's `disk_cache=`) are not in the op's key (rule 5);
    whether an op is stored does change the keys of same-table cells computed from it
    (below). Where a table is kept (`store=` a URI) enters no key at all.
  - Secrets contribute only their name. A graph's key is the hash of its inner keys.
  - **A view's code** is its SQL as parsed and printed back (sqlparser), so whitespace,
    comments and keyword case do not count; any other change of the query does. SQL that
    does not parse back to the same tree is keyed by its text. Identifier case counts.
  - `fg.ops` records `code_hash`, `packages` and `reaches`. Each entry of `reaches` is a
    qualified name followed and the hash of what it adds to the key, as `name=hash`: a
    function's code and the constants it reads, a package function's version, a graph's
    inner op key or view SQL. Comparing two versions of an op shows whether its code
    changed (`code_hash`), which package versions changed (`packages`) and which reached
    function changed (the entry whose hash differs).
- **Per-row nodes:** cell key = hash(op key, plain args, the values this op reads from the
  row, the identity of each stream parameter, section 3.5). It does not depend on which table or view the row was
  read through, so a cell computed on a view of a slice is a hit for the full table.
  - Every key in an `__fg_*` column of a table or an op cache is stored as the first 16
    bytes of its BLAKE3 hash. Among n cells of one op, two share a stored key with
    probability below n²/2^129: 1.5·10^-21 for 10^9 cells.
  - An unstored column of the same table enters by its cell key, not its value, so
    whether an op is stored changes the keys of the cells computed from it. Such a
    column computes only for the rows where a reader misses, so an unchanged rerun does
    not run it; when a SQL node or another node reads it too, it computes for every row.
    With the op in `refresh=`, the cells computed from it recompute too (no early cutoff).
- **Streaming and set-based nodes:** call key (section 3.5).
- **Op caches are per op name.** An op's cells for rows of other tables live in
  `cache:<op>` (`store/cache/<op>.lance`); a key holds no name. So:
  - the same op on another table with the same rows hits;
  - a renamed op keeps the cells of the column it computes (the table's own cell keys
    match) but misses on other tables: its cache starts empty under the new name;
  - a different function under a name used before shares that cache without false hits
    (its op key differs), and `fg.ops` lists both versions, the latest `current`;
  - code run with `keep=[op]` takes the op key of the code that computed the op's stored
    cells (`fg.ops.keeps`): its rows hit those cells, and so do the cells computed from them;
  - two different ops under one name in one job are rejected (section 3.1).

**How changes propagate:**

| Node kind | New input rows | Changed or deleted input rows |
| --- | --- | --- |
| Per-row op | Only new rows compute; old rows hit | Only those rows recompute (or disappear) |
| Row-local SQL | Only new rows flow | Only those `_id`s flow again. When the fixed-version side of a lookup join gets a new version, the runtime diffs the two versions and re-joins only the changed `_id`s |
| Set-based SQL | Recomputes over all rows; new rows can change old results, so this is correct, not waste | Recomputes |
| Downstream of any recomputed node | Rows whose values are unchanged hit (early cutoff) | Same |
| Streaming function | Continue, rewind or new call (section 3.5): dedup and quotas continue; a listed trainer retrains, an unlisted one is reused | Rewind to the first changed row it had read |

**Validity rules:**
1. **External things carry their version in an argument.** That includes hub model
   revisions, dataset revisions, external table snapshots and versioned table names like
   `default.tts2_pool_v1`, scrape snapshot dates, the version of a system tool whose output
   matters (e.g. `espeak-ng`), and data files code reads (passed as `Path`s, hashed by
   content). Fieldgraph cannot see changes behind
   a name. Unversioned external inputs must use `refresh=` or a `store=False` SQL node. An
   unstored op is keyed by its inputs, so the per-row cells computed from it still hit;
   `refresh=[op]` recomputes them.
2. **Package versions are part of the op key; system libraries are not** (see packages
   above).
3. **Deletes and updates propagate.** A version of a derived table contains only rows whose
   inputs exist in the versions it read. Per-row outputs of deleted rows disappear,
   set-based nodes recompute, and streaming calls rewind (section 3.5). Physically erasing
   old versions (e.g. a takedown) is retention (hourly, or `fg gc` now) once no pinned job
   references them.
4. **Order is part of the data** (section 3.3), so order-dependent functions give the same
   result for the same input version.

**Non-deterministic ops** (LLM sampling, GPU kernels, scraping; batch padding can also
change GPU numerics): the cache records what ran; it does not prove a rerun would match.
Use `refresh=[op]` or change an argument.

**Random generators.** Before each call, and before each row of a per-row or 1→N op whose
code reaches the `random` module or any package, the worker seeds Python's `random`,
NumPy's global generator and torch's default generators from that call's or cell's key
(NumPy and torch also when the call imports them). Other per-row ops skip it. So a
rerun draws the same numbers, whatever else ran in the process before. A batched op
(`fg.Batch`) is seeded once per batch, from its first row. Test mode runs every op in the
client process: there, requests of per-row and 1→N ops that seed take turns, one at a
time. Streaming calls running at the same time in test mode still share the generators,
so their draws can depend on each other.

**Controlling what is stored:**

| You want | Control |
| --- | --- |
| Keep an op's outputs | Name one with `p.table`: its output table, a column of a stored table, a `t.of(T)` (below) |
| Keep a per-row op's results without adding a column to the table it reads | `p.table(name, op(t.x))`: a stored view of `_id` and the columns the op reads, with the result as column `value` |
| Don't keep an op's or view's outputs | Leave the op's outputs unnamed, or give the view `store=False` (its columns too): no cache entry, no version; runs inside whoever reads it (a streaming call's stored `t.of(T)` tables serve its hits, section 3.4) |
| Keep a table, its blobs and its op's cache in another store root | `store="<uri>"` on `p.table` or `p.view`: stored there; placement only (section 8, "Other store roots") |
| Keep a table on the machines that read it | `disk_cache=True` on `p.table` or `p.view`: its data files and the blobs it names stay in the node disk cache (section 7), for an editable table and an op's output alike; kept in the catalog, so a later `p.table(name)` keeps it; placement only, never in a key |
| Recompute despite the cache | `p.run(..., refresh=[op])` |
| Recompute one op on some rows only | `p.run(..., refresh={op: slice})`, the slice a `p.view` of `_id`s evaluated when the job starts: those rows' cells of a per-row op and the cells reading them recompute, the replaced cache entries are tombstoned, other rows hit; with `keep=[op]` they keep their cells under the new code. A streaming, N→1 or 1→N op refreshes whole |
| Keep the cache across a refactor | Nothing: formatting, comments and code no op reaches never change keys |
| Keep the cache across a code change that keeps results (a faster op) | `p.run(..., keep=[op])`: the op runs under the op key of the code that computed its stored cells, in this run and later ones, until its code changes again; `fg.ops.keeps` records it. It is a claim, not a check: compare a `limit=` run's outputs first. `refresh=[op]` recomputes them. A DDP group op cannot be kept |
| Drop old versions | Retention, applied hourly (`fg gc` applies it now): unreferenced versions and cache entries go, and the history of the jobs they belonged to |
| Keep versions forever | `job.pin()`: everything that job read and wrote is kept |

**Which ops store.** Ops take no storage option. Whether an op's outputs are stored is
resolved once per op when a job is planned, never per row:
- Stored, when anything in the project names an output of the op with `p.table`: its
  output table, a column assigned on a named table (`t["d"] = op(t.x)`), or a `t.of(T)`
  table of its yields. Naming `run.of(T)` stores the call itself: a rerun that reads its
  `.result` or its other yield types hits too.
- Stored, when the op has `resume=` (resuming reads its stored yields), or serves
  `p.actor` (its call log is a named table), and when a streaming call without `by=` runs
  on a worker with `count` > 1: a DDP group runs on its own ranks, never inside its reader
  (section 3.5).
- Otherwise not stored. An op used both named and unnamed is stored.
- An unnamed per-row call inside a `@fg.graph` of the same op over the same arguments as a
  named column of its table is that column: a listed reader lists it, and each cell
  computes once.
- A column of a `store=False` view is not stored: it is computed for the view's readers.
- `p.table(name, store=False)` is an error: a named table is stored.
- An N→1 Value is kept with its call record either way, so an unnamed one still hits. The
  `.result` of an unnamed generator call is not: listing it runs the call again.
- The resolved value is what enters cell keys (per-row nodes, above), in test mode and on
  a cluster alike. Results never depend on it, only what is kept.
- `p.view` stores by default: a view always has a name.

A trainer with no named output keeps nothing: listing its reader runs it inside that
reader. Naming a `t.of(T)` of it keeps the call; without `resume=`, a failed or changed
call starts again from its first row. Job records, errors, logs and read positions are always kept; they
are per job and per call, not per row.

## 5 Resume (training without training features)

- **Generic resume.** On retry, continuation or rewind, a generator is called again with the
  same arguments, except:
  - the argument named by `resume=` is replaced by its last yielded value of that
    argument's annotated type
  - stream arguments restart at the read positions recorded with that yield; a stream
    the call had read to its end before that yield, and that has no new rows, starts its
    next pass (a validation set read in full before training is read in full again)

  This resumes a trainer from its last checkpoint, a crawler or poller from its last page,
  or a dedup from its last yielded state.
- **Rows read but not used yet** (a shuffle buffer) are the function's own state: keep them
  in the yielded checkpoint, or they are skipped on resume.
- **Evaluating as you go.** Evaluating every checkpoint is a column on `t.of(Checkpoint)`,
  and plotting loss is a `SELECT` over `t.of(Metric)`.
- **Untracked state.** The runtime never looks inside yielded files.

## 6 Processes and protocol (internal)

**Everything is a process speaking FGP** (fieldgraph protocol):
- the coordinator (the only central server, control only)
- one node runtime per machine
- worker processes defined with `p.worker`, in Python or any language with an FGP SDK
- clients

**Messages.** Small control messages plus Arrow IPC record batches:

| Message | Direction | Contents |
| --- | --- | --- |
| `Hello` | both | process id, role, project, worker name, ops served, language, resources, transports, host id |
| `Assign` | node → worker | op key, code bundle hash and entry point, `init` args, batch policy, for each op it serves |
| `Batch` / `Result` | node ↔ worker | Arrow batch of input columns (blobs as hashes) plus each row's RNG seed, or a call's seed (section 4) / outputs or per-row errors |
| `Read` / `Rows` | worker ↔ node | stream arguments: next rows from a position |
| `Yield` / `Return` | worker → node | one yielded value / the final value |
| `Fetch` / `Blob` | any ↔ any | content-addressed bytes by hash, ranged; a reply carries 8 MB at most, and a shorter one is the end |
| `Log` | worker → node | stdout/stderr lines: `sys.stdout`/`sys.stderr` writes and `logging` output during a call; in a process worker (not in test mode) also bytes written to fds 1 and 2 (C extensions), given to the newest running call |
| `Request` `actor_call` / `Reply` | client ↔ node, directly or through the coordinator's relay | an actor call: actor name, handle, handle position, method, hash, arguments (Arrow, blobs as hashes) / the reply record or error, and the committed log position (section 3.11) |
| `Request` `sql` / `SqlRows` | client ↔ node | a query / its result batches; the client acks each batch (`Ack`), and the node sends at most 8 unacked |
| `Commit` / `Ack` | node → storage/coordinator | durable commit of outputs + read positions |
| `Lease` / `Heartbeat` / `Cancel` | coordinator ↔ node ↔ worker | liveness and ownership |

An actor reuses the other messages: each rank runs one streaming call (`Batch` in stream
mode, through the rank's node when it is on another machine, like any remote call) whose
stream rows are the calls (`Read` / `Rows`), and rank 0's `Yield` becomes the `Reply`.
`t.stop()` is a `Request` `actor_stop`, sent once the calls before it are answered;
`actor_flush` commits the log when a handle's kept calls are full; `actor_detach` frees the
actor for another handle. `Cancel` aborts calls in flight.

**Transports.** Each connection picks the fastest transport both sides support, at `Hello`.
Messages and semantics are identical on all of them. v1 has three:

| Peers | Transport |
| --- | --- |
| Same process (SQL, keyed routing, commits in the node runtime; fused graph steps; test mode) | Direct call |
| Same machine | Shared-memory arena of Arrow buffers; queues pass handles. Fallback: Unix socket |
| Different machines | TCP with TLS and Arrow IPC framing (QUIC and GPU-to-GPU are not implemented) |

**Code moves as a blob.** At every `p.run`, the client stores two blobs:
- The bundle: the project's Python source, `pyproject.toml` and `uv.lock` files,
  uncommitted edits included, in a tar archive with fixed metadata. `fg.jobs.bundle` holds
  its hash, so an unchanged tree adds nothing to the store.
  `tarfile.open(p.get(<fg.jobs.bundle>))` returns a job's code.
- The call sites: the job's ops, options and constant arguments, pickled. The catalog
  keeps the hash with the job.

Workers on other machines fetch both by hash like any blob. In test mode and on the
client's own machine, workers import from the working directory. Every worker, test
mode's included, calls the ops it unpickles from the call sites, so code that cannot
travel to a worker fails in test mode as it would on a cluster. `fg gc` never erases a
blob a job in `fg.jobs` names.

**Blobs move by reference.** Batches carry content hashes. The receiver resolves a hash from
its local disk cache, then the peer that announced it, then the object store. A worker on
the same machine gets a file path, and nothing is copied.

**Routing.** A batch goes to a worker serving its op on the same machine first, else the
least-loaded remote one. Only the op's input columns travel.

**Client data.** `p.sql`, `fg sql`, uploads and `p.get` of files and values run on a node
runtime the coordinator picks for the client, which connects to it with a one-time
ticket. A query that reads only `fg.jobs`, `fg.ops`, `fg.recipes`, `fg.tables` and
`fg.workers` is the exception: the coordinator answers it from its catalog. A client the
node does not answer within 1 s (or that fails to reach it sooner) also dials the
coordinator's relay and keeps the first connection that answers. The relay gets a `Hello`
with role `relay` and a second ticket, after which the coordinator connects to the node the
ticket is for and passes the bytes both ways. TLS runs end to end between client and node
inside them, so the coordinator reads none of them. A client that reaches the node within
1 s never uses the relay.

**Failure.** A dropped connection is a dead peer. Unacknowledged batches are re-sent, and
idempotent commits by row key absorb duplicates.

**Security and tenancy.** A local project needs none of this; a shared cluster uses all of
it.
- **Tokens** (`fg token create`): an organization token (`--org O`) defines, runs and
  queries every project of one organization; a node token (`--node --org O`) joins one
  organization with host labels; an operator node token (`--node` without `--org`) serves
  every organization within its host policy; the owner token is a client of every
  organization. Clients read theirs from `FG_TOKEN` or `~/.fieldgraph/credentials`.
  `fg token revoke ID` refuses the token and the node certificates issued to it on every
  new connection.
- **TLS** on every TCP connection; nodes use mutual TLS bound to their token.
- **The organization is the boundary.** A project groups tables, ops and jobs inside one
  organization.
  - A client names only the project (`fg.project("speech", cluster=...)`); the organization
    comes from its token, and the coordinator keys the project `acme.speech`. A client may
    also write `acme.speech` for its own organization. The owner token serves every
    organization, so it must write `acme.speech`; a bare `speech` fails with a message
    naming `"<org>.speech"`. A cluster without tokens and test mode use the organization
    `local`.
  - Organization and project names use letters, digits, `_` and `-`; `fg`, `iceberg`,
    `delta`, `parquet`, `datafusion` and `public` (in any case) are reserved.
  - Every message carries its project; `p.get`, system tables, blob fetches and logs see
    only the caller's project. SQL also reads the other projects of the caller's
    organization (`project.table`, section 3.7). A project of another organization answers
    `PermissionDenied`, except for the tables it shares.
  - `fg.projects` and `fg.nodes` show an organization token the projects of its
    organization and the node runtimes serving it, with their leases of that organization
    only; they show the owner token, a cluster without tokens and test mode every project
    and node.
  - Each project has its own store, cache, secrets, disk-cache directory and worker
    processes; processes are never shared across projects.
- **Shares.** `fg share P.T --to ORG` lets organization `ORG` read table or view `T` of
  project `P` as `org.project.table`; `--to public` lets every organization read it, and
  `--revoke` takes the grant back.
  - Only the owning organization's token shares its tables (`FG_CLUSTER`, `FG_TOKEN`,
    `FG_CA`). The command fails if project `P` has no table or view `T`.
  - The reader gets nothing but SQL reads; a fork is a view over the shared table
    (section 3.7).
  - The coordinator checks the share on every read, so a revoke holds from the next
    query. A stored view keeps the rows its job read.
  - An unshared table, a missing table and a missing project all answer the same
    `PermissionDenied`: `... is not shared with organization ...`.
  - A read across organizations runs only on a node runtime that serves both, an operator
    node. A node of one organization refuses it with a message naming that need.
  - The owning project's catalog holds its shares; `fg.tables.shared` lists them.
- **Host policies.** `fg node --policy <file>` lists the op names, op keys and envs a host
  accepts; on such hosts code comes from the node's own env, never from a client's bundle. Each step runs only on a host that
  accepts it. An unstored step or fused graph whose reader's host rejects it runs on an
  accepting host and streams to the reader; if no host accepts it, planning fails.
- **Worker environment.** A process worker on a host without a policy gets the node's
  environment without its `FG_*` settings, memory settings and cloud credentials; on a
  policy host it gets only the variables the policy names. An op that needs a key reads it
  with `fg.secret`, stored by `fg secret set` ([secrets.md](features/secrets.md)).
- **Operator nodes.** An operator node started with `--runtime process` needs `fg node
  --policy F`; without it, it refuses to start, since its process workers would run as
  the node's user beside its credentials and other organizations' files.
  `--runtime docker` and `k3s` need no policy. A node of one organization, and every node
  of a cluster without tokens, starts without one.
- **Store credentials.** A project's store is `<org>/<project>` under the operator's store
  (`fg server --store`), or `<project>` under its organization's own bucket (`fg store set
  ORG --role ARN`, or `fg store set s3://bucket --default --endpoint ... --access-key ...`
  with the secret key sealed at rest on the coordinator); per-URI store roots (`store=` on
  `p.table`/`p.view`) resolve their own endpoint and credentials live from the coordinator's
  store registry (`fg store set/ls/unset`, no coordinator restart required), shipped to nodes
  with each lease and probe.

## 7 Execution

Built in two layers. v1 is small and is what the semantics are tested against. Scale-out
changes only how v1 is laid out across machines, never what a user sees.

**v1: one coordinator, one commit sequence.**
- **Coordinator** (Rust, Postgres; SQLite locally) knows projects, tables, recipes, op keys,
  versions, jobs, calls, leases and processes. It stores nothing per row. Every commit gets
  the next number in one sequence; a version is a commit number. It keeps continuous jobs
  running: after a restart it re-leases their calls from the recorded positions.
- **Node runtime** (Rust, one per machine) runs each node as a pipeline with bounded
  queues: read → probe cache → queue misses → `Batch` to a worker → `Result` → commit.
  - **Buffering between steps.** A stored output is its own buffer: the producer commits
    at full speed and each reader reads the committed table at its own pace, so a fast
    download runs ahead of a slow trainer on disk, not in RAM. An unstored output
    goes through an in-memory queue; when the node's memory budget has no room the sender
    blocks, and the stall travels upstream until it reaches a stored step.
  - **Memory.** One limit per node (`fg node --memory`, default its cgroup limit or RAM)
    covers its workers and its buffers; the kernel enforces each worker's `memory=` and
    the total. Every queue keeps its next 4 batches in memory and shares the rest of the
    limit, a stored queue up to 64 MB; past that, stored queues spill to local disk and
    unstored queues block.
  - **Queries.** Every SQL query (`p.sql`, `fg sql`, views, the queries of stages) sorts
    and aggregates in at most the node's buffer budget (at least 256 MB; in test mode and
    `fg sql` on a local store, the machine's memory less min(10%, 4 GB)) and spills the
    rest to local disk. A hash join's build side does not spill: past the budget the query
    fails with DataFusion's resources-exhausted error instead of growing.
  - **Bounded resources.** Every in-memory queue is bounded, including a stage's finished
    batches waiting for its readers; a worker gets its next
    `Batch` only after returning a `Result` (at most `concurrency` in flight); blobs
    waiting for upload are bounded, so a slow object store blocks the producer; the disk
    cache evicts committed blobs; index builds (`_id`, cache keys) sort in 64 MB and spill
    the rest to local disk; blocking IO threads are one per core. Storage of stored outputs is not bounded: it is the
    data you asked to keep.
  - **Version diffs** (a stored view after its commit or kept up to date from its inputs, a
    node runtime catching up a live editable table) read the changed fragments in at most
    4 passes, holding an `_id` and a hash for about 262 144 rows of each version at once.
    When more than 262 144 rows differ, or the changed fragments hold more than 4 × 262 144
    rows, the diff stops: the view sends every row downstream as changed or is recomputed,
    and a job following the table live deletes every row it read and reads the table
    again, a batch at a time.
  - **Gone and orphan rows** (rows of a `t.of(T)` table gone from its yields table, 1→N
    children whose parent is gone) are deleted as their query streams, 1000 `_id`s at a time. Not
    bounded: the query's `_id NOT IN (SELECT _id …)` builds a DataFusion hash table of
    one side's `_id`s in memory, which fails the query past the node's buffer budget
    (DataFusion's hash join does not spill).
  - **Disk cache.** One per machine and store, bounded by `FG_DISK_CACHE`, least recently
    used first. The bound is soft: blobs waiting for their commit (256 MB, plus one blob
    per producer writing when that fills) and the file being handed to a reader are never
    evicted, so the cache can exceed `FG_DISK_CACHE` by that much. The node logs a warning with the
    excess when it first appears and each time it doubles. It holds immutable stored objects only: blobs, and 4 MB blocks of the
    Lance data, index and deletion files of tables and op caches. Manifests always come
    from the store, so a read never sees a stale version.
    - **One node budget.** A node checks its caches every minute. Data caches (the disk
      caches of all its projects and code bundles of ended jobs) stay within
      `FG_DISK_CACHE` together. Worker envs and unpacked images, which take minutes to
      rebuild, go only when the disk has less than 10% free, until it has 10% again. Least
      recently used go first, the blobs and blocks of `disk_cache=True` tables last; a
      hard-linked file counts once. Never evicted: blobs waiting for their commit, envs and
      images in use or being built, bundles of running jobs, and anything used in the last
      10 minutes (each sweep marks what the node's processes use, since nodes of one machine
      share its cache). Not in the budget: model weights (`HF_HOME`, `TORCH_HOME`, the
      user's), the uv cache (envs are hard links into it), and `worker-blobs` of workers
      started by hand, which belongs to that worker's machine and user.
    - Tables named with `disk_cache=True` stay, with the caches of the ops that compute
      them: the files a node commits are written through, and the files it reads from the
      store or a peer are read through, with the blobs their rows name. Files the
      coordinator writes from the rows a node's commit log carries (a column's first cells,
      upserts, small op cache appends) are read into that node's cache once they are built.
    - Call values (an N→1 result, a generator's `.result`) stay with the blobs they name:
      one per call, such as a checkpoint a later job loads.
    - Blobs a client uploads through a node (its code bundles, files in its tables) stay
      too, so a later job on that node reads them without fetching them back.
    - A later job still asks the store whether a blob hash is stored: those lookups read
      `blobs.lance` index and data pages, at most 128 KB per job whatever the data size.
      A pack's data file holds hashes and blob addresses only, and every payload sits in
      the pack's `.blob` file, so the job reads 0 bytes of table, cache and blob payloads.
    - Everything else passes through: a blob a node writes waits on local disk for its
      upload and goes once no job of the project runs there.
    - Unstored outputs are never committed, so never cached.
    - Lance reads a local-directory store directly, so test mode caches blobs only.
    - A node asking for its next partition lease gets first a range it last ran, whose
      data its cache likely holds ([partitions.md](features/partitions.md)).
  - **Order.** Workers finish out of order; results are committed as they finish, with
    their position stored. Only ordered readers sort, at delivery, through a reorder
    buffer that spills to disk.
  - **Dynamic batching** (1→1 ops with `batch`): one queue per machine for each op, call
    arguments and input schema; it takes a
    window of pending rows, sorts by `cost`, and packs up to `max_items` / `max_cost` /
    `max_wait_ms`. A batch that runs out of GPU memory is split in half and retried; a row
    too big on its own runs alone.
  - **Unstored values** read by several consumers are computed once per job per
    machine.
  - **Workers.** It starts the defined workers for its host, in the machine's deployment
    mode, and restarts crashed ones. `fg node --check` lists the system dependencies the machine
    lacks (C compiler, Python headers, open-file limit, nvrtc with GPUs) before it joins;
    `deploy/systemd/` restarts `fg server` and `fg node` after a crash or a reboot.
  - **Placement** follows `p.worker` for every node kind. The coordinator deals each
    worker's `count` processes over the nodes its `hosts=` and resources allow: first next
    to the step's producers, then to the most free GPUs (memory for CPU workers). A worker
    no node can hold (more processes than free GPUs, no matching host) fails the job only
    once one of its ops has a row to compute, so a fully cached run needs no GPU host. A `@fg.graph` served by one worker runs
    fused in each of its processes. Each connection's transport follows where its two ends
    run: in memory inside a process, shared memory on one machine, TCP across machines
    (section 6). Details: [workers.md](features/workers.md#placement).
  - **Commits** every ~10 s per node, or sooner once a table's buffered writes reach 64 MB:
    outputs, cache entries and read positions in Lance. The write that reaches 64 MB goes
    in whole, so a commit holds up to 64 MB plus one batch (a source's batch is up to 256
    rows: 256 MB of 1 MB rows). A commit is durable only after every blob it references is
    in the object store. Commits are idempotent by row key, so execution is at-least-once but results are
    exactly-once. Ops whose calls compute longer than the commit interval (paid APIs, LLM
    calls; the wait for a free process and the fetch of its blobs do not count) commit each row as it finishes, without waiting for the commit, so a crash repeats at most the rows in flight.
- **Reruns read what changed (coverage).** A table stage that reads a stored table reads
  only `_`-prefixed, `__fg_*` and argument columns, never a value column it does not need
  (audio, large structs). After a run in which every row read got its cells and only that
  job changed the table, the catalog records per stored column and fragment its effective
  base (call base, code version, `init` and `Value` contents, the bases of `store=False`
  columns it keys by identity, the pinned recipe) and a digest of the data files of the
  fields it reads, in parameter order, and of its own fields. A rerun reads only the
  fragments whose coverage is missing or differs (new fragments, rewritten argument files,
  a changed base; another op's cells do not count) and counts the others' rows as cached
  (`fg.edges.read` counts the rows read). Compaction carries coverage to the fragments it
  writes when every fragment it merged was covered under one base, and gc drops the coverage
  of the columns it drops. `limit=`, `refresh=`, a partition lease, a
  feedback loop or a stream parameter reads every row, and so does a table with readers
  in the job (a 1→N op, a view, a stream) for now.
- **Cache probe**, per batch: first each row's own cell key (`__fg_key_<c>`) against the
  pinned recipe, then the op cache.
  - A 1→N op's own cells are its children. The job reads its output table, as it was when
    the job started, in step with the parents, one batch at a time. A parent whose children
    sit at its position under its cell key is a hit.
  - A parent's children are written together, after its old children are deleted, so they
    stay one block under one key.
  - The op cache serves the other parents: those read out of position order, those without
    children (only the cache's marker row records them), and those recomputed since the
    table was first written (their children sit at the end of the table).
  - The op cache probe sends the batch's cell keys in one search of the scalar key index of
    `cache:<op>` (entries the index does not cover yet are scanned with `IN (...)` lists of
    2048), and the entries found go into a hash map for that batch only. Memory follows the
    batch, not the cache. A job probes the version of `cache:<op>` that was latest when it
    was planned, tagged with its id.
- **`by=` routing.** Keys hash to 4096 fixed buckets: bucket = `u64_le(h[0..8]) mod 4096`,
  where `h = BLAKE3.keyed_hash(BLAKE3("fg-cell" ‖ 32 zero bytes), v)` and `v` is the key's
  encoding: a string is `"s" ‖ u64_le(len) ‖ its UTF-8 bytes`, an integer `"i" ‖ i128_le`,
  a null `"n"` (other types: `fg_store::cache::cell_keys`). Each bucket is one call with its own
  state, and bucket `b` runs on process `b mod count`. A bucket whose process dies moves to
  another process with its state from its last yield. Changing `count` is placement
  (section 4): it moves buckets and recomputes nothing. A single hot key is still one
  process. After an edit of an input the run does not list, a bucket whose rows are all
  as its last call read them, with no new ones, keeps that call's output and runs
  nothing; only the edited rows' buckets run.

**Deployment modes.** A machine's node runtime launches workers in one of three modes
(`fg node --runtime …`); a cluster can mix them, and pipeline code never changes:

| Mode | A worker is | uv cache and envs | Shared memory |
| --- | --- | --- | --- |
| `process` | a subprocess in its own cgroup | host directories | native `/dev/shm` |
| `docker` | a container from a small base image (Python, CUDA runtime), `--gpus` | host directories mounted | `--ipc=host` and the node socket mounted |
| `k3s` (any Kubernetes) | a pod on the same machine, started by the node runtime through the API; the node runtime is a DaemonSet | `hostPath` volumes | `hostIPC` and the node socket on a `hostPath` |

- **Environments are built once per machine per lockfile.** `uv sync --frozen` builds
  `/var/cache/fg/envs/<hash of uv.lock and Python version>` from the machine's uv cache
  `/var/cache/fg/uv`. uv hard-links packages from the cache, so ten envs with `torch` store
  it once, and every job and worker on the machine shares each env. Concurrent builds wait
  for the first.
- **One cache per machine**, not on a network filesystem (hard links do not cross
  filesystems). Cold machines can install from a package mirror. Projects with private
  packages use their own cache directory (section 6).
- `docker://` envs run as images in `docker` and `k3s` mode, and are unpacked in `process`
  mode.
- The coordinator runs as a process or a Deployment, with Postgres. `deploy/k3s/` holds
  the Deployment and the node runtime's DaemonSet (not yet run on a real cluster).

**Scale-out (10–100 machines), each invisible to the API:**
- **Partitions.** A split job leases P partitions (fixed per project, default 1024) to
  nodes. Tables with at least two fragments per node split by fragment (a Fibonacci hash of
  the fragment id), so each lease reads only its own fragments; smaller ones split by row
  (hash of the root `_id`; descendants follow their `_parent`). Overloaded nodes hand
  partitions off.
- **Per-machine commit logs.** Each machine writes one log per ~10 s for all its partitions,
  with a footer index for ranged reads; a partition lease's end goes in the next one, and
  a machine with no next lease writes its log at once. A log is one PUT, plus one data
  file per fragment its project tables' writes touch: 0.24–0.28 non-blob PUTs/s per node
  measured for a 1→1 op on 3 nodes (2 PUTs per log), so about 24–28 PUTs/s at 100
  machines; the coordinator's PUTs (manifests, cache and system files, sealed logs) were
  about 1 per second per node, so about 100 PUTs/s (projections;
  [benches/README.md](../benches/README.md#commit-logs-and-puts-per-node)).
  Appended rows and computed cells of project tables are written as Lance files by the
  machine first, so their entries carry only file references and the coordinator commits
  manifests; other writes, cache entries and system records among them, carry their rows
  and the coordinator builds their Lance files.
- **Fencing.** Every log entry and commit carries the lease generations it holds; the
  coordinator rejects an entry with a stale one, and readers find logs only through the
  coordinator.
- **Blob packs.** All blobs live in one Lance dataset, `store/blobs.lance`. Each commit
  of a node writes the blobs it references as one fragment (one pack), so 10 000 files of
  one commit are two objects (the data file and one `.blob` file), not 10 000. A hash the
  store already holds is skipped.
- **Same-machine reads** of not-yet-committed rows, to cut latency between steps.
- **Streaming across machines.** When a job's 1→1 ops run in partition leases and its
  other listed steps (1→N ops, streaming calls, views, the source of a table they compute
  columns of) on the home node, each lease pushes its rows to the home node over
  node-to-node TCP as they are computed, and commits behind them. Leases over a table a
  source fills in the same job read its rows as they commit.
  The home node merges the leases' streams by `_pos`; a lease run again under a newer
  generation replaces the older one's rows, and rows already passed on are dropped, so its
  steps read each row once, in table order.
- **Coordinator outage.** Lease clocks pause while it is down; logs are self-describing, so
  it can rebuild its records from them.

**Scale check, 1B rows.** Estimates from the design, not measurements;
[benches/README.md](../benches/README.md) has what is measured (per-row overhead, commit
rate) and on how many machines.
- Cache entries: ~30B over all ops, ~1–2 TB of keys, stored with the outputs and probed
  through a key index one batch at a time, never held in RAM.
- Coordinator: about 10 commits/s, none per row. Measured on one host (debug, 3–6 nodes):
  4.3–6.4% of a core at 10 commits/s, flat over 520 commits within the noise of the
  measurement. The coordinator joins the op cache and `fg.*` rows of logs arriving within
  100 ms into one commit per table, and compacts every table each 64 commits of rows.
  `fg.calls` for 1→N ops is per parent row,
  so it lives in Lance like `fg.logs` and `fg.errors`.
- Python overhead on cheap ops is ~55 CPU-hours per 1B rows; the trainer's input is ~1 GB/s,
  which fits 25 GbE.

## 8 Storage

| Thing | Where |
| --- | --- |
| Tables, columns, cache, yields, read positions | Lance datasets under `store`, or under the store root a table's `store=` names (below) |
| Computed columns | Fragments aligned with their table's fragments: same rows, same order, so reading a table with its columns is a sequential scan |
| Stored views | A filter over one input that keeps its `_id` and plain columns, read by no other node, whose rows form runs of at least 4096 input rows on average: one reference per run into the input at a fixed version (below). Every other stored view: its rows |
| Versions | A commit number; unchanged fragments are shared |
| Files (audio, checkpoints, large yielded state) | Content-addressed rows of `blobs.lance` in the store root of the table that names them, one pack per commit, plus node disk caches |
| Catalog | Postgres (SQLite when local) |
| `fg.calls`, `fg.logs`, `fg.errors` | Lance tables; each distinct traceback stored once |
| Secrets | Coordinator secret store (`fg secret set`) or worker environment |
| SQL | DataFusion: views and `p.sql`; dataclasses as structs, `Path`s as content hashes |
| Indexes | Lance scalar indexes in each table's and stored view's dataset (below) |

**Version cost.** Appending rows stores only the new rows plus a small manifest. Editing
rows rewrites only their fragments. An unchanged rerun stores nothing. Recomputing a column
stores its new values once, in the table, where `fg gc` drops the old column. Each cell
also gets an entry in `store/cache/<op>.lance`: its 16-byte stored cell key and the row it
names (the value itself only for a column with no name), with an index on the keys; `fg gc`
drops the entries no kept version holds, and of a key computed more than once all but the
newest computation's entries. That is constant per recipe, however often it
reruns. Every dataset is Lance format 2.2, whose encodings compress each column
(bitpacking, FSST, RLE, LZ4, a constant per page); random key bytes do not compress.
Measured for an int64 column over 200 000 rows (1.6 MB of values, `benches/README.md`): a
recompute adds 4.9 MB of table data files, 4.6 MB of cache data and 8.2 MB of cache key
index (the index is written again over both recipes' entries). After `fg gc` the table
holds one copy again (7.4 MB), and the cache holds one recipe's entries (4.6 MB) and their
index (4.1 MB). Per output row, an int64 column costs 91 bytes, a string column 98, a 1→N
child 49 and a file column 182 plus its payload (`benches/storage.py`). Within one store
root, blobs are never duplicated.

**Indexes.** Every table and stored view gets them with no option:
- a ZONEMAP (each 8 192 rows' minimum, maximum and null count) on every column of type
  number, string, boolean, date or timestamp, system columns (`_job`, `_call`, `_parent`)
  included; lists, structs, binary and file columns get none;
- a BTREE on `_id`, and one on each column `index=` names (`p.table`, `p.view`), in place
  of its zone map;
- a BTREE on `job` in `fg.calls`, `fg.errors` and `fg.logs`, which `fg ui` reads by job: a
  continuous job's rows fall in every zone of a zone map;
- maintained after commits, over the fragments added since, never rebuilt per commit;
  `fg gc` removes replaced index files with the versions that used them.

A filter on an indexed column (`=`, `IN`, ranges, `IS NULL`) reads the fragments and zones
the index selects. Zone maps help where values cluster: a run's `_job`, a growing `step`
or time. `index=` is for exact lookups of values that do not (`WHERE key = x` on a random
key). Both are speed options: `index=` enters no key, and changing it builds or drops a
BTREE and changes no result. A view with `index=` stores its rows rather than references.
A comparison of a computed column with literals reads its index too, with the check of the
cell's current recipe (section 3.3) beside it. Numbers are in `benches/README.md`
("Zone maps and `index=`", "System tables by job").

**Reading contract.** Stored results are readable without Fieldgraph, and the layout is
frozen and versioned like the API:
- Each table is the Lance dataset `store/tables/<table>.lance`; computed columns are data
  files in the same fragments.
- Lance scans a dataset's fragments in id order, which is not table order once a
  compaction rewrote some, a writer grew after a later one, an upsert replaced rows or a
  `by=` output committed (their fragments overlap in `_pos`). `ORDER BY _pos` gives table
  order to every reader.
- Each commit is a Lance version; job ids are Lance tags, so
  `lance.dataset(path, version="<job id>")` gives `FOR VERSION AS OF '<job id>'`. The
  version a call read is the `version` of its `fg.calls.cursor` entry for that table;
  `fg gc` tags it with the call id when the call's job keeps its versions.
- System columns have fixed types: `_id` `utf8` (not null), `_pos` `list<int64>` (not
  null; one element for rows of a source op or an editable table, the parent's `_pos` plus
  the yield index for 1→N children, the writer's rank plus the writer row's `_pos` in a
  table with writers, so `ORDER BY _pos` is table order), `_job`, `_parent`, `_call` and
  `_source` `utf8`, `_cursor`
  `list<struct<param: utf8, table: utf8, version: int64, pass: int64, offset: int64>>`:
  the call's read positions, each in its stream parameter's table. A position in an
  unstored input (a batcher) is followed by the entries its producer's `_cursor` had
  at that row, so a yield points at the stored rows it was computed from.
  Internal columns (cache keys, `fixed_size_binary(16)`) are named `__fg_*` and are ignored
  by readers.
- Indexes are Lance scalar indexes of the dataset, which Lance readers use on their own:
  `__fg_id_idx` (BTREE on `_id`), `__fg_btree_<column>` (BTREE) and `__fg_zone_<column>`
  (ZONEMAP). A reader that ignores them reads the same rows.
- Dataclasses are Arrow structs; file fields hold a blob hash (hex). The bytes are a row
  of the Lance dataset `store/blobs.lance`: `hash` (`fixed_size_binary(32)`, BLAKE3,
  indexed), `bytes` (`large_binary` with Lance blob encoding, no blob inline: the payloads
  are in the pack's `.blob` file) and `written`. A reader finds
  the row by hash and reads that blob's byte range alone:

  ```python
  import lance

  blobs = lance.dataset(f"{store}/blobs.lance")
  row = blobs.to_table(columns=["hash"], filter=f"hash = X'{h}'", with_row_address=True)
  [blob] = blobs.take_blobs("bytes", addresses=row["_rowaddr"].to_pylist())
  data = blob.read()
  ```

  DuckDB joins a table's file column with the hashes; the bytes still come from
  `take_blobs`, since a SQL scan of `bytes` sees only blob descriptors:

  ```python
  import duckdb

  files = lance.dataset(f"{store}/tables/files.lance").scanner(columns=["_id", "f"]).to_reader()
  index = blobs.scanner(columns=["hash"], with_row_address=True).to_reader()
  [(addr,)] = duckdb.sql(
      "SELECT _rowaddr FROM files JOIN index ON index.hash = from_hex(files.f) WHERE _id = 'a'"
  ).fetchall()
  [blob] = blobs.take_blobs("bytes", addresses=[addr])
  ```

  A blob's hash may appear in two rows (two nodes storing it at once); both hold the same
  bytes.
- NumPy arrays and tensors are structs `{data: list<T>, shape: list<int64>, dtype: utf8}`
  (C-order elements); `pyarrow` arrays are lists.
- `store/_fieldgraph.json` describes the contract for readers: `contract` (its version,
  4), `store_id` (below), `lance_format`, `tables` (the path pattern), `system_columns` (name → type, as
  above), `internal_columns` (`__fg_*`), `blobs` (`dataset` and its `columns`) and
  `versions`. A change within a contract version is additive; any other change bumps
  `contract`.
- Everything else under `store` is internal and may change without a contract bump:
  `cache/` (op caches), `system/` (`fg.calls`, `fg.logs`, `fg.errors`, and `fg.tracebacks`: each
  distinct traceback of `fg.errors` once), `logs/`
  (per-machine commit logs), `_running/`, `_gc` (in a local directory: changed before
  `fg gc` removes versions, so processes holding a table's latest version list its
  versions again) and, in test mode, `_catalog.sqlite`.
- Only Fieldgraph writes. With per-machine logs (section 7), outside readers see
  compacted versions.
- A stored view of references has `fg.ref.table` in its schema metadata. Its rows are
  `(fragment, offset, rows)`. An outside reader opens the input
  `<root>/tables/<fg.ref.table>.lance` (in the input's store root) at version `fg.ref.version` and reads, for each row
  in order, `ds.get_fragment(fragment).to_table(offset=offset, limit=rows)` (offsets count
  rows after deletions). `fg.ref.columns` maps input columns to view columns
  (`[[input, view], ...]`); `_id` and `_pos` are the input's, and `_job` is
  `fg.ref.job`. Plain readers that ignore the metadata see only the references.

**Other store roots.** `store=` a URI on `p.table`, `p.view` or `fg.op` keeps a table in
another store root: a local directory, `file://`, `s3://` or `gs://` (R2 through an S3
endpoint). On a cluster a local path is absolute.
- The root holds the table's dataset `<root>/tables/<t>.lance`, the blobs its rows name
  (`<root>/blobs.lance`), and the outputs and cache (`<root>/cache/<op>.lance`) of the op
  that fills it. An op and the table it fills name one root: two URIs are an error at
  `p.table`, and an op whose outputs go to two roots fails when the job is planned.
- System tables, the catalog, commit logs, job records, call results and code bundles
  stay in the project store.
- Each root is a contract root of its own: `_fieldgraph.json` with a `store_id`, 32 random
  hex digits written once when Fieldgraph creates the root. The catalog records each
  root's URI with its `store_id`. A root holds the tables of one project.
- Placement only: the URI enters no op, recipe or cell key, so the same definitions hit
  the cache wherever their tables live.
- **Moving.** When a table's `store=` changes, the next `p.run` (for a literal table, its
  definition) copies its dataset, with every version and tag, and the blobs its latest and
  tagged versions name into the new root, then reads and writes there. Results, versions,
  `FOR VERSION AS OF` and cache hits stay. The old copy stays in the old root, readable by
  outside readers, until `fg gc` deletes it and the blobs nothing left in that root names.
  Moving a table while another job writes it is not supported.
- **Who sees a root.** The coordinator applies commits to Lance, so it must see every root:
  the definition that names a root it cannot create or write fails with the reason, in
  test mode too. Each node runtime reports the roots it sees, with a matching `store_id`
  and a probe write, when it registers and every 2 s (`FG_STORE_PROBE_MS`). Steps,
  partition leases, `by=` buckets, DDP ranks and the node that serves `p.sql`, uploads and
  downloads go only to nodes that see every root they touch. When no node fits, `p.run`
  fails before any work, naming the table, the root, the nodes that see it and why each
  other one does not (`missing path`, `different store_id (<id>)`, `no write permission
  (...)`, `unreachable (...)`):

  ```text
  table "nums" is in store /data/b (store_id 9f…); p.worker("on_b") may run on b; it is
  seen only by a; b: different store_id (4c…)
  ```
- **Losing a root.** Each use of a table in another local root checks, with one `stat`,
  that its directory is still the one holding its `store_id`; a failed check stops the job with `store <uri> (store_id <id>) is gone: ...`
  in `fg.errors`. A node whose report shows a root lost first hands its partition leases
  over that root to nodes that still see it, and a job whose home node lost it fails with
  `node runtime <host> lost store <uri>: <why>`. Nothing writes to another place instead.

**Retention.** GC keeps the latest version, versions within the retention window, the
versions pinned jobs read or wrote, and the input versions that kept versions of reference
views point into (compacting the input frees its old files only once no kept view version
refers to them). GC compacts each table, rewriting fragments that hold deleted rows; job
names of the latest version move to the compacted one. With retention 0, no version but
the latest and the pinned ones stays, so a deleted row's data files are removed. A job GC
collected loses its history too (its rows in `fg.jobs`, `fg.calls`, `fg.logs`, `fg.errors`,
`fg.edges`, its graph and code bundle), unless a current definition, a version GC kept or a
kept call still needs it; `job.pin()` keeps a job and its history. Reading a version GC
removed is an error naming the job (`VersionGone`), never silently another version. GC prunes the blobs of every store root against what the versions it leaves in
that root name (the latest, those inside the window, the tagged ones), and deletes the
copies a move left behind.
- **When.** The coordinator (`fg server`) and test mode apply retention to every project
  they have open once an hour, from an hour after opening it; `fg gc` applies it now
  (with `FG_CLUSTER`, on the coordinator). `fg gc TARGET` also applies retention 0 to one
  table, view or `cache:<op>`; for a job, it drops the job first and applies it to every
  table the job wrote. Lance removes a table's versions by age, so all of their versions
  but the latest and those of pinned or running jobs go, not only the job's. Blobs are
  pruned as with `FG_RETENTION=0`, in every store root: those no version left names go.
- **Workers.** Retention removes the `fg.workers` rows of exited processes started before
  the window. A project nothing opened since the coordinator
  started is collected once a client or job opens it. Runs on one open project never
  overlap.
- **Beside running jobs.** GC runs while jobs commit. For each queued or running job it
  keeps:
  - the versions of its inputs and of the op caches it probes, as they were when it was
    planned: its tags hold them, with their files and the blobs they name, and stay on
    them while it runs
  - every blob written since it was submitted

  Versions younger than the window keep their files and the blobs they name, so a reader
  of a recent version never loses it. Not covered yet: a job or client commit that names
  a blob the store held from before the job's submission and that nothing kept names (a
  recomputed value equal to one no version holds any more, an upload of such a file, a
  commit outside a job with retention 0), and a per-row hit read from a table's latest
  version that a concurrent commit replaced while that version was older than the window.
  Such a commit can name a blob GC erases. A compaction that conflicts with a job's commit is planned again (as
  in-job compaction is, [tables.md](features/tables.md)), and the names of finished jobs
  move to a compacted version only when no commit came between the two.

## 9 Use cases (acceptance: each uses only the rules above)

**Data and training.**

| Use case | How |
| --- | --- |
| a) New audio: process, then train | `p.run(recordings, parts, *tts.values(), tts_model)`: listing `parts` runs every column named on it. Only new rows are processed; `tts_train` changed, so training is a new call on all data |
| b) Changed TTS config | `p.run(tts_model)`. Only training runs, on committed data |
| c) b, ignoring someone's new audio | `p.run(tts_model)` if their audio is not in `tts_train` yet. If it is, train on a view `tts_train FOR VERSION AS OF '<job>'` pinned to the version you want |
| Evaluate checkpoints | `p.run(tts_ckpts.eval)` (section 3.4) |
| Finetune from a model | A second training call with `initial_checkpoint=base.result`; `base` unlisted, so it's reused |
| Finetune on rows the base never saw | SQL view below, then train on it |
| Audio added since a job | `WHERE _id NOT IN (SELECT _id FROM recordings FOR VERSION AS OF :job)`: the rows added after the version `:job` read, whether a job or an `append` wrote them (section 3.3) |
| Compute a slice first (backfill) | The column on a view of the slice (`recent["asr"] = asr(recent.audio)`); cell keys do not depend on the table, so the full table later hits those rows |
| Batch plan, then stream it into training | A SQL node or external-SQL op yields plan rows in batch order (one row per sample with `batch_idx`). Per-row `fetch` and `decode` keep that order; a `collate` streaming op (no `by=`, `count=1`) groups consecutive rows by `batch_idx`; the trainer reads batches. Store the plan (name it with `p.table`) or recompute it (leave it unnamed) |
| Dedup and quotas while streaming | Streaming functions with `by=` and `resume=` that yield whole rows; they continue over new rows and rewind on edits |
| Full pipeline | List every stage output in one `p.run`; they stream end to end |
| Async RL: players use the newest policy, the trainer streams their episodes | A feedback loop (section 3.10); see [rl.py](../examples/speech/rl.py) |
| Co-training A and B | Slow feedback: alternating rounds unrolled in Python, `a = train_A(a, b).result; b = train_B(a, b).result`, each round cached. Step-level: one trainer holding both models, or a feedback loop |

Rows the base model never read (`:base_call` is the base training call, from `fg.calls`):

```sql
SELECT * FROM tts_train
WHERE _id NOT IN (SELECT _id FROM tts_train FOR VERSION AS OF :base_call)
```

**Automation and operations** (continuous jobs, section 3.4).

| Use case | How |
| --- | --- |
| Schedule | A source that yields a row per tick (`clock(every="1h")`); nodes reading it run once per tick |
| Sensor (new files, API events) | A source that polls and yields new items, with `resume=` holding what it has seen |
| Alert | A view over `fg.errors` / `fg.jobs` read by an op that posts the message |
| Freshness | A `store=False` view joining a table's `_job` to `fg.jobs.finished` and comparing the newest with `now()`, alerted like above |
| Cost report | A view summing `fg.calls.gpu_seconds` by op and job |
| Read results from other tools | DuckDB, Polars, pandas or Spark open the Lance datasets (reading contract, section 8) |
| Warehouse data as input | A view over an Iceberg/Delta/Parquet snapshot (section 3.7) |

**Actors** (section 3.11).

| Use case | How |
| --- | --- |
| Step-API LoRA training (Tinker-style) on N machines × 4 GPUs | `lora = fg.op(LoRATrainer, init={"base": BASE, "rank": 32}, resume="state")` on `p.worker("lora", ops=[lora], gpu=1, count=4*N, hosts="gpu")`: one DDP group of 4N ranks, 4 per machine. The client's loop calls `forward_backward(batch)`, `optim_step(lr=)`, `sample(prompts)` and every 100 steps `save()`, which returns a `State`. Each rank takes `batch[RANK::WORLD_SIZE]`; rank 0 replies with the loss. Loss per step is a `SELECT` over the log's `optim_step` rows. A rerun script after a crash gets its logged steps back as hits and trains on from its first new step |
| RL environment | `env = fg.op(Env, resume="snapshot")`, one actor per environment and run (`p.actor(f"env-{run}-{i}", env)`, since a log holds one driver's sequence of calls); an outside agent calls `reset(seed=)` and `step(action)`. Episodes are rows of the logs, and a training job reads them, a `UNION ALL` view over the logs, as unlisted tables at their committed versions |
| Agent tool loop | An LLM agent in the client calls a sandbox actor's tools (`run(cmd)`, `read(path)`). The log is the agent's trajectory. Rerunning the agent with the same tool calls returns the logged results without touching the sandbox; a different call rewinds the sandbox to its last snapshot and runs from there |

**Quality and people.**

| Use case | How |
| --- | --- |
| Row checks | A column (`parts["ok"] = check(...)`); the next view filters `WHERE ok` |
| Blocking check (gate) | An N→1 op that raises if a dataset fails (e.g. > 5% bad rows); the trainer takes its Value as an argument, so it never starts on a failed dataset |
| Human labelling | Candidates view → review-queue view → an editable `reviews` table written by the labelling app → a dataset view joining it. A continuous job reads `reviews` live, listed or not (section 3.4) |
| Test a pipeline | Test mode (section 3.9) with `limit=`; the same code runs in production |
| Train for others on your GPUs | A shared cluster: per-organization tokens, the client's store, host policies that accept only your ops (section 6) |

## 10 Deliberately left out, and known limits

Left out:
- An HTTP API (clients use `p.sql` and the system tables). `fg ui` serves its page on
  127.0.0.1 unless `--listen` names another address, and its endpoints are internal.
- Schedule, sensor, check and partition objects (sources, continuous jobs, columns and views
  cover them).
- Roles within an organization; the organization is the unit of access.
- A custom bandwidth scheduler, global cross-partition transactions, Merkle snapshot trees.
- Explode, group, snapshot and latest primitives; `p.lineage` and `p.sql(at=)` (SQL covers
  them).
- Special training, metric or checkpoint types.
- Incremental `GROUP BY` / `DISTINCT` (use a `by=` streaming function).
- User-defined SQL functions: logic that SQL cannot express is an op, and views read its
  column (requirement 17).
- Auto-scaling replicas; `count` is what you define.
- For actors: generator methods (a streaming reply is a streaming op), several handles
  driving one actor, `batch=` and `concurrency` on an actor's op, actors of plain functions,
  and `refresh=` for an actor (a new name is a fresh instance).

Known limits (each explained where it is defined): timing-dependent order across a
`UNION ALL` of live sources and in reads of live inputs (3.3, rule 5); epoch trainers
retrain on new data, online trainers continue (3.5); a feedback loop is timing-dependent
and cached only as a whole (3.10); one hot `by=` key is one process (7); joins of two live
inputs wait unless they are on `_parent` or on `_id` with an upstream input (in a
continuous job, a stored one over editable tables runs again at each settled version),
catalog-backed
system tables (`fg.jobs`, `fg.ops`, `fg.recipes`, `fg.tables`, `fg.workers`, `fg.edges`, `fg.projects`,
`fg.nodes`) are read once even in a
continuous job, the computed columns of a `store=False` view are not stored, and set-based SQL waits for complete inputs and recomputes in full when one
changes (seconds at millions of rows; early cutoff protects downstream ops) (3.7); views
using `now()` or unversioned external reads are not stored (3.7); `t.of(T)` matches the
exact type, not subclasses (3.3); code reached only
dynamically is invisible to keys (4); execution is at-least-once, so external side effects
of the rows in flight can repeat after a crash: pass `_id` as an idempotency key or record
sent effects in an editable table (7); an actor replays by position, so a call inserted
early in a script rewinds everything after it, and a restart or rewind reruns the calls
since its last `resume=` value (3.11); after a crash, the calls of an actor's durability window
run again, so a non-deterministic method's logged reply can differ from the one the client
already received, and their side effects can repeat (3.11); a reply or argument whose type
does not unify with what the call log holds (a method returning a str where another returned
an int) is kept whole for replay but reads as NULL in SQL (3.11); outside readers see compacted versions only (8); the
coordinator applies every commit, so a store root on local disk works only on the
coordinator's machine or a mount it shares, rows of commit logs pass through the project
store, moving a table while another job writes it is unsupported, and a catalog rebuilt
from commit logs knows only the tables of the project's store (8); the
ClickHouse batch plan stays in ClickHouse as an op or is ported to DataFusion.

Known limits of shared clusters (section 6):
- A process worker runs as the node's user. It reads what that user can: the node's
  environment in `/proc`, the node's run directory, and a store root on the same
  machine's disk.
- A node with the operator store's credentials in its environment can read every
  organization's prefix of that store: the shared store has no per-organization session
  policies.
- Docker workers share the host's network.
- The node runtime itself is trusted.
- A read across organizations runs only on an operator node, which needs a policy or
  `--runtime docker` or `k3s`.
- A job reading another project's table does not tag the version it read, so the owning
  project's GC may remove it (3.7).

## 11 Library (`examples/speech/library/`)

The speech library is framework-free (no `fieldgraph` import) and follows this design; its tests run
on CPU (`tests/`).

- **Models load once:** classes with `__init__(model, ...)` and a batched `__call__`:
  `asr.Transcriber`, `audio.Diarizer`, `audio.Denoiser`, `quality.MOS`, `quality.Classifier`
  (a trained `Checkpoint` or a `Model`), `prompts.Processor`, `g2p.Phonemizer`,
  `g2p.AlignmentReward`. The batched parameter is named after its column (`audio`, `text`).
- **Row producers yield:** `sources.search`, `channel_videos`, `wikipedia`, `hf_rows`
  (raw HF rows, every column, streaming), `hf_emotions`, `audio.cut`.
- **Trainers stream and yield** (`learning.fit`): iterables read once per pass through a
  shuffle buffer; yield `Metric`/`Checkpoint`, return the final `Checkpoint`. Resume state
  holds the buffer, pass and rows read; the caller hands the stream back positioned (a
  runtime does; `learning.Resumed` does it for a list). The resume identity covers
  objective, seed and optimizer settings, not data. DDP from env vars; rank 0 yields.
  `learning.drain` runs a trainer from plain Python.
- **Quota:** `training.speaker_budget(rows, column, max_seconds, used: Used | None)` yields
  admitted rows (dicts) and `Used` totals every 1000 rows; run `by` the column.
- **Classifier training:** `audio.prosody` gives F0/energy/spectral features;
  `quality.train_voice` (age, gender, a hashed speaker head for timbre) and
  `quality.train_style` (emotion) train a small network on them; `Classifier` serves it
  with the same features. Label names and aliases are fixed in the initial checkpoint's
  config, since a streaming trainer cannot scan for them.
- **Other:** `sources.hf_recording` (common format plus `extra` as strings), `asr.features`
  (Whisper log-mel `.npy`, read by `training.asr`), `training.export_asr` (transformers or
  CTranslate2), `files.materialize` (Hub revisions pinned for every backend).
- **Not run here:** GPU backends (NeMo, faster-whisper, pyannote, DeepFilterNet, NISQA,
  vox, CTranslate2), Hub/YouTube downloads and DDP need their environments.

## 12 Build order

1. **v1 on one machine, in test mode first.** FGP with direct-call and shared-memory
   transports, a Python worker in `process` mode with uv envs, reached-code op keys, per-row and yielding ops, row-local SQL, per-cell cache,
   versions, commits and read positions, `table`, `view`, `run`, `sql`, `get`, system
   tables as SQL inputs, the reading contract.
   Test: rerun → 0 recomputed rows; model swap → only its dependents; kill -9 a worker or
   the node → resume with no duplicates; `FOR VERSION AS OF` returns a past version; DuckDB
   reads a table at a job tag.
2. **Streaming calls** (continue, rewind, passes, DDP groups), set-based SQL, lookup diffs,
   classes, batching, async, resume, continuous jobs, `@fg.graph` and fusion, secrets, on
   one GPU box. Measure GPU utilization, shared-memory throughput, and the time for the
   first row to reach training.
3. **Scale-out**: `docker` and `k3s` modes, TCP with TLS, partitions, per-machine logs, fencing, `by=` buckets,
   tokens and host policies, external snapshots, across 3–5 machines. Measure network bytes
   per audio hour (`benches/audio_network.py`: 1.01–1.17x the audio's bytes on 1–4
   simulated machines, [benches/README.md](../benches/README.md)).
4. **Scale tests** at 100M then 1B synthetic rows on 10–100 nodes. Measure coordinator
   load, object-store requests/s, cache probe throughput, version growth, recovery time,
   one slow node, a hot `by=` key, and one delete under a running dedup.
5. **Actors** (section 3.11) in test mode, then on a local cluster of 2 nodes. Test: a
   single-process actor and a `count=4` DDP actor over 2 nodes; queued Futures; a rerun
   script that is all hits; a diverging call that rewinds to the last `resume=` value;
   kill -9 of a rank mid-call with automatic resend and no duplicate rows; idle stop and
   restart; `stop()` and `with`; the call log in SQL. Measure the round trip of an empty
   call, direct and relayed, and steps/s with queued Futures (`benches/README.md`, "Actor
   calls": 0.94 ms direct on localhost with debug builds; under 1 ms on a LAN is a target,
   not measured).
