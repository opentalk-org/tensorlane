# SQL internals

How `crates/store/src/sql` and the view stage (`crates/node/src/execution/stages/view.rs`) implement
SQL over Fieldgraph tables ([design.md](../design.md) section 3.7). The API is `p.view`,
`p.sql` and `fg sql`; this page covers what they do underneath and the settings outside the
API.

## A query

`SqlEngine::dataframe` (`engine.rs`) turns one SQL string into a DataFusion plan:

1. Parameters are bound as literals (`rewrite.rs`). Quotes inside strings are escaped when
   the text is re-emitted, so a value never ends its literal.
2. `t FOR VERSION AS OF <ref>` and external names become one quoted relation, `"t@@<ref>"`.
3. Only a `SELECT` is accepted: SQL over Fieldgraph is read-only.
4. Each relation is registered:

   | Relation | Read from |
   | --- | --- |
   | `fg.<name>` | The catalog (`jobs`, `ops`, `recipes`, `workers`) or Lance (`calls`, `errors`, `logs`), with `_id` and `_pos` added |
   | `t@@job-…` | The version the job read, or for its outputs the version when it finished; a version GC removed (retention, `p.gc`, `fg gc`) is `VersionGone` |
   | `t@@call-…` | The version and the number of rows (in `_pos` order) in the call's cursor |
   | `iceberg.…`, `delta.…`, `parquet.…` | The data files of the named snapshot (below) |
   | A view with `store=False` | Its own SQL, computed when read |
   | A stored view before its first commit | No rows, with the columns of its SQL: its first run may still be computing the cells it reads |
   | `project.table`, `org.project.table` | The engine of that project (`SqlEngine::sibling`), read as that project reads it: its recipes, views, and versions for `@@job-…` |
   | Any other table | Its Lance dataset, at the job's fixed version or the latest |

   DataFusion sees `project.table` as a table of schema `project` and `org.project.table`
   as one of catalog `org` (`reference`). The engine gets other projects from the
   `Projects` its serving process sets (`SqlEngine::serve_projects`): on a cluster the
   coordinator's or node runtime's `Siblings`, which ask the coordinator to check the read
   ([auth.md](auth.md#reading-other-projects)). Test mode and `fg sql` on a store set none,
   so `project.table` fails there.

5. `*` expands to `_id` plus user columns; internal `__fg_*` columns are never visible, and
   cells computed under a recipe other than the current one read as NULL.

## Views

`classify.rs` decides a view's kind from its text and which inputs are live in the job (a
listed producer or a listed editable table):

| Kind | Constructs | Runs |
| --- | --- | --- |
| Row-local | what [design.md](../design.md) §3.7 lists under "Streams" | per input batch, in memory |
| Set-based | what design.md §3.7 lists under "Waits for complete inputs" | once, after every input is complete |

- **Planning.** A job plans each listed view whose inputs are written, not live and gain no
  column in the job, before any op runs (`view::check`): a query naming a missing column fails
  the job first. Other views are planned when they run.
- **Streaming.** Each `UNION ALL` arm reads at most one live input. A batch of that input
  runs through the arm with the batch as an in-memory table, fixed inputs at their job-start
  versions, and the other side of a join of two live inputs read as committed (its sink is
  flushed first). That side is the parent of a `_parent` join, or the upstream input of an
  `_id` join (a view of `t` joined back to `t`): its rows are always committed before the
  streamed rows made from them. An `_id` join of two independent live inputs waits.
- **System tables in continuous jobs.** `fg.calls`, `fg.errors` and `fg.logs` only grow. In
  a `follow=True` job they are live inputs: a table stage polls each one every commit
  interval and passes on the rows appended since the last poll (`SqlEngine::system_since`),
  so a row-local view over them streams and a set-based one is rejected at `p.run`. The
  catalog-backed ones (`fg.jobs`, `fg.ops`, `fg.recipes`, `fg.versions`, `fg.workers`) and the fleet tables
  (`fg.edges`, `fg.projects`, `fg.nodes`) are read once.
- **Fleet tables.** `fg.edges`, `fg.projects` and `fg.nodes` are built when a query names
  them, from the `Fleet` its engine serves (`SqlEngine::serve_fleet`): in test mode the
  in-process runtime; on a cluster the node runtime asks the coordinator (`fleet`), which
  holds the projects, the joined node runtimes, the leases and the running jobs' counters
  in memory. `fg sql` on a store has no fleet: `fg.edges` shows the counters jobs recorded
  when they ended, `fg.projects` and `fg.nodes` are empty.
  - `fg.projects` has one row per project in scope: `name` within its organization, `org`
    (`local` in test mode and on a cluster without tokens), `_id` = `org || '.' || name`.
    Each lease in `fg.nodes.leases` names its `org` and `project`. Their scope is the
    caller's organization, or the whole cluster for an owner token, a cluster without
    tokens and test mode ([auth.md](auth.md#the-organization-boundary)).
  - `fg.edges` has one row per `fg_graph::Flow` of each job's graph: the edges `fg graph
    <job>` gives, in its order, then the columns it puts inside a box (`upstream` =
    `downstream`), then one row without `upstream` for each box nothing flows into.
  - `rows_in` and `queued` are the progress counters the job's op (or view) already
    reports: `queued` is `rows_in − done − cached − failed`, `pending` of `Job.progress()`,
    the rows the op read that wait for or run in a worker. Rows waiting upstream of the
    op's reader are not counted. An op with several input edges shows its counters on each.
    A streaming call reports its counters when it ends.
  - `starved_s`, `saturated_s` and `blocked_s` are progress counters too (`Progress`, in
    microseconds), timed around a stage's awaits (`stages::Waited`): a table stage's
    feeder waiting for its next input message (starved) and for an in-flight slot and a
    lane (saturated), its drain sending to readers (blocked); a 1→N stage's input and
    output; a source's and a streaming call's sends. A table stage reports them for each
    op computing one of its columns.
- **Positions.** A row-local view inherits the `_pos` of the row it came from (`__fg_pos` is
  carried through the plan). `UNION ALL` and unordered set-based views number rows in
  commit order from the table's position counter. `ORDER BY` numbers rows in order.
- **Writes.** A row is rewritten only when its `__fg_hash` (the hash of its user values)
  changes; unchanged rows keep their `_job` and `_pos`.
- **Maintenance.** Each run of a stored view records its definition and the input versions
  it read (`fg.calls` cursor). The next run over changed inputs diffs each changed input
  between the two versions. Only fragments that differ are read (`fg_store::tables::diff_versions`),
  then the view re-runs with that input restricted to the changed `_id`s, at the new versions
  and at the old ones. The difference is the change to the view. This needs a monotone query
  (no negation, no outer join, no `UNION ALL`, no table read twice); other queries recompute
  in full. A row that moved (a new `_pos`) is a changed row.
- **Followed views.** In a continuous job, a stored set-based view over editable tables
  (`view::followed`) runs in `ViewStage::run_followed`: it waits until each table it
  follows has settled once, computes the view at those versions, then computes it again
  each time a newer set has settled. Each computation is one `fg.calls` row with its input
  versions, like a batch run. Its first computation sends every row downstream; later
  ones send the diff of the view's two versions (`emit_changes`): the rows gone or
  changed, read from the old version, as deletes, then the changed rows. A diff too large
  to hold sends every old row as a delete and every row again. The planner
  (`fg_coordinator::streaming::not_followed`) accepts exactly the views this stage follows.
- **Deletes.** After a streaming run, a view whose row count exceeds its query's distinct
  `_id` count drops the rows whose source is gone. A query with duplicate `_id`s fails the
  job, with the error recorded in `fg.errors`.
- **In-job rewinds.** When a streaming call rewinds inside a running job, its readers get
  the replaced yields in full as deletes. A streaming view runs each arm over them and
  deletes the rows they produce, so a view that selects another `_id` drops them too. A
  view passes on only the `_id`s it deleted, so a view over that view drops rows with the
  same `_id`.
- **Writers that copy tables.** A table with writers ([design.md](../design.md) §3.3)
  keeps the writers that are tables, views or columns as arms of one stored view the
  coordinator builds when it plans a job (`fg_store::sql::resolve_writers`): node
  `<table>:sources`, one `UNION ALL BY NAME` arm per writer (`fg_store::sql::sources_sql`), each
  selecting `'<name>:' || _id`, `_source`, `[rank] ++ _pos` as `__fg_pos` and, for a column
  writer, the column as `value`. The catalog's `sources` table keeps each writer's rank; the
  client sends only the writers its script defines. The view stage runs each arm on its own
  (`compute_sources`):
  - each writer has its own `fg.calls` record (op `<table>:<writer>`, cursor: input table,
    rank and version), so a writer whose input did not change is not read;
  - a changed input is diffed between the recorded version and the new one, and only the
    changed and deleted `_id`s of that writer are written (`Write::Sync`, `Write::Delete`);
  - a new rank or input table, a diff too large to hold, or `refresh=` deletes the
    writer's rows (`_source = '<name>'`) and writes them again;
  - an input produced in the job, and the table of a column writer, streams: each batch
    runs through its arm as it comes (`run_sources`), and afterwards the writer's rows its
    input did not send are deleted, so under `limit=` it holds the sample;
  - a writer's column that the table computes is left out: the table's recipe defines it;
  - column types are checked pairwise across writers before any op runs (`check_sources`)
    and against the stored table at each commit, with errors naming both writers.
- **Storage.** A stored view is either rows or position references (design section 8):
  - `ViewStage::new` decides that a view may be references: stored, all inputs fixed in the
    job, one input, `SELECT _id, <columns> FROM t [WHERE ...]` with plain or renamed
    columns (`fg_store::sql::ref_shape`), and no node of the graph reads it.
  - At write time the view's filter runs over the input with row addresses
    (`SqlEngine::addresses`). Runs of consecutive rows, at least 4096 rows on average,
    become references (`fg_store::tables::RunBuilder`), written through the commit sink as
    `Write::Refs`, so a stale lease's references are refused like its rows; anything else,
    and projected columns that have a recipe, is materialized.
  - References are recomputed in full when an input changes, not maintained from diffs.
  - `SqlEngine::stored` reads every stored table: a reference view reads its input at the
    named version, 8192 rows per take, 8 takes in flight (`fg_store::tables::read_refs`).
  - Materialized rows of a view are Lance datasets under `store/tables/`; a view's computed
    columns need their keys in the same fragments as its rows, so a view read by other
    nodes is never references.

## External tables

A view or `p.sql` names an external table by kind:

| Name | Snapshot (`FOR VERSION AS OF <n>`) |
| --- | --- |
| `iceberg.<namespace>.<table>` or `iceberg."<table location>"` | The Iceberg snapshot id |
| `delta."<table location>"` | The Delta table version |
| `parquet."<file or directory>"` | The first 8 bytes (little endian) of the BLAKE3 hash of the file listing: path, size, last modified |

- Iceberg names resolve through the pyiceberg SQL catalog in `FG_ICEBERG_CATALOG`
  (`sqlite:///<path>`). Otherwise they resolve under the warehouse `FG_ICEBERG_WAREHOUSE`,
  at `<wh>/<namespace>.db/<table>` or `<wh>/<namespace>/<table>`.
- Locations may be local paths or `s3://`, `gs://` URLs. Credentials come from the usual
  `AWS_*` / `GOOGLE_*` variables.
- Reading a Parquet dataset at an id that no longer matches fails, and the message names the
  current id.
- These are rejected rather than read wrong: Iceberg tables with delete files, Delta
  deletion vectors, partitioned Delta tables, and Delta column mapping.
- The snapshot id is the input's version. It enters the view's key and `fg.jobs.inputs`.
  A stored view that reads an external table without a snapshot is rejected at `p.run`.

## `fg sql`

`fg sql "<query>"` reads the project named by `FG_PROJECT`. Its store is `FG_STORE` (default
`~/.fieldgraph/<project>`). With `FG_CLUSTER` set, it asks that cluster's coordinator for a
node runtime of the project and runs the query there, as `p.sql` does (`FG_CA` and
`FG_TOKEN` as for a client; `FG_PROJECT` names the project as `fg.project` does). `FG_SQL_FORMAT` picks the output:

- `table` (the default)
- `csv` (with a header)
- `json` (one object per line)
