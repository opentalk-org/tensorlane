# SQL

This chapter covers the SQL surface of Fieldgraph: the read-only DataFusion engine, the three ways to run a query (CLI, Python, Run IDE), how table names resolve with and without a `.trun`/`.tlane` scope, time travel and ref-qualified schemas, every `fg.*` system table and column, the extra functions, SQL views in `.tlane` files, what the engine rejects, what makes queries fast, and a cookbook. Writing data is not SQL's job: rows enter through `.tvar` seeds, `fg table append/upsert/delete` and `Project.append/upsert/delete` (see [cli.md](cli.md) and [python-api.md](python-api.md)).

## The engine

Every query runs on Apache DataFusion (the version bundled with Lance) inside the coordinator that hosts the store. For each query the coordinator builds a fresh DataFusion session and registers only what the query names: the `fg.*` system tables it references, the user tables and views it reads, and one schema per ref (branch, tag, failed run). Nothing is cached between queries except table schemas, so a query always sees the latest commit.

SQL is read-only and single-statement:

- One statement per call. `SELECT 1; SELECT 2` fails with `expected a single SQL statement`.
- Only queries run: `SELECT`, `WITH … SELECT`, set operations, `VALUES`, and `EXPLAIN` of a query. Everything else (`CREATE`, `INSERT`, `DELETE`, `SHOW TABLES`, `DESCRIBE`, `SET`, …) fails with `SQL is read-only: <statement> is not a query; only queries run`.
- There is no `information_schema`. To see a table's columns, select nothing from it: `SELECT * FROM fg.jobs LIMIT 0` prints the header only.

Parameters are bound as literals before planning, not as prepared-statement placeholders:

| Placeholder | Binds |
| --- | --- |
| `$1`, `$2`, … | the n-th positional parameter |
| `?` | the next positional parameter (its own counter, starting at the first) |
| `:name`, `$name` | a named parameter |

JSON `null`, booleans, numbers and strings become `NULL`, `TRUE`/`FALSE`, numbers and quoted strings; arrays and objects become their JSON text as a string. A placeholder with no value fails with `no value for parameter <name>`. `:name` after a value or `[` is left alone, so array slices such as `a[1:n]` keep working. Only the Python client passes parameters; `fg sql` has none.

Code: crates/fg-coordinator/src/sql_srv.rs, crates/fg-store/src/sqltext.rs, crates/fg-store/src/functions.rs

## Running queries

### CLI

```text
fg sql [--store URI | --cluster URL] [--project NAME] "<query>"
fg sql <file.trun|file.tlane> "<query>"
```

- Without a file, `--project` (or `FG_PROJECT`) is required and the store comes from `--store`/`FG_STORE` or `--cluster`/`FG_CLUSTER`.
- With a file, the project and store come from the file's `project(...)` line, and short table names resolve through it (see [Table names](#table-names-and-resolution)).
- Output format comes from `FG_SQL_FORMAT`: `table` (default, aligned columns, `NULL` for nulls), `csv` (header row, empty cells for nulls) or `json` (one JSON object per line, nulls kept). The `--json` flag is accepted but does not change query output.
- Each local `fg sql` opens the store as its own host process unless another process already hosts it (see [architecture.md](architecture.md)).

```bash
FG_SQL_FORMAT=csv fg sql --store ./store --project calls "SELECT id, status FROM fg.jobs"
fg sql pipeline.trun "SELECT _id, norm FROM cleaned ORDER BY _pos"
```

A few read commands are SQL views over the system tables: `fg job errors [JOB] [--group-by exception|dataset] [--limit N]` and `fg job graph [JOB]` (over `fg.errors` and `fg.edges`, latest job by default), `fg cluster top` and `fg cluster nodes` (over `fg.workers` and `fg.nodes`).

Code: crates/fg/src/lane_run.rs, crates/fg/src/views.rs, crates/fg/src/cli_fmt.rs

### Python

```python
import fieldgraph as fg

p = fg.project("calls", store="./store")
rows = p.sql("pipeline.trun", "SELECT _id, norm FROM cleaned WHERE _id = $1", ["calls.pipeline.calls/c1"])
rows.to_pylist()  # also to_arrow(), to_pandas(), iteration over RecordBatches
p.sql(None, "SELECT id, status FROM fg.jobs WHERE status = :s", {"s": "failed"}).to_pylist()
```

`Project.sql(lane, query, params=None, *, var_file=None)` returns a lazy `Result`; the query runs when you iterate or convert it.

- `lane` is a `.trun`/`.tlane` path, inline lane source, or `job:<id>`, which rebuilds that job's recorded `.tlane`/`.trun`/`.tvar` snapshot (from `fg.jobs`) and scopes the query to it. The snapshot pins the lane text, not the Python code: ops are re-keyed from the op files as they are now.
- `lane=None` is allowed only when the query mentions `fg.` or a ref-qualified table (`FROM "main".…`); otherwise `ValueError: p.sql requires a .tlane/.trun path for non-system tables`.
- `params` is a sequence (`$1`, `?`) or a mapping (`:name`).
- `Result.take(n)` returns `(columns, rows, total_seen, truncated)` without materializing everything.

Code: python/fieldgraph/project.py, python/fieldgraph/cache.py

### Run IDE

The Run IDE's SQL panel calls `Project.sql` with the selected job's snapshot (`job:<id>`) as the lane, falling back to an unscoped query in "auto" scope, and the "system" scope runs unscoped. It returns at most 500 rows (200 by default). See [tools.md](tools.md).

Code: tools/run_ide_sql.py

## Table names and resolution

A stored table's full name is `<project>.<namespace>.<table>`. The namespace is the `.tlane` file's `namespace` declaration or, without one, the file's stem (`pipeline.tlane` → `pipeline`; inline source → `main`). `let cleaned $= …` in `pipeline.tlane` of project `calls` is `calls.pipeline.cleaned`. Only bindings with a storing or caching tier get a full name; an ephemeral `let x = sql…` view has an internal name and cannot be queried by name.

### Scoped and unscoped queries

A query resolves user tables in one of two ways, and they do not see the same thing.

```text
 fg sql pipeline.trun "…"   /   p.sql("pipeline.trun", "…")        fg sql --project calls "…"   /   p.sql(None, "fg.…")
 ┌───────────────────────────────────────────┐                  ┌───────────────────────────────────────────┐
 │ scoped: the file is lowered first          │                  │ unscoped: the store catalog only           │
 │  short names → full names (FROM/JOIN only) │                  │  full names only                           │
 │  root columns from groups/                 │                  │  root columns from groups/                 │
 │  derived columns from edges/<edge_hash>/   │                  │  derived columns only from what the        │
 │   for the edge hashes the CURRENT code     │                  │   hosting process itself computed since    │
 │   computes                                 │                  │   it opened the store                      │
 │  adds _pos (row order) to every table      │                  │  adds _rowaddr and _job to every table     │
 └───────────────────────────────────────────┘                  └───────────────────────────────────────────┘
```

**Scoped** (a file is given). The client lowers the file and sends its graph with the query. Each table the file declares is registered under its full name, reading its row groups and, for every derived column, the edge files under the edge hash that the file's current code produces. The CLI and the Python client also rewrite a bare identifier that follows `FROM` or `JOIN` (and is not followed by `.`) into the quoted full name, case-insensitively, so `SELECT norm FROM cleaned` works. Identifiers elsewhere are not rewritten: use the alias or the full name in column references. A derived column whose edge has no files yet (never computed under the current code) is left out of the schema, so `SELECT norm` fails with `No field named norm` until the column is computed.

**Unscoped** (no file). Tables come from the catalog, which knows each table's source groups but not its derived edges. After a store is reopened by a new process, unscoped queries show only root and copied columns; derived columns appear only for tables the current host process computed itself (for example, a Python session that ran the job and then queries). Use a scope for derived columns.

### Writing names

| Form | Works | Notes |
| --- | --- | --- |
| `calls.pipeline.cleaned` | unscoped and scoped | Unquoted three-part names resolve through a per-project catalog. Unquoted identifiers are lowercased. |
| `"calls.pipeline.cleaned"` | unscoped and scoped | The quoted full name is the registered table name. Use it when any part has a hyphen, upper-case letters or other characters outside `[a-z0-9_]`, e.g. `"my-proj.pipeline.cleaned"`. |
| `cleaned` | scoped only | Rewritten after `FROM`/`JOIN` only. |
| `fg.jobs` | always | System tables live in schema `fg`. |
| `"main".cleaned`, `"main"."calls.pipeline.cleaned"` | always | A ref-qualified table; see below. |

Code: crates/fg/src/lane_run.rs, crates/fg-store/src/fleet.rs, crates/fg-store/src/functions.rs, crates/fg-lane/src/names.rs

### Ref-qualified schemas

Every row in `fg.refs` becomes a SQL schema. Its name is the ref name with `refs/heads/` or `refs/tags/` removed; `refs/failed/<job>` keeps its full name. Each user table is registered in every ref schema twice, under its full name and under its last name part, at the table version the ref's job left. Quote the schema because ref names contain `/` or `-`:

```sql
SELECT count(*) FROM "main".cleaned;
SELECT * FROM "refs/failed/job-1025"."calls.pipeline.cleaned";
SELECT m._id, m.text, e.text AS exp_text
FROM "main".cleaned m JOIN "exp/strip".cleaned e ON m._id = e._id;
```

Ref schemas use the unscoped catalog path, so after a reopen they expose root and copied columns only. In the example store, `SELECT _id, norm FROM "exp/strip".cleaned` fails with `No field named norm` (valid fields: `_parent, _id, id, text, _source, _rowaddr, _job`). Comparing derived columns across branches needs a scoped query per branch for now (see [Compare two branches](#compare-two-branches)).

Code: crates/fg-coordinator/src/blocks.rs, crates/fg-coordinator/src/sys_tbl.rs

### Time travel

`<table> FOR VERSION AS OF <v>` is rewritten to the quoted name `"<table>@<v>"`, which you can also write directly. `<v>` is a literal or a parameter.

| Path | `<v>` | Reads |
| --- | --- | --- |
| Unscoped | `3`, `'3'`, `'v3'` | catalog version 3 of the table. |
| Unscoped | a tag name | the version the tagged job committed. |
| Scoped | a job id or tag name | the table's row groups recorded in that job's run snapshot, with derived columns from the current code's edges. |

Limits that follow from the code today:

- After a reopen the catalog keeps one version per table (1, or the last delete's sequence number) with no job attached, so unscoped tag lookups fail with `not found: <table>@<tag>`. A tag that looks like `v<number>` is read as a version number, not as a tag.
- In the scoped form the snapshot's historical edges are not applied: derived columns show values under the current code, not the values the job computed. Root rows (appends, deletes) do follow the snapshot.
- `"<table>@<v>"` resolves only through `FOR VERSION AS OF` handling; in a scoped query write `cleaned FOR VERSION AS OF 'job-1'`, not `"cleaned@job-1"`.

Code: crates/fg-store/src/sqltext.rs, crates/fg-coordinator/src/sql_srv.rs, crates/fg-store/src/local.rs

## System columns

User tables carry columns whose names start with `_`. A `*` or `t.*` in the outer query leaves them out, except `_id`; for `fg.*` tables only `_pos` is left out. Name a system column to get it. Columns of a `WITH` name or a subquery are not filtered.

| Column | Type | Where | Meaning |
| --- | --- | --- | --- |
| `_id` | utf8 | all | Row identity. Seeded roots use the declared `id` (`c1`); a table built `from` another prefixes the source table (`calls.pipeline.calls/c1`). |
| `_pos` | list\<int64\> | scoped user tables; unscoped tables whose groups store it (roots); `fg.calls`, `fg.errors`, `fg.logs` | Row order: the fragment sequence then the offset, extended per derivation step. `ORDER BY _pos` gives table order; without `ORDER BY` order is unspecified. |
| `_parent` | utf8 | tables built `from` a source | `_id` of the row this row came from. |
| `_source` | utf8 | tables built `from` a source | Full name of the source table. |
| `_rowaddr` | uint64 | unscoped user tables, stored `fg.*` tables | Physical address: fragment id in the high 32 bits, offset in the low 32. |
| `_job` | utf8 | unscoped user tables, stored `fg.*` tables | Job that committed the fragment; NULL after a reopen (the reopened catalog does not know). |

Code: crates/fg-store/src/sqltext.rs, crates/fg-store/src/schema.rs, crates/fg-coordinator/src/sql_tbl.rs

## System tables

All system tables live in schema `fg`. Eleven are computed per query from the catalog SQLite (`<store>/_catalog/catalog.sqlite`) and the coordinator's live state; three are stored as ordinary Lance-backed tables written by jobs.

| Table | Built from | One row per |
| --- | --- | --- |
| `fg.tables` | catalog, per query | user table |
| `fg.ops` | catalog, per query | op version (`op_key`, name) |
| `fg.jobs` | catalog, per query | job |
| `fg.versions` | catalog, per query | table version |
| `fg.refs` | catalog, per query | ref |
| `fg.edges` | catalog, per query | job × stream edge |
| `fg.values` | catalog, per query | committed N→1 value |
| `fg.projects` | catalog, per query | project |
| `fg.nodes` | catalog + live leases, per query | node |
| `fg.workers` | catalog, per query | worker process |
| `fg.leases` | live coordinator state, per query | active node lease |
| `fg.calls` | stored table | op call attempt |
| `fg.errors` | stored table | failed row (or failed call) |
| `fg.logs` | stored table | worker output line |

The per-query tables are rebuilt in full on every query that names them; filters run in DataFusion afterwards. The stored tables are scanned like user tables, with projection pushdown and fragment pruning. A stored table that has never been written still exists with its canonical columns and no rows. Stored tables can carry extra stored columns after the canonical ones (for example `fg.errors.column`), plus `_rowaddr` and `_job`.

Types below are Arrow types: `utf8`, `bool`, `int64`, `uint32`, `uint64`, `float64`, `ts` (timestamp, microseconds, UTC). A trailing `?` marks a nullable column. Columns documented as JSON hold JSON text in a `utf8` column; use `->`/`->>` on them.

Code: crates/fg-coordinator/src/sys_tbl.rs, crates/fg-coordinator/src/values.rs, crates/fg-coordinator/src/tables.rs

### fg.tables

| Column | Type | Meaning |
| --- | --- | --- |
| `name` | utf8 | Full table name. System tables and names starting with `_` are omitted. |
| `kind` | utf8 | `editable`, `op`, `view` or `system`. Tables rebuilt from the store on open are `editable`. |
| `version` | uint64? | Head version. |
| `rows` | uint64? | Sum of `row_count` over live fragments, as recorded at write time. Rows of seeded root tables are recorded as 0. Deleted rows are not subtracted. |
| `bytes` | uint64? | Sum of recorded fragment sizes; 0 for tables rebuilt from the store on open. |
| `created` | ts? | Definition time; for tables rebuilt on open, the time the store was opened. |
| `updated` | ts? | Latest version commit time (same caveat). |
| `dropped` | ts? | When the table was dropped. |
| `doc` | utf8? | Table doc string. |
| `options` | utf8? | Stored definition (JSON); for views `{"sql", "params"}`. |
| `defined` | ts? | Same as `created`. |
| `project` | utf8 | Always `local` today. |
| `org` | utf8 | Always `local` today. |

### fg.ops

| Column | Type | Meaning |
| --- | --- | --- |
| `name` | utf8 | Op name. |
| `op_key` | utf8 | Op key (32 hex digits); see [caching.md](caching.md#op-keys). |
| `current` | bool | The op version in use: the key of a column's latest recipe, or, for ops without a recipe in this session, the most recently defined version of that name. |
| `kind` | utf8? | `column` when a current recipe computes a column with it, else `op`. |
| `table_name` | utf8? | Table of that recipe. |
| `column_name` | utf8? | Column of that recipe. |
| `args` | utf8? | Argument names (JSON). |
| `doc` | utf8? | Docstring. |
| `code_hash` | utf8 | Equal to `op_key` for ops defined through `.tlane`. |
| `packages` | utf8? | Packages (JSON list); `[]` for ops defined through `.tlane`. |
| `reaches` | utf8? | Code the op reaches (JSON list of `file.py:qualname`). It is text: `reaches->>0` gives the first entry, `reaches[1]` fails. |
| `init` | utf8? | Class-op init arguments (JSON). |
| `defined_in_job` | utf8? | Job that first defined this version. |
| `keeps` | utf8? | The older op key whose outputs this op reuses through `keep` (the `fn_keep` table). |

Recipes are session state: after a reopen `kind` is `op` and `table_name`/`column_name` are NULL for every row.

### fg.jobs

| Column | Type | Meaning |
| --- | --- | --- |
| `id` | utf8 | Job id (`job-<n>`). |
| `name` | utf8? | The `run` block name (`prep`), or `compact <table>` for maintenance jobs. |
| `description` | utf8? | `description=`/`-m` text. |
| `status` | utf8 | `queued`, `running`, `succeeded`, `partial` (some rows failed), `failed`, `cancelled`. |
| `submitted` | ts | Submit time. |
| `started` | ts? | Start time. |
| `finished` | ts? | End time. |
| `project` | utf8 | Always `local` today. |
| `bundle` | utf8? | Hash of the source bundle the job ran. |
| `error` | utf8? | Job-level error text. |
| `pinned` | bool | Set by `Job.pin()`, `fg job tag` and `tag=` runs. |
| `options` | utf8 | Run options (JSON): `name`, `description`, `follow`, `limit`, `keep`, `refresh`, `slices`, `tag`, `branch`, `parent_job`. |
| `targets` | utf8 | Targets (JSON list). |
| `git_commit` | utf8? | Client git commit. |
| `git_dirty_hash` | utf8? | Hash of uncommitted changes. |
| `client_host` | utf8? | Submitting host. |
| `inputs` | utf8 | Input table versions (JSON list of `{table, version}`). |
| `tlane`, `trun`, `tvar` | utf8? | Pruned snapshots of the files the job ran. |

### fg.versions

| Column | Type | Meaning |
| --- | --- | --- |
| `table_name` | utf8 | Table, including `fg.calls`/`fg.errors`/`fg.logs`. |
| `version` | int64 | Version number. |
| `job` | utf8? | Job that committed it; NULL after a reopen. |
| `committed` | ts? | Commit time; the open time after a reopen. |
| `rows` | int64 | Rows recorded for the version. |
| `kind` | utf8 | `job`, `edit`, `restore` or `system`. |

### fg.refs

| Column | Type | Meaning |
| --- | --- | --- |
| `name` | utf8 | `refs/heads/<branch>`, `refs/tags/<tag>` or `refs/failed/<job>`. |
| `run_id` | utf8 | Job the ref points at. |
| `kind` | utf8 | `branch`, `tag` or `failed`. |
| `updated_ms` | int64 | Last update, milliseconds since the epoch. |

See [caching.md](caching.md#branches-and-refs) for when refs move.

### fg.edges

Stream edges of each job, as `fg job graph` shows them.

| Column | Type | Meaning |
| --- | --- | --- |
| `job` | utf8 | Job id. |
| `upstream` | utf8 | Producing table or stage. |
| `downstream` | utf8 | Consuming stage (`table<source>` for a copy, `table.column` for a column). |
| `op` | utf8? | Op of the downstream stage. |
| `label` | utf8 | Edge kind (JSON list, e.g. `["copy"]`, `["1→1"]`). |
| `rows_in` | uint64 | Rows that entered the edge. |
| `queued` | uint64 | Rows still queued at the end. |
| `read` | uint64 | Rows read from the store rather than streamed. |
| `starved_s` | float64 | Seconds the consumer waited for input. |
| `saturated_s` | float64 | Seconds spent waiting for an execution lane. |
| `blocked_s` | float64 | Seconds spent waiting on readers' credit. |

### fg.values

Committed results of N→1 value ops.

| Column | Type | Meaning |
| --- | --- | --- |
| `name` | utf8 | Value name. |
| `op_key` | utf8 | Op key. |
| `call_key` | utf8 | Call key. |
| `blob` | utf8? | Blob hash when stored as a blob; NULL when stored inline. |
| `job` | utf8 | Job that committed it. |
| `committed` | ts | Commit time. |

### fg.projects

| Column | Type | Meaning |
| --- | --- | --- |
| `name` | utf8 | Project name. |
| `org` | utf8 | Organization. |
| `store` | utf8 | Store URI. |
| `created` | ts | Creation time. |
| `opened` | ts? | Last open. |

### fg.nodes

| Column | Type | Meaning |
| --- | --- | --- |
| `id` | utf8 | Node id (`embed-0` for the embedded local node). |
| `host` | utf8 | Host name. |
| `labels` | utf8 | Labels (JSON). |
| `cpu` | float64 | CPUs. |
| `gpu` | float64 | GPUs. |
| `memory` | utf8 | Memory in bytes. |
| `budget` | utf8 | Memory budget in bytes. |
| `started` | ts | Start time. |
| `alive` | bool | Last known liveness. |
| `leases` | list\<struct\> | Active leases on the node: `generation` int64, `job`, `org`, `project` utf8, `sets` list of `{set utf8, lo int64, hi int64}`. |
| `version` | utf8 | Fieldgraph version. |

### fg.workers

| Column | Type | Meaning |
| --- | --- | --- |
| `name` | utf8 | Worker (pool) name. |
| `process` | utf8 | Process id. |
| `host` | utf8? | Host of its node. |
| `env` | utf8? | Python environment key. |
| `cpu` | float64 | CPUs. |
| `gpu` | float64 | GPUs. |
| `memory` | utf8 | Memory limit. |
| `ops` | utf8 | Ops it serves (JSON list). |
| `transport` | utf8 | Data transport (`memfd`, …). |
| `started` | ts | Start time. |
| `alive` | bool | Last recorded liveness. |
| `status` | utf8 | Last recorded state (`running`, …). |
| `reason` | utf8? | Why it stopped. |

`fg.nodes.alive` and `fg.workers.alive`/`status` are the last recorded values: rows from a local host that has exited stay `true`/`running`.

### fg.leases

Live coordinator state; empty when nothing runs.

| Column | Type | Meaning |
| --- | --- | --- |
| `node` | utf8 | Node holding the lease. |
| `org` | utf8 | Organization. |
| `project` | utf8 | Project. |
| `job` | utf8 | Job. |
| `generation` | int64 | Lease generation. |

### fg.calls

One row per call attempt of a Python op (a batch, a stream call or a chain link).

| Column | Type | Meaning |
| --- | --- | --- |
| `job` | utf8? | Job id. |
| `op` | utf8? | Op name. |
| `op_key` | utf8? | Op key. |
| `call_key` | utf8? | Call key (see [caching.md](caching.md#cell-and-call-keys)). |
| `attempt` | uint32? | Attempt number, from 1. |
| `started` | ts? | Start. |
| `finished` | ts? | End. |
| `status` | utf8? | `succeeded`, `failed`, or `cached` when the call reused cached rows. |
| `rows_in` | uint64? | Rows sent to the worker. |
| `rows_out` | uint64? | Rows returned (0 when failed). |
| `rows_cached` | uint64? | Rows served from cache instead. |
| `gpu_seconds` | float64? | GPU time. |
| `blob_s` | float64? | Seconds waiting on blob reads. |
| `worker_s` | float64? | Seconds inside the worker. |
| `peak_ram_bytes` | uint64? | Peak worker RSS. |
| `peak_vram_bytes` | uint64? | Peak GPU memory. |
| `args` | map\<utf8, utf8\> | Constant arguments as text; secrets show as `secret:<name>`. |
| `id`, `partition`, `worker`, `cursor`, `wait_s`, `transfer_s`, `bytes_in`, `bytes_out` | various | Declared but not written today; always NULL. |
| `_id` | utf8? | `<call_key>-<started µs>-<attempt>`. |
| `_pos`, `_rowaddr`, `_job` | | System columns. |

A job whose ops were all skipped as cached writes no `fg.calls` rows.

### fg.errors

| Column | Type | Meaning |
| --- | --- | --- |
| `job` | utf8? | Job id. |
| `op` | utf8? | Op name. |
| `call` | utf8? | Call key of the failing call. |
| `attempts` | uint32? | Attempts made. |
| `error_type` | utf8? | Exception type (`ValueError`, `MemoryError`, `OutOfMemory`, `FieldgraphError` for lost workers). |
| `message` | utf8? | Exception message. |
| `traceback` | utf8? | Python traceback. |
| `time` | ts? | When recorded. |
| `_id` | utf8? | `_id` of the failed row. |
| `column` | utf8 | Column the op computes (stored column, after the canonical ones). |
| `_pos`, `_rowaddr`, `_job` | | System columns. |

### fg.logs

| Column | Type | Meaning |
| --- | --- | --- |
| `job` | utf8? | Job id. |
| `op` | utf8? | Op that printed it, if known. |
| `worker` | utf8? | Worker name. |
| `process` | utf8? | Process id. |
| `time` | ts? | Time. |
| `stream` | utf8? | `stdout` or `stderr`. |
| `line` | utf8? | The line. A full log queue adds `fieldgraph: N worker output lines dropped …`. |
| `_id`, `_pos` | | System columns. |

## Functions and operators

Everything DataFusion provides (scalar, aggregate, window, array, map, struct, regex, date/time functions) is available. Fieldgraph adds:

| Addition | Meaning |
| --- | --- |
| `json -> key` on a string | The value at `key` (or array index) as JSON text. |
| `json ->> key` on a string | The value at `key` as text, unquoted. |
| `map_concat(m1, m2, …)` | The entries of all maps; a later map wins a key. |
| `x IN (SELECT …)` in a select list | Allowed (DataFusion only plans it in filters); an uncorrelated subquery becomes `array_has((SELECT array_agg(c) …), x)`. |

The arrows are the only JSON support: the `json_get*` function family is not registered, so `json_get_str(...)` fails with `Invalid function`. Chain arrows for nested paths: `options->'keep'->>0`.

```sql
SELECT id, options->>'description' AS msg, options->>'branch' AS branch FROM fg.jobs;
SELECT map_concat(MAP {'a': 1}, MAP {'a': 2, 'b': 3});            -- {a: 2, b: 3}
SELECT id, id IN (SELECT run_id FROM fg.refs) AS on_ref FROM fg.jobs;
```

Code: crates/fg-store/src/functions.rs

## SQL views in .tlane

A view is a `sql` template in a `.tlane` file; `${table}` inserts a table reference. Its tier decides storage: `let x = sql…` is an ephemeral view computed when read, `let x $= sql…` is stored. Views are part of the graph: they have keys, are planned before a run, and other ops can read them. Ad-hoc queries are none of these: they run once against what is committed. See [language.md](language.md) for the syntax.

```text
let bad_numbers = sql`
  SELECT _id
  FROM ${numbers}
  WHERE x = 3
`
```

Rules the checker enforces on view SQL:

| Rule | Error |
| --- | --- |
| No `UNION` / `UNION ALL` | combine tables with a multi-writer spread `let x $= [...a, ...b]` |
| No `WITH RECURSIVE` | use a `loop { … }` block |
| No `UNNEST`/`LATERAL` (strict mode) | emit children from a 1→N op |
| No single-letter table aliases (strict mode) | use descriptive aliases |
| A `fn` cannot return `sql` directly | write SQL inline |
| A `refresh = { op = view }` slice must be a view selecting `_id` | `refresh of op … maps to something that is not a view selecting _id values` |

Select `_id` in any view whose rows feed ops or `refresh`: it is how rows keep their identity (and their cache keys) through the view. Views get the same read-only gate as ad-hoc queries.

Code: crates/fg-lane/src/plan.rs, crates/fg-lane/src/lower_sql.rs, crates/fg-lane/src/deploy.rs, crates/fg-logic/src/refuse.rs

## What is rejected

| Input | Result |
| --- | --- |
| Any non-query statement | `SQL is read-only: … is not a query; only queries run` |
| Several statements | `expected a single SQL statement` |
| `information_schema.*` | `table 'datafusion.information_schema.tables' not found` |
| A user table without a scope in Python | `p.sql requires a .tlane/.trun path for non-system tables` |
| `fg sql` without a scope and without a project | `--project or FG_PROJECT is required` |
| A missing parameter | `no value for parameter <name>` |
| `FOR VERSION AS OF` not after a table name | `FOR VERSION AS OF needs a table` |
| A derived column not computed under the current code | `Schema error: No field named <column>` |

## Performance

What the scan code does for you:

- **Projection pushdown.** Only the columns a query names are read: root columns from `groups/<hash>.lance`, derived columns from their edge files. Unprojected derived columns are never opened.
- **Predicate pruning.** A comparison of a column with a literal (`=`, `<`, `<=`, `>`, `>=`, either side) is pushed down as inexact. Scoped scans skip whole groups whose recorded per-group min/max cannot match (numbers and strings). Unscoped scans skip fragments using the min/max in the catalog's `group_stats` table, which is filled for numeric columns at write time. Equality filters are also applied per batch before DataFusion sees the rows. DataFusion re-checks every filter, so pruning never changes results.
- **Parallel reads.** Scoped scans read up to 16 groups concurrently; `LIMIT` is passed to the scan.
- **Counting.** `SELECT count(*) FROM t` without a filter on an unscoped table is answered from recorded row counts minus deletion bitmaps when every fragment has a recorded count; otherwise it scans.
- **Only what is named.** The session registers only the system tables, tables and views the query references (transitively through views), so a query on `fg.refs` does not build `fg.ops`.

What to do:

- Name columns instead of `*` on wide tables.
- Filter `fg.calls`, `fg.errors` and `fg.logs` by `job`; they grow with every run.
- Use `EXPLAIN` to see the pushed-down projection and `partial_filters`.
- `ORDER BY _pos` only when you need table order; it sorts.

Code: crates/fg-store/src/sql.rs, crates/fg-coordinator/src/blobs.rs, crates/fg-coordinator/src/frag_cache.rs, crates/fg-coordinator/src/sql_tbl.rs

## Cookbook

All examples run against `examples/start` (project `calls`). Queries on user tables use the `.trun` scope.

### Failed rows of the last failed job

```sql
SELECT e._id, e.op, e.error_type, e.message
FROM fg.errors e
WHERE e.job = (SELECT id FROM fg.jobs WHERE status IN ('partial', 'failed')
               ORDER BY submitted DESC LIMIT 1)
ORDER BY e.time;
```

`fg job errors JOB --group-by exception` prints them grouped by exception type.

### Failed rows next to their input

Error `_id`s are the `_id`s of the table the op computes (`cleaned`, whose `_id` is `calls.pipeline.calls/<id>`). Reach the root row through `_parent`:

```bash
fg sql pipeline.trun "
  SELECT r.id, d.text, e.error_type, e.message
  FROM fg.errors e
  JOIN cleaned d ON d._id = e._id
  JOIN calls r ON r._id = d._parent
  WHERE e.job = 'job-1025'"
```

### Slowest ops

```sql
SELECT op,
       count(*) AS calls,
       sum(rows_in) AS rows,
       sum(worker_s) AS worker_s,
       sum(worker_s) / nullif(sum(rows_in), 0) AS s_per_row,
       max(extract(epoch FROM finished) - extract(epoch FROM started)) AS slowest_call_s
FROM fg.calls
WHERE job = 'job-2049'
GROUP BY op
ORDER BY worker_s DESC;
```

### Peak memory per op

```sql
SELECT op,
       max(peak_ram_bytes) / 1048576.0 AS peak_ram_mib,
       max(peak_vram_bytes) / 1048576.0 AS peak_vram_mib
FROM fg.calls
GROUP BY op
ORDER BY peak_ram_mib DESC NULLS LAST;
```

### Cache hit ratio per job

```sql
SELECT j.id, j.status,
       coalesce(sum(c.rows_in), 0) AS computed,
       coalesce(sum(c.rows_cached), 0) AS from_cache,
       count(c.call_key) AS calls
FROM fg.jobs j LEFT JOIN fg.calls c ON c.job = j.id
GROUP BY j.id, j.status, j.submitted
ORDER BY j.submitted;
```

A job with zero calls skipped its ops entirely (a full cache hit). Compare `call_key` across jobs to see whether the same inputs ran again:

```sql
SELECT call_key, count(DISTINCT job) AS jobs, array_agg(DISTINCT job) AS in_jobs
FROM fg.calls GROUP BY call_key HAVING count(DISTINCT job) > 1;
```

### Run history

```sql
SELECT id, name, status, description,
       options->>'branch' AS branch, options->>'parent_job' AS parent,
       finished - started AS took      -- an interval, e.g. PT0.24S
FROM fg.jobs
ORDER BY submitted DESC
LIMIT 20;
```

`fg log --branch main` walks `parent_job` from the branch head instead.

### What a job ran

```sql
SELECT trun, tlane, tvar, inputs, git_commit, git_dirty_hash FROM fg.jobs WHERE id = 'job-2049';
```

### Output of one op call

```sql
SELECT job, line FROM fg.logs WHERE job = 'job-2049' AND op = 'normalize' ORDER BY time, _id;
```

### Stalls

```sql
SELECT upstream, downstream, rows_in, queued, starved_s, saturated_s, blocked_s
FROM fg.edges WHERE job = 'job-2049'
ORDER BY starved_s + saturated_s + blocked_s DESC;
```

### Op versions and keeps

```sql
SELECT name, count(*) AS versions, bool_or(current) AS has_current FROM fg.ops GROUP BY name;
SELECT name, op_key, keeps FROM fg.ops WHERE keeps IS NOT NULL;
```

### Refs and their jobs

```sql
SELECT r.name, r.kind, j.status, j.description, to_timestamp_millis(r.updated_ms) AS updated
FROM fg.refs r JOIN fg.jobs j ON j.id = r.run_id
ORDER BY r.updated_ms DESC;
```

### Compare two branches

Root and copied columns compare directly through ref schemas:

```sql
SELECT coalesce(m._id, e._id) AS _id, m.text AS main_text, e.text AS exp_text
FROM "main".cleaned m FULL JOIN "exp/strip".cleaned e ON m._id = e._id
WHERE m.text IS DISTINCT FROM e.text;
```

Derived columns are not exposed through ref schemas after a reopen (see [Ref-qualified schemas](#ref-qualified-schemas)). Query each branch's code instead: check out or keep each branch's `.trun`/`.tlane`, run the same scoped query against each, and diff the results, or use the job snapshot of each branch head from Python (op code is re-read from disk, so this compares lane changes, not op code changes):

```python
heads = {
    r["name"]: r["run_id"]
    for r in p.sql(None, "SELECT name, run_id FROM fg.refs WHERE kind = 'branch'").to_pylist()
}
a = p.sql(f"job:{heads['refs/heads/main']}", "SELECT _id, norm FROM cleaned").to_pylist()
b = p.sql(f"job:{heads['refs/heads/exp/strip']}", "SELECT _id, norm FROM cleaned").to_pylist()
```

### Table sizes

```sql
SELECT name, kind, version, rows FROM fg.tables ORDER BY name;
```

`rows` and `bytes` are write-time records with the caveats listed under [fg.tables](#fgtables); `SELECT count(*)` on the table is exact.
