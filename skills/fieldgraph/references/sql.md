# Queries over the project

These queries read the system tables (`fg.<name>`; the columns are listed at the end of
`fieldgraph/__init__.pyi`). Earlier versions stay in the catalog: ask for them as counts,
never as rows.

The current ops, with their docs, arguments and the code defining them:

```sql
SELECT name, doc, args, reaches[1] AS defined_by, defined_in_job FROM fg.ops WHERE current ORDER BY name LIMIT 50
```

Versions per op name:

```sql
SELECT name, count(*) AS versions, bool_or(current) AS current FROM fg.ops GROUP BY name ORDER BY versions DESC LIMIT 20
```

One table's columns, with their types, ops and the ops' docstrings:

```sql
SELECT c.name AS name, c.type AS type, c.op AS op, c.doc AS doc FROM (SELECT unnest(columns) AS c FROM fg.tables WHERE name = '<table>')
```

Recent jobs:

```sql
SELECT id, status, submitted, git_commit, targets FROM fg.jobs ORDER BY submitted DESC LIMIT 10
```

The source a job ran, uncommitted edits included (`p.get(bundle)` returns its tar path):

```sql
SELECT bundle, git_commit, git_dirty_hash, client_host FROM fg.jobs WHERE id = '<job>'
```

- `reaches[1]` is `module.qualname=hash` of the op's function or class; the rest of
  `reaches` lists every project function it calls.
- `t FOR VERSION AS OF '<job>'` reads table `t` as that job left it.
  `SELECT version, job, committed, rows FROM fg.versions WHERE table_name = 't' ORDER BY
  version DESC LIMIT 20` lists its versions and the jobs that wrote them.
- Retention (hourly, or `p.gc()` / `FG_RETENTION=0 fg gc` now) removes old versions and the history
  of the jobs nothing kept needs (`fg.jobs`, `fg.calls`, `fg.logs`, `fg.errors`).
  `p.job(id).pin()` keeps a job and its history.
- To remove one thing now:
  - `p.drop(job_id)`: the job's history (pinned or not); its versions raise `VersionGone`.
  - `p.drop("cache:<op>")`: the op's cache; its next run computes again.
  - `p.gc("NAME")` (or `fg gc NAME`): every old version of table NAME but those of pinned
    or running jobs; `p.gc("job-…")` drops the job and does this for every table it wrote.
  - `del t["col"]`: removes a computed column's recipe or drops an input column on an editable table; `t.rename("old", "new")`: renames a column in place (metadata-only); `p.rename("old", "new")`: renames a table or view; `t.delete(row_id)`: deletes a row of an editable table.
  - `fg secret rm NAME`, `fg project rm P` (refused while a job of P runs).
  - On a cluster, the owner runs `fg token revoke ID` and `fg store unset ORG`.
- A query without `ORDER BY` returns rows in any order; `ORDER BY _pos` gives table order.

## Viewing the graph

- Use **`metrics-viewer`** to inspect graphs (`/fg/graph`), tables and blobs (`/fg/tables`), jobs/logs/code (`/fg/jobs`), storage, fleet (`/fg/fleet`), and training metrics (`/fg/metrics`). Running any `fg.project(...)` or `fg server` automatically registers it in `~/.fieldgraph/registry.json`, so an auto-mode `metrics-viewer` (`npm run dev:fieldgraph -- --auto --host 0.0.0.0 --port 5174`) picks it up automatically with no extra commands.
- **`fg graph [JOB] [--rows 2]`** prints the graph as JSON (`boxes`, `edges`, `groups`, sample rows) — the same data `metrics-viewer` draws. Without `JOB`, it shows every current definition and each op's latest run (`null`: never ran); with `JOB`, it adds `status`, `error`, and per-op `ops` counters (`rows_in`, `done`, `cached`, `failed`).
- In SQL, `fg.recipes` and `fg.edges` give the current definitions and dependency edges as tables.

On a cluster, SQL also reads the other projects of your organization as `project.table`,
and a table another organization shared with yours as `org.project.table`. Both are
read-only:

```text
SELECT _id, x FROM raw.clips
SELECT _id, x FROM acme.speech.clips
```

- To keep a copy, make a view of it in your project:
  `p.view("clips", "SELECT _id, x FROM acme.speech.clips")`. Its job records the version
  it read in `fg.jobs.inputs`.
- `fg.tables` shows each table's `project`, `org` and `shared` (the organizations it is
  shared with; `public` is every one).
- `fg share speech.clips --to lab` (with `FG_CLUSTER`, `FG_CA` and your organization's
  `FG_TOKEN`) lets organization `lab` read `clips` of your project `speech`; `--revoke`
  takes it back.
- `is not shared with organization` means no share, or no such project or table: the
  answer is the same for all three.
- Test mode holds one project: `project.table` fails there.
