---
name: fieldgraph
description: Find and use what a Fieldgraph project holds - its tables, ops, views, jobs and the code behind them - then process new data with ordinary `fieldgraph` Python. Use when asked to run, inspect, debug or extend a Fieldgraph pipeline, or to process a file with one (e.g. "transcribe main.mp3").
---

# Fieldgraph

This skill covers how an agent discovers a Fieldgraph project and then works on it with
the `fieldgraph` Python API. The API is `fieldgraph/__init__.pyi` in the installed
package; read it before writing code. Discovery uses two commands and SQL; it never
needs the project's authors.

## 1. Find the project

- A project is a name plus a store. Scripts open it with
  `fg.project("<name>", store=...)` or `cluster=...`: grep the code for `fg.project(`.
- The CLI takes them from `FG_PROJECT` and `FG_STORE` (a local store) or `FG_CLUSTER`
  (`fg://host:port`, with `FG_TOKEN`). A store without `store=` is
  `~/.fieldgraph/<name>`.
- Every command below is read-only; run them freely.

## 2. List what exists

Only the current definitions are listed by default. Every job's earlier versions stay in
the catalog, and listing them floods the context, so ask for history as counts.

`FG_SQL_FORMAT=json fg sql "..."` prints one JSON object per row. In Python,
`p.sql(query, params).to_pylist()` does the same. SQL is read-only, and system tables are
`fg.<name>`.

The tables and views, with their docs, sizes and the ops writing them:

```sql
SELECT name, kind, doc, op, rows, bytes FROM fg.tables ORDER BY name
```

One table's columns, with their types, ops and the ops' docstrings:

```sql
SELECT c.name AS name, c.type AS type, c.op AS op, c.doc AS doc FROM (SELECT unnest(columns) AS c FROM fg.tables WHERE name = '<table>')
```

The current ops: what each does, its arguments and the code that defines it:

```sql
SELECT name, doc, args, reaches[1] AS defined_by, defined_in_job FROM fg.ops WHERE current ORDER BY name
```

How many versions each op name has had (history as counts, not rows):

```sql
SELECT name, count(*) AS versions, bool_or(current) AS current FROM fg.ops GROUP BY name ORDER BY versions DESC LIMIT 20
```

Recent jobs and their outcome:

```sql
SELECT id, status, submitted, git_commit FROM fg.jobs ORDER BY submitted DESC LIMIT 10
```

Why a job failed:

```sql
SELECT op, error_type, message, traceback FROM fg.errors WHERE job = '<job>' LIMIT 20
```

What an op printed:

```sql
SELECT time, line FROM fg.logs WHERE job = '<job>' AND op = '<op>' ORDER BY time DESC LIMIT 50
```

- `reaches[1]` is `module.qualname=hash` of the op's function or class. The rest of
  `reaches` is every project function it uses.
- `fg.jobs.bundle` is the hash of the exact source a job ran, uncommitted edits included:
  `p.get(bundle)` returns the tar archive's path.
- `fg diagram` draws the current tables, views and ops as boxes; `--json` gives the same
  as JSON.

## 3. One name per thing

- Change a function or table in place. Never copy it to `transcribe_v2`, `samples_new`
  or a name with a hash.
  - Editing a function gives it a new op key. The old results stay in the cache, so
    reverting the edit is a cache hit.
  - Compare with an earlier result through history:
    `SELECT * FROM t FOR VERSION AS OF '<job>'`.
- Give each table and view a `doc=`, and each op a docstring. They are what `fg.tables`
  and `fg.ops` show the next agent.
- Remove what is abandoned: `del t["column"]` for a column, `p.drop("name")` for a table
  or view. Old versions stay readable until retention.
- Edit only what `WHERE current` lists. A row with `current = false` is history.

## 4. Process new data

A stored column runs from any script: the client takes its op from the job that defined
it. To run one on new data:

1. Open the table it reads by name. `p.table("<table>")` reopens a table the project has.
2. Add rows. `t.append([{"id": "main", "audio": Path("main.mp3")}])` adds a row to an
   editable table; a `pathlib.Path` uploads the file as a blob. The columns must match the
   ones `fg.tables` lists.
3. Run the column and wait: `job = p.run(t.text).wait()`. Check `job.status`.
   - Rows computed before are cache hits; only the new rows compute.
   - If the op's code changed since its job, `p.run` says so. Then declare the column as
     the pipeline does, e.g. `t["text"] = fg.op(transcribe)(t.audio)`, importing the
     function named by `fg.ops.reaches[1]`.
4. Read the result: `p.sql("SELECT text FROM clips WHERE _id = 'main'")`.

Another script can follow the same job with `fg wait <job> --timeout 600`. It exits 0 when
the job succeeded, 1 when it failed or was cancelled, and 2 when it still runs.

## Rules

- Never list a job's targets you were not asked to compute: a run computes only what it
  lists.
- Put `LIMIT` on every query that can return many rows.
- To fix a failure, read `fg.errors` and `fg.logs` before changing code.
- `p.get` brings data to the client. Prefer SQL for anything large.
