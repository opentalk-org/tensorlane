---
name: fieldgraph
description: Use whenever code imports `fieldgraph`, calls `fg.project(`, or the user mentions Fieldgraph, `fg sql`, `fg ui` or an `fg` store. Answers "what tables/ops/jobs exist", "why did this job fail", "run X on this new file", and editing an op without creating `_v2` copies. Gives the SQL that lists only current definitions (`fg.tables`, `fg.ops WHERE current`) and the 5-line script that runs a stored column on new rows without its code.
---

# Fieldgraph

This skill covers how an agent finds what a Fieldgraph project holds and works on it with
the `fieldgraph` Python API. The API is `fieldgraph/__init__.pyi` in the installed
package; read it before writing code.

## 1. Open the project

- A project is a name plus a store. Scripts open it with `fg.project("<name>", store=...)`
  or `fg.project("<name>", cluster=...)`; grep the code for `fg.project(`.
- The CLI reads `FG_PROJECT` and either `FG_STORE` (a local store) or `FG_CLUSTER`
  (`fg://host:port`, with `FG_TOKEN`). A project opened without `store=` lives in
  `~/.fieldgraph/<name>`.

## 2. List what exists

- `FG_SQL_FORMAT=json fg sql "<query>"` prints one JSON object per row. In Python,
  `p.sql(query, params).to_pylist()` returns the same rows.
- SQL is read-only. System tables are `fg.<name>`.
- The queries below list only current definitions. Earlier versions stay in the catalog;
  ask for them as counts, never as rows.

Tables and views, with their docs, sizes and the ops writing them:

```sql
SELECT name, kind, doc, op, rows, bytes FROM fg.tables ORDER BY name
```

One table's columns, with their types, ops and the ops' docstrings:

```sql
SELECT c.name AS name, c.type AS type, c.op AS op, c.doc AS doc FROM (SELECT unnest(columns) AS c FROM fg.tables WHERE name = '<table>')
```

Current ops, with their docs, arguments and the code defining them:

```sql
SELECT name, doc, args, reaches[1] AS defined_by, defined_in_job FROM fg.ops WHERE current ORDER BY name
```

Versions per op name:

```sql
SELECT name, count(*) AS versions, bool_or(current) AS current FROM fg.ops GROUP BY name ORDER BY versions DESC LIMIT 20
```

Recent jobs:

```sql
SELECT id, status, submitted, git_commit FROM fg.jobs ORDER BY submitted DESC LIMIT 10
```

A job's errors:

```sql
SELECT op, error_type, message, traceback FROM fg.errors WHERE job = '<job>' LIMIT 20
```

What an op printed in a job:

```sql
SELECT time, line FROM fg.logs WHERE job = '<job>' AND op = '<op>' ORDER BY time DESC LIMIT 50
```

- `reaches[1]` is `module.qualname=hash` of the op's function or class. The rest of
  `reaches` lists every project function it calls.
- `fg.jobs.bundle` is the hash of the source a job ran, uncommitted edits included.
  `p.get(bundle)` returns the path of its tar archive.
- `fg diagram` draws the current tables, views and ops as boxes. `fg diagram --json`
  prints the same as JSON.

## 3. Process new data

A script runs a stored column without defining it: the client loads the column's op from
the job that defined it.

```python
from pathlib import Path
import fieldgraph as fg

p = fg.project("<name>", store="<store>")
clips = p.table("clips")                     # reopens the table as it is defined
clips.append([{"id": "main", "audio": Path("main.mp3")}])  # a Path uploads the file
job = p.run(clips.text).wait()
assert job.status == "succeeded", job._error
print(p.sql("SELECT text FROM clips WHERE _id = 'main'").to_pylist())
```

- Appended rows take the columns `fg.tables` lists for the table.
- Rows computed before are cache hits. Only the new rows run.
- `p.run` fails at once, naming the job, when the op's code changed since that job. Then
  define the column as the pipeline does, importing the function `reaches[1]` names:
  `clips["text"] = fg.op(transcribe)(clips.audio)`.
- `fg wait <job> --timeout 600` follows a job from another process. It exits 0 when the
  job succeeded, 1 when it failed or was cancelled, and 2 while it still runs.

## 4. Keep one name per thing

- Edit a function or table in place. Never copy it to `transcribe_v2`, `clips_new` or a
  name with a hash.
  - An edit gives the op a new key. Old results stay cached, so reverting is a cache hit.
  - `SELECT * FROM t FOR VERSION AS OF '<job>'` reads an earlier result.
- Give each table and view a `doc=` and each op a docstring. `fg.tables` and `fg.ops`
  show them to the next agent.
- Remove what is abandoned: `del t["column"]` for a column, `p.drop("name")` for a table
  or view.
- Edit only what `WHERE current` lists. A row with `current = false` is history.

## Rules

- List only the targets you were asked to compute. A run computes only what it lists.
- Put `LIMIT` on every query that can return many rows.
- Read `fg.errors` and `fg.logs` before changing code to fix a failure.
- `p.get` copies data to the client. Use SQL for anything large.
