---
name: fieldgraph
description: Use whenever code imports `fieldgraph`, calls `fg.project(`, or the user mentions Fieldgraph, `fg sql`, `fg graph` or an `fg` store. Answers "what tables/ops/jobs exist", "why did this job fail", "run X on this new file", and editing an op without creating `_v2` copies. Gives the SQL that lists only current definitions (`fg.tables`, `fg.ops WHERE current`) and the 5-line script that runs a stored column on new rows without its code.
---

# Fieldgraph

This skill is how an agent works on a Fieldgraph project: find what it holds with SQL,
change it with a short Python script, and check the result. The API is
`fieldgraph/__init__.pyi` in the installed package; read the part you use, never guess a
signature.

## Rules

1. Never copy an op or table to a new name (`_v2`, `_new`, `_fixed`). Edit it in place.
2. Work only on what `fg.tables` and `fg.ops WHERE current` list. The rest is history.
3. Put `LIMIT` on every query that can return many rows.
4. List in `p.run` only what you were asked to compute. A run computes only what it lists; a listed table computes every column on it.
5. Read data with SQL. `p.get` copies it to the client; use it only for one small value.
6. Let failures raise. Never catch an exception in an op to return it as a value (an
   error row, a score of -1, `None`): a returned value is a result and is cached. A
   raised error is retried, kept out of the cache and computed again by the next run.
7. Name and store only real boundaries — avoid table/view sprawl and per-source schemas.
   Normalize every source into one canonical table with a shared schema via multi-writer
   `p.table("recordings", writer)` (never 30 separate formats like `hf_music`, `hf_speech`,
   `yt_speech`): Fieldgraph tracks `_source` and keeps other writers' rows intact, so one
   downstream pipeline and SQL work across every dataset. Use computed columns
   (`t["col"] = op(...)`) for 1→1 enrichments, `store=False` views for filters/subsets
   (`WHERE domain = 'speech'`), and unnamed intermediate op calls so cheap steps fuse in
   memory. Only `store=True` at expensive checkpoints, reused set-based aggregations
   (`GROUP BY`/`DISTINCT`), or views that hold op columns.
8. Design ops for cache reuse, pipelining, and speed: pass only the exact columns/fields
   and `init` params that change the output (never whole rows or global configs), keep op
   modules pure and isolated from unrelated imports, and return typed primitives/dataclasses
   (not JSON strings). Keep every op call small and single-purpose so Fieldgraph—not an
   internal `ThreadPoolExecutor`—owns parallelism, pipelining, retries, and caching. 1→N ops
   buffer each parent row's yields into a `list` before emitting (only N→M / source ops
   stream mid-call), and 1→N ops cannot use `keep=` / `refresh=`: keep 1→N ops thin
   (metadata discovery, shard/chunk splitting, small bounded fetches) and put heavy or
   frequently-tuned work (decoding, transcoding, inference, scoring) in 1→1 ops
   (`t["col"] = op(...)`) where `keep=`, `refresh=`, `fg.Batch`, class `__init__`, and
   `async def` + `concurrency=` work ([pipeline.md](references/pipeline.md)).
9. Keep data in tables, never in `fg.secret`. `fg.secret("NAME")` is strictly for
   credentials (API keys, tokens, passwords) — never serialize a table, proxy list or
   dataset into a secret or write side-channel sync scripts (`--sync-secret`) to smuggle
   table rows around the graph. Everything that is data belongs in a Fieldgraph table so
   SQL, lineage and `fg graph` stay intact.

## Loop

Orient with one query, act with one script, verify, stop.

1. **Orient.** The CLI reads `FG_PROJECT` and either `FG_STORE` or `FG_CLUSTER`
   (with `FG_TOKEN`); scripts open the project with `fg.project("<name>", store=...)` or
   `cluster=...` (grep for `fg.project(`). `FG_SQL_FORMAT=json fg sql "<query>"` prints
   one JSON object per row. This query lists every current table and view, with its doc,
   the op filling it, its columns (type, op, op docstring) and its size:

   ```sql
   SELECT name, kind, doc, op, columns, rows FROM fg.tables ORDER BY name LIMIT 50
   ```

2. **Act.** Open the reference for the task and follow it:

   | Task | Reference |
   |---|---|
   | Run an existing column or pipeline on new rows or files | [new-data.md](references/new-data.md) |
   | Change what an op computes, or make it faster without recomputing | [edit-op.md](references/edit-op.md) |
   | Build a new pipeline: ops, tables, views, workers, actors | [pipeline.md](references/pipeline.md) |
   | Train a model: metrics, checkpoints, resume, DDP, loops | [training.md](references/training.md) |
   | Let people correct outputs (human in the loop) | [review.md](references/review.md) |
   | View the pipeline graph, tables, jobs, metrics or fleet (`metrics-viewer`, `fg graph`) | [sql.md](references/sql.md) |
   | A job failed or hangs | [debug.md](references/debug.md) |
   | A job is slow, or measuring throughput: the op that limits it and why | [slow.md](references/slow.md) |
   | Ops, versions, jobs, history, code of a job | [sql.md](references/sql.md) |
   | Read a table of another project or organization, share one | [sql.md](references/sql.md) |
   | Remove data now: a job, an op's cache, old versions, a secret, a project | [sql.md](references/sql.md) |

3. **Verify.** `job = p.run(...).wait()`, then check `job.status == "succeeded"`: no row
   failed. `partial` means some rows failed and the rest committed; `failed` also means
   every row of some op failed. The job's error names the first failed row and its
   message; read the rest in `fg.errors` for the job
   ([debug.md](references/debug.md)) before changing code. From another process:
   `fg wait <job> --timeout 600` exits 0 on success, 1 on failure or cancel, 2 while it
   runs, 3 when partial.

## Errors

| Message contains | Do |
|---|---|
| `changed since job … computed it` | A step upstream (or a stored column) has other code than the rows it holds. Run the `p.run(...)` the message names; for a stored column, define it in the script with the current function ([edit-op.md](references/edit-op.md)). |
| `every row of … failed; first: …` | An op failed on every row (a model that does not load, a missing package): the first row's message follows; all of them: `SELECT op, message, count(*) FROM fg.errors WHERE job = '<job>' GROUP BY 1, 2`, fix it, run again ([debug.md](references/debug.md)). |
| `holds the sample of job … (limit=)` | A dev run left a sample. Run the `p.run(...)` the message names; its cells are hits. |
| `is listed, but no step of this run reads it` | Listing an editable table runs nothing: list the readers it names. |
| `stored no code` | The job predates stored code: define the column in the script once. |
| `is not a computed column; list its table instead` | Pass the table to `p.run`, or the column an op computes. |
| `Schema error: No field named …` with only `_id`, `_pos`, … valid | The table was never computed: list it in `p.run` too. |
| `two different ops are named` | Two functions share a name: rename one with `name=`. Never add `_v2`. |
| `cannot pickle` | The op holds a lock, socket or open file. Create it inside the function, or in a class op's `__init__`. |
| `only editable tables` | `append`, `update` and `delete` work on tables made by `p.table` from rows or `None`, not on op outputs. |
| `p.drop(…): … read it` | Drop or redefine the tables named first. |
| `p.drop("job-…"): the current definition of … comes from it`, `… it recorded the current recipe of …`, `… it wrote the latest version of …` | The job's outputs are still current. Drop that table, or define it with other code and run it, then drop the job. |
| `p.drop("job-…"): the job is running; cancel it first` | `p.job("job-…").cancel()`, then drop it. |
| `is not shared with organization` | Check the `org.project.table` name first: a missing project or table gives the same answer. If it is right, the owning organization runs `fg share P.T --to <your org>` ([sql.md](references/sql.md)). |
| `need … GB, more than the … GB its memory limit leaves for workers` | Each process reserves `memory=` (default 4GB): give `p.worker(..., memory=...)` its real peak. |
| `RecipeConflict` | Another running job writes a different recipe to the same column. Wait for it or cancel it before running the new definition. |
| `keep= names op …, which is not a per-row (1→1) op` | Only 1→1 ops support `keep=`/`refresh=`. Split heavy or frequently-tuned transforms into a 1→1 op downstream of a thin 1→N splitter instead of putting everything in one 1→N op. |
| `store …: no _fieldgraph.json` | A per-table `store=` URI on a cluster must point to an initialized store root (or a local directory in test mode). |
