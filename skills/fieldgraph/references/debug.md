# A job failed or hangs

A job ended `failed`, or stopped moving. The agent reads what the system recorded before it
changes any code: the errors with tracebacks, what the op printed, where each op is, and
whether a worker is waiting for resources.

The errors, with tracebacks:

```sql
SELECT op, _id, error_type, message, traceback FROM fg.errors WHERE job = '<job>' LIMIT 20
```

What an op printed:

```sql
SELECT time, line FROM fg.logs WHERE job = '<job>' AND op = '<op>' ORDER BY time DESC LIMIT 50
```

Whether a running job works right now, per op: rows read so far, rows waiting, and seconds
its stage waited. These counters are live; `fg.calls` lists a call only once it commits, so
a working job can show no calls there for minutes:

```sql
SELECT op, rows_in, queued, saturated_s, starved_s, blocked_s FROM fg.edges WHERE job = '<job>' AND op IS NOT NULL ORDER BY op
```

Where each op is: calls by status, rows read and rows found in the cache:

```sql
SELECT op, status, count(*) AS calls, sum(rows_in) AS rows_in, sum(rows_cached) AS cached FROM fg.calls WHERE job = '<job>' GROUP BY op, status ORDER BY op
```

Workers not running, and why (e.g. not enough memory or no GPU):

```sql
SELECT name, host, status, reason FROM fg.workers WHERE status <> 'running' LIMIT 20
```

The same per-op progress from Python:

```python
import fieldgraph as fg

p = fg.project("<name>", store="<store>")
print(p.job("<job>").progress().to_pylist())
```

- A failed row is retried `retries=` times (default 3), then recorded in `fg.errors` once,
  with its `attempts`. Its output cells are NULL, it has no cache entry, and the other rows
  still commit. The job ends `partial` (`failed` when every row of an op failed); the next
  run computes only the failed rows.
- Results that are wrong but were returned (an op caught an error and returned it) are
  cached. Make the op raise, then rerun with `p.run(target, refresh=[op])` to compute
  that op's cells again; `refresh=` ignores the cache for the ops it lists.
- `timeout=` on `fg.op` bounds each attempt, in seconds (`TimeoutError` in `fg.errors`).
- `p.job("<job>").logs()` streams or returns a job's captured stdout/stderr lines (same
  records as `fg.logs`); re-attach to any running or finished job with `p.job("<job>")`.
- `fg.RecipeConflict` is raised at `p.run(...)` if another running job is writing a
  different recipe to the same column.
- `fg graph <job>` prints what the job ran as JSON, with its status and per-op counters
  (`ops`); `fg graph` alone shows each op's latest run, `null` for one that never ran.
- A job that runs but runs slowly: [slow.md](slow.md).
