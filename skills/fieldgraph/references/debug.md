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

Where each op is: calls by status, rows read and rows found in the cache:

```sql
SELECT op, status, count(*) AS calls, sum(rows_in) AS rows_in, sum(rows_cached) AS cached FROM fg.calls WHERE job = '<job>' GROUP BY op, status ORDER BY op
```

Workers not running, and why (e.g. not enough memory or no GPU):

```sql
SELECT name, host, status, reason FROM fg.workers WHERE status <> 'running' LIMIT 20
```

The same pipeline status and recomputation explanation from the CLI:

```sh
fg status pipeline.trun
fg explain pipeline.trun::<target>
```

- A failed row is retried `retries` times (default 3; configured in `.trun` via
  `tune my_op(retries = 3, timeout = 60s)`), then recorded in `fg.errors` once,
  with its `attempts`. Its output cells are NULL, it has no cache entry, and the other rows
  still commit. The job ends `partial` (`failed` when every row of an op failed); the next
  run computes only the failed rows.
- Results that are wrong but were returned (an op caught an error and returned a sentinel
  like `status="error"` or `None`) are cached as valid results forever. Remove the
  `except` handler so the op raises, then rerun with `fg run pipeline.trun::<target> --refresh my_op`
  to recompute that op's cells without reading its old cache entries.
- `tune my_op(timeout = 60s)` in `.trun` bounds each attempt.
- `fg job graph <job>` prints what the job ran, as JSON: each edge with the rows its op read.
- A job that runs but runs slowly: [slow.md](slow.md).
