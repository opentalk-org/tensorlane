# A job failed, hangs or is slow

A job ended `failed`, or runs long. The agent reads what the system recorded before it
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

The same per-op progress from Python:

```python
import fieldgraph as fg

p = fg.project("<name>", store="<store>")
print(p.job("<job>").progress().to_pylist())
```

- A failed row is retried `retries=` times (default 3), then recorded in `fg.errors`. Its
  output cells are NULL and the other rows still commit.
- `timeout=` on `fg.op` bounds each attempt, in seconds.
- `fg diagram <job>` draws what the job ran, with done and cached counts per op.
