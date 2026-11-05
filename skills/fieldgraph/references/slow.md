# A job is slow

A pipeline runs at 200 rows/s and should run at 2,000. The agent finds the op that limits
the job, then where that op's time goes: in the worker, waiting for one, fetching blobs,
or in transfer. Then it changes one placement or speed option. None of these options
changes a result or a cache key.

1. Which op limits the job: its stage is saturated (every chunk it may run at once is
   running) and rarely waits for input:

```sql
SELECT op, saturated_s, starved_s, blocked_s, rows_in, queued FROM fg.edges WHERE job = '<job>' AND op IS NOT NULL ORDER BY saturated_s DESC LIMIT 10
```

2. Where that op's time goes, summed over its per-row batches:

```sql
SELECT op, count(*) AS batches, sum(rows_in) AS rows, sum(worker_s) AS worker, sum(wait_s) AS wait, sum(blob_s) AS blob, sum(transfer_s) AS transfer, sum(bytes_in) AS bytes_in FROM fg.calls WHERE job = '<job>' AND worker_s IS NOT NULL GROUP BY op ORDER BY worker DESC LIMIT 10
```

3. Change what the largest number points to:

| Largest | Means | Change |
|---|---|---|
| `worker` | the function itself | more processes: `p.worker(..., count=4)`; `batch=fg.Batch(...)` for vectorized code; a GPU worker |
| `wait` | rows queue for busy processes | more processes (`count=`), or `concurrency=` for `async def` ops |
| `blob` | input files move to the worker | `disk_cache=True` on the op producing them, or a worker on the machine holding them (`hosts=`) |
| `transfer` | batches cross the network or get copied | a worker on the node holding the data (`hosts=`); smaller outputs |
| `blocked_s` (step 1) | readers downstream are slower | look at the op reading this one |
| `starved_s` everywhere | the source is slow | look at the source op or the input table |

- `wait`, `worker` and the others add up over batches running at once, so they can pass
  the job's wall time. Compare them with each other, not with the clock.
- `transfer` is 0 in test mode: it calls the worker directly. Measure placement on a
  cluster.
- `fg.calls` rows commit about every commit interval, so a running job's numbers lag by a
  few seconds.
- Rerun after one change and compare `job.progress()` throughput. Changing two options at
  once hides which one helped.
