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
| `worker` | the function itself | more processes in `.trun`: `worker pool(ops = [my_op], count = 4)`; `tune my_op(batch = Batch(max_items = 32, wait = 100ms))` for vectorized code; a GPU worker (`vram = 8GB`) |
| `wait` | rows queue for busy processes | more processes (`count = N` on `worker`), or `tune my_op(concurrency = 16)` for `async def` ops |
| `blob` | input files move to the worker | use `$~=` (`DiskCached`) tier on the `.tlane` table/column holding them (or `storage target(disk = true)` in `.trun`), or pin a worker to the machine holding them (`hosts = [...]` in `.trun`) |
| `transfer` | batches cross the network or get copied | pin a worker on the node holding the data (`hosts = [...]` in `.trun`); narrower outputs |
| `blocked_s` (step 1) | readers downstream are slower | look at the op reading this one |
| `starved_s` everywhere | the source is slow | look at the source op or the input table |

- `wait`, `worker` and the others add up over batches running at once, so they can pass
  the job's wall time. Compare them with each other, not with the clock.
- `transfer` is 0 in test mode: it calls the worker directly. Measure placement on a
  cluster.
- `fg.calls` rows commit about every commit interval, so a running job's numbers lag by a
  few seconds.
- Rerun after one change and compare `fg status` / `fg.calls` throughput. Changing two options at
  once hides which one helped.

## Measuring throughput

Each rule below cost a benchmark run when it was missed:

- **Measure CPU work on a local cluster** (`fg cluster server` + `fg cluster node`), never in test mode.
  Test mode runs ops as threads in one process, so Python ops share the GIL: 5 workers
  decoded audio at a third of a plain process pool's rate.
- **A cluster has its own catalog** (`FG_STATE_DIR`). It cannot serve tables written in
  test mode: load the data through the cluster.
- **Use release builds** of `fg` and of the Python extension. Check free memory before
  building: one `rustc` process needs about 3 GB, so build with `CARGO_BUILD_JOBS=2` on a
  small host.
- **One BLAS thread per worker process.** Set `OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1`
  in the environment of `fg cluster node` (its workers inherit it). Otherwise every NumPy process
  starts a thread per core.
- **Leave cores for the runtime.** The node and the process consuming the stream use CPU
  too: on 6 cores, 5 decode workers ran slower than 4.
- **Time a small sample of every phase first**, about 100 files and one pass, before
  moving a whole dataset. Through a cluster on an R2 store, `append` with files costs about
  200 ms per new file (one store lookup each), against 2 ms on a local store.
- **On an R2 or S3 store, mark the table or blob column with the `$~=` (`DiskCached`) tier**
  in `.tlane` (e.g. `audio $~= synth(out.text)` or `let clips $~= ...`, or override via `storage`
  in `.trun`, for ingested rows and op outputs alike). Its files and blobs stay on the local NVMe
  of machines that read them: a second pass fetched 0 of 2,956 files from R2, against all 2,956
  again without it. Downstream views do not inherit `$~=` automatically: mark the downstream
  table/view `$~=` too if workers re-read its blobs.
- **Count fetches before calling a run warm.** With `FG_LOG=fg_workers=info`, a node logs
  `blob from the object store` for each blob it fetches. Host network counters include
  every other process on the machine (105 MB/s on a shared host with no run going).
- **Compare numbers from the same job.** Time the function inside the op with `print`;
  the lines land in `fg.logs.line`. Then compare them with that job's `fg.calls.worker_s`.
  On a shared host, run the two cases in alternating rounds rather than one after the
  other.
- **Report wall time next to rates.** A rate measured from the first example to the last
  excludes setup, which was 10–19 s per run on R2. A node fetches files during setup, so
  that rate overstates a cold read: 992 MB/s for a pass that lasted 0.9 s after 13.4 s of
  setup. When every row is queued before the reader starts, the span collapses (88,748
  rows/s): drop such runs.
