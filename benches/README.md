# Benchmarks

The measurements behind Fieldgraph's performance figures (AGENTS.md rule 13). Each bench
prints its input, the machine, and the median plus p99 of 5 runs. Results below are from
commit `344ad55` on one machine; rerun a bench after any change that claims a speedup and
put both numbers here.

## Machine

AMD EPYC 4244P 6-Core Processor, 6 cores, 21 GB RAM, local NVMe store dir.
- Sequential read of the store disk, `dd if=<4 GB file> of=/dev/null bs=1M iflag=direct`:
  1.3 GB/s.
- Single-thread memory copy (512 MB buffer into a preallocated one): 17 GB/s.
- Other builds ran on the machine during some runs; the p99 column shows the spread.

## Commands

```sh
cargo bench -p fg-benches --bench probe     # FG_BENCH_ROWS=10000000,100000000
cargo bench -p fg-benches --bench commit    # FG_BENCH_ROWS=1000000
cargo bench -p fg-benches --bench scan      # FG_BENCH_ROWS=1000000
cargo bench -p fg-benches --bench batching  # FG_BENCH_ROWS=2000000
cargo bench -p fg-benches --bench catalog   # FG_BENCH_POSTGRES=postgres://… adds Postgres
cargo bench -p fg-benches --bench transport # FG_BENCH_MB=1024 per run
cargo bench -p fg-benches --bench edge      # FG_BENCH_ROWS=2000000
cargo bench -p fg-benches --bench reorder   # FG_BENCH_ROWS=2000000
cargo bench -p fg-benches --bench gc        # FG_BENCH_ROWS=1000000,10000000
cargo bench -p fg-benches --bench views     # FG_BENCH_ROWS=1000000
cargo bench -p fg-benches --bench handoff   # FG_BENCH_MB=512 per run
cargo bench -p fg-benches --bench blobs     # FG_BENCH_PHASES=durable,small,big,read,packs
cargo bench -p fg-benches --bench system    # FG_BENCH_ROWS=1000000,10000000
cargo bench -p fg-benches --bench by_order  # FG_BENCH_ROWS=1000000
uv run --project python python benches/worker_overhead.py 100000
uv run --project python python benches/row_cost.py 50000           # per-row split, test mode
uv run --project python python benches/row_cost_cluster.py 200000  # per-row split, local cluster
uv run --project python python benches/wide_cluster.py 3 64       # 64 MB cells, one hop, local cluster
uv run --project python python benches/first_row.py 10000 [cluster]
uv run --project python python benches/rerun.py 1000000 [cluster]
uv run --project python python benches/coordinator_cpu.py 1,3,6 20 # coordinator CPU per commit
uv run --project python python benches/scale_out.py 200000 3   # nodes: 1 or 3
uv run --project python python benches/cluster_sim.py 20000 1,2,4  # simulated machines
uv run --project python python benches/audio_network.py 1 1,4     # network bytes per audio hour, simulated machines
uv run --project python python benches/tensor_handoff.py        # tensors between workers, local cluster
uv run --project python python benches/actor_calls.py 2000 test,direct,relayed  # actor round trips
uv run --project python python benches/recompute_copies.py 200000  # bytes a recomputed column stores
uv run --project python python benches/storage.py 200000          # bytes a stored row costs, per input class
uv run --project python python benches/writers.py 200000 4 writers  # a table of 4 writers vs one table (single, view)
uv run --project python python benches/purge.py 2000000             # bytes a purge of one row near the start rewrites
uv run --project python python benches/bundle.py 50             # code bundle per job, test mode
uv run --project python python benches/op_keys.py 25 100 5      # op keys before a submit, test mode
uv run --project python python benches/by_rerun.py 3000 1000      # by= rerun after one new key, test mode
uv run --project python python benches/append.py 400000 cluster   # client appends of 40 MB
python/.venv/bin/python benches/zone_maps.py gen STORE 2000000 20 [key]  # zone maps and index=
python/.venv/bin/python benches/zone_maps.py query STORE
FG_BENCH_MOTO_PYTHON=… uv run --project python python benches/store_latency.py 50 ABFGCDEH 3 OUT.csv H=100 GS=20
FG_BENCH_MOTO_PYTHON=… uv run --project python python benches/store_latency.py 100 HRS 1 OUT.csv E=6000 H=1500 HB=98304 HBMAX=491520 HV=33
```

The Python benches use the extension as `uv sync` builds it (the `dev` profile, design
code unoptimized), so their figures are upper bounds for a release build.

## Results

"Before" is commit `344ad55` (for `gc` and `edge`, which are new, the first version of
the bench); "after" is the commit that added this column. Both ran on the
machine above; 6-thread figures need the machine otherwise idle (load below 1).

| Bench | Input | Before | After | Target (checklist) |
| --- | --- | --- | --- | --- |
| probe, scan + key + merge | 10M rows, 50% hits, 1 core | 6.8M keys/s | 10.9M keys/s | 10M keys/s (C-PERF-002): met |
| probe, scan + key + merge | 100M rows, 50% hits, 1 core | | 13.0M keys/s | 10M keys/s: met |
| probe, key + merge only | 10M rows, 1 core | 10.5M keys/s | 14.5M keys/s | |
| probe, scan + key + merge | 10M / 100M rows, 6 threads | 28.7M keys/s (10M) | 42.7M / 51.9M keys/s | 30M keys/s: met |
| probe peak RSS | 10M → 100M rows, 1 core | | 146 → 174 MB (1.19x) | within 1.5x: met |
| probe peak RSS | 10M → 100M rows, 6 threads | | 416 → 506 MB (1.22x) | within 1.5x: met |
| commit, append | 1M rows of ~173 B, 64 MB commits | 4.7M rows/s, 822 MB/s | 4.8M rows/s, 830 MB/s | 1M rows/s, 300 MB/s (C-PERF-005): met |
| commit, upsert by `_id` (the commit sink's path) | same rows | 0.56M rows/s, 98 MB/s | 3.75M rows/s, 651 MB/s | met |
| commit, cells by row address (rows a table stage read) | 1M rows, 640k-row commits | | 1.53M rows/s | 1M rows/s: met |
| commit, cells by `_id` (rows new to the stage) | 1M rows, 640k-row commits | 0.40M rows/s | 0.62M rows/s | |
| commit, cells by `_id` | 1M rows, 16k-row commits | 0.29M rows/s | 0.46M rows/s | |
| edge, in memory | 2M rows of ~88 B, 1024-row batches | 19.4M rows/s | 18.3M rows/s (fixed bound of 64k rows / 64 MB, load 15) | 2M rows/s (C-PERF-011): met |
| edge, spilled to the IPC file and read back | same | 18.2M rows/s, 1.61 GB/s | 19.1M rows/s, 1.69 GB/s (load 15) | 200 MB/s: met |
| reorder buffer, batches finishing in swapped pairs | 2M rows of ~88 B | | 234M rows/s | 2M rows/s (C-PERF-011): met |
| reorder buffer, first batch last (all others wait, spill past 64 MB) | same | | 17.8M rows/s, 1.57 GB/s | 200 MB/s: met |
| gc, referenced-blob set | 10M referenced blobs | 433 MB, 2.8 s | 247 MB, 2.9 s | |
| gc, growth of peak RSS | 1M → 10M referenced blobs | 37 B per blob | 15 B per blob, bounded (below) | |
| scan, cold (`dd iflag=nocache` eviction) | 1M rows × 1 KB, 2 computed columns | 2.7 GB/s | | 1 GB/s (C-PERF-007): met |
| scan, warm | same | 3.3 GB/s | | |
| batching queue | 2M rows, max_items 32 / 256 | 13.9 / 23.7M rows/s | | 1M rows/s (C-PERF-010): met |
| catalog commit sequence, SQLite | 10 committers | 1813 commits/s, ack p99 10.2 ms | | 200/s, p99 50 ms (C-PERF-006): met on SQLite; Postgres not measured |
| per-row overhead, test mode | 100k rows, identity, unbatched / batch=256 | 9.5 / 8.9 µs CPU per row | | 200 / 20 µs (C-PERF-004): met in test mode; local cluster not measured |
| first row reaches training, test mode | 5 stages, 10k source rows | 0.029 s | | 1 s (C-PERF-008): met in test mode |
| all-hit rerun, test mode | 1M rows, 5 batched ops | 2.1 s | 1.8 s | 10 s (C-PERF-009, asks local cluster): met in test mode |
| first run of the same pipeline | 100k / 300k / 1M rows, 5 ops | 12.3 s / 50.5 s / 409 s | 7.4 s / 21.8 s / 70.3 s | none: linear after, 14–15 µs per cell |

The `edge` and `reorder` rows above were measured with fixed 64 MB bounds per edge and per
reorder buffer. Both benches now run on a 64 MB node budget (`fg_core::Budget`); they were
not re-run.

Slow first row (`tests/test_streaming.py::test_a_slow_first_row_holds_back_delivery_but_not_memory`,
C-EXEC-018): on a node with `--memory 1GB`, row 0 blocks until 400k and then 800k later
rows of 2 KB are done (0.8 and 1.6 GB held back). The test asserts that the node's peak
RSS (VmHWM) grows by less than a quarter of the 0.8 GB more rows held back; the measured
values are not recorded here.

Stored filter views (`benches/benches/views.rs`, release, warm page cache only, 1M input
rows of 256 B in 10 appends; each materialized view written in one commit). Both readers
return every column; references read through `fg_store::tables::read_refs`. Mrows/s of view
rows (the machine was shared with other builds; p99 is lower):

| View rows | Runs | Materialized | References |
| --- | --- | --- | --- |
| 10% contiguous | 2 | 2.67 | 6.81 |
| 50% contiguous | 10 | 9.75 | 15.25 |
| 90% contiguous | 18 | 6.81 | 6.86 |
| 50% in runs of 512 | 983 | 8.43 | 3.46 |
| 50% in runs of 1024 | 497 | 8.37 | 5.91 |
| 50% in runs of 4096 | 133 | 5.26 | 5.63 |
| 50% in runs of 16384 | 49 | 8.19 | 10.39 |
| 10% spread | 99,994 | 7.41 | 0.012 |
| 50% spread | 280,312 | 8.01 | 0.022 |
| 90% spread | 100,028 | 9.90 | 0.122 |

- References read at least as fast as materialized rows from runs of 4096 rows on average;
  runs of 1024 are 1.4x slower and runs of 512 2.4x. The view stage keeps a view as
  references from 4096 (`MIN_RUN_ROWS`) and materializes it below.
- Spread rows cost one fragment read each, hundreds of times slower: such views are
  always materialized.
- Cold reads were not measured.

Transport bench (`benches/benches/transport.rs`, two ends of one Unix socket in one
process, the receiver decoding every body; same machine as above). "After" ran with other
builds on the machine (load average 10–15):

| Bench | Input | Before | After | Target (checklist) |
| --- | --- | --- | --- | --- |
| shared-memory arena | 8 MB batches | 16.0 GB/s | 41.7 GB/s | 5 GB/s (C-PERF-003): met |
| shared-memory arena | 64 MB batches | 1.85 GB/s | 7.41 GB/s (p99 low 5.15) | 5 GB/s: met |
| Unix socket | 8 MB / 64 MB batches | 0.91 / 0.34 GB/s | 0.82 / 0.33 GB/s | shared memory ≥ 5x: met (51x / 22x) |
| shared-memory arena | 1-row batches, 64 in flight | 206k msg/s | 168k msg/s (Unix socket: 199k) | 200k msg/s: missed in this loaded run; met in the rerun below |
| shared-memory arena | 1-row round trip | p50 15 µs, p99 29 µs | p50 17 µs, p99 36 µs | p50 ≤ 30 µs: met |
| wire bytes of a per-row `Batch` | 1 Float64 column of a 10-column table | 20.3 B/row | 8.13 B/row (1.02x the column) | ≤ 1.2x the column: met |

Rerun of the same release build (`cargo bench -p fg-benches --bench transport`), two runs
with load average 2.1–2.5:

| Bench | Input | Run 1 | Run 2 | Target |
| --- | --- | --- | --- | --- |
| shared-memory arena | 1-row batches, 64 in flight | median 222k msg/s, p99 low 181k | median 228k msg/s, p99 low 174k | 200k msg/s: met (median) |
| Unix socket | 1-row batches, 64 in flight | median 229k msg/s | median 272k msg/s | none |
| shared-memory arena | 1-row round trip | p50 15.6 µs, p99 30 µs | p50 15.7 µs, p99 33 µs | p50 ≤ 30 µs: met |
| shared-memory arena | 8 / 64 MB batches | 42.2 / 7.04 GB/s | not rerun | 5 GB/s: met |
| shared-memory arena | 8 / 64 MB private batches | 1.00 byte copied per payload byte | not rerun | one copy (into the arena) |

Tensor hand-off between workers through the node (`benches/benches/handoff.rs`: worker A
sends a float32 batch to the node, which forwards it to worker B; three connections over
Unix sockets in one process; `FG_BENCH_MB=512`, other builds running, load 10–13). There was
no hand-off by reference before: the node re-encoded every body it forwarded, as the
`unix` row still does (the kernel copies at each hop).

| A's tensor | Rows | Forwarded batch latency, p50 / p99 | Payload | Bytes copied per payload byte |
| --- | --- | --- | --- | --- |
| already in shared memory | 1 MB | 0.059 / 0.97 ms | 15 GB/s | 0 |
| already in shared memory | 64 MB | 0.050 / 0.25 ms | (size-independent: only names move) | 0 |
| private | 1 MB | 0.081 / 0.53 ms | 10.3 GB/s | 1 (A's copy into its arena) |
| private | 64 MB | 9.9 / 47 ms | 6.6 GB/s | 1 |
| Unix socket, no shared memory | 1 MB | 1.2 / 4.3 ms | 0.84 GB/s | kernel copies, every hop |
| Unix socket, no shared memory | 64 MB | 426 / 471 ms | 0.16 GB/s | kernel copies, every hop |

End to end on a local cluster (`benches/tensor_handoff.py`; `make` → `keep` (returns its
input) → `total`, stored columns). Bytes are each process's Result bodies in shared memory,
from `WorkerLink.body_bytes`; Unix-socket bodies are Arrow IPC, which the counter does not
count. Rows stream through the stages in batches, so a reader starts on the first rows
before the producer returns the last. A row's hop is from the producer's return of that
row to the reader's entry with it: the rest of its batch, the Result, the node's commit
hand-off, cell keys over the tensor, probe and the next `Batch`. The table gives the median
hop over the rows, median of 3 runs (load average 1.1–7.1, other agents compiling):

| Rows | Producer | make → keep | keep → total | `make` copied / named | `keep` copied / named |
| --- | --- | --- | --- | --- | --- |
| 64 × 1 MB | memmap of `/dev/shm` | 60 ms | 43 ms | 0 / 1.0 | 0 / 1.0 |
| 64 × 1 MB | private | 81 ms | 61 ms | 1.0 / 0 | 0 / 1.0 |
| 64 × 1 MB | private, Unix sockets | 117 ms | 83 ms | (socket) | (socket) |
| 3 × 64 MB | memmap of `/dev/shm` | 219 ms | 212 ms | 0 / 1.0 | 0 / 1.0 |
| 3 × 64 MB | private | 205 ms | 177 ms | 1.0 / 0 (0.67 in 2 of 3 runs) | 0 / 1.0 |
| 3 × 64 MB | private, Unix sockets | 478 ms | 489 ms | (socket) | (socket) |

The readers' inputs map the producer's memory (`/dev/shm/fg-bench-…` or the producer's
arena), so the node copied nothing. The cluster runs the `dev` build of the extension and
the `fg` binary. The rest of each hop is the node's work on a stored tensor column in the
stage, not the hand-off: cell keys over each tensor, and the cells to commit. Commits run
beside the stage and do not delay the next hop.

The same 3 × 64 MB memmap row with a release `fg` (median of 3 runs each, interleaved, load
average 3.6; the hop from the producer's last return to the reader's first entry, all 3 rows
in one stage batch). "Before" takes the committed cells with `take` and widens f32 elements 1024 at
a time on one thread; "after" slices the column when the cells are consecutive rows and
widens up to 4 MB at a time, hashing it on all cores (same keys):

| Build | make → keep | keep → total | cell keys of 192 MB (`keep`) | rest of `keep`'s stage |
| --- | --- | --- | --- | --- |
| before | 395 ms | 419 ms | 226 ms | 165 ms |
| after | 58 ms | 62 ms | 40 ms | 2 ms |

The design's per-row figure: 55 CPU-hours per 1B rows is 55 × 3600 s / 10⁹ = 198 µs of
CPU per row (design §7 "Scale check").

## Per-row cost of a Python op

`row_cost.py` (test mode) and `row_cost_cluster.py` (`fg server` + `fg node`, the op on a
process worker over shared memory) run an identity 1→1 op over one column and split the
process CPU per row. Both ran with a release build of the extension (`maturin develop
--release`) and of `fg`; a first run of another column commits the source table, so its
write is not counted. Figures are µs of CPU per row, "before → after" for commit `514a586`
→ the commit that added this section.

Test mode, 50k rows. *conversion* is `decode_batch` + `encode`; *bookkeeping* is the rest
of the worker's `call_rows` (argument dicts, retry wrapper, log capture); *runtime* is
everything outside `call_rows`: Rust stages, cell keys, probe, commits and the hand-off
into Python. The user function itself costs 0.03 µs per row unbatched, 0.01 batched.

| column | batch | total | conversion | bookkeeping | runtime |
| --- | --- | --- | --- | --- | --- |
| int | 1 | 3.71 → 2.56 | 0.50 → 0.11 | 1.39 → 0.69 | 1.80 → 1.73 |
| int | 1024 | 2.20 → 1.94 | 0.42 → 0.11 | 0.08 → 0.08 | 1.71 → 1.74 |
| str | 1 | 3.82 → 2.74 | 0.50 → 0.12 | 1.31 → 0.72 | 1.99 → 1.87 |
| str 1 KB | 1024 | 26.8 → 26.2 | 1.32 → 1.25 | 0.14 → 0.14 | 25.4 → 24.8 |
| dataclass (int, float) | 1 | 12.2 → 3.94 | 7.58 → 1.22 | 1.65 → 0.78 | 2.91 → 1.91 |
| dataclass (int, float) | 1024 | 10.3 → 3.33 | 7.49 → 1.20 | 0.17 → 0.12 | 2.62 → 2.01 |
| `Path` (tiny files) | 1 | 36.6 → 20.4 | 19.0 → 15.3 | 1.68 → 0.95 | 15.9 → 4.04 |
| `Path` (tiny files) | 1024 | 53.3 → 13.3 | 20.2 → 9.01 | 0.25 → 0.23 | 32.9 → 4.04 |

The 1 KB string and `Path` rows vary by up to ±30% between runs on this machine (other
builds ran meanwhile); the other rows by under ±10%.

Local cluster, 200k rows, workers without py-spy. The client and the coordinator spend
under 0.1 µs per row. The split of the worker's CPU comes from a second run with workers
under `py-spy record` (500 Hz), in the "after" code: for ints unbatched, 0.91 of the worker's
1.05 µs is bookkeeping and the FGP link; batched, 0.25 of 0.45 is encoding.

| column | batch | node runtime | worker |
| --- | --- | --- | --- |
| int | 1 | 3.95 → 3.50 | 1.90 → 0.95 |
| int | 1024 | 3.55 → 3.50 | 0.65 → 0.35 |
| str | 1 | 3.70 → 3.70 | 1.85 → 0.90 |
| str | 1024 | 3.75 → 3.80 | 0.70 → 0.35 |
| record (int, float) | 1 | 3.80 → 3.75 | 6.60 → 1.35 |
| record (int, float) | 1024 | 4.00 → 3.75 | 5.40 → 0.90 |

The bench's dataclass is defined in `__main__`, which a process worker cannot import, so on
the cluster the worker receives and returns dicts: that row measures dict records.

What changed the worker's share:
- **Encoding** skips per-value kind inference for columns whose values all have one exact
  primitive type, for dataclass columns whose fields each do, and for dicts that all have
  the same keys; anything else (NumPy values, mixed types, nested values) takes the general
  path. The Arrow bytes are the same either way (`tests/test_tables.py`).
- **Decoding** rebuilds dataclasses with their field metadata and class looked up once per
  column, not once per value.
- **Unbatched calls** build each row's arguments by zipping the columns into the constants,
  and make the first attempt directly; retries and `timeout=` keep the general wrapper.
- **Blob files** a worker was handed are remembered: reading the hash again skips the node
  runtime, and a returned file that is unchanged (same size and mtime) keeps its hash
  without being hashed and stored again. That is the `Path` runtime drop above.

What the split shows is left:
- **The node runtime is the largest share**: about 3.5 µs per row on the cluster and
  1.6–2.0 µs in test mode, for any column type, unbatched or batched.
- **Wide outputs cost the runtime most.** With a 1 KB string in and an int out, the runtime
  is 2.9 µs per row (1.6 µs of it is the all-hit probe and keying of the 1 KB input); with
  the same 1 KB string out, 24–28 µs. The difference was the commit of the output cell into
  the table and the op cache; "Cell writes and commit logs" below has what that cost
  after op cache entries became references and cell writes stopped joining.
- **`Path` values** still cost 9–15 µs of conversion per row for tiny files: each new
  hash is one call into the node runtime and a `stat`.

## Cell writes and commit logs

What a computed cell costs to commit, in test mode and on a local cluster. Two changes:
- **Op cache entries reference committed cells** instead of holding a second copy of the
  value. A 20k-row column of 1 KB strings: table 6.9 MB, op cache 1.4 MB.
- **Cell writes replace each touched fragment's column file whole** (one Lance
  `DataReplacement`), reading the fragment's stored values only when some of its rows
  get no new cell. They no longer go through Lance's `update_columns`, a hash join of the
  cells against every row of the fragment (`HashJoiner` was 8–10% of a perf profile of
  the int rows). **Built commit logs keep only their footer**, and log entries are read
  without a copy.

`row_cost.py`, test mode, 50k rows, µs of CPU per row, before → after the second change
(both with the first). Load average 1.3–3 during both runs:

| column | batch | total | runtime |
| --- | --- | --- | --- |
| int | 1 | 2.49 → 2.27 | 1.70 → 1.46 |
| int | 1024 | 2.03 → 1.66 | 1.83 → 1.47 |
| str | 1024 | 2.34 → 1.69 | 2.11 → 1.51 |
| str 1 KB | 1 | 18.7 → 15.3 | 17.1 → 14.1 |
| str 1 KB | 1024 | 13.4 → 10.5 | 12.5 → 9.98 |
| struct | 1024 | 3.52 → 2.84 | 2.10 → 1.66 |
| `Path` (tiny files) | 1024 | 13.5 → 11.8 | 4.11 → 2.50 |

`row_cost_cluster.py`, 200k rows, workers without py-spy, after only: node runtime
2.60–2.75 µs per row for every column (3.50–3.80 in the table above, measured on an older
commit). The coordinator spends 1.2–1.5 µs per row: since commits go through per-machine
commit logs, it builds every log into Lance. This change has no before figure for it.

`wide_cluster.py`, one 1→1 hop over 3 rows of 64 MB on a local cluster (the op returns its
input), three runs:

| | before | after |
| --- | --- | --- |
| hop, job submitted to finished | 3.0–3.6 s | 2.6–3.0 s |
| coordinator: build the hop's log into Lance | 1.0–1.3 s | 0.59–0.73 s |
| of it: read the log back | 265 ms | 90 ms |
| logs left in the store | 384 MB | 0 MB (footers only) |
| `cache:hop` | 0 MB | 0 MB |

Where the 2.6 s of an "after" hop goes (`FG_BENCH_PHASES=1 FG_LOG=warn,fg_coordinator=debug`, ms
from submission, the median run):
- 0–650: from submission to the first worker call (planning, lease, reading the 192 MB
  input, handing it to the worker).
- 650–1420: the worker call, 3 rows in and out.
- 1420–1570: the output cells reach the node's commit log, which closes when the stage
  ends (no commit-interval wait).
- 1570–1920: the log is encoded and written (one 192 MB PUT) and the coordinator called.
- 1920–2520: the coordinator builds it, 0.5 s of it writing the 192 MB column file.
- 2520–2570: the logs of the cache entries and the system records, and the job's end.

## Two-phase writes

On a cluster, node runtimes write appends and cells as Lance files and their commit logs
carry the Lance transactions; the coordinator commits manifests
(`docs/features/partitions.md`). Release builds, before (`03466c1`) → after, on the same
machine:

| | before | after |
| --- | --- | --- |
| `row_cost_cluster.py`, coordinator CPU per row | 1.15–1.30 µs | 0.25–0.30 µs |
| `row_cost_cluster.py`, node runtime CPU per row | 2.50–2.75 µs | 3.50–4.55 µs |
| `wide_cluster.py 3 64`, coordinator log build | 0.59–0.84 s | 0.06–0.32 s |
| `wide_cluster.py 3 64`, hop | 2.2–2.7 s | 2.7–3.2 s |

- The coordinator's per-row work moves to the node runtimes, which scale with machines.
- The node runtime does more than the coordinator saved; where the extra 0.4–0.9 µs per row
  goes was not measured.
- The hop is not faster: the node runtime writes the 192 MB column file (about 1 s of the
  hop) instead of the coordinator. Three runs each, with other builds on the machine.

## What changed the numbers

- **First runs** grew with the square of their rows: a job probed its op caches while it
  appended to them, so every probe scanned the cache's unindexed tail. A job now probes
  each op cache as it was when the job first opened it, with the key index brought up to
  date then (`fg_store::cache::OpCache::open`).
- **Probe.** Cell, recipe and row-hash keys are stored as 16-byte binary
  (`FixedSizeBinary(16)`, the first 16 bytes of the 32-byte hash), not 64-character hex. Keying encodes each row into one reused buffer with argument types
  resolved once per column, then takes one keyed BLAKE3 hash; the bytes hashed are the same.
  The probe compares keys alone: a recipe is its call's key base, which every cell key is
  hashed under, so a key match implies the recipe.
- **Upserts and cell writes** found rows through an `IN` filter of the commit's ids, which
  spent most of the commit planning and optimizing an expression of up to 1M literals. They
  now search the `_id` index directly and scan only the fragments it does not cover yet.
  Rows a table stage reads from storage carry their Lance row address, so their cells are
  written with no lookup at all.
- **GC** compacted with Lance's 1M-row fragment target, which rewrote whole tables in memory
  and merged the 64k-row fragments cell writes rely on. It now compacts to the table's own
  fragment size. Referenced and erasable blob hashes go to external sorted key sets
  (`fg_store::cache::KeySet`): 2M keys (64 MB) each in memory, sorted runs on disk past that,
  one merge to find what to erase, and the blob listing is streamed. Peak memory measured
  118 MB at 1M blobs and 247 MB at 10M (15 B per blob); the two in-memory sets are capped
  at 64 MB each, so growth past 10M should come only from merge buffers (unmeasured).
- **Shared-memory bodies** were Arrow IPC streams, which Arrow's writer first builds in a
  growing `Vec` (a second copy and fresh pages per 64 MB batch). A body is now the
  batch's ArrayData tree with each buffer copied once straight into the arena region
  (`crates/protocol/src/transport/buffers.rs`).
- **Wire bytes.** A per-row `Batch` no longer carries the rows' `_id`s: the node matches
  results by position (a fused graph's router still gets them).
- **Reorder buffer.** Table stages run `inflight_batches` batches at once and hand them
  to per-row readers as they finish; ordered readers (streaming calls) get them through a
  buffer that keeps 64 MB (`Config::reorder_bytes`) and spills the rest to a local file.

## Blob packs

`cargo bench -p fg-benches --bench blobs`, release build, local NVMe store dir, one run
each; other worktrees' builds shared the machine. Before: one file per blob,
`store/blobs/<hash>` (commit `e2d2474`). After: `store/blobs.lance`, one fragment per
`settle`.

| | before | after |
| --- | --- | --- |
| 1 KB puts, each durable (`put_bytes`) | 32 305 blobs/s (10 000) | 117 blobs/s (1 000) |
| 10 000 × 1 KB, one commit | 0.46 s, 21 862 blobs/s | 0.52 s, 19 197 blobs/s |
| store files after those 10 000 | 10 001 | 9 |
| 100 × 64 MB, one commit | 4.2 s, 1 591 MB/s | 18.5 s, 363 MB/s |
| read one 1 KB blob into a fresh disk cache | median 0.150 ms, max 0.18 ms | median 2.1 ms, max 49 ms |

What the numbers show:
- On a local dir, "before" stores a blob as a hard link and reads it in place, so it
  copies nothing. "After" copies every byte into a Lance data file and reads it back by
  hash lookup plus a ranged read. Object-store figures (one PUT per blob before, two per
  commit after: the data file and its `.blob` file) are not measured.
- A durable put of a single blob is one Lance commit: 8.6 ms each at 1 000 blobs, and it
  grows with the number of packs: 10 000 one-blob packs took 2 321 s, about 0.4 s each at
  the end (measured before unindexed packs got a delta index every 32 packs; the 1 000-put
  row is with it). Call results take this path, once per call.
- Large blobs pay a copy: 363 MB/s against 1.3 GB/s for the disk.
- The read row opens a fresh `Store` per read: it measures opening `blobs.lance`, the hash
  lookup and the ranged read. The 49 ms maximum is a dataset open, not a warm node's read.
- Since these figures, a settle reads each file once, straight into the Arrow value
  buffer (one copy fewer), and no blob is written inline: every payload goes to the pack's
  `.blob` file, so a hash lookup reading a data file reads no payload bytes. The table is
  not re-measured.

`FG_BENCH_PHASES=packs FG_BENCH_PACKS=1000 cargo bench --profile dev -p fg-benches --bench
blobs` (dev build, one run, other builds on the machine): the median cost of committing
one 1 KB blob in each quarter of 1 000 commits.

| commits so far | 250 | 500 | 750 | 1 000 |
| --- | --- | --- | --- | --- |
| no gc | 14.3 ms | 12.5 ms | 17.8 ms | 22.3 ms |
| `fg gc` merging small packs every 250 commits | 6.2 ms | 7.0 ms | 17.4 ms | 7.7 ms |


## Scale-out on one machine

`benches/scale_out.py <rows> [nodes]`, dev build: `fg server` and 1 or 3 `fg node`
processes on this machine over TCP+TLS, one local store. Not a multi-machine measurement;
10–100 machines and 100M–1B rows are unmeasured. Other builds shared the machine, and
repeated runs differ by up to 1.6x (6.1 s and 9.5 s for the same 3-node job).

200k parents, 400k children (`d` on the parents, the 1→N `parts`, `p1` on the children):

| Measure | Before (`b1f4830`) | After, 1 node | After, 3 nodes |
| --- | --- | --- | --- |
| `p.run(parts, parts.p1)` alone | 7.6 s / 49 s (1 / 3 nodes) | 3.9 s | 3.1–3.3 s |
| Per-row job: `d`, `parts`, `p1` | not measured | 4.6 s | 6.1–9.5 s |
| All-hit rerun of the per-row job | not measured | 9.8 s | 8.3–12.7 s |
| Coordinator / node peak RSS | | 609 MB / 449 MB | 500–512 MB / 267–367 MB |
| Catalog rows | | 11 versions, 10 logs | 19–22 versions, 20–21 logs, 6 leases |
| Commit logs per node per second | | 0.64 | 0.30–0.43 |
| `kill -9` of 1 of 3 nodes a third into the job | | | 10.1 s and 15.6 s, no duplicates |

What changed the numbers:
- Rows a job upserts into a table that had no version when the job was planned are
  appended, unless some of the job's work was handed out twice (a re-lease, a moved or
  requeued partition lease). Upserts had searched an `_id` index whose newest rows were
  not folded in yet: 195 µs per row on 3 nodes.
- Cells of rows written in the same log join those rows before anything is written.
- One partition lease per node runtime: every lease scans the input table and adds commits.
- All-hit reruns: a 1→N stage passes stored children on with their stored cells, and finds
  them through the `_id` index. Before, a rerun copied every cell of the children's columns
  from the op cache again and scanned the child table once per 1000 children. 200k
  parents on 1 node: rerun 5.1 s against 8.0 s for the first run (14.6 s before).

Not reached: 3 nodes are slower than 1 on the full per-row job. Each node writes the cells
of `d` into every fragment of `nums` (hash partitions cut across fragments), so a fragment
gets one column patch per node instead of one. The coordinator still writes every row
(the logs carry rows, not pre-written fragments).

## Simulated machines

`benches/cluster_sim.py [rows] [machines]`, dev build: `fg server`, Postgres and moto S3
plus 1, 2 or 4 `fg node` machines, each in its own network, mount and UTS namespace with
its own cores, over links of 0.5 ms RTT and 10 Gbit (`docs/features/partitions.md`,
"Simulating machines"). The op burns 1 ms of CPU per row; 20 000 rows. Machine:
AMD EPYC 4244P 6-Core Processor, 6 cores, Python 3.12.13. The coordinator, the store
and the client share core 0; machines get cores 1–4. Other agents' builds shared the
machine; the load column is the 1-minute load average. The first three rows come from an
earlier run of the same op and links (load 4.8 at its start), the last three from
`cluster_sim.py` as committed.

| Machines | Wall | Speedup | Coordinator CPU per row | Coordinator peak RSS | Store requests/s | Node bytes per row | Load |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 29.3 s | 1.00 | 35 µs | 130 MB | 23 | 292 | 4.8 |
| 2 | 13.9 s | 2.11 | 42 µs | 130 MB | 61 | 336 | 4.8 |
| 4 | 12.5 s | 2.34 | 48 µs | 126 MB | 79 | 620 | 4.8 |
| 1 | 50.3 s | 1.00 | 46 µs | 116 MB | 15 | 290 | 13.4 |
| 2 | 25.4 s | 1.98 | 66 µs | 116 MB | 44 | 402 | 12.8 |
| 4 | 23.3 s | 2.16 | 101 µs | 91 MB | 72 | 659 | 19.6 |

- One machine runs the job whole; two or more split it into one partition lease each.
- 4 machines are not 2x faster than 2. Unexplained; each run is one sample on a loaded
  machine, so this is not a measurement of the limit.
- Coordinator peak RSS stays at 90–130 MB, with 2 000 and 20 000 rows alike (119–122 MB
  for 2 000 rows in a smaller run), as it holds no per-row state. Its CPU per row grows
  with machines: commit logs (one per node per 2 s interval here) are built into Lance by
  the coordinator.
- Node bytes per row count every byte through the machines' links: commit logs, reads of
  the input from S3, and control messages. Bytes between the coordinator and the store
  are not counted.
- 8 machines and other latencies are not reported: 6 cores cannot give 8 machines a core
  each.

### 6 × 1 vCPU containers

`benches/cluster_docker.py`, dev build at `2124b7a`: each machine is a rootless Docker
container with `--cpus=1 --memory=1500m`, its own disk volume, `/dev/shm`, host name and
address, running `fg node --memory 1GB` with workers at `memory="256MB"`. The coordinator,
Postgres and moto S3 are containers too, without a CPU limit; all share the host's 6
cores (AMD EPYC 4244P), and so do other agents' builds. A 1 ms CPU op over 30 000 rows,
each point run 3 times (median in bold):

| Machines | Wall (s) | Rows/s | Speedup | Coordinator CPU per row | Coordinator memory peak | Store requests/s | Commit logs/s | Load (1 min) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 32.5, **32.7**, 32.7 | **919** | 1.00 | 29 µs | 31–34 MB | 56 | 1.3 | 1.4–1.9 |
| 2 | 16.8, **19.0**, 19.0 | **1 583** | 1.72 | 18 µs | 28–36 MB | 60 | 1.3 | 2.1–2.7 |
| 3 | 12.2, **12.4**, 12.4 | **2 425** | 2.64 | 21 µs | 31–34 MB | 120 | 2.9 | 2.8–3.0 |
| 6 | 11.9, **12.0**, 12.7 | **2 499** | 2.72 | 33 µs | 36–39 MB | 215 | 5.1 | 3.1–3.8 |

- From 1 to 3 machines the wall time fits `2.1 s + rows / (N × 985 rows/s)`: a fixed
  2.1 s per job (planning, leases, the last 2 s commit interval) plus one machine's rate.
  At 6 machines that predicts 7.2 s; 12 s was measured. Six 1-vCPU machines plus the
  coordinator, Postgres, moto and the client exceed the host's 6 cores, so the 6-machine
  point is limited by this host, not measured for Fieldgraph.
- Coordinator memory stays at 28–39 MB from 1 to 6 machines (no per-row state); the
  container's `memory.peak` includes its page cache.

Failure and placement runs on the same 6 containers (`cluster_docker.py by|ddp|kill`):
- `by=` dedup, 1 200 rows over 60 keys, worker count 6: every machine ran buckets, and
  `firsts` equals the same job in test mode (load 2.8).
- DDP with 6 ranks, one per machine: gloo `all_reduce` of the ranks gives 15 on every
  rank, and rank 0's yield is the call's (load 2.2).
- `docker kill` of 2 of 6 machines during a 6 000-row job (10 ms per row): 6 000 rows, 6 000
  distinct, all correct, in 23.5 s (load 2.1).

Streaming across machines (`cluster_docker.py xstream`, dev build at `56c1707`, host load
7–9 from other agents): a 1→1 op (5 ms per row) on 3 machines streaming 3 000 rows into an
N→M consumer on a 4th, two runs each:
- Plain: first row at the consumer 0.32 and 0.45 s after `p.run`; 3 000 rows in 8.0 and
  9.6 s (375 and 314 rows/s); the consumer read every row once, in table order; `out`
  equals the same job in test mode; the job ran as 3 partition leases.
- `docker kill` of a producer mid-job: first row 0.42 and 0.39 s; 12.4 and 13.1 s; no row
  missing or twice at the consumer, `out` equals test mode.
- Not measured: the same job before this change (it ran whole on one node), and 1→6
  containers.

Uploads through node runtimes (`cluster_docker.py ingest`, same build): 3 clients at once,
each 60 files of 1 MiB, two runs each: 43.4 and 44.5 MiB/s through 1 machine, 43.1 and
51.3 MiB/s through 3. Three data nodes do not raise it here: one moto process and one disk
take every container's writes, on a host at load 9. The same through the coordinator (the
code before this change) was not measured.

What the coordinator spends its CPU on (`perf record` of `fg server` during the
3-machine run, debug build, 818 samples): 21% parsing PEM certificates
(`rustls_pki_types::pem` and `base64`), then copies and compares (`memmove`, `memcmp`,
13%) and allocation. `strace` of the same runs: the CA bundle is read 65 times in a
6 000-row job and 162 times in a 30 000-row job (12 s), with as many `/proc/self/cgroup`
reads and 887 `/etc/hosts` lookups. Each Lance dataset open builds a new S3 client
(`DatasetBuilder` without a shared session; the object-store registry holds its stores
weakly), which loads the CA bundle and resolves the store's host again. That is work per
commit log and dataset open, not per row: it follows the job's duration and the number of
committing nodes. No per-row work showed up in the profile. Per row, the coordinator costs
`(CPU per node-second × nodes × seconds) / rows`, so the µs/row figures above fall for ops
slower than 1 ms.

Release build of `fg server` and `fg node` (`FG_BIN=target/release/fg`, the Python side
still the dev build), same 30 000 rows, 2 runs each: coordinator 22.0 and 21.9 µs/row at 1
machine, 14.9 and 16.3 at 3, 23.1 and 28.0 at 6 (debug: 29, 21, 33), memory peak
27–33 MB, wall times as in debug (32.3 s, 12.0–12.3 s, 12.0–13.0 s; load 2.9–3.7). The
release build saves about a quarter: the cost is in dependencies the dev profile already
optimizes (TLS and S3 client setup per dataset open), not in Fieldgraph's own code. A
per-row figure measured over a longer job is smaller, since this cost follows time and
nodes, not rows.

With one object-store registry per store and its object store held (`fg-store`
`LanceSession`), the release coordinator reads the CA bundle 0 times in the 3-machine job
(162 before). Release, 2 runs each: 15.6 and 15.5 µs/row at 1 machine, 13.0 and 13.9 at 3,
23.5 and 26.2 at 6 (load 4.1–6.8; the second 6-machine run took 15.9 s under that load),
memory peak 28–34 MB. What remains is spread out: allocation and copies lead the profile
(`malloc`/`free` about 11%, `memmove` 5%), and there are still 885 `/etc/hosts` reads and
158 cgroup CPU-quota reads in that job (connections and runtimes made per request; not
traced further). Per node-second the coordinator spends 15, 11 and 8 ms at 1, 3 and 6
machines.

#### Projection to 50 and 100 machines

An extrapolation from 4 points on one 6-core host under load, not a measurement.

- **USL fit** of the medians, `X(N) = λN / (1 + σ(N−1) + κN(N−1))`: λ = 915 rows/s,
  σ = 0.000, κ = 0.0375, RMS error 5.6%. It projects 2 091 rows/s at 10 machines, 492 at
  50 and 246 at 100 (speedup 2.28, 0.54, 0.27). The κ term comes from the 6-machine point,
  which this host limits (above): the fit describes the host, and its 50/100 projection
  is not evidence about Fieldgraph.
- **Coordinator CPU**, from the per-log measurements below (debug, 3 and 6 nodes, appends
  of logs within 100 ms joined). At the default 10 s interval a node writes 0.10–0.14
  logs a second (0.14 by `commit_logs.py 3000`, lease ends included), so 50 machines send
  5–7 logs a second and 100 send 10–14.
  - Measured before joining: 4.4–6.0 ms per log, of which about 3.6 ms are the op cache
    and `fg.calls` appends (1.8 ms each). The rest, 1.5–2.4 ms, does not join.
  - A 100 ms window holds about 1 + rate × 0.1 logs: about 1.6 at 50 machines and 2–2.4
    at 100 (2.95 measured at 15 logs/s on 3 nodes). The gain does not grow with the
    machine count beyond that.
  - That gives about 3.3–4.2 ms per log at 100 machines (12 logs/s): 4–5% of one core;
    and 3.8–4.6 ms at 50 machines (6 logs/s): 2.3–2.8%.
  - CPU per log stayed flat over 520 logs within one window's noise; beyond that it is
    not measured. Compaction rewrites every fragment below 65 536 rows each time, so its
    cost grows until the fragments reach that size.
  - The per-row figures above (18–33 µs) come from a 2 s interval and an older build; they
    do not project a 10 s interval.
- **Coordinator PUTs**: 8.4 per log (`commit_logs.py 3000`, debug, 3 nodes: 134 PUTs for
  16 logs in 37.7 s). Per log: the sealed log; per op cache and `fg.calls` a data file, a
  `_transactions` and a `_versions` file; per project table a `_transactions` and a
  `_versions` file. A compaction every 64 commits per table adds a data file and a commit
  (none in that 38 s job). That was 42–59 coordinator PUTs a second at 50 machines and
  84–118 at 100. With appends of logs within 100 ms joined, the op cache and `fg.calls`
  PUTs (6 of the 8.4) are shared by the 1.6–2.4 logs of a window: an estimate, not
  measured, of 5–6 PUTs per log, 30–42 a second at 50 machines and 50–84 at 100.
- **Commits and catalog writes**: 0.85 commit logs per node per second at a 2 s commit
  interval (5.1/s at 6). At the default 10 s interval that is about 0.2 per node per
  second: 10/s at 50 machines and 20/s at 100. Each log is one Postgres insert into
  `logs` plus one version per table it commits (0.3 versions per node per second here).
- **Coordinator memory** does not grow with rows or machines over 1–6 (28–39 MB); leases
  and logs are catalog rows, not memory.
- **Object store**: 36 requests/s per machine at a 2 s interval (215/s at 6): 1 800
  requests/s at 50 machines and 3 600 at 100, if it stays linear. Bytes were not
  measured in this run.
- **First to saturate**: the coordinator's single core, through the growth of its CPU
  per log over a job (about 33 min at 100 machines, debug), not the log rate (7–11% of a
  core at 100 machines on fresh tables) ([below](#coordinator-cpu-per-commit)).

## Network bytes per audio hour

`benches/audio_network.py` (C-SCALE-017): simulated machines (`cluster_sim.py`, 0.5 ms
links, moto S3 on its own machine), debug `fg`, commit `4fa5cfe`, load 6–7. A synthetic
pipeline over 10 s clips of 16 kHz 16-bit mono PCM (320 kB, incompressible): `record`
writes each clip as a blob, `asr` and `mos` each read it. Bytes are counted at the switch;
"switch" counts each byte once, "nodes" and "store" are what each sent plus received (a
node-to-store byte is in both). x: over the audio's own 115.2 MB per hour.

| Audio | Machines | Wall | Switch, MB per audio hour (x) | Nodes | Store | Coordinator |
| --- | --- | --- | --- | --- | --- | --- |
| 1 h | 1 | 2.4 s | 116.6 (1.01) | 116.2 | 116.5 | 0.5 |
| 1 h | 4 | 9.3 s | 134.4 (1.17) | 128.8 | 134.0 | 6.1 |
| 2 h | 1 | 3.5 s | 116.3 (1.01) | 116.0 | 116.2 | 0.3 |
| 2 h | 2 | 5.9 s | 120.3 (1.04) | 119.3 | 120.2 | 1.2 |
| 2 h | 4 | 9.5 s | 127.2 (1.10) | 124.4 | 127.0 | 3.1 |

- Each clip crosses the network about once: its upload into `blobs.lance`. `asr` and
  `mos` read it from the disk cache of the machine that wrote it.
- The 1–17% above the audio's bytes are commit logs, manifests, leases and control
  messages; they grow with machines (and job length), not with clips.
- Not measured: real audio, ops whose worker runs on another machine than the one that
  recorded the clip, and more than 4 machines.

## Coordinator CPU per commit

`benches/coordinator_cpu.py 1,3,6 20` (`fg server` and N `fg node` over TCP+TLS; an async
per-row op over partition leases; the coordinator's utime + stime from `/proc` over a
20 s window, minus its idle CPU with the same nodes connected). Debug `fg` build, other
builds running (load 5–6):

| Nodes | Commits/s (measured) | Coordinator, % of one core | Idle | CPU per commit |
| --- | --- | --- | --- | --- |
| 1 | 5.5 | 6.55% | 0.05% | 11.7 ms |
| 3 | 9.9 | 9.65% | 0.05% | 9.7 ms |
| 6 | 8.4 | 12.3% | 0.10% | 14.6 ms |

- The debug build misses the 5%-of-a-core target at 10 commits/s (C-PERF-006).
- With cache entries and `fg.calls` records riding in the logs as rows (`8b34682`), the
  coordinator writes their data files too: 3 nodes, load about 1, 6.40% of a core and
  6.38 ms per commit at `e7ddd59` (one run), 8.00% / 8.10% and 8.03 / 8.13 ms at
  `6a80969` (two runs). Each log cost one commit per table it writes.
- The coordinator compacting op caches and `fg.*` tables every 64 commits of rows to each,
  and appending their rows with one dataset open instead of three (`fg.*`) or two (op
  caches): 3 nodes 8.70% / 8.85%
  of a core and 8.69 / 8.84 ms per commit before (`b4ebe34`, two runs), 7.15% and 7.22 ms
  after; 6 nodes 9.05% and 9.00 ms before, 7.85% and 7.79 ms after (one run each, load
  1–2). Still above the 5% target.
- Where a log's build spends its time (temporary timing spans, 3 nodes, wall time per log,
  tables built in parallel): about 2.5 ms for each of the op cache and `fg.calls` appends,
  2 ms for the project table's prepared cells, 1 ms for the catalog's commit record, 0.8 ms
  for the `logs` row, 0.5 ms for the footer, entries and seal. `perf record` gave no usable
  call stacks (DWARF unwinding stops after one or two frames in the dependency dylib); the
  flat profile is spread out: Lance 19%, allocation 11%, tokio 9%, `memmove` 7%, Fieldgraph
  code 6%, Arrow 5%, TLS (ring) 4%, sqlx 4%, serde_json 3%.
- CPU, not wall time, by thread (`/proc/<pid>/task`, 3 nodes): the SQLite workers take
  0.38 ms per commit, the tokio workers the other 6 ms. Leaving out the `fg.calls` append
  (a temporary experiment) took 6.7 ms per commit to 5.0 ms: each append to an op cache
  or `fg.*` table costs about 1.8 ms of CPU, debug, whatever its rows.
- Joining the appends of logs that arrive within 100 ms into one commit per table
  (`coordinator_cpu.py 3 8 6`, `6 8 4`, which print logs/s and CPU per log; one run each,
  load 2–4; "before" is the same code with the joining turned off): 2.95 logs per joined
  commit at 3 nodes (at most one per node).

  | Nodes | Logs/s | Before: % of a core, per log | After: % of a core, per log |
  | --- | --- | --- | --- |
  | 3 | 13–17 | 7.24–9.37%, 4.43–6.00 ms | 4.50–6.37%, 2.96–5.48 ms |
  | 6 | 13–15 | not measured | 4.25–5.25%, 2.88–3.96 ms |

  At 3 nodes about half the windows are under 5%; the target is met at neither node count
  in every window.

Release `fg` (`cargo build --release` with the `lance*` crates at `opt-level = 1`, so that
one rustc fits this host's memory; Fieldgraph and every other crate at full optimization),
load 4–6. "Before" is `69ac56e`. "After" counts the `_id` index's rows from the manifest
(`Tables::maintain_id_index`) instead of Lance's index statistics, which opened the index
and read every fragment's deletion file on each commit (`a384952`); two runs:

| Nodes | Commits/s | Before: % of a core, per commit | After: % of a core, per commit |
| --- | --- | --- | --- |
| 1 | 8.9–9.1 | 4.55%, 5.06 ms | 3.90% / 3.85%, 4.25 / 4.15 ms |
| 3 | 9.9–10.0 | 7.20%, 7.22 ms | 6.60% / 6.35%, 6.52 / 6.22 ms |
| 6 | 9.9 | 7.35%, 7.32 ms | 8.05% / 4.90%, 8.08 / 4.85 ms |

The cost per commit grows with the commits before it. 3 nodes, 8 s windows of one job,
release at `a384952` (before: `69ac56e`), before the coordinator compacted during a job:

| Commits so far | 124 | 283 | 442 | 600 | 679 |
| --- | --- | --- | --- | --- | --- |
| Before, CPU per commit | 6.42 ms | 7.90 ms | 9.26 ms | 10.90 ms | 11.32 ms |
| After, CPU per commit | 4.18 ms | 5.12 ms | 6.00 ms | 7.12 ms | 7.47 ms |

- About 6 µs more per earlier commit (9 µs before). The profile (`perf record`, release)
  is led by copies and allocation (`memmove` 7.6%, mimalloc about 10%), then decoding and
  cloning Lance manifests (`prost` merges, `DataFile` clone and drop): every commit reads
  and writes a manifest that lists each fragment and data file the table has.

The same with the coordinator compacting op caches and `fg.*` tables during the job,
debug (`coordinator_cpu.py 3 8 7`, load about 1; one run each; before is `b4ebe34`):

| Commits before the window | 43 | 123 | 201 | 282 | 360 | 440 | 519 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Before, CPU per commit | 8.00 ms | 8.85 ms | 9.88 ms | 10.26 ms | 11.63 ms | 12.91 ms | 13.29 ms |
| After, CPU per commit | 7.25 ms | 8.59 ms | 7.75 ms | 7.97 ms | 7.97 ms | 8.86 ms | 8.75 ms |
| `8fade07`, rerun (load about 1) | 6.84 ms | 7.47 ms | 6.88 ms | 7.22 ms | 7.34 ms | 8.50 ms | 7.72 ms |
| Stepping to the latest version, run 1 (load 1–2) | 6.00 ms | 7.44 ms | 6.79 ms | 6.54 ms | 6.75 ms | 7.47 ms | 6.71 ms |
| Stepping to the latest version, run 2 (load 3–5) | 6.71 ms | 8.85 ms | 7.75 ms | 7.09 ms | 7.09 ms | 8.61 ms | 6.87 ms |

- About 3 µs more per earlier commit at `efc1a34` (11 µs before, debug); the least-squares
  slope of the `8fade07` rerun is 2.3 µs.
- What grew: `Tables::latest` opened a table in a local directory by listing every
  manifest in its `_versions` (Lance reads the whole directory to find the newest), and
  each op cache, `fg.*` table and project table gains a version per log. A scratch test
  (one process, debug, not in `benches/`) measured an open at 150 µs with 10 versions and
  480 µs with 1 000.
- A table opened before now steps from the version it had: one probe for the next
  manifest, and a manifest read per version since. `fg gc` changes the store's `_gc`
  file before it removes versions; a process that sees it changed lists the versions
  again. The same scratch test: 15–30 µs per open from 10 to 1 000 versions, and an
  append 0.65–0.8 ms instead of 1.2–1.5 ms.
- Slopes after: 1.0 and −0.3 µs per earlier commit, inside the noise of one 8 s window
  (about ±0.8 ms). Means: 7.42 ms before, 6.81 and 7.57 ms after (run 2 under load 3–5).
- A project table's computed cells replace the column's file in each fragment they touch
  (Lance `DataReplacement`), so its manifest does not grow with commits; the files they
  replace stay in the store until `fg gc`.
- The projection to 50 and 100 machines is in "Projection to 50 and 100 machines".
  Release builds after these changes were not measured (no release build in this run).

## Local-cluster first row and rerun

One `fg node`, debug builds (`benches/first_row.py 10000 cluster`,
`benches/rerun.py N cluster`):

| Bench | Commit interval | Median | p99 | Target |
| --- | --- | --- | --- | --- |
| first row, 5 stages, 10 000 source rows | 2 s | 0.528 s | 0.827 s | ≤ 2 s + interval; ≤ 1 s with same-machine uncommitted reads: met |
| first row, same | 10 s | 0.492 s | 0.759 s | met: the first row does not wait for a commit |
| all-hit rerun, 20 000 rows, 5 ops | 2 s | 0.141 s | 0.228 s | (first run 5.66 s) |
| all-hit rerun, 200 000 rows, 5 ops | 2 s | 0.153 s | 0.164 s | (first run 14.75 s, 1 000 000 cells) |
| all-hit rerun, 1 000 000 rows, 5 ops | default (10 s) | 1.182 s | 1.715 s | ≤ 10 s (C-PERF-009): met (first run 73.6 s, 5 000 000 cells; it took over 13 min before `ChangeLog::since` merged edits in linear time) |

## Actor calls

`benches/actor_calls.py 2000`, debug builds, one machine. "direct": a local cluster, the
client calls the node holding the actor. "relayed": one simulated machine
(`benches/cluster_sim.py`), the client outside the fabric reaches the coordinator only, and
its data connection to the node goes through the coordinator's relay (bytes passed on
unread, TLS end to end with the node).

The test-mode rows and the first direct and relayed rows were measured on an idle host when
actors landed (b2edd9c), the relayed one with a relay of actor requests only. At 4994249 a
client outside the fabric cannot upload its code bundle, so relayed mode fails there. The
rows marked "load 8" were measured back to back at 4994249 (direct only) and with the
byte relay, while other agents loaded the host (load average 6 to 9 on 6 cores), so they
compare with each other only.

| Bench | Mode | Median | p99 | Target |
| --- | --- | --- | --- | --- |
| empty call, waiting for each reply | test mode | 0.438 ms | 2.986 ms | |
| empty call, waiting for each reply | direct, localhost | 0.943 ms | 1.980 ms | under 1 ms direct on a LAN (C-ACT-063): not measured on a LAN |
| empty call, waiting for each reply | relayed actor requests, simulated link | 3.997 ms | 18.006 ms | |
| empty call, waiting for each reply | direct, 4994249, load 8 | 1.339 ms | 5.845 ms | |
| empty call, waiting for each reply | direct, byte relay build, load 8 | 1.274 ms | 5.972 ms | |
| empty call, waiting for each reply | relayed connection, simulated link, load 8 | 2.027 ms | 8.162 ms | |
| 2000 queued calls `step(x)` | test mode | 1282 calls/s | 2178 calls/s | |
| 2000 queued calls `step(x)` | direct, localhost | 1190 calls/s | 1548 calls/s | |
| 2000 queued calls `step(x)` | relayed actor requests, simulated link | 750 calls/s | 917 calls/s | |
| 2000 queued calls `step(x)` | direct, 4994249, load 8 | 430 calls/s | 473 calls/s | |
| 2000 queued calls `step(x)` | direct, byte relay build, load 8 | 490 calls/s | 1428 calls/s | |
| 2000 queued calls `step(x)` | relayed connection, simulated link, load 8 | 622 calls/s | 785 calls/s | |

Queued calls gain little over waited ones: the node runs one call at a time, and each call
is one `Read` / `Rows` / `Yield` exchange with the worker. A release build is not measured.

## What a recomputed column stores

`benches/recompute_copies.py 200000`, test mode, debug build: an int64 column `y = op(x)`
over 200 000 rows (1.60 MB of values), run, rerun unchanged, recomputed after a code change,
then `fg gc` with retention 0. MB added per step under `tables/` and `cache/` (the op's
`cache/y.lance`). Before: commit `9d9c832`, keys stored as 32 bytes; after: commit
`2eea5d8`, 16 bytes; run back to back, load average 2.

| Step | Table data | Cache data | Cache `_indices` |
| --- | --- | --- | --- |
| first run | +9.24 → +4.95 | +7.82 → +4.61 | +7.28 → +4.07 |
| unchanged rerun | 0 | 0 | 0 |
| code change | +15.59 → +4.88 | +7.82 → +4.61 | +14.66 → +8.18 |
| total after `fg gc` | 10.59 → 7.38 | 7.82 → 4.61 | 7.33 → 4.09 |

- The table and the cache end with one recipe's data: `fg gc` drops the old column, the
  old recipe's 200 000 cache entries and their keys in the index. `fg gc` (debug build)
  takes 1.9 s (before: 2.0 s).
- The cache holds each cell's 16-byte stored key next to the `_id` of the cell it names,
  so one recomputed int64 column is about 4.6 MB of cache data, not 1.6 MB.
- The cache's key index is about 20 bytes per entry (before: 37). A recompute writes the
  index again over both recipes' entries (8.2 MB for 400 000); the old index file stays
  with the versions that use it until `fg gc`.
- Before the probe fixes: a recompute added 33–51 MB of index, and after `fg gc` the cache
  held 21 MB of data and 38 MB of index. GC chose the entries to drop from the versions
  older than its cutoff after its own compaction had made the only version left newer, so
  it dropped none. The cache also kept an `_id` index nothing probes (4.6 MB), and
  maintaining either index rewrote both.

## What a stored row costs

`benches/storage.py 200000`, test mode, debug build. One op over an N-row table per input
class: `int` (an int64 column), `str` (a 22-character string column), `1→N` (4 children
per parent, 50 000 parents) and `blob` (a file column of 1 KB files, 20 000 rows). Bytes
per output row of the files the latest versions reference: the table's data files and its
`_id` index, the op cache's data and its key index, and the rows of `blobs.lance` (the
payloads are apart: 1 024 bytes per file). Before: commit `9d9c832`, keys stored as 32
bytes; after: commit `2eea5d8`, 16 bytes; run back to back, load average 2.

| Class | Table | `_id` index | Cache | Key index | Blob rows | Total |
| --- | --- | --- | --- | --- | --- | --- |
| int | 52.9 → 36.8 | 10.7 → 10.6 | 39.1 → 23.1 | 36.5 → 20.3 | | 139.2 → 90.9 |
| str | 59.8 → 43.8 | 10.7 | 39.1 → 23.1 | 36.4 → 20.5 | | 146.0 → 98.0 |
| 1→N | 49.1 → 22.3 | 11.0 → 8.4 | 35.7 → 8.9 | 36.5 → 9.7 | | 132.3 → 49.3 |
| blob | 86.9 → 70.9 | 0 | 41.6 → 25.6 | 36.9 → 20.9 | 64.5 | 230.0 → 181.9 |

Time of the first run (write; one sample each), then medians of 5 runs, ms, before → after:

| Class | First run | Full scan (`SELECT *`) | Point read by `_id` | Unchanged rerun |
| --- | --- | --- | --- | --- |
| int | 430 → 390 | 18.2 → 16.6 | 2.8 → 2.9 | 47 → 48 |
| str | 430 → 600 | 18.0 → 16.7 | 2.5 → 2.6 | 48 → 46 |
| 1→N | 830 → 770 | 8.8 → 9.1 | 1.8 → 3.4 | 902 → 954 |
| blob | 2 790 → 2 570 | 4.9 → 5.3 | 3.0 → 3.7 | 21 → 25 |

- Every dataset is Lance format 2.2 (`fg_store::LANCE_FORMAT`). Its encodings already
  compress every column but the keys: `_id` and string values take 7–9 bytes (FSST), int64
  values and `_pos` 2–4 bytes (bitpacking), and `_job`, `_parent` of 1→1 rows, `_call`,
  `__fg_recipe_*` and the cache's table and column names take 0 (one constant per page).
- Random hash bytes do not compress. With 32-byte keys, a cell's key was in the table, in
  the cache and in the cache's key index: 100 of the int column's 139 bytes. Storing the
  first 16 bytes halves each copy.
- A 1→N child stores its parent's key. At 16 bytes Lance encodes these runs with RLE and
  LZ4 (5.3 bytes per child at 4 children), and the cache's entries and index shrink the
  same way; at 32 bytes it stored them raw.
- `lance-encoding:compression=zstd` on every column, measured with pylance 13 on the int
  class's table: 52.7 → 42.8 B/row, all of it from `_id`, `id`, `x` and `y` (0 from the
  keys), and a take of 1 000 random rows took 14.5 ms instead of 7.7. The values were
  sequential (`"0"`…`"199999"`, `0`…`199999`), which zstd favors, so zstd is not enabled.
- A file column holds the 64-character hex hash (the reading contract): 37.7 bytes per row
  after FSST.
- Before `fg gc`, the blob class's table and cache take 433 bytes per row on disk (before:
  732), against 117 referenced: each commit of a computed column writes the fragment's whole
  column again (`DataReplacement`), so an op that commits often leaves one copy per commit
  until `fg gc`.
- Reads and writes take the same time within the spread of one build: two more runs of
  the 1→N class after the change gave point reads of 4.6 and 1.7 ms and scans of 9.4 and
  9.1 ms.
- The 1→N unchanged rerun (200k children of 50k parents, debug) reads the output table
  beside the parents and finds each parent's children in place (design §7), without an
  index search. `benches/storage.py 200000`, medians of 3 alternating rounds of 5 reruns,
  load 1.3–2.1, commit `3999e90` → the in-place probe: 847 → 166 ms (rounds 822–863 →
  165–182). The 1→1 int rerun in the same rounds took 55–82 ms.
  - Inside the stage, per batch of 1 024 parents: about 1.5 ms to read and check the
    children (the scan of the 200k rows is 17–19 ms of the run), 0.3 ms for the cell keys
    and 0.2 ms to put the children in parent order. The orphan check at the stage's start
    takes 22 ms.
  - Before, each batch searched the op cache's key index for the parents' keys (4–6 ms) and
    found the 4 096 children in the output table by `_id` (7–13 ms). Parents whose children
    are not in place (recomputed since, or without children) still take that search.
  - Batches of parents reach the stage in the order they finished, and the first run wrote
    their children in that order: the 200k-row table above had 8 places where position
    order breaks, all at batch boundaries. The stage reads up to 4 batches ahead and keeps 8.

## Allocator and memory at volume

`benches/volume.py N first` (3 node runtimes with `--memory 4GB`, 10 s commit interval,
debug builds): peak RSS (VmHWM, MiB) of the coordinator and of node a, which runs the source
job and is the split job's home node. "whole": the job ran on one node; "split": its 1→1 op
ran in partition leases. The rows come from the acceptance volume script, whose workload
and preload hook `benches/volume.py` copies; the bench itself gave 667 / 1284 MiB for the
1M mimalloc split row. glibc 4M whole was measured under heaptrack, whose heap peak was
475 MiB. Each cell is one run: node a's figures of split runs vary with how leases are
handed off, so the table supports the coordinator's figures only.

| Allocator | Job | 1M coordinator | 1M node a | 4M coordinator | 4M node a |
| --- | --- | --- | --- | --- | --- |
| glibc | whole | 627 | 1625 | 1604 | 2962 |
| glibc, `MALLOC_ARENA_MAX=2` | whole | | | 611 | 2119 |
| jemalloc 5.3 (preload) | whole | 584 | 1583 | 767 | 4840 |
| mimalloc 3.3 (preload) | whole | 605 | 1484 | 754 | 2548 |
| glibc | split | 1252 | 1386 | 2434 | 1951 |
| mimalloc (built into `fg`) | split | 645 | 1239 | 645 | 2851 |

- glibc's per-thread arenas keep memory the Lance IO threads freed: the coordinator's heap
  peak grows 368 → 475 MiB from 1M to 4M while its RSS doubles.
- About 100 MiB of each RSS is file-backed (the debug binary).

Since debug builds link the third-party crates as one dylib (`e533a7d`), a debug `fg` runs
on glibc's malloc inside `libstd.so` whatever its `#[global_allocator]`, and 180–200 MiB of
each RSS is file-backed (the 517 MB dylib and the 107 MB binary). `fg` sets its allocator's
settings in its environment and executes itself again (`fg_core::MEMORY_SETTINGS`); its
workers do not inherit them. `benches/volume.py 1000000 first` at `c0846b9`, debug, load
2–8, other agents building; peak RSS (anonymous) in MiB, first run, one cell per run or the
range of 2–3 runs:

| Allocator | Coordinator | Node a | First run |
| --- | --- | --- | --- |
| glibc, defaults (before) | 696–770 (504–578) | 1102–1147 (858–893) | 23.3 s |
| glibc, `MALLOC_MMAP_THRESHOLD_=131072` (what debug `fg` sets) | 447–480 (181–243) | 538–548 (278–292) | 24.0–28.7 s |
| glibc, `MALLOC_MMAP_THRESHOLD_=1048576` | 447 (243) | 907 (631) | 24.3 s |
| glibc, `MALLOC_ARENA_MAX=2` | 388–419 (183–226) | 889–913 (618–714) | 27.7–29.1 s |
| mimalloc 3.3 preloaded, defaults | 644–682 (452–489) | 747–859 (537–545) | 23.3–26.8 s |
| mimalloc 3.3 preloaded, `MIMALLOC_PURGE_DELAY=0` (what release `fg` sets) | 409–415 (190–195) | 513–543 (287–321) | 26.0–31.8 s |

- The coordinator's heap peak in the same run, under heaptrack, is 140 MiB: the rest of its
  anonymous memory with the defaults is freed memory the allocator keeps. glibc raises its
  mmap threshold up to 32 MB as large buffers are freed and keeps those buffers in
  per-thread arenas after that; mimalloc returns freed pages only after a delay (1 s in
  the version `fg` builds in, the preloaded 3.3 with its own default).
- No release build was measured (it did not fit this host's free disk): the release
  setting's memory and CPU figures are the preloaded ones above, not `fg`'s own mimalloc.
- The fixed threshold costs CPU: the coordinator used 9–13 CPU s in the runs with it
  against 6–7 with the defaults; node a's 35–37 CPU s did not change but in one run (54).
  The release figures are in "Coordinator CPU per commit".
- Pass 4 measured 429 MiB at 1M rows (`ed49b45`, mimalloc built in). With mimalloc's
  defaults the coordinator's anonymous memory is 452–489 MiB now; that residual is not
  bisected.

## Commit logs and PUTs per node

`benches/commit_logs.py N`: a 1→1 op over N rows at 30 ms per row on 3 local node
runtimes (default 10 s commit interval, debug builds), with the store on moto S3 behind a
counting proxy per node and one for the coordinator (acceptance check C-SCALE-004/005).
The first two rows are 6000 rows before the script existed; the others
`benches/commit_logs.py 3600`, about 60 s of work, load 1–8:

| | Logs per node | Non-blob PUTs/s per node | Coordinator PUTs/s |
| --- | --- | --- | --- |
| Sinks on their own 10 s timers, the log 10 s after its first commit | 8 in 66 s, in pairs every ~16 s | 0.67–0.75 | not counted |
| Writes go to the log at once; one tick per node; one entry per lease and table | 10–11 in 65 s (6 ticks, the rest at lease ends) | 0.57–0.69 | not counted |
| The same, at `c0846b9`, 2 runs | 12–17 in 57–71 s (6 ticks, 4 lease ends, 2–6 stale cells sent again at once) | 0.59–0.94 | not counted |
| Stale cells go in the node's next log, 2 runs | 9–11 in 56–57 s | 0.57–0.75 | 3.07 (one run) |
| Cache entries and `fg.calls` ride in the log as rows | 8–11 in 52 s | 0.40–0.46 (two nodes still PUT a cache index) | 4.26 |
| The coordinator keeps the op cache's key index | 10–11 in 56 s | 0.36–0.39 | 4.45 |
| Lease ends go in the next tick's log; a node's leases share one cells entry, 2 runs | 6–7 in 49–50 s | 0.24–0.28 | 3.08–3.27 |
| The coordinator compacts op caches and `fg.*` tables every 64 commits (none in this job); `commit_logs.py 3000` | 5–6 in 38 s | 0.27–0.32 | 3.56 |

- Each log costs one PUT for itself and one data file per fragment its project tables'
  writes touch (here one: the table's cells). Cache entries and `fg.calls` records ride in
  the log as rows, and the coordinator writes their files (ruling N-06 lets it write its
  own system tables, not project table bytes). The coordinator also writes every
  manifest commit (a `_transactions` and a `_versions` PUT each) and the sealed log.
- Cells of one fragment written by two nodes still conflict: the later one is prepared
  again in the node's next log. Ticks at a phase of each node's own do not keep that
  rare: at `c0846b9` each node had 2–6 stale cell writes in 60 s, most at lease ends,
  which come at the same moments on every node (each node runs 4 equal leases).
- A partition lease's end goes in the node's next tick log; the node writes one at once
  only when the coordinator has no next lease for it. Over 50 s that is 5 ticks and one
  last log, sometimes one more when stale cells of another node's commit go again at once.
- At 2 PUTs per log and one log per 10 s, 0.2 PUTs/s per node is the floor of this
  design; the measured 0.24–0.28 include the last log of a 50 s job. A table of many
  fragments costs one cell file per fragment a log touches: a lease's rows spread over
  every fragment, so there a log costs more than 2 PUTs (not measured).
- At 100 machines this projects to about 24–28 non-blob PUTs/s from nodes and 84–118
  from the coordinator (8.4 PUTs per log, "Projection to 50 and 100 machines" above);
  neither is measured.

## Code bundle per job

Every job records its packed project source (`fg.jobs.bundle`, design §6).
`benches/bundle.py 50` runs from the repository root, the worst case of the test suite:
94 files, 2.8 MB packed. A 10-row all-hit rerun in test mode, two runs of 50 jobs each:

| Bundle | Median | p99 |
| --- | --- | --- |
| none | 14.5–15.1 ms | 44–56 ms |
| packed and uploaded every run | 30.0–32.2 ms | 56–82 ms |
| packed only when a file's path, size or mtime changes (`Bundles`) | 17.6–17.7 ms | 33–47 ms |

The remaining 3 ms are the walk and `stat` of the project's files.

## Op keys before a submit

`benches/op_keys.py OPS HELPERS RUNS` defines OPS ops that all reach one module of HELPERS
helper functions and classes, then builds the run request (no submit). It compares the
key walk with its parse caches (`_parsed`, `_owner_source`) cleared before every op against
the default, which parses each function, class and module once per process
(`cache/keys.py`). Not measured yet.

## `by=` rerun after one new key

`benches/by_rerun.py N K`: a `resume=` dedup `by=` a key over N rows with K keys, run once,
then a row with a new key is appended and the job runs again; test mode, debug build.
Every old bucket's output stands. Rerun wall time, median of 5:

| Input | Each bucket queries its own output and reads its input twice | One output scan and one input scan per version for the stage |
| --- | --- | --- |
| 3000 rows, 100 keys | 0.83 s | 0.14 s |
| 3000 rows, 1000 keys | 10.3 s | 0.71 s |

The first run (1000 buckets) takes 2.4–2.5 s either way.
`test_a_by_op_over_a_thousand_keys_runs_and_continues` took 12.7–12.9 s (test mode) and
14.2–14.6 s (local cluster) before, 3.5–3.7 s and 6.7–7.8 s after.

## Client appends

`benches/append.py 400000 cluster`: 400000 rows of 2 KB appended in 20 appends of 20000
rows (40 MB each), the table load of
`test_a_slow_first_row_holds_back_delivery_but_not_memory`; local cluster, debug build.

| Frame over TCP+TLS | Median per append | p99 | Total |
| --- | --- | --- | --- |
| IPC stream copied into the frame; read in 256 KB chunks into a growing buffer | 0.173 s | 0.220 s | 3.56 s |
| IPC stream written in place after the header; a large frame read into a buffer of its size, which becomes the body | 0.137 s | 0.174 s | 2.86 s |

- Test mode (no transport) stays at 0.047 s per append.
- The test itself went from 39.0 s to 34.9 s.

## Zone maps and `index=`

`benches/zone_maps.py` (test mode, debug `dev` build): a metrics table of 20 training runs,
each a generator call yielding 100 000 records (`step` int, `time` float, `value` float,
`key` 16 random hex digits), 2 000 000 rows. Run 0 is its own job, runs 1–19 a second one.
Before is `e4b4c54` (only `__fg_id_idx`); after is zone maps on every scalar column, and in
the last column `index=["key"]` too. Medians of 5 runs of `p.sql(...).to_arrow()`, load 1–2:

| Query | Before | After | After, `index=["key"]` |
| --- | --- | --- | --- |
| `WHERE _job = '<run 0>'` (100 000 rows): `count(*)`, `avg(value)` | 52.2 ms | 4.86 ms | 4.78 ms |
| `WHERE step BETWEEN` a 10 000-step range (all runs): `count(*)`, `avg(value)` | 16.4 ms | 9.23 ms | 7.98 ms |
| 2 000 buckets of run 0: `GROUP BY step / 50`, `min(value)`, `max(value)` | 50.8 ms | 7.38 ms | 7.57 ms |
| `WHERE key = '<one row's key>'` | 65.4 ms | 74.2 ms | 1.59 ms |

| Index bytes per row | Before | After | After, `index=["key"]` |
| --- | --- | --- | --- |
| `_indices/` of the table | 13.94 | 14.10 | 32.09 |

- The zone maps of 8 columns (`_job`, `_call`, `_parent`, `type`, `step`, `time`, `value`,
  `key`) take 299 KB, 0.15 bytes per row; 257 KB of it is the null bitmap of `_call`, NULL
  in every row of a 1→N table. The BTREE on a random 16-character string adds 18 bytes per
  row; the `_id` BTREE is the 14 bytes already there (27 MB).
- A zone map does not help a random-valued column: `key = x` reads every zone and scans
  the whole column either way (65 → 74 ms is noise and the zone pass).
- Generating the table (both jobs) took 16.9 s before, 16.0 and 16.1 s after: within the
  noise of one run each.
- Commit time, measured apart (`t.append` of 10 000 rows (`step`, `value`, `key`), 100
  appends to one editable table, test mode, two runs each): before 27.3 / 28.3 ms median
  and 33.7 / 36.2 ms mean per append; after 30.1 / 30.1 ms median and 40.0 / 40.3 ms mean.
  The mean carries the folds: every 6 or 7 appends, 65 536 new rows are folded into each
  zone map.
- Coordinator CPU (`benches/coordinator_cpu.py 3 20 2`, 3 nodes, 20 s windows, about 10
  commits/s): before 4.90 / 4.95 % of a core (rerun 4.85 / 5.00 %); after 6.97 / 6.80 % at
  load 4.6, then 5.55 / 5.85 % and 4.65 % back to back at load 2. Folding each 65 536 new
  rows into the zone maps at once took 11.7 / 12.75 %; a fold waits for a quarter of the
  indexed rows (BTREE) or 65 536 appended rows (zone maps) since.
- 10M and 100M rows were not measured: a test-mode job's memory grows with the rows it
  writes (about 1 GB at 1M rows in one call, 3.1 GB for 1.9M rows in 19 calls) and with the
  rows already in the table (3.1 GB for a 500 000-row run onto 4M rows), and this host's
  out-of-memory killer stopped jobs past about 3 GB. Not investigated.
- `p.sql` reaches the indexes through `fg-store`'s Lance provider, which pushes filters into
  the Lance scan; `fg-store`'s `filters_on_indexed_columns_read_the_indexes` checks that the
  physical plan holds a `ScalarIndexQuery` on `__fg_zone_x` and `__fg_id_idx`. Comparisons on
  a computed column (`=`, ranges, `BETWEEN`, `IN`) read its index too
  (`filters_on_computed_columns_read_their_indexes_under_the_current_recipe`).

## System tables by job

`benches/benches/system.rs` (debug `dev` build, local store dir): `fg.calls` of 100 jobs
written through `SystemWriter` in flushes of 100 000 calls. In "jobs in turn" each job's
calls follow each other; in "interleaved" a continuous job also owns every 10th call from
the first to the last. Each query reads the middle job, the way `fg ui` reads a box's calls.
Job ids are 12 hex digits scrambled from the job's number, the same in every run. Medians
of 5 runs, three builds:
- before: zone maps only; `_pos` (and `_id` of `fg.logs`) a `row_number()` window over the
  whole table;
- offset: `_pos` from Lance's `_rowoffset`, so the job filter reaches the scan;
- offset + BTREE: also a BTREE on `job` (`fg_store::system::index_by_job`).

| Query, ms | 1M in turn: before | offset | + BTREE | 1M interleaved: before | offset | + BTREE |
| --- | --- | --- | --- | --- | --- | --- |
| `GROUP BY op, worker` (`count(*)`) | 26.8 | 26.5 | 11.3 | 40.5 | 39.6 | 11.2 |
| 500 newest of an op (`ORDER BY started DESC LIMIT 500`) | 36.9 | 36.2 | 13.5 | 54.8 | 52.8 | 14.0 |
| `max(_pos)` | 56.0 | 17.0 | 11.7 | 60.8 | 23.5 | 10.8 |
| `SELECT * … LIMIT 10` | 98.0 | 40.2 | 4.7 | 100.8 | 52.7 | 4.4 |
| `WHERE op = 'op0'` (half the calls, no index) | 32.0 | 31.0 | 28.8 | 30.7 | 30.2 | 29.1 |

| Query, ms | 10M in turn: before | offset | + BTREE | 10M interleaved: before | offset | + BTREE |
| --- | --- | --- | --- | --- | --- | --- |
| `GROUP BY op, worker` (`count(*)`) | 12.5 | 13.1 | 36.5 | 246.3 | 245.9 | 37.3 |
| 500 newest of an op | 18.3 | 18.9 | 46.6 | 319.5 | 318.8 | 49.4 |
| `max(_pos)` | 527.5 | 56.9 | 71.4 | 595.8 | 150.1 | 67.7 |
| `SELECT * … LIMIT 10` | 907.4 | 6.0 | 15.9 | 920.7 | 263.9 | 17.4 |
| `WHERE op = 'op0'` | 292.1 | 293.6 | 289.7 | 288.0 | 296.5 | 290.1 |

| Flush of 100 000 calls, ms | 1M in turn | 1M interleaved | 10M in turn | 10M interleaved |
| --- | --- | --- | --- | --- |
| zone maps: median / p99 | 98.2 / 310.0 | 106.7 / 301.7 | 117.8 / 2133.8 | 117.4 / 2143.2 |
| + BTREE: median / p99 | 120.7 / 371.1 | 132.4 / 388.2 | 119.5 / 2671.9 | 118.5 / 2675.7 |

- Zone maps prune a job whose calls follow each other. In "interleaved" every zone holds
  the continuous job's id, so its range covers the middle job's id in about half the zones.
- With the BTREE the job queries take 4–14 ms at 1M and 16–71 ms at 10M in both histories;
  with zone maps only, 6–319 ms. At 10M, jobs in turn, the BTREE is 1.3–2.8× slower than
  the zone maps.
- The p99 of a flush is the fold of new rows into the indexes; the BTREE adds about 25 %
  to it.
- With random job ids (`fg_core::new_job_id`) two runs of the "before" build gave 6.9 and
  16.8 ms for `GROUP BY op, worker` at 1M in turn: how much a zone map prunes follows the
  ids' order.

## Object-store round trips

`benches/store_latency.py RTT WORKLOADS 3 OUT.csv H=100 GS=20` (test mode, debug `dev`
build): the store is moto S3 behind `benches/latency_proxy.py`, which delays every request by
the RTT. Workloads are in the script's docstring. Before is `5726995`, after is
this section's commit. The cells are medians of 3 runs, at load 2–5, with other jobs
sometimes running beside them. The last column counts requests at RTT 0.

| Workload | RTT 0 | RTT 20 ms | RTT 50 ms | RTT 100 ms | Requests |
| --- | --- | --- | --- | --- | --- |
| A 1→1 first run, rows/s | 51 948 → 74 599 | 9 550 → 11 970 | 4 393 → 5 304 | 2 284 → 2 755 | 85 → 71 |
| B all-hit rerun, rows/s | 220 264 → 395 257 | 22 586 → 44 494 | 14 307 → 19 512 | 7 401 → 10 110 | 31 → 20 |
| C 1→N, parents/s | 44 803 → 65 317 | 8 179 → 11 034 | 3 473 → 3 984 | 1 872 → 2 270 | 89 → 73 |
| D streaming yields, rows/s | 2 525 → 3 301 | 447 → 2 809 | 909 → 1 951 | 238 → 1 668 | 621 → 367 |
| E 64 KB blob writes, rows/s | 524 → 785 | 378 → 411 | 222 → 230 | 138 → 163 | 174 → 143 |
| H shuffled blob reads, rows/s | 55 → 293 | 3.9 → 54 | 0.9 → 26 | 0.7 → 12 | 818 → 190 |
| F `count(*)`, ms | 9 → 4 | 49 → 26 | 120 → 56 | 212 → 106 | 2 → 1 |
| F 10k-row range, ms | 21 → 12 | 211 → 117 | 481 → 268 | 932 → 518 | 9 → 5 |
| G `IN` of 1000 `_id`s, ms | 32 → 22 | 231 → 107 | 490 → 228 | 945 → 428 | 9 → 4 |
| G one `_id`, ms per query | 21 → 7 | 214 → 71 | 478 → 162 | 929 → 312 | 9 → 3 per query |

- **H** fetches a batch's blobs together, 64 at a time, before its worker call. Before,
  the worker opened each blob in turn with about 5 requests. Fetch time does not count as
  the op's compute, so these rows are not slow ops that commit one by one. A blob already
  in the disk cache opens without a store lookup.
- **D**: a commit checks the `_id`s it upserts against the `_id` BTREE and its delta
  segments (`docs/features/tables.md`). Before, it scanned every fragment the index did
  not cover, 231 data GETs over 21 commits. A commit runs in the background while writes
  go on. Requests per commit: 21.4 before, 10.5 after (at RTT 0: 621 / 29 and 367 / 35);
  data GETs per commit: 12.2 → 4.7. A Lance commit is serial and takes about 6 round trips:
  LIST, data PUT, Lance's own LIST, transaction PUT and manifest PUT.
- **F and G**: a table keeps the version it committed or opened last. On S3 its next
  open is a LIST, plus a manifest GET only when the table changed. All opens of a store
  share one Lance session, which caches manifests, file footers and index pages within 64
  MB each. That makes one-`_id` queries 9 requests → 3: the LIST and two index or data
  GETs.
- Runs of both builds sometimes stall 30 s: a request to moto hangs until the client's
  timeout, then retries. waitress served at most 100 open connections; the script sets
  1000 since the blob range reads below, and their runs did not stall. The medians of D at RTT 20 and 100 before include such stalls. E at
  RTT 50 and 100 is a rerun of 3 runs per build, because 2 of the 3 first after-runs
  stalled; a 1M-row yield job ran beside the first half of the rerun.
- Plot: `latency_after.png` was drawn from these CSVs and is not committed.

**Memory and store size of 10M yields** (one streaming call yielding 10M records of
`id`, `step`, `time`, `value` into one table, test mode, 200 ms commits, load 2–4, other
benches running beside most runs):

| Build | Rows | Wall | Peak RSS |
| --- | --- | --- | --- |
| before (`5726995`, a session per open) | 1M | 308 s | 819 MB |
| after, session caches of 512 + 256 MB | 1M | 286 s | 718 MB |
| after, session caches of 512 + 256 MB | about 5M | stopped at 1 400 s | 1 518 MB |
| after, 64 + 64 MB | 1M | 237 s | 619 MB |
| after, 64 + 64 MB | 10M | 2 680 s | 1 124 MB |

- RSS still grows after the caches are full: 728 MB at 600 s, 878 at 1 200, 987 at 1 800,
  1 068 at the end. Each commit's manifest lists every fragment, and the job's 13 253
  fragments are never compacted during it. Not investigated further.
- Store of the 1M run, 237 MB: data 52 MB (52 B/row), `_versions` 92 MB (1 354
  manifests, the last 134 KB), `_indices` 92 MB, `_transactions` 0.3 MB. Before, the same
  job wrote data 53 MB, `_versions` 93 MB and `_indices` 73 MB. The 10M run's store was 14
  GB. Old versions are kept until `fg gc`, so:
  - manifests grow with the square of the commits, about 114 B per fragment per version
    (an estimated 10 GB of the 14);
  - the `_id` BTREE is written about 5 times over (75 MB for 14 MB live): a full fold
    waits for a quarter of the base segment, plus delta merges;
  - a zone map fold rewrites the whole zone map every 65 536 rows. The largest one grows
    134 KB per fold (2 MB at 1M rows), 17 MB written in all at 1M rows.
  - With the 10 s commit interval outside test mode, the job makes 50 times fewer
    commits.

**Round 2** (`store_latency.py`, medians of 3 runs, debug build, before `01083ab`, after
`257af91`):
- A tick commits a table's rows and their cache entries at once, and commits of different
  tables in one tick run at once. A job tags its inputs and outputs all at once.
- A: RTT 50 3.79 → 2.86 s, RTT 100 7.41 → 5.50 s, 71 → 66 requests. Its tick is about 5
  round trips. The whole job is about 46: reading its input, 4 LISTs opening the cache
  table, `fg.calls` (5), the cache key index at the end (9) and the end tag (6).
- E: RTT 50 runs of 6.0, 26.6 and 121.5 s (before: 7.7, 7.5, 11.2); RTT 100 9.7, 107 and
  9.8 s (before: 12.1 to 16.3). 126 → 121 requests. The long runs are moto stalls (above).
  More uploads in flight hit them more often.
- H: RTT 50 4.24 → 3.43 s. The before runs read 100 blobs (`H=100`, as in the command
  above), the after runs 200 (the script's default), so the times do not compare. 99 and
  198 `.blob` GETs are one GET per blob in both.
- G one `_id`: unchanged, 3 requests in a row (the LIST, then the two fragments one after
  another).

**Round 3** (`store_latency.py 100 ABC 1 … GS=2`, RTT 100, debug, before `fff5325`, after
this round's commit, 3 alternating runs each, load 2.4–4.3; walls are medians, and every
run of a build was within 2% of its median):
- A job plans its inputs' tags, its live tables' tags and its op caches' snapshots (key
  index and tag) at once, while the client's code bundle is written. Before, the three
  ran one after another, after the bundle.
- A 5.78 → 4.83 s, B 2.61 → 2.09 s, C 7.48 → 6.40 s, with the same requests (68, 26,
  100); the round trips in a row (wall / RTT) went 58 → 48, 26 → 21 and 75 → 64.
- A table read at a fixed version is reached from the version the process holds, without
  listing the latest first: one run each gave A 4.72 s, B 1.99 s, C 6.30 s, one request
  fewer each (67, 25, 99).
- What B's 21 round trips are, from the request log: planning 8 (the tags of the input
  and the cache, 4–6 each, at once), opening and reading the input 6, the `fg.calls`
  commit 5 (LIST, data PUT, LIST, transaction PUT, manifest PUT). A and C add their
  commits, the cache key index at the end (9: Lance reads the new entries' file in 4 GETs
  in a row) and the end tag (6: Lance checks the tag and the version with 2 HEADs each
  before the PUT).
- E (2 000 blobs of 64 KB, 128 MB, 9.1 s, 122 requests): the blobs go in 2 packs of about
  64 MB, each a multipart upload of about 10 parts at once taking 1.3 s (49 MB/s). The
  rest is the job's start (1.9 s, half of it the code bundle's pack and its hash index),
  1.2 s between the packs (the table commit of the first, then the dedup lookup of the
  second, which reads the first pack's unindexed data file in 3 GETs in a row) and its end
  (2.7 s: the last table commit, the cache key index, the end tag). Pack commits are not
  the bound here.

## Blob range reads

`store_latency.py RTT EH 3 OUT.csv` (H=200, test mode, debug build, load about 1), RTT 50 and
100 ms. Before is `3160611`, after is this section's commit: `fetch_many` reads blobs that
lie near each other in one pack with one GET while the bytes it reads between them are at
most half of the blob bytes it reads, 8 MB per GET at most. Each workload reads 200 blobs of
64 KB (13.1 MB) with a cold disk cache. Medians of 6 runs per build for H, H_alt and H_seq,
3 for the `64` ones. MB counts every byte the store sent in the run, lookups included.

| Workload | RTT | blobs/s | `.blob` GETs | requests | MB |
| --- | --- | --- | --- | --- | --- |
| H shuffled, 1 per batch | 50 | 58.3 → 58.4 | 198 → 194 | 322 → 319 | 15.4 → 15.7 |
| H_alt every other | 50 | 69.2 → 70.5 | 107 (84–112) → 105 | 215 → 212 | 20.9 → 21.0 |
| H_seq in order | 50 | 15.2 → 15.2 | 200 → 200 | 1 547 → 1 542 | 34.1 → 34.9 |
| H_alt64 every other, batches of 64 | 50 | 70.7 → 82.2 | 140 → 99 | 199 → 156 | 17.5 → 20.2 |
| H_seq64 in order, batches of 64 | 50 | 75.4 → 94.6 | 105 → 4 | 171 → 59 | 15.8 → 13.6 |
| H | 100 | 30.7 → 30.3 | 199 → 194 | 326 → 320 | 15.5 → 15.7 |
| H_alt | 100 | 35.9 → 37.7 | 112 (98–128) → 105 | 223 → 214 | 20.6 → 21.0 |
| H_seq | 100 | 7.9 → 7.8 | 200 → 200 | 1 669 → 1 667 | 35.0 → 34.9 |
| H_alt64 | 100 | 37.8 → 40.8 | 146 → 99 | 215 → 156 | 17.2 → 20.2 |
| H_seq64 | 100 | 41.0 → 48.5 | 104 → 4 | 170 → 59 | 15.8 → 13.6 |

- A merge happens only among the blobs of one fetch, which is one chunk of a table's rows.
  H_seq runs chunks of 1 row at RTT 50 and 100 (one `.blob` GET at a time in its log), so
  nothing merges, before or after. The cause and its fix are in
  [Chunks timed by compute](#chunks-timed-by-compute).
- Before, Lance merged reads of one `.blob` file that were in flight together and at most
  its block size (64 KB on S3) apart, with no bound on the bytes between them: 82–146 GETs
  for 200 blobs, varying from run to run. After, the plan is fixed by the blobs' places in
  the pack: every other 64 KB blob is read in pairs (100 GETs: three in one GET would read
  two 64 KB gaps for three blobs, over half), and runs of neighbors in one GET of up to 8 MB.
- H_alt64 reads 2.7 MB more than before, and about 6.5 MB more than it wants: the bound
  allows half of 13.1 MB.
- Wall time follows the GETs only when a chunk waits for them: with 64 GETs in flight, H
  and H_alt barely change.

## Chunks timed by compute

`store_latency.py RTT EH 3 OUT.csv` and `store_latency.py RTT AD 2 OUT.csv` (H=200, test
mode, debug build, load about 1), RTT 50 and 100 ms. Before is `1e0d596`, after is
`63a22ab`: a table stage sizes its chunks by its workers' compute time
(`RowsResponse::compute`) instead of by each chunk's wall time less its blob fetch. Medians
of 3 runs for the H workloads, 2 for A and D.

| Workload | RTT | items/s | `.blob` GETs | requests | MB |
| --- | --- | --- | --- | --- | --- |
| H shuffled | 50 | 58.5 → 64.3 | 194 → 192 | 318 → 300 | 15.7 → 15.1 |
| H_alt every other | 50 | 70.9 → 76.6 | 105 → 103 | 212 → 193 | 21.0 → 20.7 |
| H_seq in order | 50 | 15.4 → 73.3 | 200 → 12 | 1 542 → 126 | 34.9 → 14.3 |
| H_alt64 | 50 | 83.9 → 82.2 | 98 → 99 | 155 → 156 | 20.2 → 20.1 |
| H_seq64 | 50 | 94.5 → 93.2 | 4 → 4 | 59 → 59 | 13.6 → 13.5 |
| A 1→1 first run | 50 | 6 916 → 6 978 | | 66 → 66 | 0.9 → 0.9 |
| D streaming yields | 50 | 2 269 → 2 395 | | 180 → 195 | 1.8 → 2.7 |
| H | 100 | 32.0 → 36.1 | 194 → 192 | 319 → 300 | 15.7 → 15.2 |
| H_alt | 100 | 38.3 → 38.5 | 105 → 103 | 212 → 198 | 21.0 → 20.8 |
| H_seq | 100 | 7.9 → 39.2 | 200 → 12 | 1 572 → 126 | 35.0 → 14.4 |
| H_alt64 | 100 | 43.7 → 43.9 | 98–99 → 99–100 | 156 → 157 | 20.2 → 20.2 |
| H_seq64 | 100 | 49.6 → 49.8 | 4 → 4 | 59 → 59 | 13.6 → 13.6 |
| A | 100 | 3 638 → 3 625 | | 66 → 66 | 0.9 → 0.9 |
| D | 100 | 1 819 → 1 827 | | 131 → 130 | 1.2 → 1.2 |

- **Why H_seq stayed at 1 row.** The H workloads share one op, so one op cache
  (`cache:size`). H runs first against an empty cache: its probes read nothing. H's job end
  builds the cache's key index, so H_alt's probes read index pages, which stay in memory
  after the first read. H_alt's own 3 entry fragments stay out of the index (a fold waits
  for at least 10 000 unindexed entries and a quarter of the indexed ones, `UNINDEXED_ROWS`), so each probe of H_seq scans them in the
  store: 3 data GETs per chunk, 600 in all, the 3 files H_alt wrote. That is one or more
  round trips per chunk, over the 100 ms chunk time alone, so every chunk shrank back to 1
  row. The row order of H_seq plays no part; the order the workloads run in does.
- **After**, a probe, a blob fetch and a commit cost a chunk's round trips but do not size
  it. H_seq's chunks grow as H's did, its blobs come in 12 GETs, and it reads 4.7× (RTT 50)
  and 5.0× (RTT 100) as many blobs a second. H_seq64 and H_alt64 already ran chunks of 64
  rows and do not change.
- A and D change within run-to-run spread. D's `metrics` table has no listed column, so
  its stage keeps batches whole (`chunk_rows`). D at RTT 50 ran 2 442 and 2 348 rows/s
  before, 2 556 and 1 981 after.
- The test-mode worker times a call from when its thread holds the GIL, so chunks waiting
  for each other's Python calls do not count as compute either.

## Blob read-ahead

`store_latency.py RTT HRS 1 OUT.csv E=6000 H=1500 S=1500 HV=33` (test mode, debug build,
moto behind the latency proxy, a shared 6-core host whose load drifted during the runs).
Before is `77b3a36`, after is this section's commit:

- `fetch_many` keeps 64 MB of blob reads in flight, 256 reads at most, instead of 64 reads.
- A streaming call's feed reads ahead in 256-row pieces and fetches their blobs, about
  256 MB ahead of its reader.
- A table stage opens more chunks at once while its chunks wait longer than they compute.

Blob sizes follow 24 kHz audio clips of 2–10 s: 96 KB, 256 KB, 480 KB, and uniform
96–480 KB ("mixed", about 290 KB). 64 KB is the old default. Each run reads 1 500 blobs
(750 of 480 KB, from 3 000 rows: at 6 000 rows of 480 KB moto ran out of memory) with a
cold disk cache. One run per cell. Items/s count the whole job, its start and end included
(about 4–5 s at RTT 100); MB/s in brackets count from the first `.blob` GET to the last.

| Size | RTT | R ceiling MB/s | H items/s (MB/s) | H_10ms items/s (MB/s) | S items/s (MB/s) |
| --- | --- | --- | --- | --- | --- |
| 64 KB | 0 | 50 | 817 → 756 (64) | 81 → 96 (10) | 120 → 740 (65) |
| 96 KB | 0 | 78 | 786 → 668 (83) | 79 → 96 (15) | 85 → 690 (96) |
| 256 KB | 0 | 180 | 706 → 618 (199) | 54 → 95 (41) | 71 → 712 (247) |
| 480 KB | 0 | 291 | 489 → 343 (216) | 67 → 90 (95) | 16 → 308 (195) |
| mixed | 0 | 207 | 663 → 581 (208) | 66 → 95 (45) | 16 → 677 (257) |
| 64 KB | 50 | 51 | 334 → 309 (56) | → 83 (10) | → 360 (63) |
| 96 KB | 50 | 81 | 326 → 312 (80) | → 83 (15) | → 364 (97) |
| 256 KB | 50 | 190 | 333 → 308 (191) | → 81 (39) | → 286 (163) |
| 480 KB | 50 | 319 | → 191 (297) | → 72 (98) | → 233 (462) |
| mixed | 50 | 133 | 321 → 229 (119) | → 81 (43) | → 329 (229) |
| 64 KB | 100 | 55 | 204 → 200 (49) | → 74 (10) | 2.2 → 239 (59) |
| 96 KB | 100 | 77 | 188 → 205 (69) | → 73 (15) | → 225 (73) |
| 256 KB | 100 | 194 | 175 (108) → 205 (168) | 60 (20) → 74 (39) | → 233 (221) |
| 480 KB | 100 | 312 | → 116 (241) | → 58 (92) | → 120 (235) |
| mixed | 100 | 179 | 166 (101) → 197 (162) | 59 (22) → 73 (43) | → 210 (188) |

- **R** is the harness ceiling: the same ranged GETs from 4 processes of 32 threads, through
  the proxy. It holds at 600–850 GETs/s whatever the RTT, so moto, not the RTT, bounds
  every cell. 120 MB/s of mixed clips is about 400 GETs/s; moto serves twice that, and
  120 MB/s of 96 KB clips (1 250 GETs/s) is past it.
- **S**, a training loader over a stream, is the case this change is for. Before, each row
  waited for its own blob, and looking a blob up scanned the pack's unindexed fragments:
  16–20 requests a row. S at 64 KB and RTT 100 read 2.2 rows/s (0.14 MB/s; one run of
  100 rows, 136 s); the other before cells at RTT 50 and 100 were not run for that reason.
  After, S fetches its blobs ahead in 64 MB of reads in flight, at 188–235 MB/s from first
  to last GET at RTT 100 for clips of 256 KB and more.
- **H** (a 1→1 op) reads its blobs 1.6× as fast from first to last GET at RTT 100 (101 →
  162 MB/s mixed). Its whole-job rate changes within run-to-run spread: the job's start and
  end take as long as its reads. At RTT 0 and 50 it runs 4–30 % fewer rows a second than
  before. The before runs at RTT 0 and 50 come from an earlier session on the same host
  (480 KB at RTT 0 from a third one), so part of that gap is load.
- **H_10ms** (10 ms of compute a row) runs 1.2–1.8× as many rows a second: its chunks of
  about 10 rows each wait for a probe and a fetch, and lanes keep more of them in flight.
- A, B, D and E at RTT 100, 2 runs each: A 3 601–3 645 → 3 581–3 638 rows/s, B 10 674–
  10 680 → 10 532–10 688, D 1 549–1 833 → 1 794–1 839, E 171–194 → 205 rows/s.

What these runs do not show:

- A blob lookup scans every pack fragment its index does not cover, and descriptors read
  each touched pack's data file: 100–600 ms per fetch at RTT 100 in the request logs.
- A remote DDP rank's feed (`PeerFeed`) and `by=` readers read no blob ahead.
- Nothing ran on real S3 or across machines.

## Compaction during a job

A script outside the repo runs one streaming call that yields 1M records (`id`, `step`,
`time`, `value`) into one table, in test mode with 200 ms commits. Every 20 s it samples
the table's `_versions` bytes and fragment count. Before is `df0afff`, after is this section's commit. One run each, load 2–3.

| t | `_versions` before | after | fragments before | after |
| --- | --- | --- | --- | --- |
| 40 s | 3.0 MB | 1.5 MB | 199 | 9 |
| 80 s | 11.0 MB | 3.1 MB | 398 | 28 |
| 120 s | 24.2 MB | 4.9 MB | 597 | 37 |
| 160 s | 42.6 MB | 6.9 MB | 796 | 41 |
| 200 s | 65.8 MB | 9.2 MB | 995 | 55 |
| 240 s | 94.0 MB | 11.6 MB | 1 192 | 64 |
| end | 111.3 MB (1 486 versions) | 12.1 MB (1 455 versions) | 1 299 | 48 |

- Manifests grow linearly: about 8 KB per version after, against 134 KB for the last one
  before.
- The price, until `fg gc` removes old versions: data files 52.9 → 147.3 MB, index files
  74.2 → 156.3 MB, the store 240 → 320 MB. A fragment is rewritten about 3 times while it
  fills to 65 536 rows.
- Wall time 261.7 → 248.4 s. Peak RSS 642 → 780 MB.
- A job of 10M records, which wrote about 10 GB of manifests before, is not measured
  after.

## Retention during a job and client sorts

Scripts outside the repo, debug build, load 2–3, one run each unless noted. Before is
`77b3a36`, after is the commit of this section.

**Store bytes of a 1M-yield streaming call** (test mode, 200 ms commits, records `step`,
`time`, `value`). Retention is the same `collect` whether the hourly loop or `fg gc` runs
it; the hourly loop is not waited for, `fg gc` runs it.

| When | Store | Files | `records` versions |
| --- | --- | --- | --- |
| Job end, no gc (what the store kept before: nothing ran retention) | 747.3 MB | 12 206 | 1 793 |
| After gc, window 7d | 791.5 MB | 12 232 | 1 795 |
| After gc, window 0 | 117.0 MB | 121 | 2 |

- With the default window every version is younger than 7 days: gc removes nothing and
  its own compaction adds 44 MB until a later run. The hourly loop frees a long job's
  versions once they are 7 days old.
- The same job with `fg gc` (window 30 s) run from another process every 60 s while it
  commits: the store stays between 38 and 265 MB (sampled every 30 s) and ends at
  212 MB in 2 010 files, 273 versions; all 5 runs succeeded and the table holds its 1M rows.
  Without gc it reaches 747 MB.

**Node runtime peak RSS for one client ORDER BY** (`fg sql` with `FG_CLUSTER`, one node
`--memory 256MB`, 4M generated rows sorted by a 232-byte string, 4M rows streamed back).

| | Node VmHWM at start | after the query | Wall |
| --- | --- | --- | --- |
| Before (2 runs) | 116 MB | 2 132–2 134 MB | 4.0–4.6 s |
| After (2 runs) | 116–118 MB | 415–416 MB | 7.1–8.0 s |

- After, the sort spills past the node's 256 MB budget; the rest of the peak is the
  process, Lance and result batches in flight. It is 1.8x slower for a sort that fits
  in RAM, the price of spilling at this budget.

## Organizations and the correctness fixes

`461ad1e` (before) against `6f4d1a8` (after: the organization boundary and
the view, graph and table fixes C1–C8, W1, W2), both debug, Python 3.12, run back to back on
the machine above with other sessions using about 3 of its 6 cores. Medians of 5 runs.

| Bench | Before | After |
|---|---|---|
| `worker_overhead.py 100000`, unbatched | 3.89 µs CPU/row | 3.85 µs CPU/row |
| `worker_overhead.py 100000`, batch=256 | 3.89 µs CPU/row | 3.76 µs CPU/row |
| `rerun.py 1000000`, first run / all-hit rerun | 69.3 s / 0.557 s | 69.3 s / 0.623 s |
| `rerun.py 200000 cluster`, first run / all-hit rerun | 15.9 s / 0.272 s | 15.9 s / 0.268 s |
| `first_row.py 10000 test` | 0.063 s | 0.055 s |
| `first_row.py 10000 cluster` | 0.434 s | 0.464 s |
| `by_rerun.py 3000 1000`, rerun after one new key | 0.803 s | 0.635 s |
| `append.py 400000 cluster`, per append | 0.199 s | 0.182 s |
| `volume.py 1000000 first`, first run (3 nodes) | 25.2 s | 27.2 s |
| `volume.py 1000000 first`, coordinator peak RSS | 802 MiB | 704 MiB |

`storage.py 200000`, unchanged rerun, median of 5 alternating runs of each side (single runs
spread up to 2x under the load):

| Class | Before | After |
|---|---|---|
| int | 49.4 ms | 52.8 ms |
| str | 48.4 ms | 53.8 ms |
| 1→N | 181.6 ms | 187.4 ms |
| blob | 23.3 ms | 27.0 ms |

Bytes per stored row are unchanged in every class. The unchanged reruns are 3–16 % slower
after; the first runs and per-row costs are within the spread.

## Tables with sources

Measured with `t.sources`, before tables with writers replaced it; `benches/writers.py`
(the same rows as writers) is not measured yet.

`benches/sources.py 200000 4 MODE`, test mode, debug build, one run per mode back to back.
200 000 rows with a 1→1 column `y` (`Batch(max_items=4096)`) and a streaming reader of every
row: `single` is one editable table; `view` is 4 editable tables of 50 000 rows joined by a
hand-written stored `UNION ALL` view; `sources` is the same 4 tables as
`t.sources["s0".."s3"]`. The rerun appends one row to the first input (`single`: to the
table). Medians of 5 runs.

| | single | view | sources |
| --- | --- | --- | --- |
| First run | 2.83 s | 3.06 s | 3.22 s |
| Table on disk | 97.6 B/row | 108.6 B/row | 117.5 B/row |
| After 5 appends | 97.9 B/row | 108.8 B/row | 117.8 B/row |
| Unchanged rerun | 0.060 s | 0.109 s | 0.135 s |
| Rerun +1 row | 0.063 s | 0.277 s | 0.167 s |
| `SELECT *` | 17.6 ms | 14.8 ms | 17.6 ms |
| Filter count | 6.4 ms | 6.0 ms | 6.1 ms |
| Stream read | 0.274 s | 0.251 s | 0.290 s |

- The rows are copied into the table, as a stored view's are. Over `view`, a row costs
  9 B more: `_source` and a `_pos` one element longer.
- A source keeps its rows from its own version diff, so a one-row append costs 0.167 s
  against 0.277 s for the view, which numbers new rows from the table's counter.
- An unchanged rerun reads one `fg.calls` record per source: 0.135 s against 0.109 s.

## Release v0.3.0 against the run rule and table sources

v0.3.0 (the PyPI wheel) against `df18531` (the run rule, `limit=`, live set-based views,
table sources, `fg.errors` attempts, `fg.calls.args`) and `21efabf` (two planning fixes
below). Both sides are release builds: the PyPI wheel (manylinux 2_28) and `maturin build
--profile dist` of the commit (linked with mold), each in its own Python 3.12 venv with the
same pyarrow 26.0.1, pylance 13.0.0 and numpy 2.5.4. Each side runs its own bench scripts
from its `benches/` directory, so the code bundle walks that directory only. Runs alternate
between the sides; each cell lists every run, each run the median of 5 (append: of 20).

Two sessions on the machine above: `df18531` with load 0.7–3.6 from other sessions, then,
after a reboot, `21efabf` with load 0.3–0.8. Each session has its own v0.3.0 runs.

| Bench | v0.3.0 | `df18531` | v0.3.0 | `21efabf` |
|---|---|---|---|---|
| `worker_overhead.py 100000`, unbatched, µs CPU/row | 2.63, 2.60 | 2.58, 2.59 | 2.53, 2.50 | 2.54, 2.54 |
| `worker_overhead.py 100000`, batch=256, µs CPU/row | 2.06, 2.03 | 2.02, 2.07 | 1.96, 2.02 | 2.01, 2.01 |
| `first_row.py 10000 test` | 0.036–0.042 s (5 runs) | 0.043–0.050 s (5 runs) | 0.032–0.035 s | 0.034–0.037 s |
| `first_row.py 10000 cluster` | 0.399, 0.369 s | 0.379, 0.404 s | 0.359, 0.336 s | 0.368, 0.361 s |
| `by_rerun.py 3000 1000` | 0.562, 0.565 s | 0.555, 0.563 s | 0.508, 0.485 s | 0.497, 0.503 s |
| `rerun.py 1000000`, all-hit rerun | 0.242, 0.260 s | 0.281, 0.278 s | 0.250, 0.254 s | 0.255, 0.227 s |
| `rerun.py 200000 cluster`, all-hit rerun | 0.203, 0.207 s | 0.211, 0.211 s | 0.197, 0.194 s | 0.192, 0.192 s |
| `append.py 400000 cluster`, per append | 0.185, 0.180 s | 0.203, 0.182 s | 0.142, 0.142 s | 0.150, 0.146 s |
| `storage.py 200000` rerun, int | 32.3, 29.6 ms | 30.8, 29.3 ms | 30.2, 32.9 ms | 29.7, 31.0 ms |
| `storage.py 200000` rerun, str | 30.8, 30.6 ms | 31.3, 30.0 ms | 30.2, 30.0 ms | 29.6, 30.2 ms |
| `storage.py 200000` rerun, 1→N | 96.2, 100.4 ms | 113.4, 106.2 ms | 103.5, 98.5 ms | 95.8, 99.5 ms |
| `storage.py 200000` rerun, blob | 17.5, 18.1 ms | 17.5, 17.4 ms | 15.1, 16.0 ms | 15.9, 16.1 ms |

- The first runs of `rerun.py` take 65.7 s (1M rows, test mode) and 14.5–14.8 s (200 000
  rows, cluster) on every side. Bytes per stored row (`storage.py`) are equal on every side.
- `row_cost_cluster.py 200000` (v0.3.0 and `21efabf` only, 2 runs each): node runtime
  2.05–2.55 µs CPU/row and 277 000–389 000 rows/s on both sides, every type and batch size.
- `sources.py 200000 4 sources` (no v0.3.0 figure): unchanged rerun 0.087 / 0.086 s, rerun
  +1 row 0.106 / 0.104 s, first run 2.94 s at `df18531` / `21efabf`.

Planning, timed apart from the rest of the job (`p.run` returns when the job is planned):

| Probe | v0.3.0 | `df18531` | `b54701d` | `21efabf` |
|---|---|---|---|---|
| `rerun.py`'s pipeline at 200 000 rows, `p.run`, median of 20 reruns | 14.7–15.4 ms | 17.3–18.1 ms | 12.8–13.5 ms | |
| `first_row.py`'s job, `p.run`, median of 20 fresh projects | 15.3 ms | 21.8 ms | | 16.3 ms |

- The run rule records a code key per planned node (`codes`). Each catalog INSERT ran in its
  own SQLite transaction, which syncs the WAL: 0.44 ms each. `record_identities` writes one
  transaction per job (`b54701d`), which saves 4–5 ms on a 5-op job.
- A listed table gets every current recipe of its columns. The client asked `fg.recipes`
  once per listed table, 1.6 ms each in test mode; one query serves every listed table
  (`21efabf`).
- What is left: planning `first_row.py`'s job takes 1 ms more than at v0.3.0, and its
  medians are 1–3 ms higher, inside the spread of its runs.

`volume.py 1000000 first` (3 node runtimes) measures a different plan at each side. Its source
job lists the table `events`. At v0.3.0 that runs the source op only. Under the run rule a
listed table is the whole dataset, so the job also runs the 1→1 column `y` (`inc`). The job
streams `y` on the home node, while the first run of v0.3.0 computes it in partition leases
over the 3 nodes. Source job + first run, in seconds:

| Side | Source job | First run | Total |
|---|---|---|---|
| v0.3.0, source job `p.run(t)` | 5.4, 5.4 | 19.4, 19.9 | 24.8, 25.3 |
| v0.3.0, source job `p.run(t, t.y)` | 35.1, 41.9, 36.4 | 21.0, 21.3, 10.9 (partial) | 56.1, 63.2 |
| `df18531` | 36.0, 34.4, 41.3, 36.7 | 10.0 (partial), 21.5, failed, 21.6 | 55.9, 58.3 |
| `b54701d` | 34.6, 38.0 | 11.6 (partial), 29.3 | 67.3 |
| `5ffe6d5` | 33.4, 34.1 | 18.0, 18.9 | 51.4, 53.0 |
| `437287c` (one `_id` index per log) | 30.7, 28.9 | 19.6, 19.3 | 50.3, 48.2 |
| the commit that added these rows (tailing leases) | 14.3, 14.1 | 19.3, 18.7 | 33.6, 32.8 |

- "partial": the first run reports `succeeded`, but `split` reads 526 400–597 568 of the
  1 000 000 rows of `events`. Then `parts` and `pos` hold 53–60 % of their rows. It happens in
  1 of 3 runs at v0.3.0 when the source job lists `t.y`, and in 2 of 6 runs at the later
  commits. Right after the source job, all 1 000 000 rows of `y` are readable. It did not
  happen in 3 runs of 300 000 rows.
- The last three rows are a third session (load 1.5–4.2, no v0.3.0 runs), every run
  with all rows (no "partial").
- Up to `437287c`, `y` streams on node a. Node a takes 22–23 CPU s at `5ffe6d5`: a commit
  log folded each write of cells into the log's rows by hashing the `_id`s of every
  earlier write again; `437287c` indexes them once. At `437287c` the source job alone
  (1M rows, 3 nodes) makes 3168 `inc` calls of 316 rows on average (the source's
  batches), node a takes 17.8 CPU s against 1.3 for the source without `y`, and `inc`
  waits 27 s for a free lane.
- With tailing leases ([partitions.md](../docs/features/partitions.md), "Tailing a
  source") `y` runs in leases on nodes b and c over the source's commits: 1954 calls,
  1.9 CPU s on each node. The first `inc` call starts 2.8 s after the source does, before
  it ends (5.0 s).
- "failed": the first run failed with `protocol: peer closed`. One run at 300 000 rows
  failed with a `dedup` WorkerDied. Both happened while other sessions used 15 of the 21 GB.

## Known limits these numbers show

- **Cells of rows new to a stage** (arriving from an upstream stage in the same job) are
  still found through the `_id` index, at 0.5–0.6M rows/s.
- **Memory of the split volume job** (`benches/volume.py N first`, debug) grows slower than
  the rows but still grows. Peak RSS in MiB, first run:

  | Rows | Coordinator | Node a |
  | --- | --- | --- |
  | 1M | 368 (447–480 since the dylib, above) | 606–640 (538–548) |
  | 2M | 436 | 807 |
  | 3M | 455 | 790 |
  | 10M | 564 | 856 |

  That is 1.5x (coordinator) and 1.3–1.4x (node a) for 10x the rows, with index builds
  sorting in 64 MB, stored queues holding at most 64 MB in memory and the view's duplicate
  `_id` check grouping and spilling. Before those, node a reached 1.1 GB at 1M and 2.7–4.0
  GB at 10M, the coordinator 1.3 GB at 10M. The coordinator stays above the 200 MB of
  C-SCALE-014; most of it is commit-log entries and view syncs it applies, and in a debug
  build 180–200 MiB of it is file-backed (the dylib and the binary).
- **Split jobs are slower** than the same job on one node when the 1→1 op is cheap:
  `benches/volume.py 4000000 first` takes 175-215 s split (leases on nodes b and c, the
  rest on node a) against 124-155 s with `... first 1`, under a load average of 10-13.
  The home node runs the 1→N op, the view, the dedup and the merge of the leases' rows.
- **The all-hit rerun of the whole volume job** grows faster than the rows: 36–50 s at 1M,
  174–216 s at 2M, 280 s at 3M, 389 s at 4M. A `perf` profile shows SipHash of `&str` keys
  and DataFusion's IN-list filter on top, without call chains; the 1→N stage's two index
  searches per batch are part of it (see "What a stored row costs"), and the growth faster
  than the rows is not explained. At 200k rows every op's rows are cached on the rerun
  (`rows done/cached`), and it is not faster than the first run: one run gave 12.9 s
  first, 10.1 s rerun on the same nodes, 4.7 s and 3.4 s on fresh nodes (load 3.8–6.1);
  3 earlier runs gave 3.9–4.6 s first and 4.6–7.1 s rerun.
- **One node's per-row job** (`benches/node_memory.py N`, debug: a source and a batched 1→1
  op on one `fg node`) peaks at 556 MiB (node) and 362 MiB (coordinator) at 1M rows, and
  658 and 437 MiB at 10M (1.18x and 1.21x for 10x the rows). Before index builds sorted in
  64 MB and blocking threads were capped at one per core, the same job peaked at 540 / 353
  MiB at 1M and 1465 / 630 MiB at 10M: Lance's default sort pool (150 MB per core) held
  the cache index build of all keys at the run's end, and each of up to 56 blocking IO
  threads kept memory it had freed. The all-hit rerun at 10M takes 6.2 s and peaks at 164
  MiB on a fresh node.
- **GC** at 1B referenced blobs is unmeasured; its key sets would write about 64 GB of
  sorted runs to local disk.
- **A slow batch** occupies one of the `inflight_batches` (4) slots until it finishes;
  the other slots keep running, so 4 slow batches at once stall the stage.
- **Small messages** over shared memory reach 222–228k msg/s (median) with 64 in flight
  at load 2; the slowest run of five drops to 174–181k.
- **Coordinator CPU** at about 10 commits/s is 4.3–6.4% of a core with the debug `fg` at
  3–6 nodes, around the 5% target: some 8 s windows are above it. The release build is
  not measured since the coordinator joins appends and steps to the latest version (see
  "Coordinator CPU per commit").
- **Pack count** grows by one per commit of a node and per durable put (about 864 000 a
  day at 100 machines committing every 10 s) until `fg gc` merges small packs; between
  two GCs, commit cost grows with the packs added (`packs` phase above).
- **Stored views as references** are kept only when their rows form runs of 4096+ input
  rows on average (`views` bench above); every other stored view is materialized.

## Table order from fragments sorted by their first `_pos`

`5ffe6d5` (compaction rewrites every fragment after the first one it rewrites) against this
section's commit (Lance's plan cut into runs in table order; readers sort fragments by their
first `_pos`). Both sides are `maturin build --profile dist` wheels in their own Python 3.12
venvs (pyarrow 26.0.1, pylance 13.0.0), test mode, load 0.6–3.6, two alternating runs per side;
each timing cell lists both runs, each run the median of 5.

| Bench | `5ffe6d5` | after |
|---|---|---|
| `purge.py 2000000`, data bytes the purge wrote (table 58.8 MB) | 58.82, 58.77 MB | 1.70, 1.70 MB |
| `purge.py 2000000`, `fg gc` wall time | 1.59, 1.58 s | 0.68, 0.68 s |
| `storage.py 200000` rerun, int | 27.6, 26.1 ms | 26.8, 27.6 ms |
| `storage.py 200000` rerun, str | 28.2, 27.8 ms | 27.6, 27.4 ms |
| `storage.py 200000` rerun, 1→N | 98.3, 95.9 ms | 92.6, 90.7 ms |
| `storage.py 200000` rerun, blob | 15.0, 17.3 ms | 15.5, 16.7 ms |
| `sources.py 200000 4 sources`, first run | 2.94, 2.93 s | 2.95, 2.96 s |
| `sources.py 200000 4 sources`, unchanged rerun | 0.087, 0.087 s | 0.088, 0.086 s |
| `sources.py 200000 4 sources`, rerun +1 row | 0.106, 0.104 s | 0.107, 0.104 s |
| `sources.py 200000 4 sources`, `SELECT *` | 11.5, 12.0 ms | 12.8, 12.2 ms |
| `sources.py 200000 4 sources`, stream read | 0.236, 0.233 s | 0.241, 0.237 s |
| `rerun.py 1000000`, first run | 65.65, 65.65 s | 65.65, 65.55 s |
| `rerun.py 1000000`, all-hit rerun | 0.243, 0.242 s | 0.247, 0.247 s |

- The purge drops one row of the first of 31 full fragments. Before, every fragment after
  it was rewritten too; after, only that fragment, whose rewrite then has the highest id.
- Bytes per stored row (`storage.py`) are equal on both sides; `sources.py`'s table is
  118.3 against 117.5 B/row (each source's rows of a commit are their own fragment).
- `volume.py 1000000 first`, with `c.base.pop("FG_COMMIT_INTERVAL_MS")` replaced by
  `c.base["FG_COMMIT_INTERVAL_MS"] = "50"` (about 320 versions of `events`, so the coordinator
  compacts it during the job) and a check of `events` added after each job: 10 runs after,
  each with the fragments out of id order after its compactions, 0 rows out of table order
  and every row (`y` 1 000 000, `parts` 2 000 000, `pos` 1 000 000). `5ffe6d5`, 3 runs: the
  same counts, with the fragments in id order.

## Overlapping fragments read in table order

`b14467c` (readers take the fragments in Lance's order when their `_pos` ranges overlap)
against this section's commit (readers merge chains of fragments by `_pos`; compaction
leaves at most 4 chains per index coverage). Both sides are `--profile dist` builds, Python
3.13 venvs (pyarrow 26.0.1, pylance 13.0.0), test mode, load 1.8–4.0 (the machine was shared
with another agent's builds), two alternating runs per side; each timing cell lists both
runs, each run the median of 5.

`benches/benches/by_order.rs`, 1 000 000 rows over 1 000 buckets in 250 commits that each
span every bucket, compacted every 64 commits; a full scan of every column:

| | `b14467c` | after |
|---|---|---|
| same rows written in `_pos` order (1 chain) | 34.6, 37.7 Mrows/s | 35.7, 33.6 Mrows/s |
| as written: fragments, chains | 69, 69 | 71, 62 |
| as written | 31.5, 34.8 Mrows/s, not in table order | 7.0, 6.3 Mrows/s |
| compacting until the fragments stop changing | 0.3, 0.2 s | 1.4, 1.4 s |
| compacted: fragments, chains | 15, 15 | 16, 1 |
| compacted | 38.0, 39.1 Mrows/s, not in table order | 34.9, 27.4 Mrows/s |
| peak RSS of the bench | 480, 476 MB | 604, 638 MB |

| Bench | `b14467c` | after |
|---|---|---|
| `storage.py 200000` rerun, int | 31.8, 62.4 ms | 38.0, 41.8 ms |
| `storage.py 200000` rerun, str | 50.4, 39.9 ms | 81.4, 43.1 ms |
| `storage.py 200000` rerun, 1→N | 114.3, 107.6 ms | 107.9, 162.7 ms |
| `storage.py 200000` rerun, blob | 20.5, 21.5 ms | 29.3, 21.0 ms |
| `rerun.py 1000000`, first run | 66.15, 66.44 s | 67.00, 66.18 s |
| `rerun.py 1000000`, all-hit rerun | 0.404, 0.319 s | 0.515, 0.264 s |
| `sources.py 200000 4 sources`, first run | 3.12, 3.04 s | 3.11, 3.14 s |
| `sources.py 200000 4 sources`, unchanged rerun | 0.093, 0.122 s | 0.110, 0.102 s |
| `sources.py 200000 4 sources`, rerun +1 row | 0.115, 0.128 s | 0.138, 0.130 s |
| `sources.py 200000 4 sources`, `SELECT *` | 13.5, 14.0 ms | 18.7, 17.1 ms |
| `sources.py 200000 4 sources`, stream read | 0.249, 0.334 s | 0.322, 0.320 s |
| `purge.py 2000000`, data bytes the purge wrote (table 58.7 MB) | 1.70, 1.70 MB | 1.70, 1.70 MB |
| `purge.py 2000000`, `fg gc` wall time | 0.86, 0.82 s | 0.72, 0.72 s |

- A read of overlapping fragments costs a Lance scan per chain plus the merge: at 62
  chains, 6–7 Mrows/s, a fifth of a read in Lance's order. Draining the 63 chain scans
  without merging them measured 14.5 Mrows/s. Between compactions (64 commits) a `by=`
  output holds up to one chain per commit.
- Compacted, a `by=` output is one chain and reads at the speed of rows written in order;
  the compaction rewrites more rows (1.4 s against 0.2–0.3 s) and holds more memory.
- The storage, rerun and purge rows move by as much between two runs of one side as
  between the sides. `sources.py`'s `SELECT *` is slower in both runs (17–19 against
  13.5–14 ms): its table's per-source fragments overlap, and the read merges them.
- A `by=` job in test mode writes about 2 000 rows/s (20 000 rows in 10.3–10.7 s on both
  sides); 60 000 rows did not finish within 600 s on either side, so the bench above
  builds the layout in Rust rather than through a job.

## Cell commits wait for a running compaction

`9d5f61b` against `a5672f2` (commits that change written fragments, such as cells, deletes,
replaced rows and prepared non-append writes, wait for a running compaction of their
table). Both sides are `--profile dist` builds (wheel and `fg`), Python 3.12 venvs
(pyarrow 26.0.1, pylance 13.0.0), load 1.6–10.3 from other sessions. Runs alternate
between the sides; each cell lists every run in order.

`volume.py 1000000 first`, 3 node runtimes, in seconds:

| | `9d5f61b` | `a5672f2` |
|---|---|---|
| source job | 13.5, 12.6, 13.1, 11.5, 12.3, 12.2, 13.2 (median 12.6) | 12.5, 11.3, 12.2, 13.9, 11.9, 13.0, 12.1 (median 12.2) |
| first run | 21.8, 23.7, 20.7, 19.1, 18.4, 18.3, 21.7 (median 20.7) | 23.5, 23.5, 23.1, 21.7, 19.3, 20.4, 19.3 (median 21.7) |
| source job, 50 ms commit interval | 10.6, 10.1, 9.4, 12.1 | 10.7, 10.3, 8.9, 9.5 |
| first run, 50 ms commit interval | 23.3, 26.5, 23.1, 19.8 | 25.0, 22.7, 24.1, 21.1 |

| Bench | `9d5f61b` | `a5672f2` |
|---|---|---|
| `rerun.py 1000000`, first run | 65.79 s | 65.74 s |
| `rerun.py 1000000`, all-hit rerun | 0.229 s | 0.233 s |
| `storage.py 200000` rerun, int | 29.6, 29.7, 29.4 ms | 30.7, 29.9, 28.4 ms |
| `storage.py 200000` rerun, str | 28.8, 29.2, 31.4 ms | 57.2, 30.8, 29.1 ms |
| `storage.py 200000` rerun, 1→N | 93.6, 92.7, 89.7 ms | 116.6, 92.5, 94.5 ms |
| `storage.py 200000` rerun, blob | 18.7, 19.7, 19.5 ms | 26.9, 18.1, 19.2 ms |
| `by_order.rs`, flat, in order | 39.8 Mrows/s | 37.2 Mrows/s |
| `by_order.rs`, by, as written (62 chains) | 7.2 Mrows/s | 6.8 Mrows/s |
| `by_order.rs`, 2 compactions | 1.3 s | 1.2 s |
| `by_order.rs`, by, compacted (1 chain) | 38.6 Mrows/s | 43.1 Mrows/s |
| `by_order.rs`, peak RSS | 640 MB | 638 MB |

- Every volume run has every row (`y` 1 000 000, `parts` 2 000 000, `pos` 1 000 000,
  `firsts` 64). At the default commit interval `events` reaches 15 versions and is never
  compacted, so the wait does not fire. The 3 cell writes of `y` are in the source job; the
  first run commits only appends (Lance transactions of every table, listed after one run
  per side), so it never waits. Its median is 4.8 % higher at `a5672f2` (slower in 5 of 7
  runs), inside the spread of either side (18.3–23.7 s): the last pair ran 19.3 s at
  `a5672f2` against 21.7 s at `9d5f61b`.
- With `FG_COMMIT_INTERVAL_MS` 50 (the variant of "Table order from fragments sorted by
  their first `_pos`"), `events` reaches 106–188 versions and is compacted while the leases
  write `y`: in the last run at `a5672f2` its transactions end `…DAiXRRiDiDDDDDiDDDD…`
  (`D` a write of cells, `R` the compaction's rewrite and its index remap), so the cell
  writes after it waited for it. The source job takes as long on both sides. In the last
  three runs per side, `events` ended with 14, 15 and 14 fragments at `a5672f2`, and 16,
  41 and 39 at `9d5f61b`.
- The first `storage.py` run of `a5672f2` was slow in its str, 1→N and blob reruns, and
  its str scan and point read, which commit nothing, took 17.2 and 3.1 ms against 11.4 and
  1.8 ms; its two later runs match `9d5f61b`.
