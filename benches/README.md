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
cargo bench -p fg-benches --bench probe     # FG_BENCH_ROWS=1000000,10000000
cargo bench -p fg-benches --bench commit    # FG_BENCH_ROWS=1000000
cargo bench -p fg-benches --bench scan      # FG_BENCH_ROWS=1000000
cargo bench -p fg-benches --bench batching  # FG_BENCH_ROWS=2000000
cargo bench -p fg-benches --bench catalog   # FG_BENCH_POSTGRES=postgres://… adds Postgres
cargo bench -p fg-benches --bench transport # FG_BENCH_MB=1024 per run
uv run --project python python benches/worker_overhead.py 100000
uv run --project python python benches/first_row.py 10000
uv run --project python python benches/rerun.py 1000000
```

The Python benches use the extension as `uv sync` builds it (the `dev` profile, design
code unoptimized), so their figures are upper bounds for a release build.

## Results

| Bench | Input | Median | Target (checklist) |
| --- | --- | --- | --- |
| probe, scan + key + merge | 10M rows, 50% hits, 1 core | 6.8M keys/s | 10M keys/s (C-PERF-002): **missed** |
| probe, key + merge only | 10M rows, 1 core | 10.5M keys/s | |
| probe, scan + key + merge | 10M rows, 6 threads | 28.7M keys/s | 30M keys/s: **missed** |
| probe peak RSS | 1M → 10M rows, 1 core | 119 → 162 MB (1.4x) | within 1.5x: met |
| probe peak RSS | 1M → 10M rows, 6 threads | 233 → 633 MB (2.7x) | within 1.5x: **missed** |
| commit, append | 1M rows of ~173 B, 64 MB commits | 4.7M rows/s, 822 MB/s | 1M rows/s, 300 MB/s (C-PERF-005): met |
| commit, upsert by `_id` (the commit sink's path) | same rows | 0.56M rows/s, 98 MB/s | **missed** |
| commit, cells of a column | 1M rows, 640k-row commits | 0.40M rows/s | |
| commit, cells | 1M rows, 16k-row commits | 0.29M rows/s | |
| scan, cold (`dd iflag=nocache` eviction) | 1M rows × 1 KB, 2 computed columns | 2.7 GB/s | 1 GB/s (C-PERF-007): met |
| scan, warm | same | 3.3 GB/s | |
| batching queue | 2M rows, max_items 32 / 256 | 13.9 / 23.7M rows/s | 1M rows/s (C-PERF-010): met |
| catalog commit sequence, SQLite | 10 committers | 1813 commits/s, ack p99 10.2 ms | 200/s, p99 50 ms (C-PERF-006): met on SQLite; Postgres not measured |
| per-row overhead, test mode | 100k rows, identity, unbatched / batch=256 | 9.5 / 8.9 µs CPU per row | 200 / 20 µs (C-PERF-004): met in test mode; local cluster not measured |
| first row reaches training, test mode | 5 stages, 10k source rows | 0.029 s | 1 s (C-PERF-008): met in test mode |
| all-hit rerun, test mode | 1M rows, 5 batched ops | 2.1 s | 10 s (C-PERF-009, asks local cluster): met in test mode |
| first run of the same pipeline | 1M rows, 5 ops (5M cells) | 409 s | none; see limits |

Transport bench (`benches/benches/transport.rs`, two ends of one Unix socket in one
process, the receiver decoding every body; same machine as above):

| Bench | Input | Median | Target (checklist) |
| --- | --- | --- | --- |
| shared-memory arena | 8 MB batches | 16.0 GB/s | 5 GB/s (C-PERF-003): met |
| shared-memory arena | 64 MB batches | 1.85 GB/s | 5 GB/s: **missed** |
| Unix socket | 8 MB / 64 MB batches | 0.91 / 0.34 GB/s | shared memory ≥ 5x: met (17x / 5.4x) |
| shared-memory arena | 1-row batches, 64 in flight | 206k msg/s | 200k msg/s: met |
| shared-memory arena | 1-row round trip | p50 15 µs, p99 29 µs | p50 ≤ 30 µs: met |
| wire bytes of a per-row `Batch` | 1 Float64 column of a 10-column table | 20.3 B/row | ≤ 1.2x the column (8 B/row): **missed**; the `_id` the node sends with every row is 14.5 B/row, and column + `_id` is 22.5 B/row, so nothing else travels |

The design's per-row figure: 55 CPU-hours per 1B rows is 55 × 3600 s / 10⁹ = 198 µs of
CPU per row (design §7 "Scale check").

## Known limits these numbers show

- **Probe.** Keying and merging alone reach 10M keys/s per core; reading the two hex key
  columns from Lance is the rest. Keys are stored as 64-character hex strings; storing
  them as 32-byte binary would halve what the probe reads.
- **Upserts and cell commits** find rows through the `_id` BTREE index. Lance's index lookup
  costs about 3–7 µs per id in batches of 16k ids, so they run at 0.3–0.6M rows/s. That
  cost is per row written, not per row of the table. Lance's merge would cost the whole
  table per commit, and at 5M rows it failed its 900 MB memory pool.
- **First run of a 1M-row pipeline** costs 82 µs per cell in test mode, against 24 µs per
  cell at 100k rows. The growth is not explained yet.
- **Shared-memory transport, large batches.** A batch body is one copy into the arena, but
  Arrow's IPC writer first copies every buffer into a growing `Vec`, so a 64 MB batch
  costs two copies and fresh pages for that `Vec`; 8 MB batches stay in cache and reach
  16 GB/s. Writing buffers straight into the arena needs an IPC encoder of our own.
- **Wire bytes.** Only the op's columns travel, but every row also carries its `_id`
  (here 14.5 B/row, a string), which dominates for narrow numeric columns.
- The coordinator's CPU at 10 commits/s and the reorder buffer (C-PERF-011) have no bench
  yet.
