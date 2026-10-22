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
cargo bench -p fg-benches --bench gc        # FG_BENCH_ROWS=1000000,10000000
uv run --project python python benches/worker_overhead.py 100000
uv run --project python python benches/first_row.py 10000
uv run --project python python benches/rerun.py 1000000
uv run --project python python benches/scale_out.py 200000 3   # nodes: 1 or 3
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
| edge, in memory | 2M rows of ~88 B, 1024-row batches | | 19.4M rows/s | 2M rows/s (C-PERF-011): met |
| edge, spilled to the IPC file and read back | same | | 18.2M rows/s, 1.61 GB/s | 200 MB/s: met |
| gc, referenced-blob set | 10M referenced blobs | 2219 MB, 9.7 s | 433 MB, 2.8 s | |
| gc, growth of peak RSS | 1M → 10M referenced blobs | 216 B per blob | 37 B per blob | |
| scan, cold (`dd iflag=nocache` eviction) | 1M rows × 1 KB, 2 computed columns | 2.7 GB/s | | 1 GB/s (C-PERF-007): met |
| scan, warm | same | 3.3 GB/s | | |
| batching queue | 2M rows, max_items 32 / 256 | 13.9 / 23.7M rows/s | | 1M rows/s (C-PERF-010): met |
| catalog commit sequence, SQLite | 10 committers | 1813 commits/s, ack p99 10.2 ms | | 200/s, p99 50 ms (C-PERF-006): met on SQLite; Postgres not measured |
| per-row overhead, test mode | 100k rows, identity, unbatched / batch=256 | 9.5 / 8.9 µs CPU per row | | 200 / 20 µs (C-PERF-004): met in test mode; local cluster not measured |
| first row reaches training, test mode | 5 stages, 10k source rows | 0.029 s | | 1 s (C-PERF-008): met in test mode |
| all-hit rerun, test mode | 1M rows, 5 batched ops | 2.1 s | 1.8 s | 10 s (C-PERF-009, asks local cluster): met in test mode |
| first run of the same pipeline | 100k / 300k / 1M rows, 5 ops | 12.3 s / 50.5 s / 409 s | 7.4 s / 21.8 s / 70.3 s | none: linear after, 14–15 µs per cell |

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

## What changed the numbers

- **First runs** grew with the square of their rows: a job probed its op caches while it
  appended to them, so every probe scanned the cache's unindexed tail. A job now probes
  each op cache as it was when the job first opened it, with the key index brought up to
  date then (`fg_cache::OpCache::open`).
- **Probe.** Cell, recipe and row-hash keys are 32-byte binary (`FixedSizeBinary(32)`), not
  64-character hex. Keying encodes each row into one reused buffer with argument types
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
  fragment size, and holds referenced blob hashes as sorted 32-byte keys.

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

Not reached: 3 nodes are slower than 1 on the full per-row job. Each node writes the cells
of `d` into every fragment of `nums` (hash partitions cut across fragments), so a fragment
gets one column patch per node instead of one. The coordinator still writes every row
(the logs carry rows, not pre-written fragments).

## Known limits these numbers show

- **Cells of rows new to a stage** (arriving from an upstream stage in the same job) are
  still found through the `_id` index, at 0.5–0.6M rows/s.
- **GC's referenced-blob set** is in memory, 37 bytes per referenced blob: about 37 GB for
  1B referenced blobs on one machine.
- **Ordered delivery** inside a table stage is a window of `inflight_batches` batches
  released in input order; there is no separate reorder buffer that spills. A slow batch
  holds back the batches after it, up to the window.
- **Shared-memory transport, large batches.** A batch body is one copy into the arena, but
  Arrow's IPC writer first copies every buffer into a growing `Vec`, so a 64 MB batch
  costs two copies and fresh pages for that `Vec`; 8 MB batches stay in cache and reach
  16 GB/s. Writing buffers straight into the arena needs an IPC encoder of our own.
- **Wire bytes.** Only the op's columns travel, but every row also carries its `_id`
  (here 14.5 B/row, a string), which dominates for narrow numeric columns.
- The coordinator's CPU at 10 commits/s has no bench yet.
