# Sustained rates under latency: throughput and scale cases (LT001–LT060)

Planning file only. Nothing here was run. Every number is derived step by step from the
constants in §2, which cite `path:line` (Fieldgraph on `main` today, Lance 13.0.0,
object_store 0.14.2 under `~/.cargo/registry/src`), a note file and section, or is marked
"unverified:" with what would settle it. Line numbers of today's code were checked on
2026-11-25; several have moved since `redesign-step4.md` was written (for example `TAIL_POLL`
is now `crates/node/src/execution/stages/table.rs:1762`, not `:1426`).

## 1. The rule and the notation

**Little's law per link.** An op that takes `r` elements per second keeps that rate across a
link with round trip `L` only if at least `r × L` elements are in flight on that link, and no
element waits on a reply of its own (`redesign-requests.md` §6e). With `s` bytes per element:

- bytes in flight needed: `r × s × L`; the target keeps twice that (§6e: `d × B ≥ 2 × rate × L`);
- **the target `Pipe` window** (§6f): in-flight bytes ≤ `2 × BW × L`, at least one request,
  and for node→node edges at least 64 MiB (`redesign-step4.md` §3.1, `STORED_WINDOW`).
  Written once for every case below:

  `W = clamp(2 × r × s × L, floor, 2 × BW × L)`

- **the rate a link allows**: `min(r, W / (s × L), BW / s, Q × k / L)`, where `Q` is a cap on
  requests in flight (a connection pool, a `READ_BYTES` budget, an S3 rate) and `k` the
  elements per request. The smallest term names the limiting link.
- A request chain of `c` sequential round trips per unit (a fragment needs a tail GET, then its
  page GETs: `c = 2`) multiplies `L` by `c` in every formula.
- Gate (`redesign.md` §4, memory note `performance-target-80pct`): time ≤ floor / 0.75, so the
  achieved rate must be ≥ 75% of `min(op rate, bandwidth / s)`.

Topologies: `0.2 / 20 / 150 ms` on every link, and `150/170/20` (node↔coordinator 150,
node↔store 170, coordinator↔store 20). The second topology does not give node↔node; this
file assumes **node↔node 150 ms** there (unverified: the speed report's sim, `speed-report-2026-11-13.md`
§1, does not name it; a GPU host rented far from the others makes 150 ms realistic).

**Precondition P1: socket buffers.** One TCP connection carries at most `send buffer / L`
whatever the `Pipe` window. With the 4 MiB send buffer of this box (§2) that is 210 MB/s at
20 ms, **28 MB/s at 150 ms and 24.7 MB/s at 170 ms** per connection; at 0.2 ms it is no limit.
Many parallel connections (store GETs and PUTs, one per request in flight; all-to-all edges,
one per peer) are not limited in total, but **a single node→node edge, a peer blob fetch and
each PUT part are**, unless striped. The design does not change kernel settings (invariant
45, interfaces.md §2.1 "Sockets"): a bulk link stripes over k = ⌈rate × L / 4 MiB⌉
connections (interfaces.md §2.1 `PipeOpts.stripe`, redesign-requests.md §6f), and
`fg node --check` only reports the buffer limits and the k they imply. The rates in the cases
assume a striped bulk link; each case that the per-connection cap changes gives a "With
default buffers" line (one connection, no striping).

## 2. Constants used by every case

| Constant | Value | Source |
|---|---|---|
| Link bandwidth `BW` | 10 Gbit/s = 1.25 GB/s per link (sim); 1 GbE = 125 MB/s noted where it changes a verdict | `redesign-baseline.md:5`. Store bandwidth per node and in total: unverified (R2/S3 per-connection and per-bucket limits not measured) |
| `2 × BW × L` (window cap) | 0.5 MB at 0.2 ms, 50 MB at 20, 375 MB at 150, 425 MB at 170 | derived |
| Rows per fragment | 65,536 (today) | `crates/store/src/tables/handle.rs:60`; superseded by interfaces.md §4.2 / §9.3: new fragments hold clamp(rows / (4 × nodes leased), 65,536, 2^21) rows, compaction merges toward 2^21; the per-fragment reads and PUTs below stay valid per 65,536-row unit, but fragment counts per 1B rows drop from 15,259 to ≤ 485 at rest |
| Fragment/file closes at bytes | 64 MiB (`commit_bytes`, today) | `crates/core/src/config.rs:21`; `redesign-step4.md` §4.1; superseded by interfaces.md §4.2: no byte cap on a fragment; readers fetch ranged GETs of ≤ 16 MiB, so request size, not file size, is what the cases below use |
| `commit_interval` | 10 s on a node (200 ms in test mode) | `crates/core/src/config.rs:20`, `:32` |
| Stored queue in memory | 64 MiB, rest spills to disk; 4 batches always in memory | `crates/core/src/memory.rs:22`, `:19` |
| Edge batch coalescing | batches joined up to 1 MiB | `crates/node/src/execution/edge.rs:410` |
| Blob piece | 8 MiB | `crates/core/src/lib.rs:29` |
| Blob reads in flight per process (today) | 64 MiB, a read counts ≥ 256 KiB, so ≤ 256 reads | `crates/store/src/blobs.rs:53`, `:54` |
| Blob bytes waiting for upload per process | 256 MiB, then `put` blocks | `crates/store/src/blobs.rs:34` |
| Peer blob fetches per batch | 64 | `crates/store/src/blobs.rs:49` |
| Requests one worker connection answers at once | 64 | `crates/node/src/node.rs:58` |
| shm arena per connection | 512 MiB; bodies ≥ 64 KiB go by shm | `crates/protocol/src/transport/arena.rs:33`, `shm.rs:15` |
| shm 1-row round trip | p50 15 µs; 1-row messages 206–228k/s with 64 in flight | `benches/README.md:141`, `:149` |
| Per-row CPU, local cluster, int column (release) | node runtime 3.50 µs, worker 0.95 µs unbatched / 0.35 µs `batch=1024` | `benches/README.md:243–244` |
| Per-row CPU, test mode | 1.94–2.56 µs total, user function 0.01–0.03 µs | `benches/README.md:220`, `:224–225` |
| Wire bytes of a per-row `Batch` to a worker | 8.13 B/row for one Float64 column | `benches/README.md:142` |
| Row on a node→node edge, int column | ≈ 60 B: 8 B value + `_id` Utf8 (`crates/store/src/tables/columns.rs:131`) ≈ 36 B + `_pos` list<int64> (`:132`) ≈ 16 B | derived; unverified: `_id` length (32 hex chars assumed); settle by printing one edge batch's `get_array_memory_size` |
| Op cache key | 16 B | `redesign-step4.md` §7.5 (`cache/store.rs:87` there) |
| Cache index page | 512 keys, about 10 KB | `crates/store/src/cache/store.rs:420–423`; kept by interfaces.md §4.3 (`KEYS_PER_PAGE` = 512). latency-jobs.md L8's 4,096 entries per page comes from Lance's btree.rs; Fieldgraph builds `__fg_key_idx` with 512, so 512 holds for probe window bytes (LT006, LJ014) |
| Unindexed cache entries before a delta index (target) | 64k | `redesign-step4.md` §5 |
| Default `fg.Batch` | `max_items=32`, `max_wait_ms=50` | `python/fieldgraph/__init__.pyi:89–91` |
| Batching window | 4 × `max_items`; one more batch in flight per 8 that fit | `crates/node/src/batching.rs:25`, `:29` |
| Chunk sizing (today) | chunks of about 100 ms of compute, ≤ 4,096 rows, ≤ 64 lanes | `docs/features/execution.md:30–50`; `CHUNKS` `table.rs:1817` |
| Calls an actor handle may have unanswered | 64 | `crates/node/src/execution/stages/actor.rs:36` |
| Node disk budget | `FG_DISK_CACHE`, default 64 GiB; 3 GB on the dev box | `crates/node/src/node/disk.rs:8`; memory note `local-node-disk-cache` |
| Lance cloud IO parallelism | 64 requests | `lance-io-13.0.0/src/object_store.rs:83` |
| Lance cloud block size | 64 KiB | `lance-io-13.0.0/src/object_store.rs:98` |
| Lance largest read | 16 MiB (`LANCE_MAX_IOP_SIZE`) | `lance-io-13.0.0/src/object_store.rs:100–104` |
| Lance multipart writer | 5 MiB first parts, +5 MiB every 100 parts; 10 parts in flight (`LANCE_UPLOAD_CONCURRENCY`), both read once per process | `lance-io-13.0.0/src/object_writer.rs:28`, `:30–37`, `:305–313` |
| Who writes blob packs | Lance `InsertBuilder`/`Dataset::write` into `blobs.lance`, so the Lance writer above | `crates/store/src/blobs.rs:338`, `:343` |
| Lance commit | listing of newer manifests, txn PUT, manifest PUT; the listing is a `CommitHandler` method the coordinator overrides | `lance-13.0.0/src/io/commit.rs:1516`, `:1653`; `lance-table-13.0.0/src/io/commit.rs:970` |
| Fragment metadata in the manifest | per fragment: id, rows, deletion file; per data file: path, field ids, column indices, versions, size | `lance-table-13.0.0/protos/fragment_metadata.proto:13–`, `:90–` |
| object_store retries | 10 retries within 3 min; backoff 100 ms doubling to 15 s; `SlowDown` and 429 retried | `object_store-0.14.2/src/client/retry.rs:256–257`, `:263`, `:408–409`; `client/backoff.rs:43–45` |
| S3 request rate per prefix | 3,500 PUT/COPY/POST/DELETE and 5,500 GET/HEAD per second | AWS documentation, not in any source here: unverified; R2's limits unverified |
| Coordinator CPU | 4.3–6.4% of a core at 10 commits/s (debug, 3–6 nodes) | `docs/design.md:1447–1449` |
| Catalog commits (SQLite) | 1,813/s, ack p99 10.2 ms; Postgres not measured | `benches/README.md:90` |
| Commit rate of one table today | ≈ 12/s at 20 ms, ≈ 3/s at 80 ms | `speed-report-2026-11-13.md` §3 |
| Manifest of a 1B-row table | ≈ 38 MB at 15,259 fragments × 20 computed columns (estimate) | `~/fieldgraph-handoff/fast-rewrite-design.md:621` (G4); superseded by interfaces.md §9.3 rule 2, §4.2 "Manifest bound": ≤ 485 fragments at rest, ≈ 207 KB of entries with 4 data files per fragment, ≤ 448,880 B with the inline transaction and properties |
| TCP | initial window 10 segments ≈ 14.6 KB; slow start after idle on; send buffer max 4 MiB (`tcp_wmem` 4096 16384 4194304), receive max 32 MiB (`tcp_rmem` 4096 131072 33554432), `rmem_max` 4 MiB | read on this dev box from `/proc/sys/net/ipv4/tcp_{rmem,wmem,slow_start_after_idle}` and `/proc/sys/net/core/rmem_max` (2026-11-25); the sim sets no sysctl (`benches/cluster_sim.py` has none) and the transport sets only `TCP_NODELAY` (`crates/protocol/src/transport/net.rs:171`, `:415`); rented nodes: unverified |

Element sizes of the task: 8 B ints, 30 KB audio, 300 MB video, 2 GB checkpoints. A 30 KB
audio or a 300 MB video is a blob: the row holds its hash, the bytes live in a pack
(`docs/design.md` §8, "Files … content-addressed rows of `blobs.lance`").

## 3. Rates no design can carry on one node

These are bandwidth limits, not latency limits. They are listed once here and not repeated as
cases. Bytes per second = `r × s`; one 10 Gbit link carries 1.25 GB/s, 0.94 GB/s at the 75% gate.

| Element | 1 el/s | 100 el/s | 10k el/s | 1M el/s |
|---|---|---|---|---|
| 8 B int (60 B on an edge) | 60 B/s | 6 KB/s | 0.6 MB/s | 60 MB/s: fits |
| 30 KB audio | 30 KB/s | 3 MB/s | 300 MB/s: fits 10 GbE (24%), **2.4× over 1 GbE** | 30 GB/s: **needs ≥ 32 links at 75%** |
| 300 MB video | 300 MB/s: fits 10 GbE, **2.4× over 1 GbE** | 30 GB/s: ≥ 32 links | 3 TB/s: no | no |
| 2 GB checkpoint | 2 GB/s: **≥ 3 links at 75%** | 200 GB/s: no | no | no |

Where a case below uses one of these rates it is spread over the nodes this table names, and the
store's total bandwidth is then the next limit (unverified for R2 and S3).

## 4. Cases

Index of the cases. "Verdict" is the target as written in `redesign-requests.md` §6e–6f and
`redesign-step4.md`, with P1 holding; "fails" names the fix in §5.

| ID | Op rate | Element | Latencies | Nodes / workers | CPU / GPU | Limiting link | Verdict |
|---|---|---|---|---|---|---|---|
| LT001 | 1–1M el/s | 8 B int rows | 0.2/20/150/170 | 1 / 1 | CPU | none (CPU first) | fails 1M at ≥ 20 ms as written (F1) |
| LT002 | 1–10k | 30 KB inline | 0.2/20/150/170 | 1 / 1 | CPU | store bandwidth on 1 GbE | keeps on 10 GbE |
| LT003 | any | 2 GB, 1 GB/s | 150, 170 | 1–2 | any | `Pipe`/TCP ramp | fails (F2, F3) |
| LT004 | 1, 100 appends/s | rows | 150; 150/170/20 | 1 / 1, 10 clients | CPU | coordinator↔store cycles | keeps (client must batch) |
| LT005 | 1–1M | 16 B keys | local disk | 1 | CPU | disk IOPS | fails 1M at 1B entries (F5) |
| LT006 | 1–1M | 10 KB pages | 170 | 1 | CPU | store GET rate | fails ≥ 10k (F5) |
| LT007 | per lease | 2.6 MB tails × 15 | 170 | 100 | any | none | keeps |
| LT008 | 100M entries/s | 16 B keys | 20 | 100 | CPU | coordinator link | fails (F6) |
| LT009 | 100 | 30 KB blob | 0.2/20/150/170 | 2 | GPU | none | keeps |
| LT010 | 10k | 30 KB blob | 170 | 1–100 | any | none (pack order) | keeps |
| LT011 | 1 (4) | 300 MB blob | 150, 170 | 1–2 | CPU | node↔store bandwidth | keeps 1; fails 4 today (F7) |
| LT012 | 1 per round | 2 GB | 0.2/20/150/170 | 2 | GPU | node↔node bandwidth | keeps (peer); store today fails (F7) |
| LT013 | 10k × 100 nodes | 30 KB random | 170 | 100 | any | store GET rate | fails (F8) |
| LT014 | 1–1M | 8 B int | 0.2/20/150 | 2 | CPU | none | keeps; fails today (F11) |
| LT015 | 1 GB/s | 1 KB rows | 20, 150 | 2 | GPU | TCP buffers | fails without P1 (F4) |
| LT016 | 10k → 100 | 100 B, 30 KB | 150 | 2 | CPU | consumer's disk | keeps with F13 |
| LT017 | 10k → 100 | 100 B | 150 | 2 | CPU | consumer op | keeps; memory F12 |
| LT018 | 300 MB/s × 3 | rows | 150, 170 | 4 | CPU | reader's store link | keeps with F13 |
| LT019 | 99 × 12.6 MB/s | rows, cells | 150 | 100 | any | receiver NIC | keeps; credit F12 |
| LT020 | 1M | 8 B int | 150 | 1 → 100 | CPU | none | keeps |
| LT021 | 1.25 GB/s per node | rows | 150 | 100 × 100 | any | each NIC | keeps with F12 |
| LT022 | 10k | 8 B cells | 150 | 2 | GPU | none | keeps |
| LT023 | 1 GB/s | rows | 150 | 2 | any | reconnect | keeps |
| LT024 | 1M | 8 B int | any | 1 / 1 | CPU | node runtime CPU | fails (F14) |
| LT025 | 1M | int, record, `Path` | none (shm) | 1 / 1–10 | CPU | Python or node CPU | per-shape numbers |
| LT026 | 1, 100 | any, 1 s per row | any | 1 / n | CPU (API) | lanes, `WORKER_REQUESTS` | fails 100 (F15) |
| LT027 | 30 takes/s | 30 KB audio | 150/170/20 | 1 / 2–5 | GPU (5090) | GPU | keeps |
| LT028 | 640 | 30 KB blob | 170 | 1 / 1 | GPU | store latency | fails as written (F16) |
| LT029 | 1, 10k | small text | none | 1 / 1 | GPU | input rate | keeps with F17 |
| LT030 | GPU rate | batch of 64 | none | 1 / 1 | GPU | GPU | keeps |
| LT031 | any | batch 32–256 | none | 1 / 1 | any | repeated compute | fails at 1% failures (F18) |
| LT032 | 1 GB/s | examples | 170 | 2 | GPU | disk or store | keeps with F13 |
| LT033 | cycles | commits | 0.2/20/150 | coordinator | CPU | coordinator↔store | keeps rows; versions F19 |
| LT034 | cycles | 2.4–38 MB manifests | 20, 150 | coordinator | CPU | coordinator link | fails if unpaced (F19) |
| LT035 | 10k × 100 | 100 B | 150/170/20 | 100 | CPU | none | keeps |
| LT036 | 1M × 100 | 8 B int | 20 | 100 | CPU | S3 PUT rate, manifests | fails unpaced (F8, F19) |
| LT037 | per interval | inline parts | 150 | 100 | any | coordinator link (1 GbE) | fails on 1 GbE (F20) |
| LT038 | 50 | 8 B, 4 KB | 170 | 1 | any | node↔store bytes | keeps |
| LT039 | 1/min × 100 | any | 150 | 100 | any | none | fails durability (F21) |
| LT040 | 1 × 1,000 tables | rows | 20 | 1 | any | coordinator CPU | keeps (CPU unverified) |
| LT041 | cycles | commits | 20 | 100 | — | none with pacing | keeps |
| LT042 | 4,800 msg/s | messages | 150 | 100 | — | coordinator CPU (unverified) | keeps |
| LT043 | 100 jobs/s | 1 row | 150 | 1+ | CPU | planning CPU | fails today, keeps target (F22) |
| LT044 | 1/s per node | 1 KB | 150 | 100 | — | none | keeps; fails today (F23) |
| LT045 | per job | 382 KB lease | 150 | 100 | — | TCP slow start | fails without F3 |
| LT046 | 366k rows/s | 300 B | — | 100 | — | none | keeps |
| LT047 | 10k rows/s per node | 150 B | — | 100 | — | store capacity | keeps |
| LT048 | 1M lines/s per node | 100 B | — | 100 | — | store total bandwidth | keeps per node |
| LT049 | any | spill | local | 1 | any | local disk | keeps (pause) |
| LT050 | 1M × 100; 300 MB/s × 100 | files, parts | 170 | 100 | — | S3 PUT rate | fails with Lance parts (F8) |
| LT051 | throttled | requests | 170 | any | — | store rate | fails as today (F9) |
| LT052 | 300 → 100 MB/s | blobs | 170 | 1 / 8 | any | store bandwidth | keeps; disk F24 |
| LT053 | 1 per checkpoint | 2 GB | 170 | 1 | GPU | Lance writer | fails today (F10) |
| LT054 | 1M × 100 | 8 B int | 170 | 100 | CPU | S3 GET rate | fails 11% (F8) |
| LT055 | 10k | 100 B | 150/170/20 | 1 | CPU | none | keeps |
| LT056 | any | any | 0.2 | any | CPU | CPU per request | CPU-bound |
| LT057 | 10k calls/s | calls | 0.2/20/150 | client + 1 | any | `UNANSWERED` | fails (F25) |
| LT058 | 1 parent → 1k children/s | rows | 150 | 2 | CPU | none | keeps |
| LT059 | 1 round | 2 GB | 150, 170 | 2 | GPU | checkpoint PUT | fails today (F10) |
| LT060 | cancel | windows | 150 | any | any | pending uploads | keeps |
| LT061 | 300 MB/s | 64 MB files | 150/170/20 | 1 | any | today's commit log | keeps; fails today (F11) |


#### Group: Input read-ahead from the store

### LT001. Narrow input rows (8 B ints) read ahead fragment by fragment
- User does: `t = p.table("t", rows)` with 1B int rows already committed; `t["y"] = f(t.x)` with `f` a cheap batched op; `p.run(t)` on 1 node, CPU worker. Op rates 1 / 100 / 10k / 1M el/s.
- Expected: `fg.edges` for `y` shows `starved_s` ≈ 0 after the first fragment; rows/s ≥ 75% of the op rate at 0.2, 20, 150 and 170 ms to the store.
- Data moves: store → node (ranged GETs of uncovered fragments, `redesign-step4.md` §6); node → worker over shm; nothing else per row.
- Requests, step by step: per fragment (65,536 rows ≈ 3.9 MB at ≈ 60 B/row, §2): 1. tail GET, node→store (1); 2. page GETs of the read columns (`x`, `_id`, `_pos`, one GET each since each is under 16 MiB, `object_store.rs:100–104`), in parallel (1). So `c = 2` sequential round trips, then 3.1 ms of transfer at 1.25 GB/s.
- Little's law: fragments per second `= r / 65,536`; fragments in flight `N = r / 65,536 × (2L + 3.1 ms)`; the target keeps `2N` (rounded up, at least 1 ahead).
- Note: superseded by interfaces.md §4.2 / §9.3: fragments now hold up to 2^21 rows, so "fragment" in this case reads as "65,536-row unit of ranged page GETs"; read-ahead depth is counted in bytes by the `Pipe` window (interfaces.md §2.1), not in whole fragments, and the per-unit GET counts below hold unchanged.

  | r | L = 0.2 ms | 20 ms | 150 ms | 170 ms |
  |---|---|---|---|---|
  | 1 el/s, 100, 10k | 1 fragment ahead (N ≤ 0.06) | 1 | 1 | 1 |
  | 1M el/s (15.3 fragments/s) | N = 0.05 → 1 ahead, 3.9 MB | N = 0.66 → 2 ahead, 7.8 MB | N = 4.6 → 10 ahead, 39 MB | N = 5.2 → 11 ahead, 43 MB |

- Rate each link allows: with the window above, `min(r, …)` = `r` at every latency: the store link is never the limit for ints (60 MB/s is 4.8% of 10 Gbit).
- **§6e as written does not hold this.** It starts the next fragment's reads "when the current one is half consumed", i.e. one fragment ahead. That allows `32,768 / (2L + 3.1 ms)` el/s: 9.4M at 0.2 ms, **760k at 20 ms (76%: passes the gate only just), 108k at 150 ms (11%), 95k at 170 ms (9.5%)**. Fix: the read-ahead depth is the `Pipe` window, `⌈2 × r × (2L + t) / 65,536⌉` fragments, in bytes at most `2 × BW × L`; the trigger is "window has room", never "half consumed".
- Counts (1M elements, 170 ms): 15.3 fragments × 4 GETs = 61 GETs, request time 10.4 s, sequential steps 2 at start (§6d G.3–4) and 0 after; steady 61 GET/s per node at 1M el/s.
- Memory and disk: 43 MB of read-ahead in the node memory budget at 1M el/s and 170 ms; 0 disk.
- Limiting link: none once the depth follows the window; the node runtime's CPU limits first (LT024).
- Invariants / owner rules: invariants 7, 12, 13; notes `performance-target-80pct`, `plan-ahead-for-scale`.
- Today's code: a stage scans its fixed version through Lance (`crates/store/src/tables/handle/read.rs:10`, batches of 65,536, 64 IOs in flight `object_store.rs:83`); a lease node over a growing upstream polls the latest version every 200 ms (`TAIL_POLL`, `crates/node/src/execution/stages/table.rs:1762`): an upstream row waits up to 200 ms + a reopen.
- Target module: `Pipe` in `fg-protocol` (§6f), "node → store: input read-ahead" row; stage driver.
- Covered by test: none: new test needed: `test_read_ahead_keeps_rate_at_150ms` (Rust, `Pipe` over a latency-injecting object store, 1M rows, rate at 150 ms ≥ 75% of rate at 0.2 ms).

### LT002. Wide input rows (30 KB inline values) read ahead by bytes
- User does: a table whose column holds 30 KB values inline (a 7,680-float embedding, not a blob); `t["y"] = f(t.emb)`; 1 node; op rates 1 / 100 / 10k el/s (1M el/s is 30 GB/s: §3).
- Expected: as LT001.
- Data moves: store → node (ranged GETs); node → worker over shm (a 30 KB value is a 1 MB-class batch body, shm since ≥ 64 KiB, `shm.rs:15`).
- Requests, step by step: a fragment closes at 64 MiB (`config.rs:21`), so it holds 64 MiB / 30 KB = 2,184 rows. Per fragment: tail GET (1), then page GETs of 64 MiB: 4 GETs of 16 MiB in parallel (1), then 54 ms of transfer.
  Note: superseded by interfaces.md §4.2: fragments have no 64 MiB byte cap (up to 2^21 rows, ≈ 63 GB at 30 KB rows); read "fragment" here as a 64 MiB read unit of ≤ 16 MiB ranged GETs. The GET size, the window and the rates below are unchanged.
- Little's law (bytes): in flight `= r × 30 KB × (2L + 54 ms)`; target 2×.

  | r | 0.2 ms | 20 ms | 150 ms | 170 ms |
  |---|---|---|---|---|
  | 1 el/s (30 KB/s) | one page-sized request (floor) | floor | floor | floor |
  | 100 el/s (3 MB/s) | 0.3 MB | 0.6 MB | 2.1 MB | 2.4 MB |
  | 10k el/s (300 MB/s) | 33 MB | 57 MB | 213 MB | 236 MB |

  At 10k el/s and 170 ms: 236 MB ≤ the 425 MB cap, so the window allows `r`. At 0.2 ms the cap `2 × BW × L` is 0.5 MB, below one 16 MiB GET: the floor of one request decides, and one 16 MiB GET in flight carries `16 MiB / (0.2 ms + 13 ms)` = 1.27 GB/s, so the floor keeps `r`.
- Rate each link allows: 10 GbE: `r` (300 MB/s = 24% of the link). **1 GbE: 125 MB/s / 30 KB = 4,069 el/s**; the link limits, at its own floor (the gate is met against bandwidth, the op rate is not). Fix: a faster link or more nodes reading disjoint fragments (leases are fragment sets, §4 of `redesign.md`).
- Reads are by page, not whole fragments: at 100 el/s the window is 2.4 MB, not a 64 MiB fragment.
- Counts (10k el/s, 170 ms): 4.58 fragments/s × 5 GETs = 23 GET/s; per 1M elements 458 fragments × 5 = 2,290 GETs, request time 389 s summed (in parallel, not on the path); sequential 2 at start.
- Memory and disk: **236 MB per input stage at 10k el/s, 170 ms**: above the 64 MiB a stored queue keeps (`memory.rs:22`). Count it against the node memory budget, or let read-ahead land in the block cache on disk (`crates/store/src/disk.rs`, `DiskCache`) so memory holds one page per column. unverified: whether every ranged read today is written through to the block cache.
- Limiting link: none on 10 GbE; node↔store bandwidth on 1 GbE.
- Invariants / owner rules: 7, 12, 13; `performance-target-80pct` ("a 5 GB/s network must carry 4 GB/s whatever the data is").
- Today's code: as LT001.
- Target module: `Pipe` (read-ahead row of §6f).
- Covered by test: none: new test needed: `test_wide_rows_read_ahead_bounded_by_window`.

### LT003. Pipe and TCP ramp at the start of a read or a stream
- User does: any job whose first big transfer starts on an idle link: a 2 GB checkpoint read from the store at 170 ms, or the first batches of a 1 GB/s edge at 150 ms.
- Expected: the transfer reaches 75% of the link within 1 RTT of its start.
- Data moves: store → node, or node → node.
- Requests, step by step: §6f measures bandwidth "from its own replies", so a new `Pipe` starts at one request and grows. If each RTT's window is twice the bytes acked in the last RTT, it doubles per RTT: ramp = `⌈log₂(W_target / W_0)⌉` RTTs.
  - Store read, `W_0` = one 64 KiB block (`object_store.rs:98`), target 425 MB at 170 ms: `⌈log₂(6,486)⌉` = 13 RTT = **2.2 s**, moving ≈ 425 MB meanwhile. A 2 GB read then takes 2.2 + (2 GB − 0.43 GB) / 1.25 GB/s = **3.5 s against a floor of 0.17 + 1.6 = 1.77 s: 51%, fails.**
  - Edge, `W_0` = 64 MiB floor (§3.1), target 375 MB at 150 ms: `⌈log₂(5.6)⌉` = 3 RTT = 0.45 s: a 2 GB push takes 1.6 + 0.45 + 0.15 ≈ 2.2 s against 1.75 s: 80%, passes.
  - TCP under the `Pipe`: after an idle period Linux restarts slow start (unverified default `tcp_slow_start_after_idle=1`) from ≈ 14.6 KB: to 375 MB is `⌈log₂(25,700)⌉` = 15 RTT = 2.25 s at 150 ms. The 49 KB lease that took 0.376 s instead of 0.075 s (`redesign-requests.md` §2.2, O6) is this effect.
- Fix: a `Pipe` starts at the window last measured to the same peer and link kind (kept in the node's memory, one number per peer), not at one request; 2 GB then takes 0.17 + 1.6 = 1.77 s. `fg node --check` reports `tcp_slow_start_after_idle` and `tcp_rmem` (LT015) and warns, without changing them (invariant 45, interfaces.md §2.1 "Sockets"); path messages stay ≤ 14 KB so TCP slow start after idle costs them nothing (interfaces.md §9.3 rule 1); a framed connection idle for > 1 s sends nothing extra.
- Counts: ramp RTTs above; no extra requests (same requests, fewer in flight early).
- Memory and disk: none beyond the window.
- Limiting link: the ramp, not the link, for any transfer under ≈ 13 × L × BW (2.8 GB at 170 ms).
- Invariants / owner rules: 7, 18; `performance-target-80pct` ("keep the bandwidth-delay product in flight").
- Today's code: no shared window; Lance keeps 64 reads in flight from the first request (`object_store.rs:83`), which avoids the app ramp but not TCP's.
- Target module: `Pipe` (window state per peer).
- Covered by test: none: new test needed: `test_pipe_starts_at_last_window_for_peer`.

### LT004. Trickle input: rows appended one at a time to a followed table
- User does: `t = p.table("inbox")` (editable); a `follow=True` job `p.run(p.table("out", f(t.x)), follow=True)`; clients call `t.append([row])` at 1 el/s, then at 100 el/s from 10 clients.
- Expected: each appended row computed within append + 0.5 RTT + 1 GET; no 200 ms poll.
- Data moves: client → coordinator (rows in the request); coordinator → store (data ∥ txn, manifest); coordinator → node notice "T is at W" (`redesign-step4.md` §3.3); node → store GET of the new fragment (under 64 KB: 1 GET).
- Requests, step by step (§6d O then P): 1. append, client→coordinator (½); 2. data ∥ txn, coordinator→store (1); 3. manifest (1); 4. reply (½); 5. notice, coordinator→node (½); 6. fragment GET, node→store (1).
- Counts: per row 1 message + 3 store requests + 1 notice + 1 GET. Path to the op: 150 everywhere 0.075 + 0.15 + 0.15 + 0.075 + 0.15 = 0.60 s; 150/170/20: 0.075 + 0.02 + 0.02 + 0.075 (notice) + 0.17 = 0.36 s (the client's reply is off the job's path).
- Rates: at 100 appends/s the coordinator's queue for `inbox` commits once per cycle (`redesign-step4.md` §4.2): a cycle is 2 requests = 40 ms at 20 ms, so 25 cycles/s and 4 appends per cycle; at 150 ms to the store 3.3 cycles/s and 30 appends per cycle: group commit keeps 100/s at every latency. The node's GETs: 100/s × 0.17 s = 17 in flight, 34 with the 2× rule: well under 64.
- **One client appending row by row cannot do 100/s**: `t.append` waits for its reply, so one client gets 1 / 0.45 s = 2.2 appends/s at 150 ms, 1 / 0.19 s = 5.3 at 150/170/20. That is Little's law on the client: it needs `r × 0.45` = 45 appends in flight. Fix is the user's (append lists of rows); the docs of `append` say so. Not a framework limit.
- Fragments: each append is a new 1-row fragment: 100/s = 360k fragments/hour; compaction when a table has 64 fragments under `FRAGMENT_ROWS` / 4 rows (interfaces.md §4.2; today after 64 commits, `handle.rs:62`) keeps the count bounded, but each compaction is a commit of the same table and takes one cycle from the appends (one commit per table in flight).
- Memory and disk: negligible.
- Limiting link: coordinator↔store commit cycles at 150 ms everywhere (3.3/s), still enough by grouping.
- Invariants / owner rules: 13, 10; `act-dont-ask-dont-inflate` (the user's own batching is not ours to add).
- Today's code: `follow_edits` polls every 200 ms (`redesign-step4.md` §2: `table.rs:1055–1124`); settle by flush plus `latest_version`.
- Target module: publish and group commit (coordinator); notice push; stage driver.
- Covered by test: none: new test needed: `test_follow_append_reaches_op_without_poll`.

#### Group: Cache probes

### LT005. Probes with warm index pages (on the node's disk)
- User does: `p.run(t)` over 1M new rows whose op `f` has a 1B-entry `cache:f` (shared op cache, other tables computed it); pages already on the node's disk.
- Expected: probes cost no network; rows/s ≥ 75% of the op rate.
- Data moves: none on the network; probe reads local pages.
- Requests, step by step: per batch of ≤ 4,096 uncovered rows: 1. look up each key's page in the page table (memory); 2. read each distinct page from local disk; 3. compare.
- Counts: 0 network requests per batch. Local reads: a batch of 4,096 random keys over P = 10⁹ / 512 = 1.95M pages touches ≈ 4,096 distinct pages = 4,096 reads of 10 KB = 41 MB per batch.

  | r | batches/s | local page reads/s | bytes/s from disk |
  |---|---|---|---|
  | 1, 100 el/s | ≤ 1 | ≤ 100 | ≤ 1 MB/s |
  | 10k el/s | 2.4 | 10k | 100 MB/s |
  | 1M el/s | 244 | 1M | 10 GB/s |

- **1M el/s cannot be kept from disk.** 1M random 10 KB reads/s is ≈ 2.5M 4 KiB IOPS and 10 GB/s, beyond one NVMe (unverified per host; typical consumer NVMe ≈ 0.5–1M 4 KiB IOPS). It holds when the cache's index fits in RAM: 1.95M pages × 10 KB = 20 GB per op cache at 1B entries. A cache of ≤ 10M entries (200 MB of pages) is RAM-resident and keeps 1M el/s.
  - Fix, simplest: probe a batch only for keys that may exist. Lance 13 has a bloom-filter scalar index (`lance-index-13.0.0/src/scalar/bloomfilter.rs`); at about 10 bits per key it is 1.25 GB per 1B keys and turns a miss into memory work. unverified: Lance's filter is per zone, so whether a probe tests one filter or every zone's filter is not known; settle by reading `bloomfilter.rs` search before choosing it.
  - Rows covered by coverage (step 1) are never probed, so this cost exists only for new rows.
- Memory and disk: pages on disk 20 GB per 1B-entry cache (beyond the 3 GB dev-box budget; within the 64 GiB default).
- Limiting link: local disk IOPS.
- Invariants / owner rules: 12 (1B objects), 10 (smart reprocess); `ui-scale` (no O(rows) per step); acceptance C-PERF-002 (merge probe ≥ 10M keys/s, `acceptance_checklist.frozen.md:745`, for keys in position order only).
- Today's code: one probe per batch (`docs/design.md` §7, "one search of the scalar key index", `IN` lists of 2,048 for the unindexed part); BTree pages 512 keys (`cache/store.rs:423`).
- Target module: op cache (probe).
- Covered by test: none: new test needed: `test_probe_of_new_keys_reads_no_page_on_filter_miss`.

### LT006. Probes with cold index pages (not on the node's disk)
- User does: as LT005 on a fresh node, 150/170/20 topology.
- Expected: a probe pays at most one page GET (`redesign-step4.md` §6: the page lookup is pushed, so no second round trip).
- Data moves: store → node, page GETs of 10 KB.
- Requests, step by step: per batch: 1. page lookup in memory (pushed); 2. page GETs for distinct pages not on disk, in parallel (1); 3. compare. So `c = 1` per batch, at 170 ms.
- Little's law: page GETs per second ≈ keys per second while pages are cold (random keys); GETs in flight = r × 0.17, target 2×.

  | r | GET/s | in flight (2×) | verdict |
  |---|---|---|---|
  | 1 el/s | 1 | 1 | keeps; each element waits one 0.17 s GET, rate kept by depth |
  | 100 el/s | 100 | 34 | keeps |
  | 10k el/s | 10k | 3,400 | **fails**: 10k GET/s from one node is above S3's 5,500 GET/s per prefix (unverified figure); 3,400 connections in flight |
  | 1M el/s | 1M | 340k | **fails** by 3 orders of magnitude |

- Fix: when a lease's uncovered rows exceed the cache's pages / 8 (more probes than one pass over the index would cost), the node reads the whole index segment with 16 MiB ranged GETs instead: 20 GB / 16 MiB = 1,220 GETs, 20 GB / 1.25 GB/s = 16 s once per node per cache, then LT005 applies. At 10k el/s that is paid back after 1.6M rows. With the filter of LT005, only probable hits fetch pages: 1% false positives at 1M el/s = 10k GET/s, still too many cold; so the segment read is needed above ≈ 1k el/s cold.
- Page lookup size: 1.95M pages × ≈ 24 B (first key + offset; unverified layout) = 47 MB per 1B-entry cache. Pushing it with every lease to 100 nodes is 4.7 GB from the coordinator; the target pushes only new segments' lookups (a 64k delta = 128 pages ≈ 3 KB) and a fresh node GETs the old ones from the store (1 GET of 47 MB, 38 ms at 1.25 GB/s + 0.17 s).
- Counts (100 el/s, 170 ms): 100 GET/s, per 1M elements 1M GETs (cold), request time 170k s summed, 1 step per batch, beside the path once the window is full.
- Memory and disk: pages land on disk; 34 × 10 KB in flight.
- Limiting link: node↔store request rate (S3 per-prefix GET limit, unverified) above ≈ 1k el/s cold.
- Invariants / owner rules: 12, 18 (fast boot on a fresh node).
- Today's code: page misses are sequential per segment (`redesign-requests.md` §6e table); a BTree segment costs `page_lookup.lance` then `page_data.lance` (2 r cold, `redesign-step4.md` §6).
- Target module: op cache; `Pipe` (node → store).
- Covered by test: none: new test needed: `test_cold_probe_reads_segment_when_probes_exceed_pages`.

### LT007. The unindexed tail of each op cache, read once per lease
- User does: the speech graph (15 ops, 15 caches) on 100 nodes; each cache has up to 64k unindexed entries (`redesign-step4.md` §5).
- Expected: each lease reads each cache's tail once, in parallel with its input; no tail read per batch.
- Data moves: store → node.
- Requests, step by step: at lease start, in the same wave as the input GET: per cache, tail GET (1) then data GETs (1): 2 steps for all 15 caches in parallel.
- Counts: entry size unverified (16 B key + reference to the cell ≈ 40 B assumed; settle from `cache/store.rs` schema): 64k × 40 B = 2.6 MB per cache, 39 MB for 15 caches per lease. At 150/170/20: 0.34 s + 39 MB / 1.25 GB/s = 0.37 s, overlapping the input read. 100 nodes: 3.9 GB of tail reads from the store per job start, 30 GETs per node, 3,000 GETs in the first second (under 5,500/s per prefix only because caches are separate datasets, separate prefixes).
- Rate: not a per-element cost; probe of the tail is a hash lookup in memory per key.
- Memory and disk: 39 MB per node in memory (hash maps of the tails); grows to 64k × 15 per lease regardless of rate.
- Limiting link: none.
- Invariants / owner rules: 18; `plan-ahead-for-scale`.
- Today's code: `UNINDEXED_ROWS` 10,000 (`crates/store/src/cache/store.rs:396`) with an index fold at job end, on the path (`redesign-baseline.md`: 7.9 of 27.6 s).
- Target module: op cache; lease (heads and unindexed fragments are named in the lease, `redesign-step4.md` §6).
- Covered by test: none: new test needed: `test_cache_tail_read_once_per_lease`.

### LT008. Index deltas under a high entry rate
- User does: 100 nodes, each computing a cheap op at 1M el/s into one shared `cache:f`.
- Expected: probes stay one page GET per key or less; the index keeps up.
- Data moves: coordinator → store (index delta builds, after replies, `redesign-requests.md` §6c "cache index delta").
- Requests, step by step: a delta segment every 64k unindexed entries: lookup, data, txn, manifest = 4 requests (§6c).
- Counts: 100M entries/s / 65,536 = **1,526 deltas/s = 6,100 requests/s** at the coordinator↔store link, and 1,526 new segments per second for every probe to search (each segment has its own page lookup).
- Verdict: **fails**: a probe must consult every segment's lookup, so after 1 minute there are 92k segments. `OptimizeOptions.num_indices_to_merge` (`redesign-step4.md` §5) merges them, but a merge rewrites the merged segments' pages.
- Fix: the delta size follows the rate, not a fixed 64k: one delta per commit cycle of the cache (≤ 25/s at 20 ms) holding all entries of that cycle, and tiered merging (merge when 8 deltas of one size exist: log₈ segments, ≈ 10 at 1B entries). Requests: ≤ 4 × 25 = 100/s. Each tier rewrite costs its bytes once per level: ≈ 16 B × 1B × log₈(1B / 64k) ≈ 16 GB × 4.6 = 74 GB rewritten while the cache grows to 1B entries; at 100M entries/s that takes 10 s, so 7.4 GB/s of rewrites: **5.9× the coordinator's 1.25 GB/s link**; fix: index builds run on the nodes (≈ 74 MB/s each over 100 nodes, 6% of a link) and the coordinator only commits them.
- Note: superseded by interfaces.md §4.3: the delta threshold stays 65,536 unindexed entries (so deltas per entry are unchanged against redesign-requests.md §6c), deltas also run during the job, and tiered merges keep ≤ 8 live segments; the coordinator builds them (§4.2 "Indexes"). The node-side build above is not adopted there.
- Memory and disk: per-build sort in 64 MB, spill (`LANCE_MEM_POOL_SIZE`, `crates/core/src/memory.rs:36`).
- Limiting link: coordinator↔store bytes for index rewrites at ≥ 10M entries/s total.
- Invariants / owner rules: 12; `plan-ahead-for-scale`.
- Today's code: `max(10 000, indexed/4)` unindexed before a fold (`redesign-step4.md` §5, `store.rs:387` there), so 250M keys stay unindexed at 1B.
- Target module: op cache (background index).
- Covered by test: none: new test needed: `test_cache_deltas_merge_in_tiers`.

#### Group: Blob fetch: peer vs store

### LT009. Small blobs (30 KB audio) at 100 el/s, latency-bound
- User does: `segs["mos"] = mos(segs.clean)`; `clean` is a 30 KB blob written on m1; `mos` runs on m2 (GPU) at 100 el/s; 0.2 / 20 / 150 ms and 150/170/20.
- Expected: m2 fetches from m1 (peer first, `redesign-requests.md` §6f); `fg.calls.blob_s` ≈ 0 per batch after the first.
- Data moves: m1 → m2 peer stream; store only for blobs no node holds.
- Requests, step by step: per blob: request to the peer (1), streamed reply ≤ 1 MiB so no extra ack (§6c: `1 + ⌈size / 1 MiB⌉` = 2 messages per blob counting the ack).
- Little's law: in flight `2 × 100 × L` blobs = 0.04 / 4 / 30 blobs (peer at 0.2/20/150), × 30 KB = 1.2 KB / 120 KB / 0.9 MB. From the store at 170 ms: 34 blobs, 1 MB.
- Rate each link allows: today one `Fetch` per blob when the worker asks (§6e table): **1 / L = 6.7 el/s at 150 ms (6.7%), 50 el/s at 20 ms (50%), fails both**; with the window: 100 el/s at every latency. Bytes: 3 MB/s, 0.24% of 10 Gbit.
- Counts (150 ms): 100 peer requests/s; per 1M elements 1M requests (or fewer when blobs of one pack go in one request: up to 64 per batch, `BLOB_READS` `blobs.rs:49`); 0 sequential steps after the first batch.
- Memory and disk: 0.9 MB in flight; blobs land in m2's disk cache, pinned while given to the worker (`redesign-step3.md` §5).
- Limiting link: none with the window; today the per-blob round trip.
- Invariants / owner rules: 5 (smart networking), 13; `local-node-disk-cache`.
- Today's code: `fetch_many` before the worker call, 64 MiB in flight per process (`docs/features/execution.md:53–61`); peers first (`tests/test_partitions.py::test_sim_blobs_come_from_the_peer_then_from_the_store_when_it_is_cut_off`).
- Target module: `Pipe` ("node → store / peer: blob fetch").
- Covered by test: `tests/test_workers.py::test_chunks_of_one_row_fetch_their_blobs_while_others_compute` (behaviour, not rate); new: `test_peer_blob_fetch_rate_at_150ms`.

### LT010. Small blobs at 10k el/s from the store, request-bound
- User does: as LT009 but 10k el/s and no node holds the blobs (a rerun on a fresh node), 170 ms to the store.
- Expected: 300 MB/s of blobs arrive; rows/s ≥ 75% of 10k.
- Data moves: store → node, ranged GETs of packs.
- Requests, step by step: one hash lookup per batch (memory or `blobs.lance` index), then ranged GETs; neighbours in one pack share one read of ≤ 8 MiB when the gap is ≤ half the bytes (`docs/features/execution.md:53–58`).
- Little's law: bytes in flight 2 × 300 MB/s × 0.17 = 102 MB ≤ 425 MB cap.
- Rate each link allows, by how blobs sit in packs:
  - Read in production order from big packs (a producer at ≥ 100 el/s writes packs over 256 KB, node-written, one per fragment or interval): an 8 MiB read holds 273 blobs; 10k / 273 = 37 GET/s; today's 64 MiB budget (`blobs.rs:53`) allows 64 MiB / 0.17 = 376 MB/s ≥ 300 MB/s: **keeps 10k el/s**, at 67% of S3's 5,500 GET/s per prefix for 100 nodes (3,700 GET/s, unverified figure).
  - Read in random order (one blob per read): request-bound; derived once in LT013.
- Counts (ordered, 170 ms): 37 GET/s, per 1M elements 3,700 GETs; 1 step per batch, beside the path.
- Memory and disk: 102 MB in flight (memory); disk 300 MB/s into the disk cache: a 3 GB budget fills in 10 s unless blobs leave once the worker has them (pinned only while handed, `redesign-step3.md` §5).
- Limiting link: none (in pack order).
- Invariants / owner rules: 7; `performance-target-80pct` ("tiny files… per-request overheads must never be the bottleneck").
- Today's code: `READ_BYTES`/`READ_MIN` (`blobs.rs:53–54`).
- Target module: `Pipe` (blob fetch); blobs.
- Covered by test: `tests/test_workers.py::test_a_batch_fetches_the_blobs_its_worker_opens_many_at_a_time` (behaviour); new: `test_ordered_blob_reads_share_pack_ranges`.

### LT011. Large blobs (300 MB video) at 1 el/s, bandwidth-bound
- User does: `frames = decode(videos.file)`, 300 MB videos, 1 el/s, on one node, 170 ms to the store; also a peer at 150 ms.
- Expected: 300 MB/s arrive (24% of 10 Gbit); the worker starts on a video while the next one downloads.
- Data moves: store → node (8 MiB ranged GETs in parallel), or peer → node stream.
- Requests, step by step: per video: lookup (memory), then 36 ranged GETs of 8 MiB (`BLOB_CHUNK`), in flight up to the window; the worker gets the path when the last piece lands.
- Little's law: 2 × 300 MB/s × 0.17 = 102 MB in flight = 13 GETs of 8 MiB.
- Rate each link allows: today `READ_BYTES` 64 MiB in flight per process (`blobs.rs:53`) → 64 MiB / 0.17 s = 376 MB/s = **1.25 videos/s: keeps 1 el/s**, but a 4 el/s op (1.2 GB/s, 96% of 10 GbE) gets 31% of its rate. With the window (425 MB at 170 ms) the link limits: 1.25 GB/s = 4.2 el/s, 3.1 el/s at the 75% gate. Peer at 150 ms: credit 375 MB, the same 4.2 el/s.
- With default buffers (P1): the store path uses ≥ 13 connections and is unaffected; the peer path at 150 ms is one connection: 28 MB/s = 0.09 videos/s, **9% of 1 el/s: fails**.
- Counts: per video 1 + 36 GETs (store) or 1 + 300 acks (peer, one per MiB, §6c); per 1M videos 37M GETs; 1 sequential step per video (the last piece), overlapped with the previous video's compute when 2 batches are queued (LT028).
- Memory and disk: 102 MB in flight (memory); 300 MB per video on disk, pinned while the worker reads it; with 2 batches of 1 video per process: 600 MB pinned. On the 3 GB dev-box budget that is 20% per process.
- Limiting link: none at 1 el/s; node↔store bandwidth above 3.1 el/s.
- Invariants / owner rules: 7, 13; `performance-target-80pct`.
- Today's code: `READ_BYTES` 64 MiB (`blobs.rs:53`); the budget comes from a constant, not from `2 × BW × L`.
- Target module: `Pipe` (blob fetch window replaces `READ_BYTES`).
- Covered by test: none: new test needed: `test_large_blob_fetch_reaches_75pct_of_link_at_170ms`.

### LT012. 2 GB checkpoint: peer fetch vs store
- User does: S5 loop: `rl_update` on m2 yields a 2 GB checkpoint; `propose` on m1 reads the latest one (`redesign-requests.md` §4 S5, §6d K).
- Expected: m1 gets it from m2 at link speed; the store is not read.
- Counts: per checkpoint 1 push + 1 request + 2,048 pieces + ≤ 2,048 acks (peer), or 256 GETs of 8 MiB (store); sequential: ½ + 1 + bytes / bandwidth.
- Data moves: m2 → m1 peer stream (request, then streamed pieces); m2 PUTs it to the store beside the path (LT053).
- Requests, step by step: 1. checkpoint row push m2 → m1 (½); 2. fetch request m1 → m2 (½), then 2,048 pieces of 1 MiB with ≤ 1 credit ack per MiB (§6c: `1 + ⌈2 GB / 1 MiB⌉` = 2,049).
- Little's law: 2 × 1.25 GB/s × 0.15 = 375 MB credit at 150 ms; the 2 GB checkpoint is 5.3 windows.

  | Source | 0.2 ms | 20 ms | 150 ms | 170 ms (store) |
  |---|---|---|---|---|
  | Peer, window 2 × BDP (floor 64 MiB) | 1.6 s | 1.64 s | 1.75 s (+0.45 s ramp from 64 MiB, LT003) | — |
  | Store, 8 MiB GETs, 425 MB window | 1.6 s | 1.62 s | — | 1.77 s (+2.2 s ramp if started from one request) |
  | Store, today's 64 MiB `READ_BYTES` | 1.6 s | 1.62 s (64 MiB / 0.02 s = 3.4 GB/s cap, above the link: link-bound) | — | 64 MiB / 0.17 = 376 MB/s → **5.3 s (33%), fails** |

- With default buffers (P1): the peer fetch is one connection: 2 GB / 28 MB/s = **72 s at 150 ms (2.4%), 9.5 s at 20 ms (17%)**; the store path (51 GETs, each on its own connection) keeps 1.77 s. (The `READ_BYTES` cap is derived once, in LT011.)

- Rate: one checkpoint per round; a round is bounded by 2 GB / 1.25 GB/s = 1.6 s of link per hop.
- Memory and disk: credit is granted on the receiver's disk (stored edge spills, §3.1): up to 375 MB of m1's disk while the pieces land, then 2 GB in m1's disk cache (pinned while `propose` uses it). The sender keeps unacked pieces for retry: ≤ 375 MB, read back from its own disk copy, not memory.
- Limiting link: node↔node bandwidth (peer); today's `READ_BYTES` at 170 ms (store).
- Invariants / owner rules: 2 (checkpoints), 11, 5; `local-node-disk-cache`.
- Today's code: peer fetch exists (`tests/test_workers.py::test_a_node_fetches_a_blob_from_the_peer_that_announced_it`); stop-and-wait pieces unverified (settle by reading the peer `Fetch` handler for its in-flight count).
- Target module: `Pipe` (peer blob fetch), node host.
- Covered by test: `test_a_node_fetches_a_blob_from_the_peer_that_announced_it` (behaviour); new: `test_peer_checkpoint_fetch_rate_at_150ms`.

### LT013. Random-access small blobs (a filtered view reading 1% of rows)
- User does: `bad = p.view("bad", "SELECT * FROM takes WHERE wer > 0.5")`; `bad["fix"] = redo(bad.audio)`; 30 KB blobs scattered 1 per pack-read; 100 nodes, 10k el/s each, 170 ms to the store.
- Expected: the job is not throttled by the store.
- Data moves: store → nodes, one ranged GET per blob.
- Requests, step by step: lookup, then 1 GET per blob (neighbours rarely within half a read).
- Counts: 100 × 10k = 1M GET/s against one `blobs.lance` prefix: **≈ 180× S3's 5,500 GET/s per prefix (unverified figure)**; a single node at 10k GET/s is 1.8×. object_store retries `SlowDown` with backoff 100 ms → 15 s (`backoff.rs:43–45`), so the job slows to the store's rate with long stalls, not errors, unless 10 retries in 3 min run out (`retry.rs:256–257`) and the batch fails.
- Verdict: **cannot keep 10k el/s per node of random 30 KB blobs from S3** (unverified for R2). Fixes, with costs:
  - read whole pack ranges when the wanted blobs are ≥ 1/16 of a pack's bytes (one 8 MiB GET serves many), trading bytes for requests: at 1% density a 8 MiB read carries 2.8 wanted blobs: 357 GETs/s per node at 10k el/s, 2.8 GB/s of bytes: link-bound at 1.25 GB/s → 4.4k el/s;
  - the store's own limit is per prefix: packs under several prefixes (by hash) multiply the S3 rate (S3 partitions by prefix; unverified how fast it scales);
  - peers hold recently produced blobs (peer first): only cold reruns hit this.
- Memory and disk: 2 × 10k × 0.17 = 3,400 GETs in flight per node (more than any HTTP pool should hold; unverified pool size in object_store's reqwest client).
- Limiting link: store request rate.
- Invariants / owner rules: 12, 7; `performance-target-80pct` (tiny files).
- Today's code: `READ_MIN` 256 KiB per read (`blobs.rs:54`): 256 reads in flight → 1,506 el/s per process at 170 ms.
- Target module: blobs; `Pipe` (request-rate cap per store prefix, LT051).
- Covered by test: none: new test needed: `test_sparse_blob_reads_coalesce_into_pack_ranges`.

#### Group: Node→node edges with credit windows

### LT014. Narrow rows across nodes (8 B ints), 1 to 1M el/s
- User does: `y = f(t.x)` on m1, `z = g(y)` on m2 (placement by workers, `redesign-step4.md` §3.1); op rates 1 / 100 / 10k / 1M el/s; 0.2 / 20 / 150 ms node↔node.
- Expected: `g` sees rows at `f`'s rate; a single row reaches m2 ½ RTT after `f` returns it.
- Data moves: m1 → m2 push stream; credit acks m2 → m1.
- Requests, step by step: per batch one one-way message (½), batches joined up to 1 MiB (`edge.rs:410`) when several are queued, never waiting to fill; ≤ 1 cumulative ack per MiB (§3.1); 1 end marker.
- Little's law: bytes/s = r × 60 B (§2): 60 B/s … 60 MB/s. Window 2 × r × 60 B × L is at most 18 MB (1M el/s, 150 ms), so the 64 MiB floor decides everywhere. The window allows 64 MiB / (60 B × 0.15 s) = 7.5M el/s ≥ r.
- Rate each link allows: `r` at every latency with the credit window. **Today** a lease node pushes and awaits each message (`crates/node/src/execution/split.rs:341–347`, `outlet.push(..).await` per message): batch / L. With 4,096-row batches: 27k el/s at 150 ms (2.7% of 1M), 205k at 20 ms (20%), 1M at 0.2 ms only if the reply costs < 4 ms. **Fails at 20 and 150 ms today.**
- With default buffers (P1): 60 MB/s on one connection at 150 ms is above its 28 MB/s: **466k el/s (47%), fails**; at 20 ms (210 MB/s) 1M el/s is kept.
- Counts per 1M elements (60 MB): 60 batch messages, ≤ 60 acks, 1 end; 0 sequential steps per batch; ½ at the first row and ½ at the end marker. 1 el/s: one 60 B message per second, first row at 75 ms (150 ms).
- Memory and disk: receiver: 4 batches always in memory (`memory.rs:19`), up to 64 MiB in memory, spill beyond; sender: unacked bytes kept for resend, ≤ 18 MB at 1M el/s and 150 ms (what it produced in one RTT × 2).
- Limiting link: none.
- Invariants / owner rules: 13, 15; `performance-target-80pct`.
- Today's code: `split.rs:341–347`, `node.rs:861–878` per `redesign-step4.md` §2 (line drift unverified for `node.rs`).
- Target module: `Pipe` ("node → node: edges"), node host.
- Covered by test: none: new test needed: `test_edge_rate_at_150ms_is_75pct_of_0_2ms` (the §6f per-link test).

### LT015. A 1 GB/s edge (trainer input) at 150 ms: credit window and TCP buffers
- User does: S3: `emo["f0"] = f0_features(emo.audio)` on m1; `train(emo)` (`stream=`) on GPU node m2; the trainer reads ≈ 1 GB/s (`docs/design.md:1453`); node↔node 150 ms.
- Expected: m2 receives 1 GB/s (80% of 10 Gbit); the GPU is never starved by the network.
- Data moves: m1 → m2 push stream.
- Requests, step by step: as LT014: batches of ≤ 1 MiB, ≈ 1,000 messages/s and ≈ 1,000 acks/s.
- Little's law: 1 GB/s × 0.15 s = 150 MB in flight; window 2 × that = 300 MB (≤ the 375 MB cap).
- Rate each link allows:
  - credit only at the 64 MiB floor: 64 MiB / 0.15 = 447 MB/s = **45%, fails**; the target grants `2 × BW × L` measured, 300–375 MB: passes;
  - **TCP under the credit**: one framed connection is limited to `send buffer / L`. With this box's 4 MiB send buffer (P1, §2) that is 4 MiB / 0.15 = **28 MB/s (2.8%)** at 150 ms and 210 MB/s (21%) at 20 ms, whatever the credit. Fix: stripe the edge over k = ⌈rate × L / 4 MiB⌉ = ⌈150 MB / 4 MiB⌉ = 36 connections (interfaces.md §2.1 `PipeOpts.stripe`, redesign-requests.md §6f); no kernel setting is changed (invariant 45), `fg node --check` only reports the limits. Store GETs are not affected the same way: each 8 MiB GET has its own connection, and the 425 MB window holds 51 of them.
- Counts (per 1M elements of 1 KB = 1 GB): 1,000 messages + 1,000 acks; 0 steps per batch.
- Memory and disk: 300 MB in flight: half on the wire, half in socket buffers (kernel memory on both ends, ≤ 36 × 4 MiB ≈ 151 MB each with the striping above); receiver spill: 64 MiB in memory, the rest of what the trainer has not read on m2's disk; epoch 2 reads that spill (LT032).
- Limiting link: TCP send buffer per connection (P1), lifted by striping; then nothing.
- Invariants / owner rules: 11, 13, 45 (no kernel settings); `performance-target-80pct` ("at 170 ms RTT and 4 GB/s that is about 680 MB").
- Today's code: stop-and-wait (`split.rs:341–347`); no socket buffer settings found (unverified: grep for `set_recv_buffer_size` in `crates/protocol/src/transport/net.rs`).
- Target module: `Pipe`; `fg node --check`.
- Covered by test: none: new test needed: `test_edge_reaches_1gbps_at_150ms_striped` (sim with netem 150 ms, default kernel buffers).

### LT016. Slow consumer on a stored edge: spill growth and its bound
- User does: `scrape` on m1 makes 10k rows/s of 100 B (a blob hash and metadata); `rate` on m2 takes 100 rows/s; the edge is stored (the output is a table).
- Expected: `scrape` keeps 10k/s (it runs ahead on disk, `docs/design.md` §7 "a download runs ahead of a slow trainer on disk"); `fg.edges.blocked_s` stays 0 for `scrape` while the disk budget lasts; then a pause with a reason.
- Data moves: m1 → m2 stream; m2 spills; m1 PUTs the rows' files to the store beside.
- Requests, step by step: as LT014; spill writes are local.
- Counts: spill grows at (10k − 100) × 100 B = 0.99 MB/s on m2: 3.6 GB per hour. On the dev box's 3 GB budget (`local-node-disk-cache`): **full in 51 min**; at 30 KB rows (inline values) 297 MB/s: **full in 10 s**.
- Bound: rows already committed need not stay in the spill: a spill segment whose rows are committed leaves it and the reader reads them back from their fragment (`redesign-step4.md` §3.3, stated for the LiveLog; the same rule for every stored edge). The spill is then ≤ rate × (commit_interval + one commit cycle) = 10k × 100 B × 10.3 s = 10 MB (100 B rows) or 3.1 GB (30 KB rows). The reader then reads ahead from the store as LT001/LT002. Extra cost: those rows cross node↔store twice (PUT by m1, GET by m2).
- When the budget is still full: m2 stops granting credit, m1's stage blocks with reason "disk budget full on m2" in `fg.workers.reason`/`fg.edges`, m1's read-ahead window stops (nothing queued), m1's workers idle; nothing fails (rule 12: a wait with a reason).
- Rate each link allows: producer 10k/s while spill has room; afterwards the consumer's 100/s.
- Memory and disk: 64 MiB in memory on m2, the rest on disk, bounded as above.
- Limiting link: m2's disk budget, then m2's op.
- Invariants / owner rules: 13, 8; `local-node-disk-cache`; `redesign.md` §5 G (one disk budget).
- Today's code: `edge.rs` spill (`redesign-step4.md` §1: `edge.rs:258–276`); `memory.rs` header (stored queues spill past 64 MiB).
- Target module: stage driver (edge), node host (budget).
- Covered by test: `tests/test_streaming.py::test_a_slow_first_row_holds_back_delivery_but_not_memory` (memory bound, one node); new: `test_stored_edge_spill_drops_committed_segments`.

### LT017. Slow consumer on a `store=False` edge: back-pressure end to end
- User does: `p.view("good", "...", store=False)` between `rate` (m1, 10k/s possible) and `download` (m2, 100/s).
- Expected: `rate` slows to 100/s, `fg.edges.blocked_s` grows for it; no spill, no failure.
- Counts: per 1M elements as LT014 (≈ 100 MB at 100 B rows: 100 messages, ≤ 100 acks); 0 steps per batch; each pause ends ½ RTT after credit returns.
- Data moves: m1 → m2 stream; nothing to disk.
- Requests, step by step: as LT014; credit returns only as m2 dequeues.
- Little's law: to keep m2 fed the window must be ≥ 2 × 100 × 100 B × 0.15 = 3 KB; the 64 MiB floor of §3.1 would hold 64 MiB of RAM per edge that nobody needs. **Fix**: the 64 MiB minimum applies to stored edges (disk-backed); a `store=False` edge's floor is the 4 batches of `memory.rs:19` plus `2 × r × s × L`. Otherwise 100 such edges on one node pin 6.4 GB of RAM.
- Back-pressure path, step by step: m2's stage queue full → no credit → m1's sender waits (½ RTT after the next credit it resumes) → m1's stage output queue fills → m1's worker gets no new batch → m1's input `Pipe` has no free window → no new GETs. Every hop is bounded; the first rows after a pause arrive ½ RTT + one batch after the consumer frees room, which the 2× window covers.
- Rate: 100 el/s, the consumer's; producer idle the rest.
- Memory and disk: ≤ window + 4 batches per edge in memory; 0 disk.
- Limiting link: the consumer op.
- Invariants / owner rules: 13; rule 12 (reason shown).
- Today's code: `memory.rs` header (store=False edges wait for room).
- Target module: stage driver; `Pipe`.
- Covered by test: none: new test needed: `test_store_false_edge_backpressure_reaches_input_reads`.

### LT018. Ordered reader over several writers: spill of writers waiting their turn
- User does: S2 with three datasets: `p.table("common", to_common(raw))` for `hf_xyz` (m1), `hf_abc` (m2), `hf_n` (m3); an N→1 call over `common` (ordered by writer, then `_pos`, `redesign-step4.md` §3.3); each writer makes 100 GB at 300 MB/s.
- Expected: the N→1 call reads writer 1 to its end, then writer 2, then 3; nothing fails for disk.
- Requests, step by step: per writer edge as LT014 (one-way batches, acks per MiB); per later read-back as LT001 (tail GET, page GETs).
- Data moves: m1/m2/m3 → reader's node streams; writers 2 and 3 wait in the reader's spill, then leave it once committed and are read back from their fragments.
- Counts: writer 1 takes 333 s; meanwhile writers 2 and 3 produce 200 GB. Without the committed-leaves-spill rule the reader's node needs 200 GB of disk: **beyond the 64 GiB default budget**. With it: spill ≤ 2 × 300 MB/s × 10.3 s = 6.2 GB; the rest (≈ 194 GB) is read back from the store later at ≤ 1.25 GB/s: 155 s of link added to the job, against 160 s for writer 2 and 3's own bytes: the reader's input link carries each byte twice in time, not more.
- Rate: the reader runs at writer 1's rate (300 MB/s) while writer 1 runs, then at min(store read rate, its own rate) for writers 2–3.
- Memory and disk: 6.2 GB disk, 64 MiB memory per incoming edge.
- Limiting link: reader's node↔store bandwidth during the read-back.
- Invariants / owner rules: 13, 16 (N→1); `_pos` order kept (`redesign.md` §8).
- Today's code: `ReadOrder::Arrival` fallback (`live.rs:301–317` per step 4, deleted in the target).
- Target module: stage driver (ordered reader).
- Covered by test: none: new test needed: `test_ordered_reader_spill_bounded_by_commit`.

### LT019. Fan-in: 99 nodes push into one node
- User does: 100 nodes compute `y = f(x)` over fragments all leased to m0 (cells pushed to the fragment owner, `redesign-step4.md` §3.1); or an N→1 call on m0 over a table written by 99 nodes.
- Expected: m0's NIC is the limit: 1.25 GB/s in total; no node waits on credit for longer than its share.
- Requests, step by step: per edge as LT014; the receiver's credit acks are the only replies.
- Data moves: m1…m99 → m0 streams.
- Little's law: m0 needs 2 × 1.25 GB/s × 0.15 = 375 MB in flight in total, not per edge.
- Counts: per sender ≤ 12.6 MB/s. With the 64 MiB per-edge floor m0 grants 99 × 64 MiB = **6.3 GB of credit, 17× what its link can fill**; with `FLOOR_BATCHES` (4 batches of ≤ 1 MiB) per edge in memory, 99 × 4 MiB = 396 MB of RAM pinned on m0.
- Fix: one window per receiving node's link, 2 × BW × L, split across its incoming edges by demand; per-edge floor = one batch. 375 MB on disk, 99 MB in memory.
- Rate: 1.25 GB/s total at m0.
- Limiting link: m0's NIC. Spreading fragment leases so that cells are computed where the fragment is leased removes the fan-in (placement, `redesign-step4.md` §3.1).
- Invariants / owner rules: 12; `plan-ahead-for-scale`.
- Today's code: lease → home pushes, one in flight (`split.rs:341–347`).
- Target module: node host (receive window per link), `Pipe`.
- Covered by test: none: new test needed: `test_fan_in_credit_bounded_by_link_window`.

### LT020. Fan-out with `by=`: one node to 100
- User does: `dedup = fg.op(dedup_fn, by="speaker")` with `count=100` workers on 100 nodes; the input stage on m0 produces 1M el/s of 60 B rows.
- Expected: each of 100 nodes gets ≈ 10k el/s; m0's link carries 60 MB/s out.
- Data moves: m0 → 100 nodes, by bucket (`bucket = hash mod 4096`, `BY_BUCKETS` `crates/protocol/src/graph.rs:602`; bucket b on process b mod count, `docs/design.md` "`by=` routing").
- Requests, step by step: each input batch of 4,096 rows splits into ≤ 100 sub-batches of ≈ 41 rows: 24,400 messages/s if sent at once. With joining up to 1 MiB per edge: 0.6 MB/s per edge → 1 message per edge per batch interval; the sender should hold a sub-batch until it reaches 1 MiB or 1 ms passes (unverified: no flush timer exists today; `edge.rs:410` joins only what is queued).
- Little's law: per edge 2 × 10k × 60 B × 0.15 = 180 KB in flight; total 18 MB.
- Counts per 1M elements: 100 edges × ⌈0.6 MB / 1 MiB⌉ + 100 end markers ≈ 200 messages with joining; 24,400 without.
- Memory and disk: sender keeps unacked bytes for resend: ≤ 18 MB total (what it produced in one RTT × 2), not 100 × 64 MiB: credit granted is an upper bound, not memory the sender fills.
- Rate: 1M el/s; per-message CPU 24,400 × a few µs (unverified) ≈ 0.1 core without joining.
- Limiting link: none; the node CPU (LT024).
- Invariants / owner rules: 12, 9.
- Today's code: `by=` routing through the home node (unverified for lines; `docs/design.md` "`by=` routing").
- Target module: stage driver, `Pipe`.
- Covered by test: none: new test needed: `test_by_fanout_joins_small_sub_batches`.

### LT021. All-to-all `by=` across 100 nodes
- User does: `by=` op whose input is produced on all 100 nodes, workers on all 100.
- Expected: each node sends 99 and receives 99 streams; per-node link use ≤ its NIC.
- Requests, step by step: per edge as LT014; one framed connection per node pair carries all edges between the pair.
- Data moves: 9,900 directed edges (99 per node each way).
- Counts: 4,950 connections (one framed connection per node pair). Per-edge 64 MiB credit would be 99 × 64 MiB = 6.3 GB per node of granted credit (as LT019). Per pair the window must cover only the pair's share: 2 × (BW / 99) × L = 3.8 MB at 150 ms.
- Fix: one `Pipe` window per peer connection, shared by every edge between the pair; the node's total ≤ 2 × BW × L = 375 MB; TCP buffers per connection sized to the pair's share, not 375 MB each (4,950 × 375 MB of kernel memory is impossible).
- Rate: each node ≤ 1.25 GB/s out and in.
- Memory and disk: ≤ 375 MB per node in flight; 4 batches per edge floor in memory: 99 × 4 MiB = 396 MB per node (lower the floor to 1 batch for edges idle under the share: 99 MB).
- With default buffers (P1): each pair carries ≤ 12.6 MB/s, under one connection's 28 MB/s at 150 ms: unaffected.
- Limiting link: each node's NIC.
- Invariants / owner rules: 12; `plan-ahead-for-scale`.
- Today's code: lease nodes push to home only (stop-and-wait); all-to-all does not exist.
- Target module: node host (`Pipe` per peer).
- Covered by test: none: new test needed: `test_all_to_all_edges_share_one_window_per_peer` (3-node sim).

### LT022. Cells pushed to the fragment owner
- User does: fragment leases on m1; `f`'s GPU workers on m2; `t["y"] = f(t.x)`; 10k el/s; 8 B values.
- Expected: each cell crosses m2 → m1 once, beside the path; m1 writes one file per (fragment, op).
- Data moves: rows m1 → m2 (60 B), cells m2 → m1 (8 B value + `_id` 36 B + key 16 B + recipe reference; ≈ 80 B, recipe width unverified).
- Requests, step by step: cell batches on the same connection (`redesign-step4.md` §3.1, last bullet); 0 per cell; ≤ 1 ack per MiB.
- Counts: 10k × 140 B = 1.4 MB/s both ways; per 1M elements 140 MB, ≈ 140 messages + acks.
- Memory and disk: m1 buffers a fragment's cells until the op has a cell for every row or 10 s pass (`redesign-step4.md` §5): ≤ 65,536 × 80 B = 5.2 MB per open fragment per op.
- Rate: 10k/s; link use 0.1%.
- Limiting link: none.
- Invariants / owner rules: 20 (column based), 8.
- Today's code: cells committed through per-machine logs (`commit_log.rs`), any node may write any fragment's column (`docs/features/partitions.md:121` per `fast-commit-design.md` row 18).
- Target module: stage driver; file writer.
- Covered by test: none: new test needed: `test_cells_cross_nodes_once_to_fragment_owner`.

### LT023. A link drop in the middle of a full window
- User does: LT015's 1 GB/s edge at 150 ms; the m1–m2 connection drops once.
- Expected: the stream continues after reconnect; no row lost or repeated in the reader.
- Data moves: m1 resends every unacked batch with its idempotency key; m2 drops `_pos` it already passed on (`split.rs` `sent`, `redesign-step4.md` §4.5).
- Requests, step by step: 1. detect (TCP error or keepalive timeout, unverified interval); 2. reconnect: TCP 1 RTT + TLS 1–2 RTT (0.3–0.45 s at 150 ms); 3. resend ≤ 300 MB (0.24 s at 1.25 GB/s).
- Counts: one stall of ≈ detect + 0.45 + 0.24 s; then the ramp from the remembered window (LT003): 0.
- Memory and disk: m1 must still hold 300 MB unacked: on disk (read back from its spill or its file copy), not only RAM.
- Rate: average loss ≈ 0.7 s × 1 GB/s per drop.
- With default buffers (P1): the edge runs at 28 MB/s (LT015) and at most ≈ 4 MiB is unacked, so the resend is ≤ 4 MiB.
- Limiting link: reconnect latency.
- Invariants / owner rules: 8 (resilient); rule 12.
- Today's code: one batch in flight, so at most one batch resent.
- Target module: `Pipe` (retry with the same key).
- Covered by test: none: new test needed: `test_pipe_resends_window_after_reconnect_without_duplicates`.

#### Group: Workers: two batches per worker, CPU and GPU

### LT024. The node runtime's CPU at 1M el/s
- User does: `t["y"] = f(t.x)`, `f` a cheap batched Python op on ints, 1 node, 1M el/s target, any latency.
- Expected: rows/s ≥ 75% of the floor; the floor is the op: 0.01 µs user code + 0.35 µs worker per row batched (`benches/README.md:220`, `:244`) = 0.36 µs → 2.8M el/s on one core.
- Data moves: in process and shm.
- Requests, step by step: per batch of 4,096 rows: Batch over shm, Result, Release (15 µs round trip, `benches/README.md:141`). 244 batches/s × 15 µs = 3.7 ms/s of IPC; with two batches per process the worker never waits for it.
- Counts: CPU per row measured on the local cluster: node runtime 3.50 µs (`benches/README.md:244`). At 1M el/s: **3.5 cores of node runtime** + 0.35 core of worker. On one core the node runtime allows 286k el/s = **10% of the 2.8M el/s floor: fails**; with 4 cores busy on one stage, 1.1M el/s if the stage's work splits across cores (unverified: one stage's per-batch keying and probing run on one task today).
- What would fix it: the target's per-row path (key hash, coverage check, probe only of uncovered rows, Arrow pass-through) must cost ≤ 0.12 µs/row on one core to reach 75% of a 0.36 µs floor (0.36 / 0.75 = 0.48 µs per row in total). unverified: BLAKE3 of an 8 B value plus the call base per row; settle with `benches/row_cost_cluster.py` after step 4 (`redesign-step4.md` §8.7). Until then: run per-batch work on as many tokio workers as cores; a 6-core node then tops at ≈ 1.7M el/s.
- Memory and disk: 2 batches per process in the arena (512 MiB, `arena.rs:33`), negligible.
- Limiting link: node CPU.
- Invariants / owner rules: 7 ("rust everywhere"), 9; `performance-target-80pct`; `simple-code-is-fast`.
- Today's code: one request per process at a time (`busy` flag, `crates/node/src/pool.rs:134`, `:151`, cleared at `:529`).
- Target module: stage driver; worker pool (busy as a counter capped at 2, `redesign-step4.md` §3.2).
- Covered by test: none: new test needed: `bench: row_cost_cluster.py at 1M rows reports node µs/row ≤ 0.5` (bench, release build).

### LT025. Python per-row overhead against batch ops
- User does: the same op written three ways: `def f(x: int) -> int` (unbatched), `fg.op(f, batch=fg.Batch(max_items=1024))`, and an op taking `Path` inputs (tiny files).
- Expected: the docs state the per-row cost so the user can pick; Fieldgraph adds no request per row.
- Requests, step by step: per batch over shm: Batch, Result, Release (15 µs, `benches/README.md:141`); per new `Path` one put_blob or hash call into the node runtime (shm); 0 network requests.
- Data moves: shm; for `Path`, one hash call into the node runtime per new file.
- Counts (µs of CPU per row on the local cluster, `benches/README.md:243–249`, and test mode `:224–231`):

  | Shape | worker µs/row | node runtime µs/row | one worker process allows | 1M el/s needs |
  |---|---|---|---|---|
  | int, unbatched | 0.95 | 3.50 | 1.05M el/s | 1 process, 3.5 node cores (LT024) |
  | int, batch 1,024 | 0.35 | 3.50 | 2.86M el/s | 1 process |
  | record (int, float), unbatched / batched | 1.35 / 0.90 | 3.75 | 0.74M / 1.1M el/s | 2 / 1 processes |
  | `Path` tiny files, batched (test mode) | 9.0 conversion + 0.23 | 4.04 | ≈ 108k el/s | ≈ 10 processes |
  | 1 KB string out (test mode) | 1.4 | 24.8 | — | runtime-bound: 40k el/s per core (the cell write; the target writes one file per fragment instead) |

- The design's own figure, 55 CPU-hours per 1B rows = 198 µs per row (`docs/design.md:1453`, `benches/README.md:205–206`), is 40–200× above these measurements; plan with the measured numbers.
- Rate each link allows: no network link involved; per-process CPU above.
- Memory and disk: none.
- Limiting link: worker process CPU (Python), or the node runtime (LT024).
- Invariants / owner rules: 9; `batch-where-possible`; §6b "Python per-row overhead in the worker: batch ops are the user's choice".
- Today's code: as measured.
- Target module: worker process (Python), stage driver.
- Covered by test: benches `row_cost.py`, `row_cost_cluster.py` (not tests).

### LT026. A slow op (1 s per element): in-flight rows, not batches
- User does: `segs["prompt"] = llm_prompt(...)` calling a paid API, 1 s per row, `concurrency=128`; target 1 / 100 el/s.
- Expected: 100 el/s with 100 rows in flight.
- Requests, step by step: per row a Batch over shm (one row per chunk), the op's own call (1 s), Result; 0 Fieldgraph network requests.
- Data moves: shm; the op's own HTTP calls.
- Little's law: rows in flight = r × 1 s = 1 / 100.
- Rate each limit allows:
  - threads: `concurrency` per process × processes ≥ 100;
  - **chunk lanes: today ≤ 64 chunks in flight per stage (`CHUNKS`, `table.rs:1817`), and a 1 s row keeps chunks at 1 row (100 ms sizing, `execution.md:41–46`): 64 el/s, 64% of 100: fails**;
  - **one worker connection answers ≤ 64 requests at once (`WORKER_REQUESTS`, `crates/node/src/node.rs:58`)**: one process with `concurrency=128` gets 64 el/s;
  - two batches per process (`redesign-step4.md` §3.2) is queue depth, not parallelism: it does not help here.
- Fix: the stage's rows in flight follow Little's law, `2 × r × T` (T = measured seconds per row), not a constant 64; chunks may hold several rows when `concurrency` > 1 (a chunk of `concurrency` rows); `WORKER_REQUESTS` follows `concurrency`.
- Counts: 100 rows in flight; 0 network requests per row from Fieldgraph; durability per row: LT039.
- Memory and disk: 100 rows' inputs.
- Limiting link: today's lane cap.
- Invariants / owner rules: 5, 9; rule 10 ("many batches in flight per link and per worker process").
- Today's code: `CHUNKS` 64 (`table.rs:1817`), `WORKER_REQUESTS` 64 (`node.rs:58`).
- Target module: stage driver.
- Covered by test: `tests/test_workers.py::test_a_slow_worker_request_does_not_hold_back_its_results` (order, not rate); new: `test_slow_op_reaches_rate_times_latency_in_flight`.

### LT027. S4: TTS benchmark on one 5090 (GPU-bound)
- User does: S4 (`redesign.md` §2): `takes = p.table("takes", synthesize(...))`, `takes["scores"] = score(takes.audio)`, `limits`, `ranking`; 18k takes; one 5090; node↔store 170 ms (rented host), node↔coordinator 150 ms.
- Expected: < 10 min (memory note `benchmark-run-speed`): 18,000 / 600 s = **30 takes/s sustained**; the GPU busy ≥ 75% of the run.
- Data moves: synthesize → score over shm (audio blob = file path, `redesign-requests.md` §4 S4); calibrate and ranking in process; packs PUT beside the path.
- Requests, step by step: per batch (e.g. 16 takes, `batch-where-possible`): Batch, Result, Release over shm (15 µs); put_blob per take (shm); per fragment or per 10 s: 1 pack PUT + 1 publish; end: rows wave, ranking's dependent wave (§6d / `redesign-requests.md` §4 S4: 0.5 + 2 + 2 + 0.5 steps = 0.75 s at 150).
- Little's law: GPU batch time at 30 takes/s and 16 per batch = 0.53 s per batch for synthesize and score together; the queued batch's inputs (text) are decoded in µs: two batches per process cover it. Audio: 30 × 30 KB = 0.9 MB/s (task size; a real 5 s take at 24 kHz 16-bit is 240 KB, 7.2 MB/s: unverified length).
- Counts (whole run): ≈ 60 publishes (one per 10 s), ≈ 60 pack PUTs of ≈ 9 MB (node-written, over 256 KB), per cycle 3 requests per table at 20 ms coordinator↔store; cache probes 0 for covered rows (step 1 removes the 8-minute cache check, `redesign-step4.md` §7.7).
- Memory and disk: GPU memory: synthesize and the scorers in separate processes must fit together (the run with 5 Beetle processes OOM'd, `benchmark-run-speed`); fractional `gpu=` packs by memory (`redesign.md` §6 item 5). Disk: 18k × 30 KB = 540 MB of takes (4.3 GB at 240 KB).
- Rate each link allows: every network link > 100× above need; the GPU limits.
- Limiting link: GPU compute.
- Invariants / owner rules: 9, 18; `benchmark-run-speed`, `batch-where-possible`, `gpu-rental-criteria`.
- Today's code: one request per process (`pool.rs:134`); warm workers killed at job end (`Reap::Plain`, `redesign-step4.md` §6).
- Target module: worker pool, stage driver.
- Covered by test: none in tests/; the step 4.7 measurement on a rented 5090 (`redesign-step4.md` §8.7).

### LT028. GPU op with blob inputs from a 170 ms store: two batches are not enough
- User does: `score(takes.audio)` on a fresh GPU node; audio is 30 KB blobs not on the node; batch 32; GPU 50 ms per batch (640 el/s).
- Expected: the GPU stays ≥ 75% busy.
- Data moves: store → node (blob GETs), node → worker (path).
- Requests, step by step: per batch: blob lookup + ranged GETs (1 step, 0.17 s) before the worker may start it.
- Little's law: blobs in flight ≥ 640 × 0.17 = 109; target 2× = 218 blobs = 7 batches = 6.5 MB.
- Rate each link allows: §3.2's rule fetches blobs for the worker's queued batch only, one batch ahead: the next batch's fetch (0.17 s) cannot finish during the current batch's 50 ms: GPU busy 50 / 170 = **29%: fails**. With the fetch depth from the `Pipe` window (blobs of the next 7 batches in flight, held by the node, not the worker): 100%.
- Fix: the node's blob `Pipe` fetches ahead for batches still queued in the stage, by window `2 × r × L`; the worker's 2-slot queue is unchanged.
- Counts: per 1M elements: 1M / 273 ≈ 3,700 GETs if read in pack order (LT010).
- Memory and disk: 6.5 MB of blobs on disk ahead of the worker, pinned until handed.
- Limiting link: node↔store latency without the fix.
- Invariants / owner rules: 9; `benchmark-run-speed`.
- Today's code: `fetch_many` per chunk before the call (`execution.md:53–61`); chunks in flight let up to 640 blobs read ahead for a 10 ms column, which gives depth today only through chunk lanes.
- Target module: `Pipe` (blob fetch) driven by the stage driver's queue.
- Covered by test: `tests/test_workers.py::test_a_stream_fetches_the_blobs_of_rows_ahead_of_its_reader` (behaviour); new: `test_gpu_batch_blobs_prefetched_by_window`.

### LT029. Many small elements on a GPU (10k el/s): dynamic batching and the queue's in-flight cap
- User does: `emb = embed(texts.text)` with `batch=fg.Batch(max_items=256)`; GPU 5 ms per batch of 256 → 51k el/s possible; input 10k el/s.
- Expected: batches fill to ≈ 256; GPU utilisation ≈ 10k / 51k = 20% (input-bound, by design).
- Requests, step by step: per batch Batch, Result, Release over shm; 0 network.
- Data moves: shm.
- Counts: the queue waits for 4 × 256 = 1,024 rows or 50 ms (`batching.rs:25`; `__init__.pyi:91`): at 10k el/s 1,024 rows take 0.1 s, so the 50 ms timer fires first: batches of ≈ 500 rows cut to 256 + 244. 39 batches/s; IPC 39 × 15 µs = 0.6 ms/s.
- **In-flight cap**: `docs/features/batching.md:17` allows `count × concurrency` batches of one queue in flight: 1 for a single GPU process with concurrency 1, which contradicts two batches per process (`redesign-step4.md` §3.2). Fix: `2 × count × concurrency`, the second one queued. With the default `max_items=32` the same input makes 312 batches/s and the GPU's per-launch cost (unverified) dominates: `batch-where-possible` says to set it.
- At 1 el/s: each row waits ≤ 50 ms for company, then runs alone: latency +50 ms, rate kept.
- Memory and disk: 2 batches per process.
- Limiting link: none; the input rate.
- Invariants / owner rules: 9; `batch-where-possible`.
- Today's code: `batching.rs:25`, `:29`, `:170`.
- Target module: batching queue.
- Covered by test: `tests/test_redesign_repro.py` (`test_rows_of_several_tables_share_one_queue`, per `redesign.md` §5 M); new: `test_batch_queue_keeps_two_batches_per_process`.

### LT030. Out-of-memory splits under two batches per process
- User does: a GPU op whose batch of 64 sometimes OOMs.
- Expected: the batch splits in half (no retry used); in-flight batches halve, then grow by one per 8 fitting batches (`batching.rs:29`, `docs/features/batching.md:25–29`).
- Data moves: node → worker over shm; nothing on the network.
- Requests, step by step: 1. Batch (shm); 2. the worker's OOM error as its Result (shm); 3. two half batches (shm), in flight halved; 4. +1 in flight per 8 batches that fit.
- Counts: after one OOM, in flight drops 2 → 1: the GPU idles for the IPC and decode between batches (≈ 15 µs + decode, < 1% of a 50 ms batch); it returns to 2 after 8 batches. Cost of one OOM: the failed batch's GPU time (≤ 1 batch) plus two half batches.
- Rate: ≥ 98% of the GPU rate when OOMs are rare (< 1 per 50 batches); when every batch of 64 OOMs, the queue settles at 32 (halved), which is the right size.
- Memory and disk: GPU memory only.
- Limiting link: GPU.
- Invariants / owner rules: 9 (dynamic batching).
- Today's code: `batching.rs:301` (split depth), `tests/test_workers.py::test_an_oom_killed_batch_is_split_until_it_fits`.
- Target module: batching queue.
- Covered by test: `test_an_oom_killed_batch_is_split_until_it_fits`.

### LT031. Failed rows inside batches: bisection cost at 1% failures
- User does: a `batch=` op whose function raises on 1% of rows (bad audio).
- Expected: only bad rows end in `fg.errors`; good rows keep their values (`redesign.md` §5 J: "A failed batch bisects like the OOM path (about log₂ n calls)").
- Data moves: node → worker over shm, repeated for each bisection call.
- Requests, step by step: 1. batch of n fails (shm); 2. two halves (shm); 3. the failing halves split again, ≈ 2 log₂ n calls per bad row; 4. single bad rows get `retries=`, then an `fg.errors` row.
- Counts: with batch size n and failure rate p, a batch holds k = p × n bad rows. Bisection of one bad row recomputes ≈ n + n/2 + … ≈ 2n rows in 2 log₂ n calls.

  | n | P(batch has ≥ 1 bad) | extra rows computed per batch (≈) | throughput vs no failures |
  |---|---|---|---|
  | 32 | 27% | 0.27 × 2 × 32 = 17 rows (53%) | 65%: **fails 75%** |
  | 256 | 92% | k = 2.6 bad: ≈ 2.6 × 2 × log₂(256/2.6) ≈ 34 calls, ≈ 2–3 × n rows | ≈ 35–40%: **fails** |

- Fix within the fixed API: bisection only for `batch=` functions (an unbatched function is called per row, so the worker already knows the row: today's "failed rows are sent again within the call", `docs/design.md:487`). For batched functions the cost stands; a batched function has no per-row error form: when it raises, every row of its batch gets that error (`python/fieldgraph/workers/inprocess.py:515–517`), while an unbatched function is tried row by row (`:521–`). So for batched functions the cost stands, the docs state it, and `retries=` applies per row only after bisection.
- Memory and disk: none.
- Limiting link: worker compute spent on repeats.
- Invariants / owner rules: 8, 9.
- Today's code: one bad row fails its batch (`redesign.md` §5 J, reproduced in step 0).
- Target module: batching queue.
- Covered by test: `tests/test_redesign_repro.py` (J items); new: `test_bisection_cost_bounded_for_per_row_functions`.

### LT032. A trainer's second epoch from its spill (disk-bound)
- User does: S3 trainer, 2 epochs over 1 TB of examples arriving at 1 GB/s on m2 (LT015).
- Expected: epoch 2 reads m2's spill (0 network, `redesign-requests.md` §4 S3), as fast as the disk.
- Requests, step by step: epoch 2: local disk reads only; under budget pressure, as LT002 (tail GET, page GETs) from the store.
- Data moves: m2's disk → m2's node → worker (shm).
- Counts: epoch 2 reads 1 TB at the disk's sequential rate (edge spill measured 1.61–1.69 GB/s read back, `benches/README.md:82`): ≈ 10 min. Disk: the LiveLog keeps the whole stream until the last pass ends (`redesign-step4.md` §3.3): **1 TB on m2, beyond the 64 GiB default budget**. Under pressure, committed segments leave the spill and epoch 2 reads them from the store: 1 TB at ≤ 1.25 GB/s = 13.3 min, with read-ahead per LT002 (window 2 × 1.25 GB/s × 0.17 = 425 MB).
- Rate: epoch 2 at min(disk, store link): 1.25 GB/s from the store at 170 ms, 1.6 GB/s from local spill.
- Memory and disk: up to the node budget on disk; 425 MB read-ahead.
- Limiting link: node disk or node↔store bandwidth.
- Invariants / owner rules: 11, 13; `local-node-disk-cache`.
- Today's code: later passes read `latest_version` (`feed.rs:357–359` per step 4, a live bug).
- Target module: stage driver (LiveLog).
- Covered by test: `tests/test_streaming.py::test_a_batch_plan_streams_into_training_stored_or_recomputed` (behaviour); new: `test_second_epoch_reads_spill_then_store_under_budget`.

#### Group: Publishes and commit cycles per table

### LT033. Commit cycles per table at each latency
- User does: any job with output tables; the coordinator commits each table's queued parts (`redesign-step4.md` §4.2).
- Expected: one commit of a table in flight; a cycle takes every queued part, so the row rate never depends on the cycle rate.
- Data moves: coordinator → store.
- Requests, step by step (one cycle, one kind): 1. inline data file PUT ∥ txn PUT (1); 2. manifest PUT (1), the newer-manifest listing answered from memory (`list_manifest_locations_since`, `lance-table-13.0.0/src/io/commit.rs:970`; O5 of `redesign-requests.md` §5).
- Cycles per second = 1 / (sequential requests × L_coordinator↔store):

  | Cycle | 0.2 ms | 20 ms | 150 ms |
  |---|---|---|---|
  | one kind, listing from memory (2 requests) | CPU-bound (below) | 25/s | 3.3/s |
  | O5 fails: Lance's own listing (3, `lance-13.0.0/src/io/commit.rs:1516`, `:1653`) | CPU-bound | 16.7/s | 2.2/s |
  | new fragments then their op files: `Append` then `Merge`, two commits (`redesign-step4.md` §5) | CPU-bound | 12.5/s | 1.7/s |

  Note: the third row is superseded by interfaces.md §5.3 step 2: a new fragment and its op files are one `Append`, so a cycle of new rows is the first row (25/s at 20 ms); the only `Merge` is `add_columns` once per op definition (§5.3 step 0). Op files on existing fragments add one `DataReplacement` (2 sequential requests) per field set.

  At 0.2 ms the requests take 0.4 ms; the coordinator's CPU per commit decides. Measured today: 4.3–6.4% of a core at 10 commits/s (`docs/design.md:1447–1449`), ≈ 5 ms per commit (debug, and it includes today's log building): ≈ 200 cycles/s per core. unverified for the target; settle with `benches/coordinator_cpu.py` at step 8.7.
- **Versions**: a table that always has a queued part commits 25 times a second at 20 ms: 2.16M versions a day, each a full manifest file (LT034). Fix: commit a table as soon as possible only when someone waits (a dependent part, `wait()`, a `follow=` notice, a `resume=` reply); otherwise once per `commit_interval`. Then a table makes ≤ 8,640 versions a day.
- Counts per cycle: 2–3 requests per kind; per job end 2 waves (§6d).
- Memory and disk: one head manifest per table in coordinator memory.
- Limiting link: coordinator↔store latency (visibility, not throughput).
- Invariants / owner rules: 12; `plan-ahead-for-scale`.
- Today's code: per-log lanes with stale retry (`redesign-requests.md` §6f, `host.rs:351–540` there); ≈ 12 commits/s at 20 ms (`speed-report-2026-11-13.md` §3).
- Target module: publish and group commit (coordinator), commit handler.
- Covered by test: none: new test needed: `test_one_commit_per_table_in_flight_takes_all_parts`.

### LT034. Manifest size growth to 15k fragments
- User does: a table grows to 1B rows (15,259 fragments of 65,536 rows, `cell-storage-decision.md` "At 1B rows") with 1, 15 or 20 computed columns.
- Expected: one commit stays ≤ 100 ms at 20 ms to the store, else fragments grow (`redesign-step4.md` §5).
- Note: superseded by interfaces.md §4.2 / §9.3 rule 2: fragments of up to 2^21 rows keep a 1B-row table at ≤ 485 fragments at rest, ≤ 448,880 B (§4.2 "Manifest bound"; ≈ 690 KB with 16, interfaces.md §8 Q14); the 15,259-fragment sizes below are the analysis that led there.
- Requests, step by step: per commit: txn PUT ∥ data (1), manifest PUT of M bytes (1 + M / BW); per reader opening a version: manifest GET (1 + M / BW).
- Data moves: coordinator → store (manifest PUT per commit); readers GET it.
- Counts: per data file the manifest holds its path, field ids, column indices, two versions and size (`fragment_metadata.proto:90–`): ≈ 80 B for a 3-field op file (50 B path, unverified name length) by the proto; ≈ 119 B by `fast-rewrite-design.md:621` (38 MB / 15,259 / 21 files). Using 80–120 B:

  | Columns | files per fragment | manifest at 15,259 fragments | PUT time at 1.25 GB/s |
  |---|---|---|---|
  | 1 op | 2 | 2.4–3.7 MB | 2–3 ms |
  | 15 ops (speech) | 16 | 20–29 MB | 16–23 ms |
  | 20 columns | 21 | 26–38 MB | 21–31 ms |

  Commit time at 20 ms = 40 ms + PUT time + encode CPU (unverified; protobuf encode of 38 MB at ≈ 1 GB/s would add ≈ 38 ms): ≈ 100–110 ms at 20 columns: **at the 100 ms threshold**; at 150 ms: 0.33 s.
- Bytes on the coordinator's link: manifests × cycles: at 25 cycles/s × 38 MB = **950 MB/s (76% of 10 GbE): fails** if every cycle rewrites it; with the pacing of LT033 (one per `commit_interval` unless waited on) 3.8 MB/s. The budget rule from `fast-rewrite-design.md:430`: manifest PUTs ≤ 20% of the coordinator's link (250 MB/s at 10 GbE, 25 MB/s at 1 GbE), so a 38 MB manifest allows ≤ 6.6 commits/s of that table at 10 GbE, 0.66/s at 1 GbE.
- Readers: SQL and other jobs GET the whole manifest per new version they open: 38 MB per open; a lease carries only its fragments (153 per node at 100 nodes, LT045).
- Memory and disk: the coordinator holds one head per table: 38 MB per 1B-row table; 100 such tables 3.8 GB.
- Limiting link: coordinator↔store bytes when commits are frequent.
- Invariants / owner rules: 12 (1B objects); `plan-ahead-for-scale`; `ui-scale` (`fg ui` must not GET 38 MB per refresh: cache by version).
- Today's code: compaction after 64 commits (`handle.rs:62`); Lance has no delta manifests (`redesign-step4.md` §5).
- Target module: group commit (pacing by manifest bytes).
- Covered by test: none: step 8.7 measures it (`redesign-step4.md` §8.7); new test needed: `test_commit_pacing_by_manifest_bytes`.

### LT035. Many nodes writing one table at a moderate rate (S2 at 100 nodes)
- User does: S2 with 100 datasets on 100 nodes: `p.table("common", to_common(raw))` × 100; each node writes 10k rows/s of 100 B into `common`.
- Expected: one `Append` per cycle takes every node's fragments; no conflicts, no stale retry.
- Requests, step by step: per fragment: 1 PUT (node → store), then 1 publish (½, node → coordinator); per cycle: data ∥ txn, manifest (coordinator → store, 2).
- Data moves: each node PUTs its fragment files (6.5 MB, single PUT), publishes names; the coordinator commits.
- Counts: a node closes a fragment every 65,536 / 10k = 6.6 s: 100 / 6.6 = 15.2 publishes/s in total, 15.2 PUT/s on `common/data/`. At 25 cycles/s (20 ms): 0.6 publishes per cycle; at 150 ms (3.3 cycles/s): 4.6 per cycle. The rows: 1M rows/s into `common`, 100 MB/s across the store.
- Little's law (publishes, node→coordinator, 150 ms): 15.2 / 100 nodes = 0.15/s per node → 1 in flight; never awaited.
- Memory and disk: each node keeps a publish until its ack (≤ one fragment's names).
- Rate: kept; manifest growth +15 fragments/s: 15,259 fragments (1B rows) after 17 min; then LT034's pacing applies.
- Limiting link: none.
- Invariants / owner rules: 12, 16 (many writers); `redesign-requests.md` §6c "Two writers into one table".
- Today's code: per-machine logs with cross-log conflicts (`speed-report-2026-11-13.md` §3: 100 nodes committing every 10 s outrun 3 commits/s at 80 ms).
- Target module: group commit.
- Covered by test: none: new test needed (3-node sim): `test_many_writers_one_append_per_cycle`.

### LT036. 100 nodes at 1M el/s each into one table
- User does: as LT035 but 1M el/s of ints per node (100M el/s into one table, 1 op).
- Expected: kept; commits never limit the rows.
- Requests, step by step: as LT035, at 1,526 fragments/s; one `Append` per cycle carrying base and op files (2 sequential: data ∥ txn, then manifest; interfaces.md §5.3).
- Data moves: as LT035.
- Counts: fragments per second = 100M / 65,536 = 1,526; files per second: 1,526 column files + 1,526 base files (an `Append` with new rows) + 1,526 cache files: ≈ 4,600 PUT/s over three prefixes (table base+column under `t/data/`: 3,052/s; `cache:f/data/`: 1,526/s). S3 per prefix 3,500 PUT/s (unverified): **`t/data/` at 87% of it** (LT050).
- Cycles: 25 cycles/s (one `Append`, LT033) at 20 ms: 61 fragments per cycle. Manifest: 15,259 fragments after 10 s (1B rows), 152k after 100 s (10B rows): 2 files × 100 B × 152k = 30 MB per commit; at 25 cycles/s that is **760 MB/s of manifest PUTs, 61% of the coordinator's link, and growing linearly** (no pacing). With the 20% byte budget the cycle interval becomes M / 250 MB/s = 0.12 s at 30 MB, 1.2 s at 300 MB (1.5M fragments, 100B rows): rows still flow, visibility lags by that interval.
- Publishes: 1,526/s into the coordinator, ≈ 200 B each = 305 KB/s; acks the same.
- Memory and disk: coordinator: per-fragment coverage entries 15,259 per 1B rows per column (`redesign.md` rule 9): 152k entries at 10B rows, ≈ tens of MB (entry size unverified).
- Rate: kept at 100M el/s if node CPU allows (LT024: 3.5 cores per node today).
- Limiting link: S3 PUT rate on one prefix; then manifest bytes on the coordinator's link.
- Fix that keeps both: fragments grow above 65,536 rows when the table's PUT rate per prefix or manifest bytes pass their budget (the step 4 §5 rule extended from commit time to PUT rate): 262,144-row fragments cut both by 4×.
- Note: superseded by interfaces.md §4.2 / §9.3 rule 2: fragments hold clamp(rows / (4 × nodes leased), 65,536, 2^21) rows and compaction merges small ones toward 2^21, so the 15,259 / 152k fragment counts above are pre-decision; pacing per `commit_interval` unless someone waits (interfaces.md §5.3) bounds the manifest bytes.
- Invariants / owner rules: 12; `plan-ahead-for-scale`; `performance-target-80pct`.
- Today's code: `FRAGMENT_ROWS` fixed (`handle.rs:60`).
- Target module: file writer (fragment size), group commit (byte budget).
- Covered by test: none: step 8.7 measurement; new test needed: `test_fragment_size_grows_with_put_rate`.

### LT037. Inline parts through the coordinator
- User does: 100 nodes, the speech graph (X = 19 tables per cycle, `redesign-requests.md` §3 N8), each table with a partial part under 256 KB every `commit_interval`.
- Expected: the coordinator's link carries inline parts and manifests within its budget.
- Requests, step by step: per interval per node 1 publish with inline parts (½); per cycle per table the coordinator's inline file PUT ∥ txn, then manifest (2).
- Data moves: node → coordinator (inline bytes), coordinator → store (files it writes for them).
- Counts: a full fragment's part is never inline: even 65,536 cells of 1 B carry a 16 B key each (`__fg_key_*`), ≥ 1 MB. Inline parts are partial fragments, small appends, `fg.*` rows and cursors. Worst case: 19 × 256 KB per node per 10 s = 486 KB/s per node; 100 nodes: **48.6 MB/s in and 48.6 MB/s out = 7.8% of 10 GbE; 78% of 1 GbE: fails on 1 GbE**.
- Fix: the byte budget of `fast-rewrite-design.md:430`: inline parts and manifest PUTs together ≤ 20% of the coordinator link; when the ack says the budget is full, the node PUTs its part as its own file (one more node PUT, 0 extra steps on the path).
- Rate: kept; the budget changes who writes the file.
- Memory and disk: coordinator holds inline parts until their file is PUT: ≤ 48.6 MB/s × one cycle (40 ms) ≈ 2 MB.
- Limiting link: coordinator link on 1 GbE.
- Invariants / owner rules: 12; `redesign-requests.md` §1 ("the coordinator gets file names and small rows").
- Today's code: commit logs inline up to 64 MiB (`INLINE_LOG`, `crates/node/src/commit_log.rs:36`); `INLINE_BYTES` 64 KiB for prepared rows (`crates/store/src/partitions/write.rs:553`).
- Target module: publish (node), group commit (coordinator).
- Covered by test: none: new test needed: `test_publish_falls_back_to_node_file_when_budget_full`.

### LT038. Slowly filled fragments: column rewrites per interval
- User does: `segs["prompt"] = llm_prompt(...)` at 50 el/s per node, 8 B and 4 KB values; one open fragment per op per lease.
- Expected: each cell durable within 10 s; write amplification bounded by time (`redesign-step4.md` §5).
- Note: superseded by interfaces.md §4.2: a (fragment, op) file of a fragment over 65,536 rows is written once, when the fragment's rows are done, unless a reader waits (`Trigger::ReaderWaits`, `Idle`); the per-interval rewrites below apply only to fragments of ≤ 65,536 rows.
- Requests, step by step: per open fragment per op per 10 s: 1 column file PUT (node → store), its publish part (½), one `DataReplacement` per table per cycle (2).
- Data moves: node → store, one column file per (fragment, op) per 10 s while the fragment fills.
- Counts: a fragment fills in 65,536 / 50 = 22 min = 131 intervals: the column is rewritten ≈ 131 times, ≈ 66× its final bytes on average (`fast-rewrite-design.md:622`, G5).

  | Value | column at full fragment (value + 16 B key + recipe ≈ 24 B) | PUT bytes per open fragment per op | at 20 slow ops per node |
  |---|---|---|---|
  | 8 B | 2.6 MB | ≤ 0.26 MB/s | 5.2 MB/s (0.4% of 10 GbE) |
  | 4 KB | 270 MB | ≤ 27 MB/s, 13 MB/s on average | 270 MB/s (22%) |

- Each rewrite is a `DataReplacement` commit (one per table per cycle for all fragments) and leaves the old file for gc.
- Rate: kept; the store link limits at ≈ 90 slow 4 KB columns per node (1.25 GB/s / 13 MB/s).
- Memory and disk: the node keeps the partial column to rewrite it: 270 MB per open 4 KB-column fragment (on disk).
- Limiting link: node↔store bytes for wide slow columns.
- Invariants / owner rules: 20, 12; `cell-storage-decision` (in-place rewrite at 29 rows/s at 1B rows, today's cost the target removes).
- Today's code: whole-column rewrite of every touched fragment (`redesign-step4.md` §5: 211–1,024×).
- Target module: file writer.
- Covered by test: `redesign-step4.md` §8.2 use case (`StoreProxy`, `tests/conftest.py:118`, each fragment column written once plus ≤ one rewrite per interval).

### LT039. Slow ops: durability per finished row
- User does: an op that takes 60 s per row (a model evaluation), 1 el/min per process, 100 processes on 100 nodes.
- Expected: today's promise (`docs/design.md` §7: "Ops whose calls compute longer than the commit interval … commit each row as it finishes … so a crash repeats at most the rows in flight").
- Requests, step by step (fix): per slow row 1 publish with an inline cache entry (½); per cycle on `cache:<op>` data ∥ txn, manifest (2); per 10 s the column file as LT038.
- Data moves: node → coordinator (publish), coordinator → store.
- Counts: the target writes a fragment's column at most once per 10 s (`redesign-step4.md` §5), so a row that finished in the last ≤ 10 s is lost in a crash and recomputed: up to 60 s of work for this op. **The target as written breaks the promise.** Fix: a row whose compute exceeded `commit_interval` is published at once as an inline `cache:<op>` entry holding its value (an `Append`, < 256 KB); the column file follows within 10 s. A crash then finds the key in the cache (probe of the restarted stage) and does not recompute. Cost: 100 publishes/min in total = 1.7/s; one `Append` cycle per cycle on `cache:<op>`; 0 steps on the path. Today cache entries reference committed cells (`benches/README.md`, "Op cache entries reference committed cells"): this entry must carry the value until the cell's file commits.
- Rate: unchanged; durability per row.
- Memory and disk: none.
- Limiting link: none.
- Invariants / owner rules: 8 (resilient), 10.
- Today's code: `slow = resp.compute > ctx.config.commit_interval` (`crates/node/src/execution/stages/table/compute.rs:306`).
- Target module: stage driver, publish, op cache.
- Covered by test: none: new test needed: `test_slow_row_survives_node_kill_without_recompute`.

### LT040. Many small tables, each slow
- User does: 1,000 tables (one per model × voice), each written at 1 el/s on one node.
- Expected: no per-table round trip on the path; the coordinator keeps up.
- Requests, step by step: per node per 10 s 1 publish (½); per table per cycle inline file ∥ txn, manifest (2): 3 store requests per table per 10 s.
- Data moves: node → coordinator (one publish carrying all tables' parts, inline); coordinator → store.
- Counts: one publish per 10 s with 1,000 parts (≈ 10 rows each, inline) ≈ 1,000 × 1 KB = 1 MB. Commits: 1,000 tables × 1 cycle per 10 s = 100 commits/s × 3 requests = 300 requests/s to the store, each on its own prefix. Coordinator CPU at 100 commits/s: ≈ 50% of a core at today's ≈ 5 ms per commit (debug, `docs/design.md:1447–1449`): unverified for release and the target. Versions: 8.6M small manifest files a day across the tables (gc work).
- Rate: kept.
- Memory and disk: 1,000 heads in coordinator memory (KB each).
- Limiting link: coordinator CPU per commit.
- Invariants / owner rules: `performance-target-80pct` ("many small tables").
- Today's code: one commit log per node per 10 s (`docs/design.md` §7 "Per-machine commit logs").
- Target module: group commit.
- Covered by test: none: new test needed: `test_thousand_small_tables_commit_per_interval`.

### LT041. Requests the coordinator sends the store at 100 nodes
- User does: S1 on 100 nodes, X = 19 tables per cycle (`redesign-requests.md` §3 N8), steady stream.
- Expected: coordinator→store requests stay under both the link and the store's per-prefix rates.
- Data moves: coordinator → store only.
- Requests, step by step: per table per cycle: 1. inline data file PUT ∥ txn PUT (1); 2. manifest PUT (1); at the end, tags ∥ the last manifests (1).
- Counts: per cycle 3 requests per table (inline file, txn, manifest; §6c "commits"). If every table cycles as fast as it can (25/s at 20 ms): 19 × 25 × 3 = 1,425 requests/s; with LT033's pacing (once per 10 s unless waited on): 19 × 0.1 × 3 = 5.7/s, plus `blobs.lance` 3 per cycle with new packs, plus index deltas (LT008), plus tags T_out at the end.
- Per prefix: each table's manifests go to its own `_versions/`: ≤ 25 PUT/s per prefix: far under 3,500.
- Rate: no row-rate effect.
- Limiting link: none with pacing.
- Invariants / owner rules: 12.
- Today's code: about 1 coordinator PUT per second per node, ≈ 100 PUT/s at 100 machines (projection, `docs/design.md` §7 "Per-machine commit logs").
- Target module: group commit.
- Covered by test: none: step 8.7 counts requests (`redesign-requests.md` §6c caps).

#### Group: Coordinator, progress and system tables at 100 machines

### LT042. Coordinator message rate and CPU at 100 machines
- User does: 100 nodes, LT036's load (1,526 fragments/s) plus a cursor-bearing trainer.
- Expected: no message per row or per batch reaches the coordinator; its CPU stays under one core.
- Requests, step by step: every message is one-way (½) or a request whose reply nothing on the path waits for (publish ack); no polling.
- Data moves: nodes → coordinator: publishes, progress; coordinator → nodes: acks, covering-version notices, leases.
- Counts per second:

  | Message | Rate | Bytes |
  |---|---|---|
  | progress, once per second per node (§6c) | 100 | ≈ 1 KB each (15 ops × 7 counters × 8 B): 100 KB/s |
  | publishes (fragment closes + intervals) | ≈ 1,526 + 100 × 19 / 10 = 1,716 | ≈ 200 B per file named: ≈ 0.4 MB/s |
  | acks | 1,716 | small |
  | covering-version notices (only to nodes with an ordered part waiting, §6c) | ≤ cycles/s × waiting nodes = 12.5 × 100 = 1,250 | small |
  | leases | 100 per job start (+ re-leases) | LT045 |

  Total ≈ 4,800 messages/s. CPU per message unverified (framing, fencing check `check_generation`, queue insert): at 20 µs per message 0.1 core; commits as LT040.
- Little's law (node→coordinator publish `Pipe`, 150 ms): 15 publishes/s per node × 0.15 × 2 = 4.6 in flight per node; never awaited (`redesign-requests.md` §6).
- Rate: kept.
- Memory and disk: coverage and queued parts in memory; catalog writes once per job end.
- Limiting link: none known; unverified CPU per message (settle with `benches/coordinator_cpu.py`).
- Invariants / owner rules: 12; `plan-ahead-for-scale`; `redesign.md` §4 ("no user rows on the data path").
- Today's code: progress per op per batch with reply (≈ 63 for one speech job, `redesign-requests.md` §2.2); chunk polls (`LEASE_WAIT` 200 ms, `crates/coordinator/src/server/calls.rs:43`).
- Target module: coordinator.
- Covered by test: none: new test needed: `test_coordinator_messages_per_second_independent_of_rows` (count messages in a 200k-row sim run, `redesign-step4.md` §8.5).

### LT043. Many short jobs: catalog and planning rate
- User does: 100 jobs/s of 1 new row each (a service submitting work), one coordinator.
- Expected: each job's path as §6d C; the coordinator's per-job CPU ≤ 1 ms (`redesign-step4.md` §7, gate at 0.2 ms).
- Data moves: client → coordinator (submit), coordinator → node (lease), node → store (input), node → coordinator (publish), coordinator → store (commits), catalog local.
- Requests, step by step: §6d C per job: submit (½), lease (½), input GETs (1), publish (½), wave 1 (1), wave 2 ∥ tag (1), job_done (½): 7 steps, 0.75 s + op at 150 ms.
- Counts: per job: 1 catalog transaction at the end (local Postgres), 13–15 store requests (§6c "Boot"), 1 lease, 1 publish, ⌈D⌉ progress. At 100 jobs/s: 100 catalog transactions/s (SQLite measured 1,813/s, `benches/README.md:90`; Postgres unverified), 1,300–1,500 store requests/s, planning CPU 100 × 1 ms = 10% of a core (target; today ≈ 0.5 s of CPU per boot, `redesign-step4.md` §10).
- Rate: 100 jobs/s needs Little's law on the client side too: each job's path is 0.75 s at 150 ms (§6d C), so 75 jobs in flight.
- Memory and disk: per job state in memory until reply.
- Limiting link: coordinator CPU per job (today: 0.5 s → 2 jobs/s per core: **fails 100 jobs/s by 50×**; target 1 ms: passes).
- Invariants / owner rules: 18; `redesign.md` rule 11.
- Today's code: planning opens tables, tags them, snapshots caches (`redesign-step4.md` §2: `coordinator.rs:476–481`, `:799–806`, `:908–914`).
- Target module: coordinator (planning from memory).
- Covered by test: none: new test needed: `test_plan_cpu_under_1ms_per_job` (bench at 0.2 ms).

### LT044. Progress messages
- User does: any job on n nodes; `fg ui` open (polls `/progress` every second, `docs/features/ui.md:142–143`).
- Expected: progress never on the path, never awaited (O4), ≤ 1 per node per second.
- Data moves: node → coordinator, one message per second; coordinator memory → `fg ui`.
- Requests, step by step: one one-way message per node per second (½), never awaited; nothing per batch.
- Counts: n × ⌈D⌉ (§6c): 100 nodes × 3,600 s = 360k messages per job-hour, 100 KB/s. `fg ui` reads coordinator memory: O(ops) per refresh (`ui-scale`).
- Today: per op per batch with a reply: at 1M el/s, 244 batches/s × 15 ops = 3,660 per node per second, each awaited by the sender's next step at 150 ms (O4: cut's first batch waited, `redesign-requests.md` §2.2): **caps a stage at one progress round trip per batch: 4,096 rows / 0.15 s = 27k el/s**. Target: counters summed locally, sent once per second, fire and forget.
- Rate: kept.
- Limiting link: today's awaited progress.
- Invariants / owner rules: rule 10 (pushed, never polled); `ui-scale`.
- Today's code: `Progress` sends in `source.rs:143`, `:250`, `expand.rs:622`, `view.rs:709`, `table/compute.rs:142` (`crates/node/src/execution/stages/`).
- Target module: stage driver (counters), node host (1 Hz sender).
- Covered by test: none: new test needed: `test_progress_once_per_second_and_never_awaited`.

### LT045. Lease size and TCP slow start at 100 nodes
- User does: `p.run` over a 1B-row table with 20 computed columns on 100 nodes, 150 ms node↔coordinator, connections idle before the job.
- Expected: the lease arrives ½ RTT after planning (`redesign-step4.md` §7.1 step 3).
- Requests, step by step: 1. lease push, coordinator → node (½), whose bytes need ⌈log₂(size / 14.6 KB + 1)⌉ RTT on a connection in slow start.
- Data moves: coordinator → node: `Lease` with the manifest of its leased fragments (§6).
- Counts: 15,259 / 100 = 153 fragments × 2.5 KB (38 MB / 15,259, LT034) = 382 KB per lease, plus op cache heads and unindexed fragments. On a connection that restarted slow start (14.6 KB initial window): ⌈log₂(382 / 14.6 + 1)⌉ − 1 = 4 extra RTT (latency-jobs.md X6), 0.075 + 4 × 0.15 = **0.675 s instead of 0.075 s: boot fails its 600 ms gate at 150 ms** (`redesign.md` §4). Same effect as O6 (`redesign-requests.md` §5). Today's `MANIFEST_IN_REPLY` caps an inline manifest at 32 KiB (`crates/coordinator/src/server/calls.rs:46`).
- Fix: superseded by interfaces.md §9.3 rule 1 / §3.1: a `Lease` is ≤ 14 KB (graph by hash, ≤ 40 fragments, `LeaseMore` for the rest), so it fits the initial window and costs ½ RTT after idle; no kernel setting is changed (invariant 45). Sending the manifest by location instead costs a GET at 170 ms on a new HTTP connection, which has the same slow start: not a fix by itself.
- Coordinator link at job start: 100 × 382 KB = 38 MB = 31 ms at 10 Gbit. Today a split job gives each node up to 4 leases (`LEASES_PER_NODE`, `crates/coordinator/src/server.rs:257`): 38 fragments, ≈ 96 KB each, still ⌈log₂(96 / 14.6 + 1)⌉ − 1 = 2 extra RTT, 0.075 + 2 × 0.15 = 0.375 s on an idle connection; the target sends one lease message per node naming its fragment set (`redesign-step4.md` §2).
- Memory and disk: none lasting.
- Limiting link: TCP congestion window after idle.
- Invariants / owner rules: 18 (fast boot); `redesign.md` §4 boot gate.
- Today's code: 49 KB lease took 0.376 s (`redesign-requests.md` §2.2).
- Target module: coordinator (lease), transport settings.
- Covered by test: none: new test needed: `test_lease_of_400kb_arrives_in_half_rtt_on_idle_link` (sim, netem 150 ms).

### LT046. `fg.calls` volume
- User does: 100 nodes, 15 ops, cheap ops at 1M el/s per node; a slow op at 10 ms per row.
- Expected: `fg.calls` grows with chunks, never with rows (`docs/design.md` "Calls": all-hit batches are one row per op per job).
- Data moves: node writes `fg.calls` rows into a file per interval (over 256 KB) or inline (under), then publishes; coordinator commits one `Append` per cycle.
- Requests, step by step: per interval per node: 1 file PUT (node → store, beside the path) + its share of 1 publish (½); per cycle 3 commit requests (coordinator → store).
- Counts: one row per computing chunk. Chunks are sized to ≈ 100 ms of compute, ≤ 4,096 rows (`docs/features/execution.md:30–46`): a cheap op makes 1M / 4,096 = 244 rows/s per op per node; a 10 ms op makes chunks of 10 rows: 10 rows/s per lane, ≤ 64 lanes: ≤ 640 rows/s per op per node. Cheap case: 15 × 244 = 3,660 rows/s per node, 366k rows/s at 100 nodes. Row size ≈ 300 B (≈ 20 columns, `args` map; unverified) → 1.1 MB/s per node: per 10 s 11 MB: a node-written file (over 256 KB), one `Append` per cycle. Per element processed: 300 B × 15 / 4,096 ≈ 1.1 B, under 2% of a 60 B row.
- Index: BTREE on `job` (`docs/design.md:1494`): 366k rows/s needs LT008's rate-sized deltas.
- Rate: kept.
- Memory and disk: per node ≤ 11 MB of pending rows per interval.
- Limiting link: none.
- Invariants / owner rules: 3 (history), `ui-scale`.
- Today's code: `fg.calls` through commit logs and coordinator-built files.
- Target module: publish (node-written `fg.*` files), group commit.
- Covered by test: none: new test needed: `test_fg_calls_rows_per_chunk_not_per_row`.

### LT047. `fg.errors` volume under a failure rate
- User does: 1% of rows fail at 1M el/s per node, 100 nodes.
- Expected: each failed row is one `fg.errors` row with its last error; tracebacks stored once (`docs/design.md:1573`).
- Data moves: as LT046, table `fg.errors`; tracebacks deduplicated into `fg.tracebacks`.
- Requests, step by step: as LT046: 1 PUT per interval per node, its publish part, 3 commit requests per cycle.
- Counts: 10k rows/s per node × ≈ 150 B (unverified) = 1.5 MB/s per node, 150 MB/s for 100 nodes: node-written files; **13 TB a day; 90 TB within the 7-day retention** (`crates/store/src/cache/gc.rs:105`). The cost of computing them is LT031.
- Rate: kept (writes are beside the path); store capacity is the user's.
- Limiting link: none per node; total store capacity.
- Invariants / owner rules: 8; `ui-scale` (`fg ui` reads `fg.errors` by job through the index).
- Today's code: through commit logs.
- Target module: publish.
- Covered by test: none: new test needed: `test_failed_rows_written_as_node_files_beside_path`.

### LT048. `fg.logs` volume when a worker prints per row
- User does: an op that `print`s one 100 B line per row at 1M el/s; 100 nodes.
- Expected: logs land in `fg.logs` with their outputs (`docs/design.md:521`).
- Data moves: worker → node over shm (captured lines), node file per interval, publish, coordinator commit.
- Requests, step by step: as LT046 for `fg.logs`: at 100 MB/s per node a file closes at 64 MiB every 0.64 s: 1.6 PUT/s per node (multipart: 6 requests each over 16 MiB).
- Counts: 100 MB/s per node (8% of 10 GbE), node-written files; **10 GB/s into the store for 100 nodes** (store total unverified). Worker CPU: log capture is part of the measured bookkeeping (0.69 µs/row unbatched, `benches/README.md:224`); a `print` per row adds its own Python cost (unverified, ≈ 1 µs).
- Rate: per node kept; the store's total bandwidth may limit.
- Limiting link: store total bandwidth (unverified).
- Invariants / owner rules: 1–3 (store history); the user's choice to print.
- Today's code: `system/writer.rs`, commit logs.
- Target module: publish; worker log capture.
- Covered by test: none: new test needed: `test_worker_logs_batched_into_node_files`.

#### Group: Back-pressure, spills, full disk and a slow store

### LT049. The OS disk fills while spilling (not the budget)
- User does: LT016 on a node whose root disk another process fills (the dev box at ≈ 99%, `local-node-disk-cache`).
- Expected: the job pauses with a reason, then continues when room returns; it fails only if room never returns before the wait's deadline, with the `ENOSPC` text (`redesign-step3.md` §4).
- Data moves: spill writes stop; credit stops; upstream stops (LT017's chain).
- Requests, step by step: 1. spill write returns `ENOSPC`; 2. the node treats it as "budget full now": evicts unpinned LRU entries (blobs, blocks, committed spill segments), stops granting credit; 3. reason in `fg.workers.reason`/`fg.edges`; 4. retry the write when room appears (the sweep runs every 60 s, `crates/node/src/node/disk.rs:5`; a freed segment wakes it at once).
- Counts: 0 extra network requests; pause length = time until room.
- Rate: 0 during the pause.
- Memory and disk: memory floors only (4 batches per edge).
- Limiting link: local disk.
- Invariants / owner rules: 8, rule 12; `local-node-disk-cache`.
- Today's code: full disk tried three ways in step 3: row failures with ENOSPC or success, no hang (`redesign-step3.md` §4 status).
- Target module: node host (budget), stage driver (edges).
- Covered by test: none: new test needed: `test_enospc_on_spill_pauses_with_reason`.

### LT050. S3 PUT throttling: 3,500 PUT/s per prefix
- User does: LT036 (100 nodes into one table), plus wide rows (64 MiB files) in another job.
- Expected: no request fails; PUT rate per prefix stays under the store's rate.
- Data moves: node → store PUTs (files, parts).
- Requests, step by step: per file ≤ 16 MiB one PUT; above: create (1), parts in parallel, complete (1).
- Counts:
  - ints, 1M el/s per node: 3,052 PUT/s on `t/data/` (base + column files): 87% of 3,500 (unverified figure).
  - 30 KB rows at 300 MB/s per node: 64 MiB files over 16 MiB go multipart: 1 create + 4 parts + 1 complete = 6 PUT-class requests per file (§6c: `2 + ⌈S / 16 MiB⌉`); 4.6 files/s × 6 = 28/s per node, **2,800/s for 100 nodes: 80%**.
  - Lance's writer instead uses 5 MiB parts (`object_writer.rs:28`): 13 parts + 2 = 15 per 64 MiB file: **6,900/s: 2× over**.
- What happens when over: S3 answers 503 `SlowDown`; object_store retries it (`retry.rs:263`) with backoff 100 ms → 15 s (`backoff.rs:43–45`); the file's PUT is late, its publish later, the window full: the producer is paused by `UPLOAD_BYTES` (LT052).
- Fixes: 16 MiB parts (or larger: 64 MiB parts make a 64 MiB file one PUT: 3 per file); fragments grow with PUT rate (LT036); S3 scales prefixes by load (unverified how fast; random UUID file names spread keys).
- Rate: kept under the cap.
- Limiting link: store request rate per prefix.
- Invariants / owner rules: 12; `performance-target-80pct`.
- Today's code: Lance writer defaults for every node-written file.
- Target module: file writer; `Pipe` (PUT parts).
- Covered by test: none: new test needed: `test_put_requests_per_file_follow_part_size` (count with `StoreProxy`).

### LT051. `SlowDown` and the `Pipe`: one retry layer, and the window shrinks
- User does: LT013 or LT050 when the store throttles.
- Expected: offered load drops to what the store accepts; no request gives up while the store is merely slow.
- Data moves: node → store requests under throttling.
- Requests, step by step: today each request retries on its own (object_store: 10 retries within 3 min, `retry.rs:256–257`), while the window stays full: 51 GETs in flight keep retrying, so the offered rate does not fall and the throttle persists; after 3 minutes a request fails and its batch fails.
- Fix: one retry layer (§6f: "no link gets its own … retry"): object_store's `RetryConfig.max_retries = 0` for requests the `Pipe` sends; the `Pipe` halves its window on 503/429 and adds one request per RTT after a success (additive increase, multiplicative decrease); retries reuse the idempotency key; the wait has a deadline with a reason (rule 12).
- Counts: under a store accepting half the offered rate, the window settles at half; throughput = the store's rate.
- Rate: the store's.
- Limiting link: store request rate.
- Invariants / owner rules: 8, rule 12; §6f.
- Today's code: object_store defaults; Lance's own `DEFAULT_DOWNLOAD_RETRY_COUNT` 3 on top for reads (`lance-io-13.0.0/src/object_store.rs:106`): two layers today.
- Target module: `Pipe`.
- Covered by test: none: new test needed: `test_pipe_halves_window_on_slowdown` (proxy returning 503).

### LT052. A slow store (100 MB/s) under a 300 MB/s producer
- User does: `download` writes 300 MB/s of audio blobs; the store accepts 100 MB/s (throttled bucket or a shared 1 GbE uplink).
- Expected: blobs waiting for upload are bounded; the producer drops to the store's rate (acceptance C-EXEC-014, `acceptance_checklist.frozen.md:476`).
- Data moves: worker → node (blobs over shm, path), node → store (pack PUTs).
- Requests, step by step: per pack: PUT or multipart (create, parts, complete) through the Lance writer; the producer's `put_blob` returns at once until 256 MiB wait.
- Counts: pending grows at 200 MB/s; after 256 MiB (`UPLOAD_BYTES`, `blobs.rs:34`) a put blocks: 1.3 s after start, then 100 MB/s. Upload window: 2 × 100 MB/s × 0.17 = 34 MB in flight.
- Memory and disk: 256 MiB pending per process on disk, pinned (`redesign-step3.md` §5); with 8 producing processes 2 GB: on the 3 GB dev-box budget, two thirds of it. Better: one node budget for pending uploads, not per process.
- Rate: 100 MB/s.
- Limiting link: node↔store bandwidth.
- Invariants / owner rules: 8, 13; `docs/design.md` §7 "Bounded resources".
- Today's code: `UPLOAD_BYTES` per process (`blobs.rs:30–34`).
- Target module: blobs; node host budget.
- Covered by test: none in tests/ (C-EXEC-014 is an acceptance check); new test needed: `test_slow_store_bounds_pending_uploads_per_node`.

### LT053. 2 GB checkpoint PUT at 170 ms: Lance's writer vs the target window
- User does: S3 trainer yields a 2 GB checkpoint on m2 (§6d J steps 5–6), 170 ms to the store.
- Expected: PUT at ≥ 75% of the link while the worker still writes (§6b "Big files").
- Data moves: worker writes the file on m2's disk; m2 → store multipart parts as the file grows.
- Requests, step by step: multipart create (1), parts in parallel while written, last part (1), complete (1).
- Counts:
  - Lance's writer (blob packs go through it, `blobs.rs:338`, `:343`): 5 MiB parts, +5 MiB every 100 parts, 10 in flight (`object_writer.rs:28`, `:30–37`, `:305–313`). First 500 MiB at 50 MiB / 0.17 s = 308 MB/s (1.7 s), next 1,000 MiB at 617 MB/s (1.7 s), last 548 MiB at 925 MB/s (0.6 s): 4.0 s + 0.34 s = **4.3 s against a floor of 1.6 + 0.34 = 1.94 s: 45%, fails**. About 235 part PUTs.
  - Target (§6c: 16 MiB parts) with the `Pipe` window 425 MB = 26 parts in flight: link-bound, 1.6 + 0.34 = 1.94 s; 128 part PUTs + 2.
  - With default buffers (P1): each part's connection carries 24.7 MB/s at 170 ms: 26 parts give 640 MB/s, 2 GB in 3.2 + 0.34 = 3.5 s (**55%: fails**); 51 parts in flight (816 MiB of buffers, the striping of P1) are needed. Lance's 10 parts give ≤ 247 MB/s: today ≈ 8.6 s (23%).
- Fix: set `LANCE_INITIAL_UPLOAD_SIZE` = 16 MiB and `LANCE_UPLOAD_CONCURRENCY` = ⌈2 × BW × L_store / 16 MiB⌉ (26 at 170 ms) when the node starts: both are read once per process (`object_writer.rs:30–37`, `:55–`), so they cannot follow a measured window; or the node writes big blobs with object_store multipart through the `Pipe` and gives Lance only the pack's row.
- Memory and disk: 26 × 16 MiB = 416 MiB of part buffers in memory during the upload (or read from the worker's file on disk: 0 extra).
- Limiting link: Lance's writer concurrency today; node↔store bandwidth with the fix.
- Invariants / owner rules: 2, 11; `performance-target-80pct`.
- Today's code: as cited.
- Target module: blobs; file writer; `Pipe` (PUT parts).
- Covered by test: none: new test needed: `test_checkpoint_put_reaches_75pct_of_link_at_170ms`.

### LT054. S3 GET rate with 100 readers of one table
- User does: 100 nodes read one table at 1M el/s each (LT001's reads × 100).
- Expected: no throttling.
- Data moves: store → 100 nodes, ranged GETs.
- Requests, step by step: per fragment tail GET (1), then column GETs in parallel (1).
- Counts: per fragment 1 tail + 3 column GETs: 61 GET/s per node, **6,100 GET/s on one `data/` prefix: 11% over S3's 5,500 (unverified)**.
- Fix: one ranged GET spanning a fragment's adjacent column pages when they are within 16 MiB (unverified whether Lance 13 coalesces reads across columns of one file; settle by reading `lance-io` scheduler's request merging): 2 GETs per fragment, 3,050/s.
- Rate: kept with the fix.
- Note: superseded in part by interfaces.md §4.2: with fragments of up to 2^21 rows the tail GET is paid once per 2^21 rows instead of per 65,536 (32× fewer); column reads stay ranged GETs of ≤ 16 MiB, so their count follows bytes read, and the counts above are an upper bound.
- Limiting link: store GET rate per prefix.
- Invariants / owner rules: 12.
- Today's code: Lance's scheduler (`lance-io-13.0.0/src/scheduler.rs`).
- Target module: `Pipe` (read-ahead), file reader.
- Covered by test: none: new test needed: `test_fragment_read_requests_per_fragment` (count with `StoreProxy`).

#### Group: Topologies

### LT055. The 150/170/20 topology, one steady stream end to end
- User does: S1-shaped graph on 1 node at 10k el/s of 100 B rows, input from the store, outputs committed; node↔coordinator 150, node↔store 170, coordinator↔store 20 ms.
- Expected: the op rate holds; a row is visible to SQL ≤ `commit_interval` + 0.5 s after it is computed.
- Data moves: store → node (input), node → worker (shm), node → store (files), node → coordinator (publishes), coordinator → store (commits).
- Requests, step by step: per fragment: tail GET ∥ … then page GETs (2 × 170 ms, ahead of need); per closed output fragment: 1 PUT (170 ms) then 1 publish (75 ms one way); per cycle: data ∥ txn, then manifest (2 × 20 ms).
- Per link:

  | Link | L | What is in flight (2×) | Window | Limit |
  |---|---|---|---|---|
  | node → store, input | 170 ms | 1 fragment (LT001: N ≤ 0.06) | floor | none |
  | node → store, PUTs (6.5 MB fragment files every 6.6 s) | 170 ms | 1 PUT | floor | none |
  | node → coordinator, publishes | 150 ms | 0.15/s × 0.15 × 2 < 1 → 1 | floor | none |
  | coordinator → store, commits | 20 ms | 1 commit per table | — | 25 cycles/s |
  | node ↔ worker, shm | µs | 2 batches | — | CPU |

- Visibility after a file is computed: PUT 0.17 s + transfer 5 ms + publish 0.075 s + wait for the table's cycle in flight ≤ 0.04 s + cycle 0.04 s = 0.33 s; a fragment that closes only by interval waits up to 10 s first.
- Counts per 1M elements: 15.3 input fragments × 2 GETs (100 B rows: base columns) + 15.3 output PUTs + 15.3 publishes + ≤ 15.3 × 3 commit requests.
- Rate: 10k/s kept.
- Limiting link: none.
- Invariants / owner rules: `redesign-step4.md` §7.6 topology; `cell-storage-decision` note (coordinator→R2 ≈ 20 ms in production).
- Target module: all `Pipe` users.
- Covered by test: `redesign-step4.md` §8.7 measurement at 150/170/20.

### LT056. 0.2 ms everywhere: CPU per request is the limit
- User does: every case above on a LAN (0.2 ms).
- Expected: windows shrink to their floors; nothing waits on the network; CPU per request decides.
- Data moves: as each case; all links at 0.2 ms.
- Requests, step by step: as each case; every step costs 0.2 ms of network plus its CPU, so the CPU per request is what remains.
- Counts: `2 × BW × L` = 0.5 MB: every store GET of ≥ 0.5 MB is its own floor; edges keep the 64 MiB floor. Per-request CPU (TLS + HTTP + Lance decode, unverified ≈ 20–100 µs) × requests/s: LT001's 61 GET/s per node is < 1% of a core; LT036's 1,526 publishes/s + 12.5 commits/s on the coordinator: commits ≈ 5 ms each (debug today) = 6% of a core. The framework CPU on the path per job ≤ 1 ms (`redesign-step4.md` §7) is the hardest gate here (today ≈ 0.5 s).
- Rate: CPU-bound (LT024).
- Limiting link: none; CPU.
- Invariants / owner rules: 7; `redesign-requests.md` §6b "CPU at 0.2 ms links".
- Target module: all.
- Covered by test: `redesign-step4.md` §8.7 at 0.2 ms.

#### Group: Other links and shapes

### LT057. Actor calls at 10k calls/s from one client at 150 ms
- User does: `a = p.actor(...)`; a client calls `a.method(x)` 10k times per second without waiting for each (futures), client↔node 150 ms; also with `resume=`.
- Expected: 10k calls/s; replies in order per handle.
- Requests, step by step: per call: call message client → node (½), reply node → client (½); with `resume=`: + publish (½), wave 1 (1), wave 2 (1), ack (½) before the reply (§6d N).
- Data moves: client → node over the data connection, reply node → client (§6d M); call log and `fg.calls` published beside.
- Little's law: calls in flight = 10k × 0.15 = 1,500; target 3,000. With `resume=` the reply waits for its part's commit (§6d N: 6 steps, 0.60 s at 150 ms; corrected 2026-11-25 from 0.45 s, latency-jobs X9): 10k × 0.6 = 6,000 in flight; target 12,000 (redesign-requests.md §3b P15's rule, ≥ 2 × rate × RTT).
- Rate each limit allows: a handle may have **64 unanswered calls (`UNANSWERED`, `crates/node/src/execution/stages/actor.rs:36`): 64 / 0.15 = 427 calls/s (4.3%) at 150 ms, 3,200/s at 20 ms (32%), 320k/s at 0.2 ms**; with `resume=`: 64 / 0.6 = 107 calls/s. **Fails at 20 and 150 ms.** Fix: unanswered calls per handle = the `Pipe` window, `2 × r × L` (3,000 at 150 ms), bounded by bytes (2 × BW × L).
- Counts: per call ½ + ½ (no `resume=`); `fg.calls` rows: 10k/s → node-written file per interval (≈ 3 MB/s).
- Memory and disk: 3,000 calls' arguments and replies in flight on each side.
- Limiting link: `UNANSWERED` today.
- Invariants / owner rules: 5, 15; rule 10.
- Today's code: `actor.rs:36`; call path `client.rs:809`, `node/actors.rs:75` (per §6d M).
- Target module: `Pipe` (client ↔ node).
- Covered by test: `tests/test_actors.py` (behaviour); new test needed: `test_actor_calls_rate_at_150ms`; bench `benches/actor_calls.py`.

### LT058. 1→N expansion: one slow parent, many fast children
- User does: `videos = scrape_videos(channels.channel)` (1→N, 1 channel per second, 1,000 videos per channel); `rate(videos.title)` downstream on another node at 150 ms.
- Expected: `rate` gets videos as they are yielded, not per finished channel.
- Requests, step by step: per chunk of yields: Result over shm; per batch to m2: one-way push (½); credit acks ≤ 1 per MiB.
- Data moves: worker → node: chunks of 256 yields or 50 ms after a chunk's first yield (`_SourceRun`, `docs/features/execution.md:71`); node → node push stream (LT014).
- Counts: 1,000 children/s; per 50 ms a chunk of ≈ 50 rows; to m2: ½ RTT after the chunk. A fragment of `videos` closes every 65 s; its file PUT and publish beside.
- Little's law: children are pushed, nothing awaited: in flight 2 × 1,000 × 0.15 = 300 rows (floor window).
- Rate: kept; latency per child ≤ 50 ms + 75 ms.
- Limiting link: none.
- Invariants / owner rules: 16 (one to many), 13.
- Today's code: lease → home push one in flight (`split.rs:341–347`).
- Target module: stage driver (expand), `Pipe`.
- Covered by test: `tests/test_streaming.py` (expansion behaviour); new: `test_expand_children_stream_before_parent_ends_across_nodes`.

### LT059. Loop round (S5) with a 2 GB checkpoint
- User does: S5 (`redesign.md` §2): `rl_update` on m2 yields a 2 GB checkpoint per round; `propose` on m1 reads the latest; rewards back to m2; node↔node 150 ms, store 170 ms.
- Expected: round time = compute + 2 GB / link + 3 steps (§6d K); the checkpoint PUT never on the path.
- Data moves: m2 → m1 checkpoint row (push) and bytes (peer fetch); m1 → m2 rewards (push); m2 → store checkpoint PUT beside.
- Requests, step by step: 1. checkpoint row push m2 → m1 (½); 2. fetch m1 ← m2, request then stream (1 + 1.6 s); `propose` computes; 3. candidates/rewards push m1 → m2 (½). Beside: the checkpoint PUT to the store and its commits.
- Counts: path per round = 0.075 + 0.15 + 1.6 + 0.075 = 1.9 s + compute (+ 0.45 s ramp if the window is not remembered, LT003).
- **The PUT beside the path can become the path**: with today's Lance writer the PUT takes 4.3 s (LT053). If a round is shorter than 4.3 s, pending uploads grow by 2 GB per round, reach `UPLOAD_BYTES` (256 MiB, `blobs.rs:34`) at once, and `rl_update`'s next yield blocks: the loop runs at one round per 4.3 s. With the LT053 fix: 1.94 s.
- With default buffers (P1): the peer fetch takes 72 s at 150 ms (LT012), and that is the round.
- Memory and disk: m1 holds the latest checkpoint (2 GB) on disk; m2 holds pending uploads (2 GB per round not yet PUT).
- Rate: one round per max(path, PUT time).
- Limiting link: node↔store PUT rate (today), node↔node bandwidth (fixed).
- Invariants / owner rules: 2, 11; S5.
- Today's code: loop readers read the LiveLog (`redesign-step4.md` §3.3, `loop_rows.rs:42–67` there).
- Target module: blobs, `Pipe`.
- Covered by test: `tests/test_loops.py` (behaviour); new: `test_loop_round_not_paced_by_checkpoint_put`.

### LT060. Cancel or job end with full windows
- User does: `job.cancel()` while LT015's edge (300 MB in flight), LT011's reads (102 MB) and 4 processes' pending uploads (4 × 256 MiB) are full; 150 ms.
- Expected: status `running` (the cancel flag is in memory; no `cancelling` status, interfaces.md §5.7 / §4.7) until the final publish commits, then `cancelled` (§6d Q, 6 steps); work computed before the cancel is kept.
- Data moves: client → coordinator (cancel), coordinator → nodes (Cancel), nodes → store (pending uploads), nodes → coordinator (final publish), coordinator → store (waves).
- Requests, step by step: 1. cancel (½); 2. Cancel push (½); 3. nodes drop read and edge windows (cancel on drop, §6f) and finish the uploads the final publish names; 4. final publishes (½); 5. wave 1 (1); 6. wave 2 ∥ tags (1); 7. reply (½).
- Counts: uploads to finish: ≤ 1 GB per node: 0.8 s at 1.25 GB/s, before step 4. Path: 0.075 × 4 + 0.15 × 2 + 0.8 = 1.4 s at 150 ms. Discarded: 402 MB of in-flight reads and edge bytes (recomputed or reread by the next run only if not committed).
- Rate: n/a.
- Limiting link: node↔store bytes of pending uploads.
- Invariants / owner rules: 8; `redesign-step4.md` §4.5 "Cancel".
- Today's code: cancel flag polled every 200 ms (`runtime.rs:236–242` per step 4).
- Target module: `Pipe` (cancel on drop), publish.
- Covered by test: `tests/test_workers.py::test_a_cancelled_job_never_runs_again_when_its_node_comes_back` (behaviour); new: `test_cancel_drops_windows_and_keeps_pending_uploads`.

### LT061. Publishes node → coordinator: one in flight vs a window
- User does: one node writes 64 MB files at 300 MB/s (LT002's producer side), 150 ms to the coordinator.
- Expected: publishes never limit the node's output.
- Requests, step by step: per file: PUT (node → store, 1), then publish (node → coordinator, ½), ack after the commit; the next publish does not wait for the ack.
- Data moves: node PUTs files (store), then publishes names (coordinator).
- Little's law: 4.7 files/s; each publish's ack comes after its commit: 0.075 + 0.04 (cycle at 20 ms) + 0.075 = 0.19 s at 150/170/20; in flight 4.7 × 0.19 = 0.9, target 2.
- Rate each link allows: today's commit log keeps one log in flight and waits for its reply (`commit_log.rs`, `redesign-requests.md` §6e): one 64 MB log per 0.42–0.76 s of fixed cost: 84–152 MB/s, **7–11% of 10 GbE** (`speed-report-2026-11-13.md` §3): **fails 300 MB/s**. With the publish `Pipe` (never awaited, resent after reconnect): the node's PUT rate, 300 MB/s.
- Counts per 1M elements (30 KB rows): 458 files, 458 publishes, 458 acks.
- Memory and disk: the node keeps each publish until acked (names only; the files are in the store).
- Limiting link: today's one-in-flight commit log.
- Invariants / owner rules: 7; `redesign-step4.md` §4.1.
- Today's code: `crates/node/src/commit_log.rs` (`QUEUE` 256 at `:28`, `INLINE_LOG` 64 MiB at `:36`).
- Target module: publish (`Pipe`).
- Covered by test: none: new test needed: `test_publishes_not_awaited_node_output_rate`.

## 5. Where the target cannot keep the op rate, and what fixes it

Each row is a change to the target design (`redesign-requests.md` §6e–6f, `redesign-step4.md`)
that the cases above need. None adds a link-specific mechanism: each is a parameter of the
one `Pipe`, or a size rule.

| # | Case | What fails, with the number | Fix |
|---|---|---|---|
| F1 | LT001 | read-ahead "when half consumed" gives 95k el/s at 170 ms against 1M (9.5%) | depth = `Pipe` window in bytes, `2 × r × s × (2L + t)` (= `⌈2 × r × (2L + t) / 65,536⌉` read units of 65,536 rows; fragments now hold up to 2^21 rows, interfaces.md §4.2) |
| F2 | LT003 | a `Pipe` ramping from one request takes 2.2 s at 170 ms: a 2 GB read at 51% of its floor | start at the last window measured to that peer |
| F3 | LT003, LT045 | TCP slow start after idle: a 382 KB lease takes 0.675 s at 150 ms, boot gate 600 ms fails | path messages ≤ 14 KB: lease by graph hash, ≤ 40 fragments, `LeaseMore` for the rest (interfaces.md §9.3 rule 1); no kernel setting (invariant 45); `fg node --check` only reports `tcp_slow_start_after_idle` |
| F4 | LT015 | a 4 MiB socket buffer caps one connection at 28 MB/s at 150 ms (2.2% of 10 Gbit) | stripe bulk links over k = ⌈rate × L / 4 MiB⌉ connections (interfaces.md §2.1 `PipeOpts.stripe`); no kernel setting (invariant 45) |
| F5 | LT005, LT006 | probing new random keys against a 1B-entry cache: 1M page reads/s from disk at 1M el/s, 10k GET/s cold at 10k el/s | a membership filter per segment (Lance bloom-filter index, fit unverified); read whole segments when probes exceed pages / 8 |
| F6 | LT008, LT046 | 64k-entry index deltas: 1,526 new segments/s at 100M entries/s | one delta per commit cycle, tiered merges; builds on nodes (superseded by interfaces.md §4.3: 65,536-entry deltas kept, tiered merges to ≤ 8 live segments, built by the coordinator) |
| F7 | LT010, LT011, LT012 | `READ_BYTES` 64 MiB caps blob reads at 376 MB/s at 170 ms (a 2 GB store read at 33%); `READ_MIN` caps random small reads at 1,506/s | blob read budget = `Pipe` window |
| F8 | LT013, LT050, LT054 | per-prefix store request rates (S3 figures unverified): random 30 KB blobs at 100 × 10k/s are 180× over; 100 readers of one table 11% over; Lance's 5 MiB parts 2× over the PUT rate | coalesce reads into pack and column ranges; 16 MiB or larger parts; fragments grow with PUT rate |
| F9 | LT051 | two retry layers (object_store 10 retries, Lance 3 more) and a window that stays full under `SlowDown` | one retry layer in the `Pipe`; halve the window on 503/429 |
| F10 | LT053, LT059 | Lance's writer (5 MiB parts, 10 in flight) PUTs a 2 GB checkpoint at 45% of its floor at 170 ms and paces S5's loop | `LANCE_INITIAL_UPLOAD_SIZE`=16 MiB, `LANCE_UPLOAD_CONCURRENCY`=⌈2 × BW × L / 16 MiB⌉ at node start, or node-side multipart through the `Pipe` |
| F11 | LT014, LT058, LT061 | today's stop-and-wait push (2.7% of 1M el/s at 150 ms) and one-in-flight commit log (7–11% of 10 GbE) | already the target (§6f rows "edges", "publish") |
| F12 | LT017, LT019, LT021 | 64 MiB minimum credit per edge: 6.4 GB of RAM for 100 `store=False` edges; 6.3 GB granted for a 99-way fan-in | 64 MiB floor only on disk-backed edges; one window per receiving link and per peer pair, split by demand |
| F13 | LT016, LT018, LT032 | spills grow without bound under a slow or ordered reader (200 GB for S2 with 3 × 100 GB writers; 1 TB for a 2-epoch trainer) | committed spill segments leave the spill and are reread from their fragments (step 4 §3.3, applied to every stored edge) |
| F14 | LT024 | node runtime 3.5 µs per row: 286k el/s per core, 10% of a cheap op's floor | ≤ 0.12 µs per row on the target path, or spread per-batch work over cores; measured at step 8.7 |
| F15 | LT026 | 64 chunk lanes and 64 requests per worker connection: a 1 s op gets 64 el/s, not 100 | rows in flight = `2 × r × T`; chunks of `concurrency` rows |
| F16 | LT028 | two batches per worker cannot hide a 170 ms blob fetch behind a 50 ms GPU batch (29% busy) | the node's blob `Pipe` fetches for batches still queued in the stage |
| F17 | LT029 | a queue allows `count × concurrency` batches in flight: 1 for a single GPU process | `2 × count × concurrency` |
| F18 | LT031 | bisection at 1% failures: 65% (n = 32) to ≈ 35% (n = 256) of the rate | bisect only batched functions; document the cost (a batched function has no per-row error form, `inprocess.py:515–517`) |
| F19 | LT033, LT034, LT036 | a table cycling 25 times a second rewrites a 38 MB manifest: 950 MB/s; 2.16M versions a day | commit at once only when someone waits, else per `commit_interval`; manifests and inline parts ≤ 20% of the coordinator link |
| F20 | LT037 | inline parts of 100 nodes: 78% of a 1 GbE coordinator link | the same byte budget; over it the node PUTs its part |
| F21 | LT039 | per-fragment column files every 10 s lose a slow op's rows finished in the last 10 s | publish a slow row's value at once as an inline cache entry |
| F22 | LT043, LT056 | planning ≈ 0.5 s of CPU per job today: 2 jobs/s per core | plan from memory (step 4 §6), ≤ 1 ms per job |
| F23 | LT044 | progress per op per batch, awaited: 27k el/s per stage at 150 ms | counters sent once per second, never awaited (already the target) |
| F24 | LT052 | `UPLOAD_BYTES` is per process: 8 processes pin 2 GB of a 3 GB disk | one pending-upload budget per node |
| F25 | LT057 | 64 unanswered actor calls: 427 calls/s at 150 ms against 10k | unanswered calls per handle = `Pipe` window |

Bandwidth limits that no design removes are in §3: 30 KB × 1M el/s, 300 MB × ≥ 100 el/s and
2 GB × 1 el/s need more links than one node has.

## 6. Unverified numbers to settle before coding

Each is read-only to settle (a file to read, a sysctl to print), except where marked.

1. `_id` byte length on edges (assumed 32 hex chars): print one edge batch's memory size.
2. Manifest bytes per data file (80 B by the proto, 119 B by `fast-rewrite-design.md` G4): step 8.7 measures a 1B-row manifest of ≤ 485 fragments (interfaces.md §9.3 rule 2; a run).
3. Linux `tcp_rmem`, `tcp_wmem`, `tcp_slow_start_after_idle` on the nodes and the coordinator: `sysctl` on each host.
4. S3 and R2 per-prefix request rates and how fast S3 splits prefixes: provider documentation.
5. Whether Lance 13's bloom-filter index answers one key without testing every zone: read `lance-index-13.0.0/src/scalar/bloomfilter.rs` search.
6. Whether Lance 13 merges reads of adjacent columns of one file into one GET: read `lance-io-13.0.0/src/scheduler.rs`.
7. Coordinator CPU per message and per commit in the target: `benches/coordinator_cpu.py` at step 8.7 (a run).
8. Node runtime CPU per row in the target: `benches/row_cost_cluster.py` at step 8.7 (a run).
9. object_store's HTTP connection pool size for 3,400 requests in flight: read `object_store-0.14.2/src/client/mod.rs` `pool_max_idle_per_host` default.
10. Settled: a batched function cannot mark single rows failed; a raise fails every row of its batch (`python/fieldgraph/workers/inprocess.py:515–517`).

## Consistency pass 2026-11-25

Aligned with interfaces.md and redesign-requests.md (README "Which file wins"):

- §1 P1: no kernel settings (invariant 45); bulk links stripe over k = ⌈rate × L / 4 MiB⌉ connections; `fg node --check` only reports.
- §2: fragment rows and the 64 MiB byte close marked as today's values, superseded by interfaces.md §4.2 / §9.3 (up to 2^21 rows, no byte cap, ≤ 485 fragments per 1B rows at rest); 1B-row manifest note (≤ 448,880 B, updated after reviews 9-10); cache index page of 512 keys confirmed against interfaces.md §4.3, with the difference to latency-jobs.md L8 named.
- LT001, LT002, LT054: notes that "fragment" reads as a 65,536-row or 64 MiB read unit; GET sizes and rates unchanged.
- LT003, LT045, F3: `tcp_slow_start_after_idle=0` removed; leases ≤ 14 KB (interfaces.md §9.3 rule 1); slow-start arithmetic corrected to X6 (382 KB lease 0.675 s, 96 KB 0.375 s).
- LT015, F4: sysctl fix removed; 6 MiB corrected to 4 MiB (28 MB/s per connection); striping k = 36; test renamed to `test_edge_reaches_1gbps_at_150ms_striped`.
- LT053: "or P1" reworded to striping.
- LT033, LT036: `Append` then `Merge` per cycle replaced by one `Append` (2 sequential requests, 25 cycles/s at 20 ms, 61 fragments per cycle, 760 MB/s unpaced manifest bytes); `Merge` only once per op definition.
- LT034, LT036, LT038: notes on the 2^21-row fragment rule and once-per-fragment cell files.
- LT004: compaction trigger is 64 small fragments, not 64 commits.
- LT008, F6: note that interfaces.md §4.3 keeps 65,536-entry deltas with tiered merges built by the coordinator.
- LT060: no `cancelling` status; `running` until `cancelled`.
- §6 item 2: manifest measured at ≤ 485 fragments.
- Actor calls with `resume=`: req §6d N is 6 steps, 0.60 s at 150 ms (was 0.45 s); calls in flight 6,000, target 12,000.
