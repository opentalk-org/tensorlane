# Tensorlane vs Python: end-to-end parity speed benchmarks (design, draft 2)

Revised after three independent reviews: coverage vs docs/, network/throughput methodology,
feasibility and value. Changes from draft 1 are listed at the end.

## Premise and pass rule

For every workload, `tl run` must match or beat an **independently optimized** Python script that
GETs its inputs from R2, runs the same pure functions and PUTs the same requested outputs, with the
result usable at the same point (durable, readable by another process). See `AGENTS.md#performance`
and `docs/requirements.md#python-parity` / `#streaming-parity`.

A point **passes** only if all hold:
1. Output equals the script's (canonical row hash) — checked every trial before timing counts.
2. Requests by method within the documented budget for that case; **zero** for methods the budget
   omits (`docs/requirements.md#reference-limits`, `#python-parity`). Where docs set no budget, the measured count is recorded as a
   baseline and any increase fails later runs (no invented budgets).
3. Paired ratio T_tl / T_py: upper 95% bootstrap bound ≤ 1 at p50 (and at p95 when N ≥ 20) against
   the **bare** script. The "equivalent guarantees" script is reported separately as guarantee cost,
   never used to pass (`docs/requirements.md#python-parity`).
4. Goodput (payload bytes / first byte→last ack) ≥ 90% of a **raw floor client** (minimal Rust
   client, same connection count, size and link profile), only for transfers ≥ 10 × BDP on capped
   profiles. Steady-state goodput reported separately.
5. Memory: peak − idle ≤ declared in-flight budget + constant at every size, and fitted slope < 1%
   over ≥ 3 sizes spanning ≥ 16× (cgroup v2 `memory.peak`, PSS so memfd/shm is not double counted).

## Harness

- **Network.** One user+net namespace (`unshare -rn`, no root), MTU 1500, netem `delay` + `rate` on
  `lo` selected by u32 port filters per direction (stub, hosted server; all TCP for peer links),
  netem `limit` > BDP in packets, loss/jitter per profile. The local host's client link is a Unix
  socket and cannot be shaped. Congestion control and `tcp_{r,w}mem` pinned and
  recorded per profile (host default caps one stream at ~170 Mbit/s at 200 ms). Every link is shaped:
  client↔`tl-server`, peer↔run-owner, peer↔peer, storage — not only storage.
  The old userspace delay proxy is kept only for the reference suite; it hides slow start and BDP.
- **Endpoint.** **Rust S3 stub** (bodies of 64 KiB or more in one unlinked, file-backed arena: page cache, so multi-GiB points never trip the host OOM daemon; PUT/GET/range, HEAD, LIST v2 paging, multipart,
  CopyObject, fault injection: 503 SlowDown, per-prefix rate limit, mid-body reset, upload hold)
  over plain HTTP, because Tensorlane accepts a custom bucket endpoint only as loopback `http://`
  (TLS cost is measured against real R2 only), counting requests itself (method, key class, range, bytes, timings, connection,
  retries). moto measured here at ~256 MB/s PUT, ~634 MB/s GET, ~450 req/s for 1 KiB: too slow, would
  make both sides look equal. MinIO run as a multipart-semantics cross-check. Each point also runs the
  floor client; if the endpoint is < 2× faster than the faster contender the point is marked
  **endpoint-bound**, not passed.
- **CPU isolation.** `taskset`: endpoint on its own cores; tl (client+host+workers) and the
  script get the same core set. CPU time per process reported. cgroups are not delegated here, so
  peak memory is PSS sampled every 20 ms over each contender's processes.
- **Deployments.** `local` (in-process `tl-engine` over `LocalObjects` / `ObjectRefs`), `hosted-object-r2` (stateless `tl-server` + VPC peers with `ObjectRefs` on the stub over mTLS, separate filesystems), and `hosted-pg-r2` (`PostgresRefs`, `docs/requirements.md#scale-verification`, `#deployment-parity-tests`). Families P, B, E run in
  every available deployment under one case ID.
- **Real R2.** Required for release claims (`docs/requirements.md#python-parity`, `#deployment-parity-tests`); credentials only from the
  environment, never logged. Shaped stub is the regression gate.
- **Counters beyond requests.** Codec/internal-RPC counts at service boundaries, probe batches per
  snapshot, `tl-refs` CAS operations, worker dispatches, Git durability separately, copies, rows/s, CPU/GPU
  utilization (`docs/requirements.md#service-boundaries`, `#measurements-by-boundary`, `#python-parity`).
- **Added RTTs** = (best@RTT − best@0) / RTT is the primary latency metric (`docs/requirements.md#reference-limits`);
  the non-overlapping interval chain on time-to-first-byte is a diagnostic only.

## Python baselines

- **Tournament, frozen before timing.** Per point, sweep boto3+s3transfer (TransferConfig), boto3 CRT,
  obstore, pyarrow `S3FileSystem`; concurrency 8–64 and the script's own part size. The best variant
  is frozen and recorded. The script is never forced to tl's connection count or part size.
- **Fair settings.** No `Expect: 100-continue` unless tl sends it; checksum calculation matched
  (`when_required` unless tl computes integrity checksums); warm trials run in a long-lived
  interpreter (no import cost against a warm host); forked pools share buffers instead of pickling.
- **Formats.** pyarrow.dataset with column pruning for projection points, uncompressed Arrow IPC for
  zero-copy points, in-memory intermediates. Where tl packs many small rows into objects the script
  packs too (only blobs map to one object each). Identity copy may use `copy_object`.
- **Two tiers.** *bare* (the bar) and *equivalent guarantees* (manifest + sqlite index keyed by input
  hash, incremental reruns, recovery) reported as guarantee cost.

## Families (one axis at a time + declared interactions; ★ = first slice)

**P. Python-parity fixture (point 1, the core claim).** `docs/requirements.md#python-parity` exactly: two pure
functions on one stored input; temp intermediate 1 GET/1 PUT; two stored results 1 GET/2 PUT; fully
cached 0/0; cold client download 1/0; zero HEAD/LIST. Profiles 0, 150, 200 ms. ★ cold@0, cold@200,
warm@200, cold-client.

**A. Transfer.** Transform that changes bytes (XOR), since equal values may legitimately never be
re-uploaded.
- object size, ±1 byte at real boundaries: 64 KiB (inline), 1 MiB (writer frame), 4 MiB (pack / blob),
  5 MiB (S3 min part), 32 MiB (single PUT cap; streaming multipart above, `docs/storage.md#kernel-primitives`), 64 MiB (pack upper bound), 1 GiB, 4 GiB+1, 5 GiB (single-PUT limit).
- count: 1, 100, 10k, 100k (small objects only where the endpoint is not the bottleneck).
- payload: random, Arrow columnar; compression crossover zstd at 10 Mbit vs uncapped.
- connections {1, 4, 16, 64} × RTT {0, 200} × {cold TLS, warm}.
- streamed upload of unknown length vs buffered; range reads (footer suffix, coalesced projection
  ranges vs whole GET); server-side copy for move.
- faults: 503 SlowDown, rate limit, mid-body reset, multipart abort cleaned within 2 s
  (`docs/requirements.md#execution-and-security`). Retries counted.
- mixed traffic: upload + download + peer traffic under one shared 100 Mbit cap (`docs/requirements.md#python-parity`).
- ★ 1k × 1 MiB blob transform vs 64 parallel PUTs; ★ one 256 MiB value (multipart, flat memory).

**B. Tables.** map/filter/SQL/group/join over a stored table.
- rows 1k, 1M, 10M (expensive functions and 1 MiB rows only ≤ 100k rows)
- 1 of 50 columns (script uses column-pruned dataset reads); chain depth 1/3/10 with explicit `persist`
  per point (never `auto`, whose decision depends on `gc_pricing`)
- function cost 10 µs per row vs `@batch<=N` vectorized (≥ 1,024 rows, `docs/requirements.md#compute-shapes`)
- SQL: broadcast vs partition join at 16/17 chunks and one oversized chunk, cross-join broadcast
  (4,096 rows / 256 KiB), mask vs compaction around 5%, block pruning, windows, `ORDER BY` vs `LIMIT`,
  two-stage COUNT(DISTINCT), shuffle budget fallback, streamed `tl sql` small read = 2 GET (`docs/requirements.md#sql`, `#reference-limits`)
- worker kind: Python and Rust (`docs/requirements.md#compute-shapes`)
- ★ 1M × 100 B at 10 µs/row @200 ms; ★ same vectorized; ★ 1 of 50 columns at 1M rows.

**C. Expansion, reduction, fan-in.** 1→N with `@key` (N = 0, 1, 10, 10k), `group all`, cogroup,
tuple/union outputs, `broadcast`/`latest` shared inputs, `@batch=N` windows with short tail,
`@ranks`, `@order="ready"` vs `"input"`. ★ fan-in of 10k × 1 KiB rows into `group all`.

**D. Streaming.** `total(double(source()))` live vs streaming script: first upstream yield → first
downstream consumption → first output, total time, live bytes, idle, spill, **zero temporary PUTs**.
Transports: in-process, peer↔worker shared memory (`memfd`, D4c), local client↔`tl-engine` shared memory (`memfd`, D4d), and peer and relay between two hosted peers placed by `TL_NODE_LABELS` pools (D4a peer, D4b relay).
Correctness-only checks (not timed): 1023/1024/1025 items, mutable 11→12, one-frame credit, reversed
cogroup pulls, late duplicate key, early exit. ★ 1M items, time to first output.

**E. Reuse paths (only those the reference suite lacks).** Literal edit, unused literal column, new
list sharing values, code fix with equal output, file move, `_id` upsert at 10/500/50k blocks, key move
A→B, cold client read, value-index probe policy at 200 ms (cheap duplicated functions must not
probe; absent keys cost 0 requests, `docs/storage.md#cache-checks`), **after loss of disposable indexes
a full hit still makes 0 payload object requests** (`docs/requirements.md#scale-verification`), cache programs KEEP/REFRESH/UNREFRESH
read ≤ one base + one delta per chunk (`docs/requirements.md#identity-and-planning`). ★ 1 changed row in 1M vs guarantees script; ★ code fix
with equal output.

**F. Parallelism and independence.** Workers 1 and 4 (more only on real multi-host); the
`docs/requirements.md#performance` blocked-upload case (B and D finish, status returns while A's upload is held);
peer intermediate vs re-download from R2 (cluster); status watchers add 0 store requests (`docs/requirements.md#observability-and-workbench`).

**I. External inputs.** `parquet()`/`jsonl()`/URL read straight from object storage vs script reading
the same file; footer refresh only on version change (`docs/requirements.md#identity-and-planning`, `#storage-and-reclamation`). Currently only
public https/s3/hf origins work; signed `r2://` fails at run time (product gap, reported).

**J. Feature cost checks (request/RTT assertions, not Python races).** Blob descriptor passthrough
= 0 payload GET/PUT (`docs/requirements.md#storage-and-reclamation`); `persist` tiers: `auto` pilot drop 0 uploads/0 RTT
(`docs/language.md#persistence-temp-auto-store-and-disk`), `disk` pins on first read, `auto`/`store` admit on second (`docs/requirements.md#identity-and-planning`); actor RPC within
64-call/64 MiB bound and loop checkpoint overhead (`docs/requirements.md#compute-shapes`); `retries=N` backoff, crash
prefix replay, `tl retry --only-errors`; history: rollback, branch diff, scoped pin, cold historical
read, `@ref`; transfers: `fetch` metadata only, `pull --slice`, `push` sends only the missing set; GC and
repacking under active readers keep runs responsive (`docs/requirements.md#storage-and-reclamation`, `#scale-verification`); OOM split; missing-secret rejection
≤ 1 s (`docs/requirements.md#execution-and-security`).

**R. Real pipeline parity** (scaled from testing_pipelines/, each with a hand-written baseline):
1. Media/audio prep (`ml/pipeline2_multimodal_blobs`, TTS `transcribe @batch<=32`): 500 × 4 MiB clips →
   normalize → segment → features tensor → batch embed. ★ at 100 clips.
2. RAG ingestion (`ml/p1_rag_doc_ingestion`) at 50k docs, plus one-document edit rerun.
3. IoT telemetry (`data_ops/p1_iot_telemetry_20k`) at 10M rows, `@batch=256` FFT, SQL join.
4. Crawler (`data_ops/p2_resilient_crawler_etl`): many small remote reads from a 200 ms loopback HTTP
   server vs asyncio/thread pool at equal concurrency.
5. 100-op feature DAG (`ml/p3_feature_dag_100ops` or `bio/p1_genomics_100op`) vs one pandas pass —
   per-op overhead.
GPU variant of R1 (CUDA IPC, VRAM, utilization) runs only on a GPU host.

**Dropped as duplicates of the reference suite** (keep one Python-compared point each): first-row and
startup latency (`test_latency`), soak/100-run decay (`test_soak`, except idle-cluster requests),
row-change flatness sweeps (`test_incremental`), raw link line rate (`test_link`), wide rows and skew
sweeps (`test_wide_rows_and_big_cells`, `test_ordered_merge_under_skew`).

## Statistics

ABBA ordering (tl, py, py, tl) cancels linear drift; ratio within pairs, bootstrap over pairs.
Sequential stopping: stop when the CI excludes 1 or N_max is reached. p95 claimed only with N ≥ 20;
points longer than 60 s claim p50 only. A calibration point re-runs every K pairs; drift > 5% flags
the session. CPU frequency, thermal zones and VM steal time recorded. Sample sizes, pairing and
exclusions predeclared per tier.

## Tiers and budget

| Tier | Build | Points | Time | Gate |
| --- | --- | --- | --- | --- |
| smoke | debug ok | 8 (P, one each of A/B/C/D/E) | ~10 min | request counts only |
| first slice | release | 14 (★) | ~45 min at 10 pairs | full pass rule |
| standard | release | ~60, one axis at a time | ~3 h | full pass rule, shaped stub |
| scale | release | real R2, hosted, 50M rows; 10B/50B as synthetic-metadata + sampled tiers (`docs/requirements.md#scale-verification`) | overnight | release claims |

Each tier publishes a budget table (points × pairs × 2 × expected seconds) before running.
Where docs set no request budget, the first measured counts are stored in
`target/parity/baseline.json`. Fingerprints are row count plus per-column sum/min/max (numbers) or
summed byte lengths (binary), by SQL on the Tensorlane table and by pyarrow on the script output.
Numbers agree to 1e-9 relative; float32 results under an open `@batch<=N` (R1) agree to 1e-5,
because the batch shape legitimately changes BLAS kernels and so the last float32 bits.

## Product gaps found (block points; reported as unsupported, not skipped)
- Signed `r2://` external inputs fail at run time (only public https/s3/hf; 4 concurrent requests).
- No local-file-as-blob ingest (also in reference BLOCKED list).
- Real multi-host needed for > 4 workers and peer transfer numbers (this host: 6 cores, 21 GiB).

## Layout
`benches/parity/`: `net.py` (namespaces, netem profiles), `stub/` (Rust S3 stub + counters),
`floor/` (raw floor client), `harness.py` (trials, ABBA, bootstrap, cgroup memory), `baselines/`
(tournament variants per family), `workloads/` (tl definitions + grids), `report.py` (per point:
passed / slower / inconclusive / endpoint-bound / unsupported / failed), `run.py` (tier selection).
Reuses `benches/speed/fixture.py` and `cluster.py` for server/node setup.

## Changes from draft 1
- Multipart edge corrected to 32 MiB single PUT / 16 MiB parts (was 8 MiB); real size boundaries.
- Pass criteria tightened to the docs: bare-script parity only; no invented budgets; index loss must
  still be 0 requests; goodput vs floor client instead of "90% of cap or script".
- Userspace proxy → netem namespaces; moto → Rust TLS stub with counters; CPU isolation.
- Baseline tournament with independent tuning instead of copying tl's settings.
- Added: P fixture, hosted deployments, I external inputs, J feature cost checks, R real pipelines,
  Rust worker, SQL threshold cases, batching/ranks/order, persist tier decisions, 150 ms profile.
- Dropped duplicates of the reference suite; one-axis sweeps instead of full cross products.
- Statistics: N ≥ 20 for p95, ABBA, sequential stopping, drift calibration.

