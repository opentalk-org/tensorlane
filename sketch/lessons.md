# Data, Compute & Transfer Engineering Lessons

Detailed systems facts, performance findings, and failure modes learned the hard way. Project-independent, standard terminology only.

## 1. Data Layout, Formats & Object Storage (S3 / R2)
- **Chunk sizing sweet spot:** target **64–128 MiB** uncompressed per Parquet chunk, capped at **~100K–2M rows** (min **4K rows**). At 100K rows/chunk, 50M rows = 500 chunk hashes (~16 KB commit manifest, diffs in <1 ms in RAM).
- **Keep size thresholds independent:** never conflate write flush buffer (64 MiB), multipart part size (16 MiB), single-PUT ceiling (`<=32 MiB`), inline blob cutoff (`64 KiB`), and small-blob pack cutoff (`4 MiB`).
- **Multipart upload tuning:** payloads `<=32 MiB` use 1 PUT; `>32 MiB` use concurrent multipart with **16 MiB parts** and a **128 MiB upload window floor** (8 parts in flight). For batched small-blob packs (`<=32 MiB` packs), bound concurrent pack writers explicitly (e.g. 16 pack buffers = 512 MiB peak RAM before other allocations).
- **Three-tier media layout:**
  - `<=64 KiB` (scalars, short strings, flat structs, fixed embeddings `1–16 KiB`): keep **inline** in columnar Parquet/Arrow pages for SIMD and GPU-direct reads.
  - `64 KiB – 4 MiB`: pack into immutable content-addressed packs (`<=32 MiB`) to prevent S3 PUT/LIST explosion at tens of millions of audio/image files.
  - `>4 MiB`: store standalone (`blobs/objects/<hash>`), never repack.
- **32-byte blob descriptor:** store `(blob_hash: 16B, pack_id: 8B, offset: 4B, length: 4B)` directly in the column so cold reads hit the exact byte range in **1 GET / 1 RTT** without a secondary index hop.
- **Remote vs local pack resolution:** always resolve blob pack locations through the remote descriptor/store path; never assume local filesystem pack paths when serving or reading against S3/R2.
- **Directory blobs as canonical tar:** serialize directory `Path` values as deterministic canonical tar archives whose first entry is `./`, unpacked lazily once on `os.fspath` so `blob / "file.txt"` works identically across machines.
- **Parquet footers already store zone maps:** row-group `min`, `max`, `null_count`, and `row_count` come free in Parquet footers—avoid inventing custom stats files unless a table exceeds >10,000 chunks.
- **Header stats lie when masks/deletes are active:** never answer `COUNT(*)`, `MIN`, or `MAX` from raw Parquet/file headers when a deletion bitmap or `WHERE` bitmask applies; compute live counts from `popcount(mask & ~deletions)`.
- **Schema evolution across heterogeneous chunks:** when later chunks widen types (e.g. `int` -> `float`) or add nullable columns, compute a unified super-schema at read time and null-pad missing columns per chunk instead of failing schema equality.
- **Non-monotonic `take` indices:** columnar readers (Parquet) can misorder or fail on unsorted `take` index arrays—sort and deduplicate indices before `take`, then scatter back into caller order if required.
- **O(1) edits over 100M-row chunks:** never rewrite a 100M-row chunk to update/delete a few rows; attach a deletion bitmap, append replacement rows into a small delta chunk, and key every logical chunk by `(chunk_hash, delete_seq)` so joins/aggregates never false-hit.
- **Immutable per-row hash & explicit `_pos`:** carry a 16-byte immutable row hash through compaction so stateful streaming checkpoints do not invalidate when chunks merge.
- **External Parquet zero-copy:** support local paths/globs, `s3://`, `https://`, and `hf://` via HTTP range footer reads and `If-Match: <etag>` validation so external datasets require zero ingest copy.
- **2-step fenced garbage collection (eliminates TOCTOU loss):** first mark dead objects tombstoned in metadata (rejecting any new commit trying to reuse them); issue physical S3 `DeleteObjects` only after every lease started before the tombstone completes.
- **Never swallow metadata/DB errors in GC or planning:** an ignored SQLite/catalog error looks like "0 live references" to a garbage collector and causes silent data loss—always propagate errors loudly.
- **Scope process-global caches by store UUID:** keying in-memory fragment/metadata caches only by numeric table ID causes silent collisions when reopening or recreating stores in the same process.
- **Keep metadata off the commit hot path:** snapshots, heartbeats, and telemetry must never add a sequential object-store RTT to commits or hold a SQLite write lock during upload; overlap record writes (`calls`/`errors`) with data file sealing.
- **Bounded store outage deadline:** cap object-store write retries at ~15s total (including SDK retries) + 5s in-flight; mark the store lost until a write lands so jobs fail fast instead of hanging indefinitely.
- **Add partial indexes for hot SQLite queries:** unbounded table scans over historical file/run metadata cause throughput decay over 100+ runs; index active/uncompacted subsets explicitly.

## 2. Caching, Hashing & Identity
- **Per-row hashing overhead dominates trivial ops:** computing multiple cryptographic hashes per row costs ~0.5 µs/row and dominates runtime at 1M+ rows. Enable per-value cross-source indexing only when steady-state op latency justifies it (**`>=500 µs/row`** remote / **`>=50 µs/row`** local, measured on batches `>=64` rows excluding IPC, with 2-batch hysteresis to avoid oscillation).
- **Parallel hashing, stable sorting, zero-decode misses:** hash columns across cores above 65,536 rows, sort cache runs in parallel using a **stable sort** (so deduplication deterministically keeps the first entry), and decode **zero row positions** on batches with 0 cache hits.
- **Cache per-file AST summaries, not final hashes by entry-file `mtime`:** editing a helper in another module leaves the op file's `mtime` unchanged. Memoize `(path, mtime, size, inode) -> (symbol_asts, outgoing_refs, imported_pkgs)` and fold transitive hashes in memory (<2 ms for 1,000 files).
- **Deterministic map/arg hashing:** always sort map keys (`BTreeMap`) before hashing op arguments or SQL parameters; hash-map iteration order causes spurious cache misses.
- **Prevent silent-update cascades & branch leakage:** resolve `new_hash -> canonical_hash` via union-find *before* deriving downstream column hashes so silent updates (`keep`) are O(1) with zero downstream recomputation, and store `keep_map` inside each `commits/<commit_id>.json` (branch-scoped) rather than a global mutable map so keeping an op on `exp` never alters `main` or breaks commit time-travel.
- **Prevent partial-refresh cache poisoning:** combining `keep` with a SQL-predicated partial `refresh` must write to a separate overlay output key so the original canonical cache remains uncorrupted.
- **Never hash host paths or run options:** canonicalizing relative imports into `/home/...` breaks cross-machine replay and busts cache across machines.
- **Hash the worker lockfile + PEP 723 inline script annotations, not the submitter environment:** include only third-party packages reached by the op (from the worker lockfile and any `# /// script` headers on reached `.py` files) so unrelated packages on a developer's laptop never invalidate cache.
- **Avoid per-row sets you never read:** track committed rows as a compact bit vector; allocate fresh/failed row sets only when downstream stages actually consume them.

## 3. Compute, Workers, Batching & Memory
- **Budget node + worker RSS jointly:** bounding each hop independently (e.g. 64 MiB edge credit per queue across producer node, consumer node, worker, and coordinator) lets a slow consumer bloat total cluster RSS by 1.2x–1.5x. Enforce one shared memory budget across all processes of a lease.
- **Never rely on writable user cgroups:** containers and rented GPU instances rarely grant cgroup write access. Read tightest ancestor cgroup v1/v2 quotas (including fractional CPU limits like `61.4` CPUs) for sizing, and monitor worker **process trees** to trigger OOM batch splitting when cgroups are read-only.
- **OOM & row-failure isolation:** on batch OOM or all-row failure, split the batch to isolate bad rows while preserving successful siblings; never cache failed outputs; count failed rows from deduplicated terminal errors (never `retries + errors`).
- **Avoid bounded thread pools inside streaming Python workers:** a fixed-size worker thread pool deadlocks when streaming consumers block waiting on upstream producer callbacks; use an unbounded reusable thread pool and LIFO warm worker reuse so hot Python/GPU memory stays resident.
- **Co-locate generator loops & use C-speed chunking:** draining Python generators row-by-row across async/IPC boundaries is >100x slower than batching with `itertools.islice` and `yield from` inside the worker.
- **Snapshot chunk length before `flush()` clears buffers:** always record batch length *before* clearing the yield buffer in `flush()`; otherwise coverage records emit fake 0-row completions and corrupt downstream counts.
- **Native fast path for plain row ops & batched actor replies:** calling simple row ops through a native C/Rust loop and batching actor replies in shared Rust reply slots (`Arc<str>`, zero-clone replies) yields 100x–200x higher throughput (~3M actor calls/s).
- **Avoid $O(N^2)$ `concat_batches` loops:** never call `concat_batches` incrementally on every arriving batch; accumulate into a `Vec<RecordBatch>` and concatenate once at flush.
- **Inline row positions & zero-alloc hot loops:** avoid allocating a `Vec<i64>` per row for positions and avoid per-block Zstd compressor creation (use thread-local Zstd contexts); leave tiny index blocks uncompressed when CPU decode cost exceeds I/O savings.
- **Streaming `1->N` expansion (40 GB archives):** emit bounded child chunks while the parent call is still running with durable chunk progress; the **node process** (not Python `finally:`) must own and reclaim per-call `TMPDIR`s on crash/cancel, and tag stdout/stderr FDs (`1`, `2`) so concurrent logs stay attributed.
- **Adaptive Arrow reads:** default read batch = **8,192 rows** (concurrency 8); automatically bisect batches on Arrow 32-bit string/binary offset overflow.
- **Broadcast cancellation everywhere:** generation fencing alone stops stale commits, not wasted GPU compute or saturated upload queues; cancel in-flight worker calls and drop queued uploads immediately.
- **Separate live-edge backpressure from commit settlement:** never let a downstream sink block on a live-edge channel while holding a lock or credit needed to settle upstream commits.

## 4. Transport, IPC & Network
- **Zero-copy local, Arrow IPC everywhere:**
  - Same process (embedded): pass Arrow batches by value (0 copies, 0 encode).
  - Same machine (node ↔ worker): encode directly into sender's shared-memory `memfd` arena and send a small `Ref` over Unix socket so the peer mmaps read-only and decodes in place (plain Unix socket fallback).
  - Cross-machine: TCP+TLS with credit-based flow control (plus ticket-authorized coordinator relay when direct client-to-node fails).
  - Python ↔ Rust boundary: Arrow C Stream interface; avoid row-by-row Python dict codecs on hot paths.
- **Zero-copy CUDA tensor IPC:** pass same-machine GPU tensors via `uint64` device references tagged in Arrow field metadata rather than copying through host RAM.
- **No static TLS in Python native wheels:** static thread-local storage in a compiled `.so` extension causes `torch` and `sklearn` to fail `dlopen` beside it.
- **Benchmark multiplexed links against parallel TCP:** a single TCP stream can reach only ~40% of 16-connection throughput at 0% packet loss; benchmark bulk transfer against multi-connection TCP early.
- **Dead-peer detection (TCP keepalive + user timeout):**
  - Loopback: idle `2s` / interval `2s` / `4` probes / user timeout `10s`.
  - Remote: idle `10s` / interval `5s` / `4` probes / user timeout `30s`.
- **Blob range reads (`Path` wrapper):** expose `read_blob_range(hash, offset, len)` over the worker link backed by an LRU block cache (persisted by `mtime` across restarts) + `BufferedReader` with **256 KiB read-ahead**; files `<256 KiB` serve in 1 request in RAM with no temp file; seeking inside a 10–58 MB media file fetches `<512 KiB`.
- **Minimize sequential RTTs on high-latency stores (150 ms RTT):** parallelize independent PUTs/GETs, inline tiny metadata (`<=4 KiB`) inside commits, and push single-table `WHERE` predicates down to worker nodes per chunk.

## 5. SQL & View Execution
- **Pre-warm and share DataFusion `SessionContext`:** creating a new `SessionContext` per query/view re-registers hundreds of built-in functions and dominates planning latency; clone state from a pre-warmed shared context instead.
- **Avoid materializing simple relational ops:**
  - Projection/rename = 0 bytes written.
  - Simple `WHERE` (selectivity `>=5%`) = composed filter bitmask; auto-compact dense only below `5%`.
  - `ORDER BY` without `LIMIT` = lazy at read time unless consumed by an order-sensitive stage (`stream`, fixed-count window, `WINDOW`, `LIMIT`).
- **Stream view flushes in bounded chunks:** never materialize a whole SQL view output in memory before flushing (causes OOM on large views).
- **Column-level dependency pruning:** a SQL view reading 2 of 50 columns should hash and depend on only those 2 columns.
- **Incremental join pitfalls:** handle **both** right-side inserts and right-side deletes (checking deleted right keys against left chunks via Bloom/index), support `SELECT *`, and fall back cleanly when probing unindexed external Parquet inputs.
- **Incremental `GROUP BY` edge cases:** deleting a `MIN`/`MAX` extreme, deleting `NaN`/`±Inf` (track `non_finite_count`), or float accumulation drift requires recomputing the affected chunk rather than subtracting `-1`.
- **Empty inputs & `EXPLAIN`:** views must return a 0-row batch with the exact expected schema on empty inputs, and `EXPLAIN` must share the exact same table-registration path.
- **Serialize SQL view rewrites before downstream columns:** wait for a committed SQL view rewrite before launching downstream computed-column leases on the same table to avoid racing stale schemas.

## 6. Architecture & Engineering Discipline
- **Avoid double IR translation:** lowering declarative pipeline files through an intermediate mutable-table IR before reaching content-addressed storage doubles coordinator and node complexity.
- **Maintain one authoritative planner:** client-side heuristic planning inevitably drifts from coordinator execution; one coordinator `Plan` path must serve CLI, UI, and execution.
- **Maintain one graph authoring surface:** duplicating every feature across both a declarative language and an imperative Python graph DSL doubles docs, tests, and bugs.
- **Keep GC free of Arrow/DataFusion:** storing commit, ref, pin, and tombstone manifests as plain JSON (`commits/`, `refs/`, `tombstones.json`) lets the garbage collector walk reachability and run 2-step fenced deletes using only `storage` with zero columnar or SQL engine dependencies.
- **Strict store self-containment:** never let a commit in a durable store reference chunks or blobs in an ephemeral scratch bucket or local disk; pin read-only cross-store commit IDs explicitly or materialize via content-addressed deduped `push`.
- **One unified `OpNode` IR across `Input`, `Sql`, `Union`, and `Compute`:** treating SQL views, `from` clauses, unions, and user ops as separate IR species fractures cache propagation, staleness tracking, and UI lineage; unifying them behind one `OpNode` + `output_hash` formula while keeping zero-copy representations (`Mask`, `ChunkAlias`) purely physical eliminates that entire class of planner/UI bugs.
- **Pure compiler over `Vfs` (`lang` vs `repo`):** keeping pipeline parsing, SQL syntax (`sqlparser`), and `.py`/`.rs` AST extraction in one pure crate over `&dyn Vfs` parses each source file once (for both typechecking and op hashing) and lets CLI (`GitVfs`), Web UI (`TreeBlobVfs`), and tests (`InMemoryVfs`) run the exact same compiler.
- **Decouple compute shape from worker runtime & cache compiled binaries:** isolating Python and Rust ops behind the same `WorkerCall` (`memfd` Arrow IPC) lets every execution driver work identically for both runtimes, and caching compiled Rust worker binaries by `(crate_hash, cargo_lock_hash, target_triple)` prevents N cluster nodes from redundantly compiling the same crate.
- **Vertical domain boundaries for fast tests:** separating pure compiler (`lang`) from Git/bundle I/O (`repo`), plain Parquet I/O (`store`) from DataFusion (`sql`), and pure execution state machines (`exec`) from OS/subprocess hosting (`node`) lets every subsystem compile and test standalone in ~1 second.
- **Earn every storage optimization via benchmarks:** small-output co-packing, multi-level LSM indexes, pack forwarding pointers, and 256-chunk completion bitmask rollups are justified only when a real workload proves S3 PUT/LIST limits are hit.
- **Verify invariants with negative proofs:** a passing check/test does not prove an invariant holds—always verify tests fail when the guard is reverted, and eliminate fallback/legacy bypasses immediately.
