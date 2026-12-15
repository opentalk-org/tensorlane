# Data & ML Pipeline System — Requirements & Invariants

Complete greenfield specification. Checklist format, one concrete requirement per line, standard terminology only.

## 1. Pipeline Language & Project Config
- [ ] Declarative pipeline files define pure dataflow topology only (`from`, `param`, `input`, `let`, `op`, `actor`, `loop`, `sql`); no imperative control flow (`if`, `for`, closures, or side effects) between nodes.
- [ ] Primitive and compound types: `str`, `int`, `float`, `bool`, `bytes`, `blob`, `json`, `tensor`, `timestamp`, `list[T]`, `dict[K, V]`, `T?` (nullable), and flat named records/structs.
- [ ] Table definitions support 5 uniform forms using `from` inside `{ ... }` blocks: empty editable root schema, inline literal rows, derived table (`from src`), spread/glob union (`from [...a, ...b]`, `from [...models.*.metrics]`), and SQL-backed table (`from sql\`...\``); every `from` clause and `col = ...` lowers to one uniform `OpNode` IR (`Input | Sql | Union | Compute { shape, runtime }`) so SQL, unions, Python ops, and Rust ops propagate identically through caching, planning, and UI.
- [ ] Every table is defined once in one place; columns cannot be appended to a table from outside its definition.
- [ ] Column references are explicitly qualified (`table.col`) everywhere.
- [ ] Acyclic column-level dependencies across table blocks are allowed (`docs.text -> vocab -> docs.tokens`); cyclic dependencies outside explicit `loop` blocks are static errors.
- [ ] First-class configured ops (`op m = Model(k = v)`) bind constructor args separately from per-row call args; first-class actors (`actor a = Scorer(k = v)`) declare long-lived stateful RPC services.
- [ ] Multi-type yielding ops support typed output routing (`op[MetricRecord]`, `op[CheckpointRecord]`) into separate tables without special-case training primitives.
- [ ] SQL is the only query, filter, join, and aggregation language; no custom query DSL exists.
- [ ] Two write-time persistence forms exist in pipeline files: stored by default (`=`, persisted to object storage) and ephemeral (`temp`, streamed between stages only, never uploaded, statically unqueryable in SQL), plus optional per-op `store = "auto"` config for cost-gated automatic ephemeral routing.
- [ ] A single TOML config at the repository root holds all operational settings: `[project]`, `[stores]` (named local paths, scratch cloud buckets, and production/server stores), `[deps]`, `[python]` / `[rust]`, `[vars]` (scalars + `{ secret = "NAME" }`), `[inputs]` (external Parquet/JSONL or read-only cross-store table bindings), `[op.*]` / `[actor.*]` / `[loop.*]` (profile, memory, batch_size, concurrency, retries, timeout, disk_cache, cost_per_1k_rows, keep_checkpoints), `[run]` (named target sets & refresh presets), `[cluster]` / `[worker.*]`, and `[gc]` + `[gc.pricing]`.
- [ ] Precedence order for settings and variables is deterministic: explicit CLI flag > environment variable > TOML config > built-in default.
- [ ] Lockfiles pin resolved external Git commit SHAs, Python package versions (`uv.lock` + PEP 723 inline `# /// script` annotations), and Rust crate versions (`Cargo.lock`); static check and dry-run plan read pinned state locally without silently accessing the network.
- [ ] Operational settings (placement, hardware profiles, worker counts for independent per-row work, batching, concurrency, local disk cache, GC) never enter function cache keys or trigger recomputation (explicit streaming rank counts that alter partitioned/stateful semantics are distinct from placement).

## 2. Repository Boundary, Imports & Machine Portability
- [ ] One pipeline project equals one Git repository; all pipeline files, config, lockfiles (`uv.lock`, `Cargo.lock`), and local Python/Rust op sources live inside that repository root so code and pipeline definitions never mismatch.
- [ ] Every symbol used in a pipeline file is declared or explicitly imported in that file (`from "ops/a.py" import f, g as h`, `from "ops/dsp/src/lib.rs" import resample`, `import "models/*.pipe" as models`); no implicit global flattening.
- [ ] Import paths are virtual paths anchored at the Git repository root (`"ops/embed.py"`, `"ops/dsp/src/lib.rs"`), locked external Git dependency aliases (`"@utils/nlp.py"`), or locked packages (`pkg "lib.mod"`).
- [ ] Reject any path escaping the repository root (`../` or absolute paths) and never store host filesystem paths (`/home/...`) inside commits.
- [ ] Parameters (`param`) and external input tables (`input`) are declared in pipeline files; project config and CLI flags only bind values.
- [ ] Record schemas are inferred and validated directly from imported Python dataclasses/`TypedDict`s (rejecting untyped `dict`/`Any` and `total=False` in strict mode) and Rust structs/signatures (`syn`), enabling end-to-end static typechecking across mixed Python, Rust, and SQL pipelines.
- [ ] Static validation (including SQL syntax, DDL/DML bans, column refs, and `temp`-in-SQL bans via pure-Rust `sqlparser`) rejects undefined symbols, unbound required params, type mismatches, cycles outside `loop`, and multi-input `1->1` ops whose inputs do not share a root table lineage.
- [ ] Static checking, op-key hashing, IR lowering, and editor language-server features run in one pure-Rust compiler crate over a virtual filesystem (`Vfs`) without executing Python, `rustc`, or DataFusion.
- [ ] Every commit snapshots its reached virtual file tree (config, pipeline files, reached Python/Rust sources, lockfiles) content-addressed into object storage (`tree_blob`); remote workers unpack that exact tree into an isolated sandbox, and any browser UI runs the exact same compiler over `TreeBlobVfs` to inspect, diff, or replay commits without a local clone.

## 3. Compute Shapes & Execution Semantics
- [ ] Row-wise `1->1` ops compute single or destructured multi-column outputs per input row (including whole-row dict/record inputs), with uniform reference binding across direct args, nested containers, and `**kwargs`, async concurrency, and dynamic batching (scaling plain row ops up to >=1,024 rows/call).
- [ ] Streaming `1->N` generators emit bounded child chunks while the parent call runs, with deterministic child identity and `_pos` ordering, durable per-chunk progress, and partial-parent recovery (retries reconcile already-emitted prefixes without duplicates; deleting a parent masks its child range in O(1)).
- [ ] Streaming `N->1` and `N->M` consumers support key grouping (`by=`), fixed-count windowing (`count=N`), and checkpointed state keyed by `H(prev_state, input_digest, function_hash)` so appends resume from the last checkpoint and edits rewind only affected buckets.
- [ ] Source ops yield rows without an upstream table.
- [ ] Stateful actors keep class state across recorded RPC calls (`Future`) with bounded unanswered queues (64 calls / 64 MiB retained-arg budget), replayable call logs, exception propagation on `Future.result()`, and `TimeoutError` on `Future.result(timeout)` without cancelling the call.
- [ ] Feedback loops (`loop`) persist iteration checkpoints, resume cleanly after interruption, and terminate on explicit stop conditions.
- [ ] Live incremental streaming (`follow`) propagates `±1` Z-set deltas across compatible views/ops under bounded backpressure, and statically refuses operators requiring complete finite inputs on live streams.
- [ ] Compute shapes (`1->1`, `1->N`, `N->1`/`N->M`, `Source`, `Actor`, `Loop`) are decoupled from worker runtime (`Python` or `Rust`) and compose uniformly with `Sql` and `Union` `OpNode`s (multi-writer union tables share a schema and retain `_source` writer lineage; SQL ops delegate evaluation to DataFusion rather than duplicating a second SQL evaluator in the execution engine).
- [ ] Selecting target `T` executes `T`, its required unnamed/`temp` dependencies, graph groups, and feedback components; unlisted already-stored upstream producers are read as committed at pinned versions without silently re-running.
- [ ] Jobs publish committed chunks incrementally; failure or cancellation never rolls back already-committed chunks or external Python side effects.
- [ ] No predefined ML training schemas; training loops, metrics, checkpoints, RL rollouts, audio processing, and evaluations compose from the same general primitives.

## 4. SQL (Full Supported Surface)
- [ ] Engine: DataFusion SQL; allow read-only `SELECT` (including CTEs) and `EXPLAIN` only (reject DDL/DML: `INSERT`, `UPDATE`, `DELETE`, `CREATE`, `DROP`).
- [ ] Parameters: support positional (`$1`, `$2`, `?`) and named (`:name`, `$name`) parameters bound as literals; canonical parsed AST defines view identity blind to whitespace and formatting.
- [ ] System column visibility: `SELECT *` and `t.*` hide internal metadata columns; explicit `_id`, `_pos`, `_job`, `_parent`, `_call`, `_cursor`, and `_source` remain selectable.
- [ ] Table references: support pipeline table interpolation, branch/ref-qualified schemas (`"main".t JOIN "exp/v2".t`), short leaf table aliases, and time-travel (`t FOR VERSION AS OF <ref|commit>`).
- [ ] Projections & scalar expressions: arithmetic, comparisons, boolean logic, `CASE WHEN`, `COALESCE`, `CAST`, string/math/date/list/struct functions, and per-row computed expressions.
- [ ] JSON & map extensions: support `json -> key` (JSON text) and `json ->> key` (unquoted text) on string columns, `map_concat(a, b, ...)` (later map wins), and `x IN (SELECT ...)` in expressions outside `WHERE`.
- [ ] Filtering & pruning: zero-copy filter bitmask for `WHERE` when selectivity `>=5%` (auto-compacting to dense chunks when `<5%`), predicate pushdown to Parquet row-group statistics, and column-level dependency pruning (hashing only referenced columns).
- [ ] Joins: `INNER JOIN` and `LEFT JOIN` (per-chunk broadcast when right side `<=16` chunks; hash-partitioned incremental handling both right inserts and right deletes for large right sides), plus `RIGHT JOIN`, `FULL OUTER JOIN`, and `CROSS JOIN` (global execution).
- [ ] Aggregations & deduplication: `GROUP BY` + `HAVING` (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `ARRAY_AGG`, `MEDIAN`), `DISTINCT`, and `COUNT(DISTINCT ...)` (2-stage partitioned incremental where associative).
- [ ] Windows & ordering: partitioned `WINDOW (PARTITION BY k ...)` (partitioned execution), unpartitioned `WINDOW ()` (global), `ORDER BY` (lazy read-time without `LIMIT` and with order-insensitive consumers; materialized when `LIMIT` or order-sensitive consumers like streaming/windowing apply), and `LIMIT`/`OFFSET`.
- [ ] Subqueries & CTEs: non-recursive `WITH` CTEs, scalar subqueries, `IN (SELECT ...)`, and `EXISTS (SELECT ...)`.
- [ ] Disallowed inside pipeline views (handled by native primitives): `UNION`/`UNION ALL` (use table spread unions), `UNNEST`/`LATERAL` in strict mode (use `1->N` generators), and `RECURSIVE` CTEs (use feedback loops).
- [ ] Streaming query execution: clients stream Arrow batches without materializing full tables unless explicitly requested; CLI supports `table`, `csv`, and `ndjson` output formats.
- [ ] System tables expose read-only SQL views for:
  - `jobs` (id, name, description, status, submitted, started, finished, parent_job, git_commit, git_dirty_hash, tree_blob, targets, options, pinned, pruned pipeline/config snapshots)
  - `refs` (name, kind, commit_id, updated_at)
  - `ops` (name, hash, code_hash, packages, reaches, init, args, doc, current, keeps)
  - `calls` (id, job, op, op_hash, call_key, worker, attempt, status, rows_in, rows_out, rows_cached, worker_s, wait_s, blob_s, transfer_s, bytes_in, bytes_out, peak_ram_bytes, peak_vram_bytes)
  - `errors` (job, op, call, attempts, error_type, message, traceback, _id, time)
  - `logs` (job, op, worker, process, stream, line, time)
  - `tables`, `edges`, `nodes`, `workers`, `versions`, `projects`

## 5. Identity, Caching, Retries & Coordinator Planning
- [ ] Storage and cache reuse are content-addressed uniformly across every `OpNode` (`Input`, `Sql`, `Union`, Python, Rust) via `output_hash(node) = BLAKE3(node.op_hash, sorted(input_output_hashes))` with no global mutable table-name registry; zero-copy optimizations (`Mask`, `ChunkAlias`) stay strictly below the logical DAG.
- [ ] Function content hash (`op_hash`) = BLAKE3 of normalized AST of transitively reached code (Python AST, Rust `syn` AST, or canonical `sqlparser` SQL AST) + constants/constructor args/params + union of reached dependency versions (`uv.lock` + PEP 723 `# /// script` for Python; `Cargo.lock` for Rust).
- [ ] Comments, formatting, file moves, unreached sibling functions, and table or column renames never change cache keys or trigger recomputation.
- [ ] Two-level lookup: O(1) chunk-level completion skip at the coordinator, plus cost-gated per-value global deduplication at worker nodes (auto-enabled only above steady-state latency threshold, default `>=500 µs/row` remote / `>=50 µs/row` local, with 2-batch hysteresis and explicit config override).
- [ ] Silent code updates (`keep`) bind a new function hash to an existing canonical equivalence hash via union-find with zero downstream cascade (for both `1->1` and `1->N`), stored in a branch-scoped `keep_map` inside `commits/<commit_id>.json` so keeping an op on one branch never mutates another.
- [ ] Combining `keep` with a SQL-predicated partial `refresh` writes to a distinct overlay output key (pushing simple single-table predicates down to worker nodes per chunk and removing obsolete `1->N` children for refreshed parents) so the original function's cache is never poisoned.
- [ ] Partially completed `1->N` parents are never treated as complete cache hits.
- [ ] Retries: `retries=N` means at most `N` total attempts with capped exponential backoff starting at 100 ms; a call timeout counts as a failed attempt; failed rows are recorded in `errors` and never cached as valid or null outputs.
- [ ] Job terminal outcomes are strictly separated: `succeeded` (0 failed rows), `partial` (some rows failed while siblings committed), `failed` (fatal error or all rows failed), and `cancelled`.
- [ ] Single unified table resolver in `store` (`resolve_commit` and `resolve_graph -> ResolvedTable`) shared identically by SQL queries, coordinator `Plan`, execution `Run`, and the Web UI so they never disagree.
- [ ] Single authoritative planner: read-only coordinator `Plan(graph, targets, branch, keep, refresh)` computes exact missing chunks, cached/upper-bound row counts, explicit recompute reasons (`OpCodeChanged`, `ArgsOrSqlChanged`, `UpstreamChanged`, `NewInputChunks`, `RefreshSlice`, `PriorFailures`), and estimated time/`$` cost with 0 object-store data GETs, sharing the exact same worklist logic as `Run`.
- [ ] Local worker NVMe caching is automatic (TinyLFU/LRU, persisted across restarts) with optional per-op override (`"auto" | "pin" | "off"`).
- [ ] Unified price-based economics (`break_even_days = recompute_usd / (output_gb * storage_usd_per_gb_day)`) govern Plan `$` estimates, write-time telemetry (first-batch warning or `store = "auto"` ephemeral routing when `>1 MiB/row` and `<24h` break-even), cost-gated per-value indexing, NVMe TinyLFU retention, and GC eviction.

## 6. Versioned Commits, Branches, Edits & Cross-Ref SQL
- [ ] Every run creates an immutable commit in a parent-linked commit DAG bound to the repository's exact tree (Git commit SHA + reached file snapshot for dirty edits), inputs, targets, metrics, calls, and errors.
- [ ] Succeeded runs advance `refs/heads/<branch>` (default `main`); failed or partial runs record `refs/failed/<run_id>` to salvage completed outputs without moving the branch head.
- [ ] Tags (`refs/tags/*`) and explicit pins protect commits and cached outputs from garbage collection.
- [ ] Editable root tables support `append`, `upsert`, and `delete` with schema validation, compatible type widening (`int -> float`, new nullable columns), O(1) deletes via deletion bitmaps + delta chunks, and loud refusal of edits on derived or read-only tables.
- [ ] Branch diff (`diff a..b`) compares pipeline/op code diffs, commit manifest chunk diffs, and zero-copy cross-ref SQL row/metric diffs.

## 7. Storage Layout, Blobs, External Data & Economic Garbage Collection
- [ ] Object storage layout uses 4 top-level prefixes plus 3 root JSON files with standard formats only (JSON, plain Parquet, raw bytes):
```text
<store_root>/
├── store.json                                   # store UUID, project name, format version
├── lock.json                                    # single-owner coordinator lease (If-Match CAS + heartbeat TTL)
├── tombstones.json                              # 2-step GC tombstone fence (If-Match CAS; zero SQLite needed)
├── refs/
│   ├── heads/<branch>.json                      # { commit, updated_at } (atomic If-Match CAS)
│   ├── tags/<tag>.json                          # { commit, created_at }
│   ├── pins/<pin_id>.json                       # { kind: commit|table|column, label, output_hash?, chunks?, created_at }
│   └── failed/<run_id>.json                     # { commit, error, created_at }
├── commits/
│   └── <commit_id>.json                         # { id, parent, git_sha, tree_blob, keep_map, inputs, tables, edges, checkpoints, ops, stats }
├── data/
│   ├── chunks/<chunk_hash>.parquet              # immutable source / 1->N / SQL chunks (_id, _pos, row_hash, cols)
│   ├── edges/<col_hash>/<chunk_hash>.parquet    # computed column outputs aligned to chunk_hash (+ failure bitmap)
│   ├── masks/<mask_hash>.parquet                # filter/deletion bitmaps (>4 KiB; <=4 KiB inlined in commit)
│   ├── index/<op_hash>/<shard>.parquet          # optional cost-gated per-value cache index (>=500us remote)
│   └── runs/<run_id>/{calls,errors,logs}.parquet # per-run observability tables (queried by SQL system views)
└── blobs/
    ├── packs/<hex2>/<pack_id>.pack              # immutable packed media (64 KiB – 4 MiB items, <=32 MiB/pack)
    └── objects/<blob_hash>                      # standalone media (>4 MiB), checkpoints, tree_blobs, cached Rust worker binaries
```
- [ ] Bulk uploads stream directly from compute nodes to object storage (never proxied through the coordinator): payloads `<=32 MiB` use single PUT; `>32 MiB` use concurrent 16 MiB multipart uploads (128 MiB window floor); identical content-addressed blobs deduplicate before upload; cancellation aborts in-flight multipart uploads immediately; `commits/` and `refs/` are published atomically only after every referenced data object succeeds.
- [ ] `commits/` and `refs/` (updated atomically via conditional `If-Match` PUT) on object storage are the source of truth; any local SQLite database is strictly a disposable read/index cache.
- [ ] Opening a store from any machine requires only `GET refs/<branch>.json` + `GET commits/<commit_id>.json` (zero WAL replay, zero local catalog restore).
- [ ] Binary blob values are `pathlib.Path`-compatible: `stat().st_size` requires 0 download; `open("rb")` provides a seekable `BufferedReader` with 256 KiB read-ahead over HTTP range reads; blobs `<256 KiB` serve in 1 request in RAM with no temp file; seeking inside a 10–58 MB media file fetches `<512 KiB`; `os.fspath` / `str` materializes once on demand; directory blobs serialize as canonical deterministic tar archives (`./` first member) unpacked lazily once.
- [ ] Returning an untouched blob copies only its 32-byte descriptor `(blob_hash, pack_id, offset, length)` (0 download, 0 rehash, 0 upload).
- [ ] Byte payloads `>64 KiB` auto-offload to `blobs/`; scalars, short strings, flat structs, and fixed-size vectors (`<=64 KiB`) live inline in columnar Parquet pages.
- [ ] Optional read-only FUSE mounts serve `<fuse_dir>/<hash>` via the same range/block-cache path; unprivileged containers without FUSE work identically via the `Path` wrapper.
- [ ] External Parquet inputs support local paths/globs, `s3://`, `https://`, and `hf://` zero-copy, keyed by `(uri, etag, size, mtime, footer_hash)` with `If-Match: <etag>` read enforcement.
- [ ] Retention pinning accepts human names (`pin <commit>`, `pin <table>`, `pin <table>.<col> [--ref <branch|commit>]`, `unpin <name|id>`), resolves them to content hashes stored in `refs/pins/<pin_id>.json` with their display label so table/column renames never break pins, and supports ongoing TOML GC policy rules (`protect_tables`, `protect_columns`).
- [ ] Economic GC walks all `refs/` (`heads/`, `tags/`, `pins/`, recent `failed/`) plus active leases as hard roots; supports `manual`, `ttl`, `break_even`, and `budget` (`max_storage`, `min_break_even`) modes using configured pricing (`storage_gb_month`, `cpu_hour`, `gpu_hour`, per-op `cost_per_1k_rows`).
- [ ] GC evicts unprotected heavy `data/` and `blobs/` by lowest `recompute_cost / monthly_storage_cost` (plus surgical `gc --drop`), provides a `--dry-run` breakdown `(action, item, size, recompute_$, break_even, reason)`, uses 2-step `tombstones.json` CAS + lease drain to prevent TOCTOU races without requiring SQLite, and preserves lightweight commit/run history indefinitely.

## 8. Execution, Transport, Resilience & Security
- [ ] Workers are isolated subprocesses speaking the exact same `memfd`/Unix Arrow IPC: Python workers share a `uv` package cache, and Rust workers execute build-once binaries cached in `blobs/objects/` + local NVMe keyed by `(crate_hash, cargo_lock_hash, target_triple)`; containers and Kubernetes package only the node runtime binary.
- [ ] Support multiple named stores per project (local disk `./.store`, disposable `--scratch` temp dir or short-TTL cloud bucket, and production cloud buckets) using the identical 4-prefix layout.
- [ ] Local development can stream read-only datasets directly from remote S3/R2 stores (cached lazily in local NVMe LRU) while writing checkpoints, metrics, and commits strictly to local disk with zero server required.
- [ ] Strict store self-containment: a commit in a durable store must never reference chunks or blobs in an ephemeral or local store; cross-store inputs are read-only (pinning remote commit IDs) or materialized via content-addressed deduped `push` (`--code-only` or `--blobs`) and `pull` (`--slice`).
- [ ] Dirty uncommitted local edits on local/scratch/experiment branches record detached Git commit objects under hidden `refs/runs/<run_id>` refs without polluting `main`; `main` and tagged releases may enforce clean Git commits.
- [ ] Single-process local mode (first opener hosts, later local processes attach over Unix socket) and 10–100 machine distributed cluster mode share identical execution semantics, shipped as 1 static Rust binary (`cli`/`server`/`node`/`lsp`/`ui`) plus thin Python (`py/`) and Rust (`rs-worker/`) worker/client SDKs.
- [ ] Optional multi-project server hosts per-project bare Git push-on-run mirrors, a multi-bucket store registry, the coordinator, auth/scoped per-store tokens, and the embedded unified Web UI in a single process (data plane stays direct between nodes and object storage; `Plan` warns on cross-cloud egress).
- [ ] Coordinator schedules leases from live node heartbeats (`region`, `labels`, free CPU/GPU/RAM/disk, warm ops, NVMe warm chunks, `peer_addr`), filtering by hard constraints (hardware, `[worker.*]` rules, security policy, region) and ranking by data locality, warm worker locality, and headroom, with optional external autoscaling off pending queue demand.
- [ ] Direct P2P `node <-> node` routing via signed short-lived peer tickets from the coordinator carries `temp` intermediates, `follow` live streams, fused chains, and `actor` RPCs without object-store PUTs (using parallel multi-stream TCP for bulk links and ticket-authorized server relay only behind NAT/firewalls).
- [ ] Transport tiers: in-process value pass (embedded), `memfd` shared-memory Arrow arenas + Unix socket handles (same machine, plain Unix socket fallback), TCP+TLS with credit-based flow control + ticket-authorized coordinator relay (cross-machine), Arrow C Stream at Python/Rust boundary, and `uint64` device-ref CUDA IPC for same-machine GPU tensors.
- [ ] Resource sizing & OOM safety: read tightest ancestor cgroup v1/v2 limits (supporting fractional CPU quotas), enforce memory via process-tree monitoring when cgroups are not writable, split batches on OOM retaining successful siblings, and throttle new concurrency above 80% RAM, 80% temp disk, or high upload queue depth.
- [ ] Queues are bounded and memory budgets are enforced jointly across a lease's node and worker processes.
- [ ] Cancellation broadcasts to coordinator, nodes, and workers, stopping in-flight compute and uploads immediately; the node process owns and reclaims per-call temporary directories on crash or cancel.
- [ ] Submission preflight validates secret decryption, node health, working directory validity, and worker environments before assigning work (`<1s` failure on missing secrets).
- [ ] Single active coordinator per store enforced by renewable conditional-PUT lease (heartbeat + TTL, explicit forced takeover with warning, immediate step-down on lease loss); object-store write outages fail fast within a bounded deadline (~15s retries + 5s in-flight).
- [ ] Cluster operations support compact join tokens (URL, auth, CA SPKI pin, optional encrypted secret-key bootstrap), SSH node provisioning with reconnecting tunnels and clean drain on removal, live worker scaling without killing in-flight calls, and rolling upgrades.
- [ ] Multi-tenant security: organization-scoped tokens (client, node, owner), node policies restricting allowed hosts and env vars, cross-org read-only table sharing (`--to org|public`, `--revoke`), and encrypted secrets read from stdin (never echoed or stored plaintext).
- [ ] Error hygiene: user-facing errors name the exact table, column, op, or parameter and never leak internal metadata columns, host paths, or Rust debug types; distinct exported exceptions for schema/definition conflicts, gone versions, permission denials, planning errors, not-found, and runtime errors.

## 9. Observability, CLI & Unified Millions-Row UI
- [ ] CLI exposes `init`, `fmt`, `check`, `plan`, `run`, `branch`, `log`, `diff`, `sql`, `push`, `pull`, `pin`, `unpin`, `gc`, `status`, `top` (2s refresh), `wait` (exit codes: `0` succeeded, `1` failed/cancelled, `2` timeout, `3` partial), `cancel`, `retry` (`--only-errors`, `--workers`, `--filter`), `errors` (`--group-by`), `nodes`, `leases`, `doctor`, `cluster`, `secret`, `token`, `share`, `store`, `server`, `node`, `lsp`, and `ui` commands; all read commands support `--json`.
- [ ] Live status/top reports known upstream totals separately from prefetched rows (never fabricating unknown live totals), succeeded/cached/pending/failed counts, rolling 5/15-minute throughput, measured ETA, error groups, worker states, upload queue depth/wait, commit latency, effective CPU/throttling/RAM/disk/cache, and emits `STALL DETECTED` after 60s without a commit.
- [ ] `doctor` verifies object-store access, coordinator lease ownership, secret decryption, TLS, cgroup limits, disk headroom, stale commits, and orphaned caches.
- [ ] Single unified browser workbench (Git commit history rail + `Code|Graph` center toggle + context-aware right Inspector + collapsible SQL drawer + top-bar Storage/GC and Workers popovers) with zero repeating features across tabs.
- [ ] Interactive compiler controls in the editor & Graph: SQL, `Union`, Python, and Rust `OpNode`s render uniformly with inline cached/stale/failed status, `op_hash` pills, SQL/Python/Rust AST diff hover explaining why an op changed, column-level lineage edges, and inline `[Keep]` / `[Slice N]` actions; clicking any commit time-travels the entire workbench.
- [ ] UI scales to 10M–1B rows: instant Parquet footer stats, keyset/`_pos` jump (never blind `OFFSET`), streaming first-50-match filter with cancelable scan progress, global sort guard above 100K rows, manifest-level O(changed chunks) branch diffing, instant `errors`-table jump, lazy HTTP Range audio/video/image players, and single-row provenance trace.

## 10. Non-Negotiable Architecture & Testing Constraints
- [ ] Graph authoring lives exclusively in declarative pipeline files; Python and Rust are strictly leaf operations (plus a minimal client SDK: `open`, `append`, `plan`, `run`, `sql`).
- [ ] Pipeline files lower directly to the unified content-addressed `OpNode` IR (`Input | Sql | Union | Compute { shape, runtime }`) with no intermediate mutable-table translation layer.
- [ ] Standard formats only (Parquet, Arrow, JSON, raw blobs); never add custom binary container formats or extra storage tiers without a measured benchmark bottleneck.
- [ ] Zero per-row state in the coordinator.
- [ ] Every bug test fails when its fix is reverted; zero `sleep`-based waits (deadline-driven condition polling only) and zero mocked/stubbed production paths; reusable opt-in load benchmarks compare against equivalent plain scripts with hardware-based targets.
- [ ] Vertically-owned domain crates (`core`, `lang`, `repo`, `storage`, `net`, `gc`, `store`, `sql`, `exec`, `coord`, `node`, `server`, `cli` + `py/`, `rs-worker/`, and `ui/`) with a `<1,000`-line zero-heavy-dep `core` plus `Vfs`, `ObjectStore`, `CompilerHook`, and `WorkerCall` trait boundaries so every crate builds and tests standalone without touching unrelated crates.
- [ ] Small, focused modules (`<=400` lines per file) under a hard total product line cap.
