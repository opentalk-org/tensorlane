# Tensorlane Rewrite Plan

## Goal

Replace 23 storage, catalog, scheduling, and server crates with a 3-crate storage kernel, columnar CoW tables, P2P per-run execution, and a thin stateless HTTP/UI/auth server (**Option B**).

- **Performance:** Match or beat hand-written Python over 200 ms links. Payload R2 budget: `run.warm` = 0 GET / 0 PUT; `run.cold` = 1 GET, 1–2 PUT, 0 HEAD. Zero-copy 24 MiB tensor decode `< 0.1 ms`; direct Arrow-buffer BLAKE3 (`~4 GB/s` AVX2, `~8 GB/s` AVX-512/rayon).
- **Scale:** 50B rows/table in bounded memory; 100+ concurrent workers without lease stalls or commit contention.
- **Isolation:** Strict downward crate layers enforced by `scripts/dag.py`. Replaced crates move to `old/` (excluded from `Cargo.toml`) until the full suite passes, then `old/` is deleted.

---

## Target Workspace Layout

```text
crates/
├── base/        tl-core, tl-source, tl-run, tl-graph, tl-api, tl-repo, tl-columns, tl-types
├── lang/        tl-syntax, tl-leaf, tl-lang, tl-lsp
├── kernel/      tl-objects, tl-refs, tl-storage
├── engine/      tl-tables, tl-plan, tl-sql, tl-exec, tl-mesh, tl-engine
├── worker/      tl-worker, tl-python (standalone workspace), rs-worker, rs-worker-derive
└── app/         tl-app, tl-cli, tl-server, tl-gateway, tl
sdks/rust/       tl-client (layer app/)

old/             Excluded from Cargo.toml; read-only reference during rewrite, deleted after cutover.
```

- **`tl-types`** holds plain shared manifest, receipt, predicate, and job structs so `engine/` siblings do not import each other.
- **Layer rules (`scripts/dag.py`):**
  - `kernel -> base`, `lang -> base`.
  - `engine -> kernel, lang, base` (`engine/` siblings never import each other; only `tl-engine` wires them; `tl-sql` may import `tl-syntax`).
  - `worker -> engine/{tl-tables, tl-sql, tl-exec, tl-mesh}, kernel, base` (forbids `tl-plan`/`tl-engine`; `tl-python` and `rs-worker*` keep zero `tl-*` deps).
  - `app -> engine, lang, worker, base`: specifically `tl-server` imports only `tl-engine` + `base/`; `tl-gateway` imports only `tl-engine`, `tl-sql`, `base/`; `tl` is the top-level composition binary wiring `app/`, `worker/`, and `tl-engine`.

### Disposition of All 40 Existing Crates

| Action | Crates | Notes |
| --- | --- | --- |
| **Keep untouched (15)** | `tl-core`, `tl-source`, `tl-run`, `tl-graph`, `tl-api`, `tl-repo`, `tl-syntax`, `tl-leaf`, `tl-lang`, `tl-lsp`, `tl-client`, `tl-app`, `tl-python`, `rs-worker`, `rs-worker-derive` | Move into target subfolders. `ui/` and `sdks/python/` stay untouched (except `sdks/python/pyproject.toml` + `sdks/python/uv.lock` path for `tl-python`). |
| **Keep with edits (2)** | `tl-columns`, `tl-cli` | `tl-columns`: Lance v2.1 + raw float tensors + direct BLAKE3 preserving `-0.0`/timezone/null semantics. `tl-cli`: exclude from `Cargo.toml` in Step 1 (depends heavily on `tl-net` and `tl-sql::validate_view`); reconnect in Step 5. |
| **Move to `old/` & port core (3)** | `tl-plan`, `tl-sql`, `tl-exec` | Strip old storage/grant coupling; port pure logic (`KEEP`/`REFRESH`/`UNREFRESH`, loops, DataFusion untagged/blob-widening, `cogroup` independent iterators, `@key`, OOM splitting) onto new traits. |
| **Move to `old/` & rewrite (20)** | `tl-storage`, `tl-db`, `tl-gc`, `tl-pack`, `tl-owner`, `tl-table`, `tl-history`, `tl-collect`, `tl-store`, `tl-assign`, `tl-stream`, `tl-coord`, `tl-node`, `tl-net`, `tl-server`, `tl-gateway`, `tl`, `tl-catalog`, `tl-work`, `tl-job` | Replaced by `kernel/`, `tl-tables`, `tl-mesh`, `tl-worker`, `tl-engine`, `tl-types`, and thin `tl-server`/`tl-gateway`/`tl`. Delete dead `tl-node/src/serving/{pool,shadow}.rs` (721 LOC); keep runtime counters (`metrics.rs`, 195 LOC). |

---

## Architecture

Full on-disk/R2 layout, 52-byte descriptor spec, CoW B+Tree manifests, slab cache, and GC rules live in [docs/storage.md](docs/storage.md). High-level process and layer boundaries live in [docs/architecture.md](docs/architecture.md) and [docs/crates/README.md](docs/crates/README.md).

### 1. Storage Kernel (`crates/kernel/` — no language or table types)

1. **`tl-objects` (`Objects` + `ObjectRouter`):**
   - `head`, `get_ranges` (coalesces gaps `<= 1 MiB`, span `<= 16 MiB`, `If-Match` version checks), `get_stream`, `put` (`Bytes` or streaming multipart `> 32 MiB`), `put_if_absent`, `put_if_match(key, expected_token, bytes)`, `delete_batch` (`<= 1,000` keys/request, with `Content-MD5` XML header), `list`, `server_time_ms` (HTTP `Date`).
   - `S3Objects`: HTTP/2, 32–64 streams/node, jittered backoff retries, `UNSIGNED-PAYLOAD` on data `PUT`s, opaque `CasToken { etag, provider_gen }` (supports R2/S3 `If-Match` and GCS `x-goog-if-generation-match`).
   - `LocalObjects`: lock-free payload staging + atomic `rename()`, zero directory `flock`, zero `xattr` (`cp -r`/`rclone` safe), fsync at commit boundary, per-ref `flock` under `~/.cache/tensorlane/locks/<store_id>/` for local `put_if_match`.
   - `ObjectRouter`: `Map<u64, Arc<dyn Objects>>` keyed by `BLAKE3(origin_url)` for multi-bucket reads.

2. **`tl-refs` (`Refs`):**
   - `get(key) -> RefState { body: Option<Bytes>, gen: u64, token: Option<CasToken> }`, `cas(key, expected_token, Option<Bytes>)`, paginated `list(prefix, after, limit)`, `batch_get`, `batch_put`.
   - `ObjectRefs` (default, zero DB): single atomic CAS on `refs/*` via `Objects::put_if_match` / `put_if_absent` (`gen` inside payload updated under `CasToken`; tombstones preserve monotonic `gen`). Respects R2's 1 write/s per-key limit (`<= 1` commit/s per branch; multi-peer warm `head()` costs 1 conditional GET).
   - `PostgresRefs` (optional, zero coordinator): 3 tables (`refs`, `commits`, `kv_cache`) over a standard pool for `> 1` commit/s on one branch and 0 R2 metadata HTTP.

3. **`tl-storage` (`Storage` — Packs, NVMe Slab, Generic CoW B+Tree):**
   - `read` / `read_stream` checks local slab -> optional injected `PeerFetcher` trait (implemented by `tl-mesh`, wired in `tl-engine`) -> `ObjectRouter`.
   - `pack(scope)` bundles 32–64 MiB `.pk` files under 128-bit UUIDv7 `pack_id`s (collision-free on unversioned R2), BLAKE3 hashed once, optional recovery trailer.
   - **Generic CoW B+Tree** (`tree_get`, `tree_scan`, `tree_diff`, `tree_update`) over `<= 64 KiB` binary pages in `.mpk` files (zero JSON).
   - **Per-store NVMe Slab Cache** (`~/.cache/tensorlane/slab/<store_id>/slab_{0..3}.bin`): 4 ring files of 4 MiB append-only segments (4 KiB TOC footer, ~20 ms restart rebuild); 64-way sharded S3-FIFO index with 4 B per 4 MiB segment atomic refcounts (e.g., 48 KiB for 48 GiB slab) to prevent wrap-around races on `pread` and a single-writer `flock` under `~/.cache/tensorlane/slab/<store_id>/writer.lock`.

### 2. Data Layout (`crates/engine/tl-tables/`)

See [docs/storage.md](docs/storage.md#layout) for the full bucket tree, 52-byte descriptor encoding, and manifest structure. Key invariants:

- **Columnar CoW B+Tree manifests (0 levels inline `<= 4 KiB`; 1–3 levels up to 50B+ rows):** `row_tree` (~1,500–2,000 blocks/leaf) + per-column `col_tree` (~750–900 blocks/leaf) + `blob_refs` + optional `key_tree`.
- **Encoding & blobs:** Lance v2.1 everywhere, raw dense float tensors (zero-copy `Bytes` decode), direct Arrow-buffer BLAKE3, 65,536-row blocks (`<= 16 MiB` uncompressed), and 52-byte descriptors (`blake3[0..32] + tagged_hint[32..44] + length[44..52]`, 100% compatible with `sdks/python/` and `rs-worker`). Standalone `> 4 MiB` blobs carry `gen: u48`.
- **Unified storage:** Edits (`data_only`, coalesced batches), actor checkpoints/service logs, `_sys/*` persisted tables (`jobs`, `calls`, `errors`, `logs`), `WorkIndex`, and `ChangeObserver` deltas all store in `Tables` + `Storage` + `Refs`; the remaining 9 SQL system tables expose virtual views over `Refs`, `Commit`, and peer heartbeats.
- **Zero-copy views, overlays & value reuse:** `pick`/`omit`/`extend`/spreads compose `col_tree`s; deletes use 1-bit bitmaps (`>= 5%` live) or sorted `u16` lists; `KEEP`/`REFRESH`/`UNREFRESH` use flat slice descriptors over retained `refresh_base`; value reuse uses 256 hash buckets with 4 KiB fence pointers + XOR/Ribbon filters piggybacked in `.pk` packs.

### 3. Execution, P2P & Thin Stateless Server (`tl-mesh`, `tl-worker`, `tl-server`)

- **Thin stateless `tl-server` (~2–3k LOC) + P2P peer cluster (Option B):**
  - `tl-server` handles public HTTPS, auth/tokens, KEK-encrypted secrets, Workbench UI, `tl app` attach, and optional R2 edge proxy. Holds zero DB locks or coordinator state (scales to N replicas in cloud; runs in-process with `tl-engine` + local worker on a laptop).
  - Compute workers run the same peer binary inside the private VPC with no public ports.
- **Per-run ownership (Ray-style):** The peer accepting a run becomes its per-run owner, holding the DAG queue, locality map (`pack_id -> [peers]`), and completion state in memory. Workers enforce local CPU/GPU/RAM admission so concurrent owners cannot oversubscribe a node.
- **Checkpoints & commits:** Runs checkpoint at `<= 0.2 Hz` / per-stage to `refs/runs/<run_id>` (GC root + `--detach` status/cancel; skipped on short single-stage runs). `refs/heads/*` advances atomically via `commit_cas` (validating `read_set`) only on 100% completion; failed runs salvage to `refs/failed/<run_id>`.
- **Zero-lease execution:** Workers prefetch 4–8 units ahead, abort on 5s owner heartbeat loss, and send `PackReceipt`s tagged `(stage, partition, attempt)` for deterministic `fold_receipts`. Firewalled peers fall back to `inbox/` with `inbox_watermarks` in `Commit` preventing double-fold.
- **3-level stage fusion & orthogonal transport (`tl-mesh` + `tl-worker`):**
  1. Contiguous cold `1->1`/filter/bounded-fanout `1->N` ops in one runtime fuse in-process (`<= 16 MiB` / `<= 4,096`-row micro-batches, inline reuse-filter probes, per-op retry/error hooks, 128 MiB RAM + bounded NVMe tee spool for `store` intermediates).
  2. Cross-runtime same-host ops use Linux sealed `memfd` and CUDA IPC.
  3. Cross-node streams and `Reduce`/`Cogroup` shuffles run Peer -> Peer over `PeerLink` (multiplexed TCP+mTLS on LAN, QUIC+mTLS on WAN, `tl-server` relay fallback).
  - **Avoiding `M shapes x N transports` duplication (3 orthogonal layers):**
    - *One batch envelope (`PayloadRef`):* `Batch(RecordBatch)` (in-process zero-copy), `Bytes(Bytes)` (memfd/TCP/QUIC/Relay), `Cuda([u8; 64])` (CUDA IPC), or `Stored(Extent)` (~60 B pointer when a receiver is slow/offline — no separate "R2 fallback transport").
    - *One `PartitionSpool` + pure `CreditWindow` (~80 LOC):* All shapes (`1->1`, `1->N`, diamond fan-out with K independent cursors, `Reduce` hash-partitioned `hash(key) % P`, `Cogroup` as K independent spools) share the same bounded ring/NVMe spool and byte-credit backpressure state machine.
    - *Three physical carriers only:* In-process `mpsc` (`PayloadRef::Batch`), same-host Unix socket (`memfd` fd + CUDA handle), and multiplexed `(SendStream, RecvStream)` byte streams shared identically by `TcpMtls`, `QuicMtls`, and `Relay` (only the ~60-line connection opener differs).
- **Security, sharing & GC:**
  - *Security:* Prefix-scoped auto-refreshing credentials + cluster mTLS in trusted VPCs; `tl-server` stateless edge proxy for untrusted multi-tenant R2 clusters.
  - *Sharing:* `tl share` materializes filtered/edited rows and copies+rewrites referenced blobs into `shared/<share_id>/`, rooted by `refs/shares/*`.
  - *GC:* Fenced TTL GC deletes unreachable local (`origin_idx == 0`) objects older than `T_grace` (`T_grace > max_uncheckpointed_upload_ttl + max_gc_scan_duration`, using `server_time_ms()`), preserving live roots (`heads`, `tags`, `pins`, active `runs`, `failed` within `keep_failed`, `shares`, `actors`, non-expired `pending-blob`, live `refs/git/*`) and unfolded `inbox/` candidate commits via `delete_batch`, while reaping expired tombstones, stale `pending-blob`, out-of-policy `failed` runs, and unreferenced Git runs (`RunHistory::release`).

---

## Execution Order

1. **Workspace split:** Move the 23 crates into `old/`. Reorganize kept crates into `crates/{base,lang,worker,app}/`. Set `exclude = ["old", "crates/worker/tl-python", "crates/app/tl-cli"]` in `Cargo.toml`. Update hardcoded paths in `scripts/dag.py`, `scripts/api.py`, `scripts/gate.sh`, `sdks/python/pyproject.toml`, and `sdks/python/uv.lock`. Verify all 15 kept workspace crates (plus standalone `tl-python`, 16 total; `tl-cli` deferred to Step 5) compile and pass tests.
2. **Boundary stubs:** Write compiling `lib.rs` interfaces for `tl-types`, `kernel/` (`tl-objects`, `tl-refs`, `tl-storage`), `engine/` (`tl-tables`, `tl-mesh`, `tl-engine`), and `tl-worker`. Walk `run.warm`, `run.cold`, `edit`, `KEEP`/`REFRESH`/`UNREFRESH`, `1->N` partial retry, `loop`, `actor`, `share`, `fetch`/`pull`/`push`, `gc`, and peer crash through them before writing bodies.
3. **Kernel & tables:** Implement `kernel/`, `tl-tables`, and the `tl-columns` upgrade. Benchmark against hand-written Python on disk and R2.
4. **Engine & worker:** Port pure cores of `tl-plan`, `tl-sql`, `tl-exec`; build `tl-worker`, `tl-mesh`, `tl-engine`.
5. **Server, CLI & cutover:** Build thin stateless `tl-server`, `tl-gateway`, `tl`; reconnect `tl-cli`. Pass CLI, Python SDK, Workbench, 100-worker 200 ms RTT, and 50B-row tests. Delete `old/`.

---

## Deltas from `docs/requirements.md`

- **Per-run ownership + thin stateless `tl-server` + `ObjectRefs` default** instead of a stateful single-owner coordinator and mandatory SQLite->Postgres catalog migration (`PostgresRefs` remains optional for `> 1` commit/s per branch).
- **Full-hit commit behavior under `ObjectRefs`:** Locally and under `PostgresRefs`, full hits record a lightweight revision with `0` R2 HTTP. Under `ObjectRefs` on R2, warm full hits make `0` payload requests (and at most `1` conditional GET in multi-peer mode) and return a fresh `run_id` referencing the unchanged `head` commit without a redundant commit PUT unless explicitly forced.
- **Prefix-level isolation + materialized `shared/<share_id>/`** instead of intra-pack byte-range signed URLs.
- **Fenced TTL GC + self-restorable buckets** instead of reader pins and bare-bucket non-restorability (user retention pins stay via `refs/pins/*`; 4-tier NVMe policies and economic `gc_pricing`/`auto_drops` live in `tl-tables`/`tl-plan` above the kernel).
- **Auto-refreshing cloud keys** in trusted VPCs instead of `< 2s` per-grant revocation (`tl-server` edge proxy handles instant revocation for untrusted multi-tenant clusters).
- **Git durability & control state:** Replicated Git run packs store in `Objects` (`git/`) before commit publication; KEK-encrypted secrets and API tokens live in `tl-server` / KEK-wrapped `Refs`.
- **Deleted dead code:** `crates/tl-node/src/serving/{pool,shadow}.rs` (721 LOC, unused outside tests).
