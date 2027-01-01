# Tensorlane Storage and Data Plane

Tensorlane separates **immutable payloads** (packs, blobs, manifest pages, commits) from **mutable pointers** (`refs/*`) and **live peer transfer** (in-process RAM, `memfd`/CUDA IPC, and P2P mTLS). Local disk and cloud object storage (R2/S3/GCS) share the exact same layout and code path.

## Kernel Primitives

All storage operations build above three domain-agnostic primitives in `crates/kernel/`:

1. **`tl-objects` (`Objects` + `ObjectRouter`)**
   - `head`, `get_ranges` (coalesces gaps `<= 1 MiB`, span `<= 16 MiB`, `If-Match` version pinning), `get_stream`, `put` (`Bytes` or streaming multipart `> 32 MiB`), `put_if_absent`, `put_if_match(key, expected_token, bytes)`, `delete_batch` (`<= 1,000` keys/request with `Content-MD5`), `list`, `server_time_ms` (HTTP `Date`).
   - `S3Objects`: HTTP/2, 32–64 concurrent streams/node, jittered exponential backoff retries, `UNSIGNED-PAYLOAD` on data `PUT`s, and opaque `CasToken { etag, provider_gen }` (supporting R2/S3 `If-Match` and GCS `x-goog-if-generation-match`).
   - `LocalObjects`: lock-free payload staging + atomic `rename()`, zero directory `flock`, zero `xattr` (`cp -r`/`rclone` safe), fsync at commit boundary. Local `put_if_match` coordinates concurrent processes via a per-ref `flock` under `~/.cache/tensorlane/locks/<store_id>/<ref_hash>.lock` (outside `.tensorlane/`, cleaned up automatically by the OS on crash).
   - `ObjectRouter`: `Map<u64, Arc<dyn Objects>>` keyed by `BLAKE3(origin_url)` for multi-bucket reads.
2. **`tl-refs` (`Refs`)**
   - `get(key) -> RefState { body: Option<Bytes>, gen: u64, token: Option<CasToken> }`, `cas(key, expected_token, Option<Bytes>)`, paginated `list(prefix, after, limit)`, `batch_get`, `batch_put`. Returning `token` even on tombstones (`body: None`) lets callers recreate a deleted ref atomically via `put_if_match`.
   - **Uniform CBOR `RefEnvelope`:** Every ref stores `{ gen: u64, updated_ms: u64, body: Option<RefBody> }`. Deleting a ref writes `body: None` (tombstone preserving monotonic `gen` against delete/recreate races); `list()` filters tombstones by default.
   - `ObjectRefs` (default, zero DB server): single atomic CAS on `refs/*` via `Objects::put_if_match` / `put_if_absent` (`gen` in payload updated under `CasToken`). Respects R2's 1 write/s per-key cap (`<= 1` commit/s per branch). Unit cache (`refs/cache/units`) is layered above `tl-refs` + `tl-storage` in `tl-tables`/`tl-engine` (CoW B+Tree + local NVMe/RAM cache validated via the branch `head()` conditional GET); updates to `refs/cache/units` are best-effort/asynchronous so they never contend with or block cross-branch commits (`0` payload R2 HTTP on warm hits; `0` metadata HTTP locally/single-peer, at most `1` conditional GET in multi-peer `ObjectRefs`).
   - `PostgresRefs` (optional, zero coordinator): 3 tables (`refs(key PK, gen, updated_ms, body)`, `commits(hash PK, cbor)`, `kv_cache(key PK, val, updated_ms)`) over a pooled connection for `> 1` commit/s per branch and `0` R2 metadata HTTP. `PostgresRefs` mirrors `commits/<hash>.cbor` to `Objects` (and falls back to `Objects::get("commits/<hash>.cbor")` on miss after `--to postgres` cutover) so payloads never need rewriting.
3. **`tl-storage` (`Storage`)**
   - `read` / `read_stream` checks local NVMe slab -> optional injected `PeerFetcher` trait (implemented by `tl-mesh`) -> `ObjectRouter`.
   - `pack(scope)` bundles 32–64 MiB `.pk` files under 128-bit UUIDv7 `pack_id`s (collision-free on unversioned R2), BLAKE3 hashed once, with an optional recovery trailer (never read on the hot path).
   - **Generic CoW B+Tree** (`tree_get`, `tree_scan`, `tree_diff`, `tree_update`) over `<= 64 KiB` zero-copy binary pages in `.mpk` files (zero JSON). Internal `PagePtr` entries carry `{ origin_idx: u16, mpk_id: u128, offset: u32, len: u32, page_hash: u64 }` so `tree_diff` skips identical subtrees in O(1) and verifies page integrity on read.
   - **Per-store NVMe Slab Cache** (`~/.cache/tensorlane/slab/<store_id>/slab_{0..3}.bin`): 4 ring files of 4 MiB append-only segments (4 KiB TOC footer, ~20 ms restart rebuild), 64-way sharded S3-FIFO index (`disk` pins on 1st read; `auto`/`store` admit on 2nd read; `temp` bypasses cache), and 4 B per 4 MiB segment atomic refcounts preventing wrap-around races during `pread`. A non-blocking `flock` under `~/.cache/tensorlane/slab/<store_id>/writer.lock` ensures a single writer per host (concurrent secondary local CLI processes open the slab read-only or bypass slab writes).

## Layout

Identical in `.tensorlane/` locally and under `r2://bucket/<project>/` (in multi-project `tl-server` deployments, cluster-wide `refs/peers/*` and `refs/control/{ca,tokens,revocations}` live in the server's shared control prefix while per-project `refs/control/secrets` live in each project store):

```text
<store_root>/
├── store.toml                                    # Static init header (store_id, version, block_rows)
├── refs/
│   ├── config                                    # CAS-updated CBOR: gc_pricing, retention, protected branches
│   ├── heads/<branch>                            # { head: commit_hash, protected: bool }
│   ├── tags/<tag>                                # { commit: commit_hash }
│   ├── pins/<pin_id>                             # User retention pins (`tl pin`)
│   ├── runs/<run_id>                             # Active run: { owner_peer_id, owner_addr, run_epoch, heartbeat_ms, status, partial_commit, auto_drops, cancel_requested }
│   ├── failed/<run_id>                           # Salvaged partial commit + auto_drops + _sys tables for `tl retry`
│   ├── shares/<share_id>                         # Active chosen-data share root pointer
│   ├── actors/<lifetime>                         # Epoch-fenced stateful actor tips
│   ├── pending-blob/<blake3>                     # Direct-upload TTL pins (`BlobPut`)
│   ├── cache/units                               # Best-effort CoW B+Tree root for ObjectRefs unit cache
│   ├── git/<run_id>                              # { git_sha, pack_hashes[] } for replicated Git retention
│   ├── peers/<peer_id>                           # Peer heartbeats & addresses (cluster control prefix in multi-project mode)
│   └── control/{tokens,revocations,secrets,ca}   # KEK-wrapped AEAD envelopes (cached <= 1s in tl-server)
├── commits/<commit_hash>.cbor                    # Content-addressed Commit DAG (parent: Option<Hash>)
├── inbox/<branch_hash>/<peer_id>-<seq>.cbor      # Conflict-free fallback candidate commits (hashed branch avoids `/` collisions)
├── git/packs/<pack_hash>.{pack,idx}              # Immutable Git run packs (reconstructed on demand by tl-repo)
├── manifests/<uuid>.mpk                          # CoW B+Tree index pages (1–4 MiB; direct untrusted reads use `shared/<share_id>/`)
├── packs/<scope>/<pack_id:032x>.pk               # Column chunks, medium blobs, value-reuse L0, _sys chunks (32–64 MiB)
├── blobs/<scope>/<blake3>-<gen>.blob             # Standalone >4 MiB blobs (unique gen: u48)
├── builds/rust/<target>/<key>                    # Cached precompiled Rust operator executables
└── shared/<share_id>/                            # Self-contained read-only prefix store for `tl share`
    ├── store.toml
    ├── refs/heads/share
    └── {commits,manifests,packs,blobs}/
```

## Files and Reads

- **Tables & blocks:** Split horizontally into 65,536-row blocks (capped at ~16 MiB uncompressed for wide rows) and vertically column by column. Each `(block, column)` chunk is encoded independently with **Lance v2.1** (raw uncompressed dense float tensors for `< 0.1 ms` zero-copy `Bytes` decode on 24 MiB) and hashed once with direct Arrow-buffer **BLAKE3** (`~4 GB/s` AVX2, `~8 GB/s` AVX-512/rayon), preserving `-0.0`, timezone, and null semantics. Parquet is used for external interchange only.
- **Pack-by-access-scope:** Tables in the same access scope share `.pk` packs when small (zero small-file fragmentation) while large tables fill 32–64 MiB packs naturally. Different ACL scopes pack under distinct `<scope>` prefixes; direct prefix-scoped reads for external/untrusted consumers always mount `shared/<share_id>/` (which holds its own manifests, packs, and blobs).
- **3-tier blobs (52-byte descriptor compatible with `sdks/python/` and `rs-worker`):**
  - Exact little-endian layout: **`blake3[0..32]`** + **`tagged_hint[32..44]`** + **`length_u64_le[44..52]`**. Logical hashing/equality in `tl-columns` zeros `[32..44]`.
  - `[32..44]` (12 bytes): `tag_flags: u8` (`bits 0..1`: `0 = unset/pending`, `1 = packed`, `2 = standalone`; `bits 2..7` reserved/0), `reserved: u8`, `origin_idx: u16`, `scope_idx: u16` (table-local advisory indices into `Commit`), `payload_u48: [u8; 6]` (LE).
  - `<= 64 KiB`: inline inside the column chunk.
  - `64 KiB–4 MiB`: packed in `.pk`. `payload_u48` stores an **advisory** hint (`u32` pack offset + `u16` low pack-ID tag); the column's `blob_refs` tree (`Extent { origin_idx, scope_id, location }`) is always authoritative on miss, compaction, `pull`/`push`, or pass-through.
  - `> 4 MiB`: standalone `blobs/<scope>/<blake3>-<gen>.blob`. `payload_u48` stores the unique `gen: u48` (eliminating dedup-vs-GC deletion races), and `blob_refs` stores the authoritative `Extent { origin_idx, scope_id, location }`.
  - **Opaque pass-through:** Workers forward 52-byte descriptors untouched without downloading, hashing, or re-uploading. On commit, `tl-tables` resolves and re-registers transitive `blob_refs` entries via the source `Commit`'s origin table without mutating Lance cell bytes.
  - **Directory blobs:** Must match untouched `sdks/python/tensorlane/_upload.py` and `_blob.py`: uncompressed GNU tar (`GNU_FORMAT`, `ustar  `) whose first 512-byte entry is the root directory `.` (`type=DIRTYPE`, `mode=0o755`, `uid=0`, `gid=0`, `size=0`, `mtime=0`, `uname=""`, `gname=""`, `devmajor=0`, `devminor=0`), followed by children rooted at `./<name>` sorted by raw filename bytes (regular files normalized to `mode=0o644`, directories `0o755`, max 16,384 entries, max depth 64; symlinks, hardlinks, special files, and regular files mimicking the root tar header are rejected). `bytes > 64 KiB` transparently resolve to Arrow `BinaryArray` on SQL scans and remain by-reference on Workbench `inspect`.
- **External files (`parquet`/`jsonl`):** Read directly via `Objects::head` + `If-Match` version-pinned range GETs; mid-run drift fails with `PlanStale`.

## Bounded Metadata

Tables scale from 10 rows to 50B+ rows with O(1) memory per scan using shallow columnar CoW B+Trees (0 levels inlined in `Commit` when `<= 4 KiB`; 1–3 levels up to 50B+ rows):

- **`row_tree`:** Maps `block_idx -> { start_row_id, rows, visibility, overlay, writer_lineage }` (~1,500–2,000 blocks/leaf when clean). Per-block overlay slice descriptors live exclusively inside paged `row_tree` leaves; `Commit` stores only O(tables) root pointers (`row_tree_root`, `col_tree_roots`, `refresh_base_root`) and `keep_map`.
- **Per-column `col_tree`:** Maps `block_idx -> { origin_idx, pack_id, scope_id, offset, len, blake3, min/max, null_count }` (~750–900 blocks/leaf). Variable-length string/binary `min`/`max` stats truncate to `<= 64 B` with inclusive upper-bound rounding (and `None` for non-orderable tensors/lists/structs) so leaves stay `<= 64 KiB` while remaining sound for SQL pruning. Projecting 2 of 50 columns reads only 2 `col_tree`s + `row_tree`; editing 1 column updates only 1 `col_tree`.
- **Per-column `blob_refs` tree & optional `key_tree`:** Each blob-bearing column carries a `blob_refs_root` mapping `(blake3, gen_or_0) -> Extent { origin_idx, scope_id, location }` (`gen = 0` for packed blobs, `gen: u48` for standalone blobs; `location` is either `(pack_id, offset, len)` or standalone key). This is authoritative for both packed and standalone blobs, enables O(1) sharing across `pick`/`omit`/`extend`/`Union`, and enables O(1) GC blob marking without decoding Lance columns or mutating descriptors. Optional `key_tree` indexes primary keys.
- **Zero-copy views, deletes & overlays:** `pick`, `omit`, `extend`, and spreads compose `col_tree`s without copying data (per-block `writer_lineage` renders virtual `_source`). Deletes use raw 1-bit bitmaps (`>= 5%` live) or sorted `u16` lists (`< 5%`). Edits and `KEEP`/`REFRESH`/`UNREFRESH` attach flat slice descriptors over immutable chunks, widen `col_tree` min/max stats, and keep `refresh_base_root` intact for zero-copy rollback.

## Cache Checks

- **Stage-level checks:** Every `Table` handle carries `(lineage, domain, row_ids, col_hashes, shape)`. Planning computes deterministic `unit_key`s and checks them in one batched `Refs::batch_get` (`0` payload R2 HTTP on warm hits everywhere; `0` metadata HTTP locally, single-peer, or with `PostgresRefs`; at most `1` conditional GET on `refs/heads/<branch>` in multi-peer `ObjectRefs`).
- **Full-hit commit rule:** Locally and under `PostgresRefs`, a full hit records a new lightweight commit revision with `0` R2 HTTP. Under `ObjectRefs` on R2, a warm full hit returns a fresh `run_id` referencing the unchanged `head` commit without issuing an R2 commit PUT (keeping `run.warm = 0` PUTs), unless a new pinned/audited revision is explicitly requested.
- **Row-level incremental diffs:** Streaming `tree_diff` yields compact block/bitmap deltas in bounded memory.
- **Partitioned value reuse:** Keyed by `(op_hash, answer_mark, input_hash)` across 256 hash buckets with 4 KiB fence pointers and LRU-capped in-RAM XOR/Ribbon filters. L0 row-pointer segments piggyback in `.pk` packs (0 extra PUTs) and compact asynchronously. Disabled for actors, secrets, and `@order="ready"`.
- **Cache programs & persistence tiers:** `KEEP`/`UNKEEP`/`REFRESH`/`UNREFRESH`/`--try` store `keep_map` and refresh marks in `Commit`. Write-time `auto` persistence uses `refs/config` `gc_pricing`: with valid pricing and a live-attached consumer, cold start runs deferred-commit pilot sampling (two windows before Block 0); without valid pricing or a live consumer, it conservatively retains. Before discarding dropped bytes, `auto_drops` is written to `refs/runs/<run_id>` (copied to `refs/failed/<run_id>` on failure) and frozen in `Commit.auto_drops` across retries.

## Invocation Scopes and Output Completion

- Every invocation (`Once`, `Source`, `Map1To1`, `Expand1ToN`, `Reduce`, `ManyToMany`, `Sql`, `Union`, `Loop`) seals an atomic multi-port **`Completion`** recording `{ ports, scopes, completed, parent_offsets, union_routes, observations }`.
- Partially completed `1->N` parents (`completed < scopes`) or missing tuple legs are never inserted into `refs/cache/units` / `kv_cache`; they salvage to `refs/failed/<run_id>` for `tl retry --only-errors`.
- `Receipt`s carry `(stage, partition, attempt)` so `fold_receipts` deduplicates speculative retries, orders strictly by `partition`, and assigns `1->N` global `start_row_id`s at fold time.

## Publication

1. Workers upload packs directly to `packs/<scope>/<pack_id>.pk` asynchronously while computing.
2. Packs are included in a `Commit` only after their backing `PUT` finishes (except `temp` intermediates).
3. **Run heartbeats, cancellation & stall detection:** `--detach` runs, multi-stage / `> 5s` runs, and any short run that triggers write-time `auto_drops` register `refs/runs/<run_id>` immediately and checkpoint at `<= 0.2 Hz` / per-stage (other short single-stage attached runs skip the `refs/runs/*` write). Live `status -w` / `wait` subscribe directly to `owner_addr` (zero store requests on refresh); `STALL DETECTED` fires after `60s` with no `PackReceipt` or stage progress on the owner stream. `tl cancel` sends a direct P2P cancel RPC to `owner_addr` (`< 2s`), falling back to setting `cancel_requested = true` in `refs/runs/<run_id>`. If `heartbeat_ms` goes stale past `30s`, any peer/GC salvages the run to `refs/failed/<run_id>` and releases its GC root. Before executing final `cas("refs/heads/<branch>")`, the owner verifies `now - last_heartbeat_ack_ms < max_uncheckpointed_upload_ttl` (otherwise aborting/re-verifying packs so a paused zombie owner can never publish already-swept packs).
4. **Atomic branch publication & P2P batching:** Only on 100% completion does the per-run owner ensure Git pack durability (`git/packs/*` + `refs/git/<run_id>`), write `commits/<commit_hash>.cbor`, and advance `refs/heads/<branch>` via `cas(expected_token)` after verifying `read_set`. Under contention on a single branch (`CasConflict`), peers route commits to the branch's rendezvous-hashed P2P batcher (`H(branch)` over `refs/peers/*`) or fall back to `inbox/<branch_hash>/<peer_id>-<seq>.cbor` (holding candidate commit + `read_set` + `run_id`). The next branch writer (or a periodic drainer) folds `inbox/` entries, records `(peer_id, seq)` in `Commit.inbox_watermarks` (plus accepted `run_id`s) for idempotent retry safety, and salvages conflicting entries to `refs/failed/<run_id>`. `tl run` reports `succeeded` only once its own `run_id`/commit is accepted on `refs/heads/<branch>` (if `inbox_watermarks` advanced past its `seq` and `refs/failed/<run_id>` exists, it reports `failed`).
5. **Unified storage & 13 SQL system tables:** Edits (`data_only` and coalesced batches), actor checkpoints/service logs, `WorkIndex`, `ChangeObserver` deltas, and per-run persisted `_sys/*` chunks (`jobs`, `calls`, `errors`, `logs`) all store in immutable `.pk` packs referenced directly by each run's `Commit` (or `refs/failed/<run_id>` / `refs/runs/<run_id>`), avoiding any single global `_sys` ref write bottleneck across branches. The remaining 9 SQL system tables (`refs`, `pins`, `ops`, `tables`, `edges`, `nodes`, `workers`, `versions`, `projects`) are virtual views fed by `tl-engine` into `tl-sql` over `Refs`, `Commit`, `refs/peers/*`, and server/scan config.

## Transport and Workers

- **3-level stage fusion & co-location:**
  1. Contiguous cold `1->1`/filter/bounded-fanout `1->N` ops in one runtime fuse in-process (`<= 16 MiB` / `<= 4,096`-row micro-batches, inline reuse-filter probes, per-op retry/error hooks, 128 MiB RAM + bounded NVMe tee spool for `store` intermediates).
  2. Cross-runtime ops on the same host use Linux sealed `memfd` and CUDA IPC.
  3. Cross-node transfers and `Reduce`/`Cogroup` hash-shuffles stream Peer -> Peer over `PeerLink` (multiplexed TCP+mTLS on LAN, QUIC+mTLS on WAN; independent consumer cursors over bounded NVMe spool for multi-consumer fan-out).
- **Read lookup order:** Local NVMe slab -> live P2P peer -> `ObjectRouter` (R2/disk).
- **Zero-lease prefetching:** Workers prefetch 4–8 units ahead, enforce local CPU/GPU/RAM admission across concurrent per-run owners, and abort on 5s P2P owner heartbeat loss.
- **Rust operator builds:** `builds/rust/<target>/<key>` is an immutable, disposable cache addressed by the content of the build inputs. A `compute = true` host or the first matching builder node fills it with `put_if_absent`, so workers execute Rust ops without a local Rust toolchain. A missing entry is rebuilt.

## Sharing, Multi-Bucket and Reclamation

- **Multi-bucket (`origin_idx -> origin_url`):** `Commit` maps compact `origin_idx: u16` to content-addressed `u64` origin IDs. `tl fetch` pins upstream commits for zero-copy lazy reads (cached once in cluster NVMe and shared P2P); `tl pull` mirrors missing immutable objects into `origin_idx == 0`; `tl push` transfers Git + missing files and executes one atomic `cas`.
- **Chosen-data sharing (`shared/<share_id>/`):** `tl share` raw-copies chunks only when dense, unfiltered, un-overlayed, local, and blob-free; otherwise it materializes filtered/edited rows and copies+rewrites referenced blobs into `shared/<share_id>/`. Each share includes its own `store.toml` and `refs/heads/share` so consumers mount `shared/<share_id>/` directly as a self-contained read-only store root for `ObjectRouter`, while the producer tracks it via `refs/shares/<share_id>`.
- **Fenced TTL GC (4 modes):**
  - `manual`: sweep unreachable local (`origin_idx == 0`) objects older than `T_grace` (`T_grace > max_uncheckpointed_upload_ttl + max_gc_scan_duration`, using `server_time_ms()`).
  - `auto`: `manual` + economic `gc_pricing` break-even eviction.
  - `compact`: `manual` + repack fragmented `.pk`/`.mpk` files whose sole live references are mutable branch tips (emitting a metadata-only compaction commit via `cas` that updates `col_tree` and `blob_refs`, leaving 52-byte Lance descriptors untouched and old packs alive for `T_grace` so active readers never see `404`; packs pinned by immutable tags/pins/history are skipped).
  - `full`: `auto` + `compact`.
  - All modes preserve live roots (`heads`, `tags`, `pins`, active non-stale `runs`, `failed` within `keep_failed`, `shares`, `actors`, non-expired `pending-blob`, `refs/git/*` referenced by live commits/pins/watermarks, `cache/units`, `config`, `peers`, `control`), unfolded `inbox/` candidate commits (as GC mark roots until folded, then reaped past `T_grace`), and backup watermarks via 1,000-key `delete_batch`. Stale `pending-blob`, out-of-policy `failed` runs, expired ref tombstones (`body: None` past `T_grace`), and unreferenced `refs/git/*` (via `RunHistory::release`) are reaped under the GC epoch fence. For `refs/shares/<share_id>`, producer GC resolves `origin_idx == 0` inside the share commit against `shared/<share_id>/`; deleting `refs/shares/<share_id>` (`tl share revoke`) makes `shared/<share_id>/*` eligible for fenced TTL deletion.

## Recovery and Migration

- **Crash recovery:** Immutable packs and commits require no WAL replay or rollback—recovery reads `Refs::get("refs/heads/<branch>")` and opens `commits/<hash>.cbor`.
- **Self-restorable buckets:** With `ObjectRefs`, a bucket holding `store.toml`, `refs/`, `commits/`, `manifests/`, `packs/`, `blobs/`, and `git/` is directly restorable on a fresh host. `.tlb` KEK-encrypted exports archive control state (secrets, tokens) alongside bucket watermarks.
- **`ObjectRefs` / `PostgresRefs` optional cutover:** Both backends operate over the exact same immutable objects. `tl store migrate-refs --to postgres|object` performs a brief write-fenced cutover (no payload rewrites): (1) CAS-writes a `refs/_migrated_to` fence in the source backend so stale writers fail closed; (2) copies all live refs + monotonic `gen`s (and mirrors any Postgres-only commits to `commits/<hash>.cbor` when moving to `ObjectRefs`); (3) switches store/server config to the target backend and resumes.
