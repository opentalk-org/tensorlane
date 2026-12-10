# Value-Edge Model (`value -fn> output`)

Status: design proposal (v3, hardened after two independent audit rounds).

Fieldgraph tracks **data transformations on source values** (`value -fn> output`), not global table names, file paths, or variable names.

- **Ground truth:** immutable content-addressed groups (`groups/`), transformation edges (`edges/` + write-time `.epack`s), composed filter masks (`masks/`), heavy media (`blobs/`), supergroup stats (`stats/`), and sequenced commit records (`_commits/`).
- **Two-level skip + per-value lookup:** O(1) supergroup/group skip via a **32-byte `done_bits` bitmask** directly in `_catalog.sqlite`, falling back to per-value lookup (`index/<canon_fn>/`) inside any changed group.
- **No global table catalog:** all derived names resolve from `.tlane` / `.trun` imports.
- **Per-project fenced GC:** each project owns the containers its graph produces; GC sweeps stale data first, then optimizes layout via edge-preserving compaction.

---

## 1. Core Model & Compute Shapes

### Two-Level Lookup (Supergroup `done_bits` + Per-Value)

Every supergroup `S` is a fixed ordered list of up to 256 groups (`G_0..G_255`). Its completion state fits in **32 bytes (`256 bits`)** inside `_catalog.sqlite`:

```text
supergroup_done(S, edge_hash, mask_hash, del_seq_or_0) -> done_bits[32]   // 1 catalog query! (edge_hash built from canon_fn(F); indexed by canon_fn for drop_cache)
  ├── all 256 bits = 1  ──► skip entire supergroup in O(1)
  └── some bit i = 0    ──► only group G_i runs:
                              if value-indexed: probe index/<canon_fn>/
                                h("wolf") -> MISS -> run fn("wolf")
                                h("owl")  -> HIT  -> reuse existing out
                              write edge; set done_bits[i] = 1 (only when 0 failed rows remain)
```

### Size-Based Storage (Global Compute, Contiguous Columnar Layout)

- **Compute is global (for auto-indexed ops):** `index/<canon_fn>/` maps `in_hash -> inline_val (<= 32 B)` (materialized during L0→L1 compaction) or `(edge_file, row, count)` (`> 32 B`), so identical values across different sources never recompute.
- **Edge data files:**
  - Scalars, strings, shredded flat structs, and fixed-size vectors/embeddings (`<= 64 KiB`) live **inline** in contiguous columnar Lance pages.
  - Heavy variable media (`64 KiB – 4 MiB`) live in content-addressed `blobs/*.pack` files; files `> 4 MiB` live as standalone `blobs/<blob_hash>.blob` objects (never repacked).
  - Edges and compacted L1+ `index/<canon_fn>/` entries store a **32-byte blob descriptor**: `(blob_hash: 16B, hint_pack_id: 8B, hint_off: 4B, hint_len: 4B)`.
    - Cold reads hit `hint_pack_id` directly in **1 RTT / 1 GET** (matching `requests.md` D3).
    - Only `NoSuchKey` (after a sparse pack was repacked) falls back to `blob_index` (key-map runs carried in `.pack` tails).
    - Cache hits on L1+ shards get the 32B descriptor inline (**0 second-hop GETs**).

```text
a = ["cat", "dog", "fox"]   // Group c1
b = ["cat", "dog"]          // Group c2 (independent source)

blobs/ (stored ONCE):
  h_1 = <2MB wav for "cat">  in pack_7 @ off=0
  h_2 = <2MB wav for "dog">  in pack_7 @ off=2MB
  h_3 = <2MB wav for "fox">  in pack_7 @ off=4MB

Edge (c1, synth): [ (h_1, pack_7, 0, 2MB), (h_2, pack_7, 2MB, 2MB), (h_3, pack_7, 4MB, 2MB) ]
Edge (c2, synth): [ (h_1, pack_7, 0, 2MB), (h_2, pack_7, 2MB, 2MB) ]  // 0 compute, 0 MB duplicated
```

### Compute Shapes

| Shape | Group Key | Per-Value / Lineage | Edit Behavior |
|---|---|---|---|
| **1→1** (`fn(a)` or `fn(a, b)`) | `H(G, edge_a, edge_b, canon_fn, mask_hash)` (`a`, `b` must share root group `G`) | `H(h(a_i), h(b_i)) \| out` | Unchanged groups skip in O(1); partial failures allow up to 8 runs per `(edge, G)` before folding (`done_bits[i] = 1` only at 0 failures) |
| **1→N** (`split(doc)`) | `H(G, canon_fn, mask_hash)` | Dense `child_end_offsets` prefix-sum array (4–8 B/parent, delta+Zstd) | Deleting parent `p` masks `[off[p-1], off[p])` in O(1) with 0 reads of `G` |
| **N→1 / N→M / `by=` / `count=N` / `loop` / `actor`** | Chain-of-links (`core-model.md` §2) | `H(prev_state, input_digest, canon_fn) -> ckpt` using immutable `__fg_h` row stamps | Append resumes from last checkpoint; edit rewinds only affected bucket/chain |
| **`follow=True` live edges** | Live `±1` Z-set delta stream (`core-model.md` §5) | Old-value `-1` / new-value `+1` deltas | Streams across live views in memory without per-hop commit waits |
| **Union** (`[...a, ...b]`) | Concatenated group list `[G_a1, G_b1]` | Zero copy | Deduplicates matching values per-value via `index/<canon_fn>/` |

### Explicit Ordering (`_pos`) & Immutable Row Stamps (`__fg_h`)

- Rows keep an explicit, immutable `_pos` column (`core-model.md` §2) so order-sensitive consumers (`count=N`, `WINDOW`, `LIMIT`, `ORDER BY _pos`) merge `G_delta` in `_pos` order; unordered scans read `G1 (masked)` followed by `G_delta` sequentially.
- Rows keep an immutable 16-byte `__fg_h` stamp (`core-model.md` §2) carried through compaction so stateful chain `input_digest`s survive group compaction and deletion vectors.

### When `from ...` Is Zero-Copy vs When It Copies

| `from ...` form | Copy? | Stored representation |
|---|---|---|
| `from a` (add columns) | **Zero copy** | Points to `a`'s groups + adds sibling `(a, fn)` edges |
| `from [...a, ...b]` (union) | **Zero copy** | List of group refs `[a_G1, b_G1]` |
| `from from_parquet(...)` | **Zero copy** | Keyed by `H(uri, etag, file_size, mtime, rg_idx, footer_hash)`; reads enforce `If-Match: <etag>` |
| `from sql`SELECT ... WHERE ...`` | **Zero copy** (selectivity `>= 5%`) | Composed mask `masks/<H(G, parent_mask, pred)>.lance` + `live_count`; masked edges stored densely in mask-bit order; auto-compacts to dense group keyed on `G_eff` if `< 5%` |
| `from op(...)` passing heavy media through | **Zero copy** (for media) | Copies only the 32B blob descriptor |
| `from sql`... JOIN / GROUP BY / ORDER BY`` | **Copies small cols** | Writes new row layout; heavy media remains zero-copy (32B descriptor only) |

---

## 2. Code Tracking (`fn_hash`) & `--keep`

```text
fn_hash = BLAKE3(
  normalized AST of fn,             // ignores comments, formatting, line numbers, file path
  normalized AST of helpers,        // every project function fn transitively reaches
  constants + __init__ args,        // e.g. threshold=0.5, precision="bf16"
  union of third-party pkg versions // across ALL transitively reached files (from lockfile)
)
```

Not included in `fn_hash`: `.py` file path, `.tlane` variable names, `.trun` batching/placement/worker settings.

### Fast Transitive Cache

Cache **per-file local parse summaries** (never final transitive `fn_hash` by op-file `mtime` alone):
- `(path, mtime, size, inode) -> (file_hash, symbol_ast_hashes, outgoing_refs, imported_pkgs)`
- `(lockfile_path, mtime, size) -> pkg_versions`

On plan, `stat()` all reached files (< 2 ms for 1,000 files), re-parse only modified files, and fold the transitive `fn_hash` and package union in memory.

### `--keep` (`fn_keep`) Canonical Root

Before lowering Step 3, resolve each `fn_hash` through `fn_keep` to its **canonical union-find root** `canon_fn(F)`:
- `edge_hash`, `supergroup_done`, `index/<canon_fn>/`, and SQL resolution all use `canon_fn(F)` uniformly across old and newly appended groups `[G1, G2]`.
- Works identically in O(1) for both indexed and unindexed (`< 500 µs/row`) ops, with zero downstream `edge_hash` cascade. Actual `F` is recorded only in call/run provenance.

---

## 3. Storage (On Disk / S3 / R2)

No `tables/<name>/` directories. Everything is stored by hash:

```text
<store_root>/
├── _commits/<seq:012>.cbor            # global-seq conditional-PUT commit log (epoch inside CBOR)
├── groups/<group_hash>.lance          # source rows, 1->N children, or SQL outputs (+ tail: _id key-map)
├── deletions/<hash>.roaring           # spilled deletion bitmaps >4 KiB (<=4 KiB inlined in catalog)
├── edges/<edge_hash>/<group_hash>.lance
│     └── columns: [ out_val_or_blob_desc ] (dense or mask-dense; row_idx only if sparse; failed = 1-bit bitmap)
│     └── file tail: sorted (in_hash -> row_idx) key-map run (for value-indexed ops; 0 extra PUTs)
├── epacks/<round_id>.epack            # write-time co-packed tiny edges (<256 KiB, incl. <4 KiB; 1 PUT/round)
├── masks/<mask_hash>.lance            # composed WHERE filter bitmasks + live_count
├── stats/<supergroup_hash>_<edge_hash>.parquet  # aggregated per-group min/max/null_count (~8 KiB/supergroup)
├── blobs/<hex>/<uuid>.pack            # small/medium media (64 KiB – 4 MiB) + tail: blob_index run
├── blobs/<blob_hash>.blob             # large media (>4 MiB, standalone, never repacked)
├── index/<canon_fn>/                  # L0 = edge tails; L1+ = 2-level-footer shards (64–256 MiB, <=32B inlined)
├── index/_id/<source_id>/             # size-tiered fan-in-8 LSM over source _id tail runs
├── runs/<run_id>.parquet              # run snapshots >4 KiB (<=4 KiB inlined in _catalog)
└── _catalog.sqlite (or Postgres)
```

### What Lives in `_catalog.sqlite` (Strictly O(Supergroups + Projects))

- `supergroup_done(supergroup_hash, edge_hash, mask_hash, del_seq_or_0 -> done_bits[32], canon_fn)` — O(1) supergroup & per-group skip (0 S3 GETs/PUTs; `edge_hash` built from `canon_fn(F)` prevents same-op collisions across distinct input columns; `canon_fn` indexed for `drop_cache`; ~5 MiB even for 50B embeddings × 10 ops)
- `supergroup_epacks(supergroup_hash, edge_hash -> epack_ref)` — locates co-packed `< 256 KiB` edges at supergroup granularity
- `key_map_runs(map_id, level, run_ref)` — durable LSM manifests for `blob_index`, `index/<canon_fn>/`, and `index/_id/<source_id>/`
- `pack_redirect(old_pack_id -> new_pack_id)` — preserves GC liveness across `.pack` repacking
- `fn_keep(new_fn_hash -> old_fn_hash)` and `fn_index_mode(canon_fn -> group_only | value_indexed)`
- `sources(source_id, seq, group_hash, del_seq, del_bitmap_or_ref)` — append-only source groups + inline (`<= 4 KiB`) or spilled deletion bitmaps
- `runs(run_id, project, snapshot_blob_or_path, pinned)` — `<= 4 KiB` snapshots inlined (0 PUT/RTT)
- `external_pins(owner_project, supergroup_or_run_ref, held_by_project)` — coarse run/supergroup pins (replaced atomically on commit)
- `tombstones(container_ref, tombstoned_at)` — 2-step fenced GC state
- `last_commit_seq`, `epoch`, active leases, and coordinator store lock

Removed from catalog: `tables`, `table_versions`, `recipes`, `derivation_key` aliases, per-table `coverage`, per-row `project_owned`, mutable `manifests/*.parquet`.

### Durable Commit Log & Split-Brain Fencing

Before committing each SQLite transaction, the coordinator writes `_commits/<seq:012>.cbor` via conditional `PUT` (`If-None-Match`), with `epoch` inside the CBOR payload (never in the object key). On takeover, a new coordinator replays to `max_seq` and writes `EpochFence { epoch }` at `max_seq + 1` via `If-None-Match` before serving; any `PreconditionFailed` forces immediate step-down. Never inline live edge data inside `_commits/` so old commit logs can be truncated right after 60s SQLite snapshots.

---

## 4. Access (Run + SQL Read)

### A. Execution Path (`fg run pipeline.trun::target`)

```text
For each (supergroup S, edge_hash E [using canon_fn F], mask_hash M):

  1. Single catalog query: supergroup_done(S, E, M, del_seq_or_0) -> done_bits[32]
     ├── bit i == 1  ──► skip group G_i in O(1) (0 GETs, 0 PUTs)
     └── bit i == 0  ──► read input group G_i (1 RTT; grant carries 2-level index root blocks)
                         compute in_hash via BLAKE3 SIMD
                         if F is value-indexed and index/<F>/ is non-empty:
                           probe index/<F>/ (0 RTT warm; +1 RTT cold)
                           ├── L1+ HIT (<= 32 B) ──► inline scalar or 32B blob_desc (0 extra GETs)
                           ├── L0 / >32 B HIT    ──► range GET from edge file (NoSuchKey -> miss)
                           └── MISS              ──► batch to worker -> compute -> write blobs/ if >64 KiB
                         write dense edge (co-packed into .epack if <256 KiB; tail run if indexed)
                         commit: validate any reused blob_hash/pack_id is non-tombstoned & pin ->
                                 conditional PUT _commits/<seq>.cbor -> SQLite tx (set done_bits[i] if 0 failures)
```

### B. SQL Read Path (`fg sql pipeline.trun "SELECT text, mos FROM clips WHERE mos > 4"`)

SQL resolves names directly from `.trun` / `.tlane` imports (Option A):

```text
1. Parse pipeline.trun -> resolve `clips` -> { supergroups: [S1, ...], text: edge_text, mos: edge_mos }
2. Projection pushdown: read ONLY `text` and `mos`
3. Supergroup stats pruning: read stats/<S_j>_<edge_mos>.parquet (~8 KiB/supergroup = 100 GETs for 25K groups)
   -> skip any group with max(mos) <= 4
4. For each surviving group G_i (parallel):
     read edge_text and edge_mos (or single range GET if co-packed in .epack)
     apply composed mask + deletion bitmap (skipping deleted offsets in RAM at ~1 ns/row)
     zip aligned columns by row/mask offset -> stream Arrow batches via DataFusion
```

When `del_bitmap` or a `WHERE` mask is active, never answer `COUNT(*)`/`MIN`/`MAX` from raw Lance headers (compute `COUNT(*)` as `popcount(mask & ~del_bitmap)` in RAM). Historical queries (`FOR VERSION AS OF 'run-1'`) load the resolved edge list from `runs['run-1']`.

---

## 5. Parsing, Lowering & Mutable Root Inputs

```text
pipeline.trun
  ├── import ./pipeline.tlane   ──► pure graph (let, op, type, sql)
  ├── vars   ./dev.tvar         ──► sources (inline / jsonl / zero-copy parquet / from_store)
  └── tune / worker / run       ──► placement & batching (NEVER hashed)
```

4-step lowering (no global `let` registry):
1. Resolve local/imported names (`clips.text` → `transcribe(raw_audio.audio)`).
2. Compute `fn_hash` from cached per-file parse summaries + `stat()` on reached files & lockfile, then resolve `canon_fn(F)` via `fn_keep`.
3. Compute `edge_hash` bottom-up using `canon_fn(F)` (`1→1` multi-input `fn(a, b)` statically verified to share one root group lineage `G`).
4. Batch all `supergroup_done` lookups into 1 catalog query and emit `Plan` + `RunSnapshot`.

### Mutable Root Inputs (`from_store` in `.tvar`)

Derived data is identified by `H(inputs, canon_fn)` and needs no name. A mutable root input (`fg append` / `fg upsert` / `fg delete`) changes in place and has no upstream `fn`, so it binds one fixed pointer name in `.tvar`:

```tlane
// inputs.tlane (schema only)
let cases = { _id: str, text: str, language: str }
```

```tvar
// dev.tvar  -> read-only file
cases = from_jsonl("./dev_cases.jsonl")

// prod.tvar -> mutable store-managed source
cases = from_store("cases")
```

Running `fg append pipeline.trun::cases new_rows.jsonl` validates the schema, confirms `from_store("cases")` (refuses derived/read-only targets), writes `groups/<G_new>.lance` (with `_id -> row_idx` tail run), and appends `(source_id, seq, G_new, del_seq=0, empty_del)` via `_commits/` + SQLite.

---

## 6. Project Ownership & 2-Phase Fenced Smart GC

Each project owns the containers its graph produces; **every** commit that references an existing container or blob validates it is non-tombstoned and pins it at run/supergroup granularity.

### Phase 1 — Fenced Safe Sweep (Guardrails First)

1. **Compute `live_global`:** streaming merge over all projects' active/pinned `runs/*.parquet` + `external_pins`, following `pack_redirect(old_pack -> new_pack)` for repacked blob packs.
2. **Retention & safety:** sweep only unreferenced containers older than `--older-than 7d` (default), respecting `fg pin`, active leases, `--dry-run`, and `--budget <duration>` / `--max-bytes`.
3. **2-step fencing (no TOCTOU race):**
   - **Step 1a:** atomically mark dead containers `tombstoned_at = now` in `_commits/` + catalog (hiding them from new plans and rejecting any commit trying to reuse a tombstoned `blob_hash`/`pack_id`).
   - **Step 1b:** issue batched S3 `DeleteObjects` only after all leases started before `tombstoned_at` complete.
4. **Orphan & LSM cleanup:** treat `NoSuchKey` on `index/<canon_fn>/` probes as a cache miss; drop tombstoned file IDs during background LSM compaction; sweep uncommitted crashed-worker uploads via S3 prefix scan for objects older than max lease TTL + retention.

### Phase 2 — Layout Optimization (Compaction on Live Data)

- **Size-tiered group & delta compaction (fenced):** never schedule on a group with an open write lease; CAS-check `del_seq` inside the compaction commit tx (abort/retry on concurrent `fg delete`). Merges fan-in 8 tiny groups (O(N log N) write amp) or groups with `> 10%` deleted rows into `G_clean`, carrying `__fg_h` row stamps, folding dense edges, k-way merging sorted tail key-maps (remapping `old_row -> new_row` via live-bit prefix sums), and atomically updating `supergroup_done`, `masks/`, `child_end_offsets`, and `stats/` in **1 commit tx** (**0 upstream reads, 0 recomputation**).
- **Sparse `.epack` & `.pack` repacking:** rewrites `.epack` or small-blob `.pack` files only when `> 50%` dead bytes; atomically updates `blob_index` + `pack_redirect(old -> new)` and defers physical `DELETE` of the old `.pack` past max reader lease TTL.
- **LSM compaction:** merges L0 edge tails into `index/<canon_fn>/` (materializing `<= 32 B` `inline_val` at L1+ and range-splitting into 64–256 MiB shards with 2-level index footers) and merges `_id` tails into `index/_id/<source_id>/` (fan-in 8).

---

## 7. SQL Operations & Optimization Tiers

Disallowed in `.tlane` views (`fg-lane` / `fg-store::classify`): `UNION`/`UNION ALL` (use `[...a, ...b]`), `UNNEST`/`LATERAL` in strict mode (use `1→N`), `RECURSIVE` CTEs (use `loop`).

Logical group token for row-set-sensitive ops: **`G_eff = (group_hash, del_seq)`** (ensures deletes/upserts never produce false hits).

| Tier | SQL Operation | Group Key / Stability | Execution & Optimization |
|---|---|---|---|
| **1. Zero-Copy** | `SELECT a, b` (projection / rename) | `G` (100% preserved) | Metadata only (0 bytes written) |
| | `WHERE pred` (no subquery) | `H(G, parent_mask, pred)` (dense `< 5%` keys on `G_eff`) | Composed bitmask + `live_count`; masked edges stored densely in mask-bit order; auto-compacts to dense group if `< 5%` |
| | `ORDER BY` (no `LIMIT`, terminal or order-insensitive consumer) | `G` (100% preserved) | Applied lazily at read time; promoted to Tier 4 (materialized sorted groups) when consumed by order-sensitive ops (`stream`, `count=N`, `WINDOW`, `LIMIT`) |
| **2. Per-Group** | `SELECT expr(a, b)` (scalar) | `G` (100% preserved) | Treated like a `1→1` op: edge `(G, sql_expr)` |
| | Equi `INNER` / `LEFT JOIN` (small right `|G_R| ≤ 16`) | `G_eff` (1 output group per `G_left`, matching `classify.rs::RowLocal`) | Right unchanged → O(1) hit per `G_left`. For `LEFT JOIN` right edits, Bloom-check both newly deleted (`new_del \ old_del`) and newly inserted right keys to skip non-matching left groups |
| **3. Incremental / Partitioned** | Equi `INNER` / `LEFT JOIN` (large right `|G_R| > 16` or multi-way) | `O(|G_L|)` or `O(P)` buckets | Probe right side's O3 spill run (or declared `index=`) or hash-partition into `P` buckets (never quadratic `|G_L| × |G_R|`) |
| | `GROUP BY` (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`) + `HAVING` | `G_eff` + `P` hash buckets (`hash(k) mod P`) | 2-stage partial agg per `G_i` + persisted `P`-bucket Stage-2 state; apply `-1` Z-set deltas emitted at upsert/delete time (recomputing `G_i` on `MIN`/`MAX` extreme delete, `NaN`/`±Inf` delete via `non_finite_count`, or float drift) |
| | `DISTINCT`, `COUNT DISTINCT` | `G_eff` + `P` hash buckets | 2-stage local pre-dedup per `G_i`, merged into `P` hash-partitioned buckets |
| | `GROUP BY` (`ARRAY_AGG`, `MEDIAN`), `WINDOW (PARTITION BY k)` | `P` buckets / O3 spill | O3 node-local spill runs (or declared `index=`), never copying 50B raw rows; fall back to global DataFusion on skewed hot keys; early cutoff on output hash |
| **4. Global** | `CROSS JOIN`, `ORDER BY ... LIMIT N`, `FULL OUTER JOIN`, `WHERE IN (SELECT ...)`, `WINDOW ()` | `H(all_G_eff, sql)` | DataFusion over columnar groups; downstream Python ops still hit per-value via `index/<canon_fn>/` |

Cross-cutting: **column-level dependency pruning (`scan_cols`)** hashes only the column edges SQL actually reads; **filter pushdown** eliminates non-matching groups before `GROUP BY` / `JOIN`.

---

## 8. 50B-Row Scale, Latency & Type Optimizations

### Byte-Bounded Groups + Supergroups

- Target **64–128 MiB** uncompressed per group, capped at **2M rows** (min **4K rows**): scalars/blob descriptors hit 2M rows (~25K groups = ~100 supergroups at 50B rows); 3 KB embeddings hit ~32K rows (~1.56M groups = ~6,104 supergroups at 50B rows).
- **Supergroup stats (`stats/<S>_<edge>.parquet`):** aggregates per-group `[min, max, null_count, row_count]` (~8 KiB/supergroup), cutting 50B-row zone-map pruning from 25,000 S3 footer GETs down to **100 GETs**.

### Zero-Overhead Dense Edges & Write-Time `.epack`s

- **Dense edges:** omit `row_idx`; `failed`/nulls = 1-bit Arrow bitmap; L0 edge tails store sorted `(in_hash -> row_idx)` only for value-indexed ops (0 extra PUTs; unindexed ops omit `in_hash` completely).
- **Write-time `.epack`s:** tiny edges (`< 256 KiB`, including `< 4 KiB`) written in a round co-pack into one immutable `.epack` (1 PUT/round), addressed at supergroup granularity via `supergroup_epacks`.

### Type-Specific Physical Layouts

| Data Type | Physical Layout at 50B Rows |
|---|---|
| `bool`, `enum`, low-card `str` | Bit-packed (`bool` = 6 GB) and dictionary + RLE (`1–2 B/row`) |
| Scalars (`int`, `float`) | Delta / bit-pack / Zstd in Lance columnar pages + supergroup zone maps |
| Strings (`str`) | Arrow `Utf8View` (≤ 12 B inline) + Zstd blocks + dictionary |
| Flat structs (`type Score { a, b }`) | Shredded sub-columns (`score.a`, `score.b`) |
| Fixed-size vectors / embeddings (1–16 KiB) | Inline columnar `FixedSizeList` (zero blob-index overhead, SIMD/GPU-direct) |
| Heavy variable media (`64 KiB – 4 MiB` / `> 4 MiB`) | `blobs/*.pack` / standalone `blobs/<hash>.blob`; 32B `(blob_hash, hint_pack, off, len)` descriptor in column |

### Automatic Cost-Based Indexing (Zero User Config, Bounded RAM)

- Latched per `canon_fn` in `_catalog` with hysteresis, measured only on steady-state batches (`rows_in >= 64` or `worker_s >= 10 ms`, excluding IPC overhead).
- Defaults: **`>= 500 µs/row`** on S3/R2 (**`>= 50 µs/row`** local) enables value indexing; optional explicit override (`cache = "value" | "group"`).
- **2-level index footers:** L1+ shards target 64–256 MiB (no 256-shard cap) with a ~64 KiB root fence block carried in grants so coordinator RAM stays bounded even on 2.4 TB indexes.

### Inline Deletion Vectors + `G_delta` (O(1) Edits Over 1M–50B Rows)

Updating 1 row or 1,000 random rows inside a 1M-row group `G1` never rewrites `G1`:
1. Batch `_id` lookup in `index/_id/<source_id>/` (fan-in-8 LSM) finds the offsets.
2. Attach an inline Roaring deletion bitmap to `G1` in `sources` (spilling to `deletions/<hash>.roaring` above `4 KiB`, logging only offset deltas in `_commits/`), bump `del_seq`, and write all new rows into one `G_delta.lance` (1 PUT).
3. `G1` still hits `done_bits` in O(1) for `1→1` ops; only `G_delta` computes. Deleted rows' old values are emitted as `-1` Z-set deltas for live views and aggregates.

---

## 9. Mapping to Fieldgraph Rust Crates

| Crate | Change |
|---|---|
| `fg-lane` | Keeps `.tlane`/`.trun`/`.tvar` parser & strict type checker; lowers to `edge_hash`es via `canon_fn(F)` and verifies single-root lineage for multi-input `1→1` |
| `fg-link` & `fg-node` workers | Unchanged (Arrow IPC, memfd, CUDA IPC, OOM batch splitting, live Z-set / chain drivers) |
| `fg-store` | Reuses Lance, blob packs, tail key-map LSM, and DataFusion; swaps table/cell-run layout for `groups/`, `edges/`, `.epack`, `masks/`, `stats/`, `_commits/`, and `deletions/` |
| `fg-coordinator` & `fg-logic` | Smaller: drops table recipes, per-table coverage, `derivation_key` aliasing, and `RecipeConflict`; keeps leases, multi-edge commits, `_commits/<seq>.cbor` log, 32B `supergroup_done`, and 2-phase fenced GC |
