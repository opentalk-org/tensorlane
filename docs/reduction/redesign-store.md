# Store + core redesign (proposal, 2026-11-30, read-only)

Basis: non-test lines. Today `store/src` + `core/src` = **28,269 nt** (30,900 with tests), per `next/reduction/store-core.md`.
Proposed: **~12.9k nt, including ~550 lines of unbuilt required features** (lease 150, catalog snapshots 250, `read_blob_range` ~150).
That is ~12.35k for today's feature set. The 11k target is not reached by this design; §9 lists the further cuts and their cost.
Owner decisions applied: no external tables, owner+token access (no `shares`/`fg share`), plain-file LRU disk cache, SQLite and Postgres kept, no old stores.
Every file below is ≤400 lines. Request counts are sequential round trips at 150 ms.

## 1. Cells stored once; the op cache becomes an index (biggest idea)

**Today a computed cell is written twice.** The node writes:
- a cell file attached to the table fragment with `pos, value, __fg_key_c, __fg_recipe_c` (`node/execution/row.rs:~520`);
- a second row with the same `value` (plus `__fg_table`, `__fg_column`, `_id`, `_job`, `__fg_index`) into `cache/<op>.lance` (`OpCache::entries`, `cache/store.rs:739`, `publish.rs:380`).

The second copy needs its own machinery:
- a Lance dataset per op, with its own commits;
- a `__fg_key_idx` BTree with deltas, `HashFilter`s and an unindexed-tail cache;
- GC that collects the live cell keys of every kept table version into RAM (R2: ≥16 GB at 1B cells), then rewrites cache groups (`gc.rs:1198-1503`, `1792-1815`).

**New design.** The value lives only in the table's cell file, which already carries the 16-byte cell key. The op cache becomes a key map, `cell key → (table id, file uuid, row, n)` (§2), that points into those immutable files.
- **Hit.** The node reads the rows straight from the Lance file with `lance-file`'s `FileReader`, by path. No dataset open is needed, and the footer is in the disk cache. This works for files of old retained versions too.
- **Table independence.** Kept. Keys are per-row bases with no table identity, so any table's file can satisfy a hit through a slice or view.
- **Liveness.** It follows the files for free. A cache entry lives exactly as long as some retained version holds its file, which is today's GC rule ("cell live in a kept table version"). It now holds by construction instead of by a row scan.
- **Compaction.** It already reads the `__fg_key_c` columns of the fragments it rewrites, so it emits key-map runs for the new files. Entries that point at dead files are dropped at the next run merge. If a file is already gone at lookup, the lookup counts as a miss.
- **1→N.** Uses multi-valued entries `(file, first row, n)`, one per contiguous child run. `probe_all` is covered.
- **`keep=` and `drop cache:<op>`.** `keep=` reads the kept key's map. `drop cache:<op>` deletes that map's runs; the cells stay in the tables.
- **SQL and `p.get` reads.** Unchanged: they read the table's cell files exactly as today, so there is no extra take per computed column.
- **Who writes runs.** Every writer of a final cell file emits its run in parallel with that PUT: the node; the coordinator's P9 partial merge (`merge_partial_cells` writes a new file via `write_cells`, `publish.rs:3616`); compaction; and hit-copies into a new table, so a copied cell's entry lives as long as the copy. P6 positional addressing removes the P9 case but is not a prerequisite.
- **Hit read by path.** `lance-file` 13 `FileReader::try_open` reads the file's own footer schema, so cell files without field ids (R13) open without the dataset; verify in the first spike.

| Removed or replaced | nt lines |
|---|---:|
| `cache/store.rs` (cache datasets, unindexed tail, `HashFilterCache`, deltas, warmup) | ~1,200 |
| `gc_cache`, `rewrite_cache_group`, `cell_keys_of_fragments`, `live_cells` | ~550 |
| Cache-dataset commits in `commit.rs` (Append on `cache:` tables, cache recasts) | ~150 |

Gains: cell upload bytes halved (one value copy plus ~44 B/cell of key and payload in the map); one fewer manifest PUT per commit cycle per op; R2 disappears.

Risks: a cell whose recipe changed under an unchanged op key stays reachable only while the old version's file is retained, as today. Map footprint at 1B cells is ~40 B/cell vs ~100+ B/cell plus the value today.

## 2. One key-map mechanism for `_id`, cell keys, blob hashes and `index=`

**Today there are three variants of "sorted key → small payload with append deltas":**

| Key | Index | Filter | Extra |
|---|---|---|---|
| `__fg_id_idx` | Lance BTree | `IdFilter` | `IdPages` |
| `__fg_key_idx` | Lance BTree | `HashFilter` | tail cache |
| `blobs.lance` `hash_idx` | Lance BTree | `HashFilter` | `UnindexedFragCache` |

Add the Lance index commits per delta, the ≤2M-row merge cap that works around Lance's non-spillable BTree sort (R7), and `KeySet` for GC.

**New design: `KeyMap`.** It is an LSM of immutable sorted runs in our own small format:
- **Records.** Fixed width: a 16-byte key plus an 8–28-byte payload, in 16 KiB pages.
- **Footer.** Fence keys (first key per page), a blocked Bloom filter (the one generic Bloom, D4) and the count.

- **Writes.** A node writes a tiny run next to every cell file or pack, as a parallel PUT. A blob pack carries its run as its own tail range, so it costs zero extra PUTs.
- **Registration.** A run is a catalog row `(map, object, range, level, rows)`. It is registered in the same catalog transaction as the commit, at no network cost. Leases ship run lists as `CacheHead` does today.
- **Merge.** A streaming k-way merge of sorted runs, size-tiered with fan-in 8 and the tail capped at 64 runs, matching today's `MAX_UNINDEXED_FRAGS`. Memory is O(runs × page), so the 2M-row cap and R7 disappear at 1B rows.
- **Merge output.** One PUT, then a catalog swap. Old runs go to GC after the grace window.
- **Probe.** Each Bloom filter is a pinned plain file in the disk cache and is queried with `pread`. Pages of the surviving runs are fetched in parallel, so a probe costs 1 RTT, or 0 when pinned.
- **Dead files.** Entries that point at dead files or packs are filtered with the in-memory live-file set (O(files)) and purged at merge.

- **Table `_id`:** payload `(file, row)`. It serves publish dedup (pinned like `IdPages` today) and updates/deletes; a hit is checked against the fragment's deletion vector (Lance session cache), so a deleted row never blocks a re-append.
- **Cell cache:** see §1.
- **Blobs:** payload `(pack, off, len)`. The whole `blobs.lance` dataset disappears.
- **`index=` columns:**
  - The key is 8 bytes of order-preserving prefix plus 8 bytes of hash. That gives equality, `IN` and range on numbers and timestamps, and prefix ranges on strings.
  - The SQL provider pushes `=`, `IN` and ranges down to the map, takes the rows, and DataFusion re-applies the exact filter.
  - Lance zone maps stay, created with stock `CreateIndexBuilder`.

| Replaces | nt |
|---|---:|
| `tables/indexes.rs` | 818 |
| `disk.rs` `IdPages` | ~200 |
| index part of `blobs.rs` (`known`, `locate` probes, filters, tail) | ~500 |
| `cache/probe.rs` | 16 |
| `cache/keyset.rs` | 150 |

New files: `keymap/run.rs` 350, `keymap/set.rs` 380.

Risks: the Bloom is ~1.25 GB on disk per map at 1B keys (`FG_DISK_CACHE` must exceed it for 0–1 RTT probes); a 128-bit hash stands in for `_id` (collision ~10⁻²¹ at 1B); string ranges beyond the 8-byte prefix scan candidate pages.

## 3. GC as mark/sweep over manifests and the catalog

Today `gc.rs` has 1,841 nt. It walks live files, LISTs whole prefixes (R3), scans blob columns of every live version for pack liveness, and holds cell keys (R2).

**Mark** needs no row reads. (1) The catalog gives the versions to keep: latest, pinned jobs, retention window, running inputs, cursors and leases. It uses one `jobs.outputs` shape, which fixes D7. (2) Reading those manifests (from the disk cache) gives the live data, deletion, index, run and sidecar files. (3) Live packs are the union of a new catalog `file_packs(table, file, packs)` row per committed file of every dataset (user and `system/*.lance`), plus the packs of hashes held in catalog columns (`calls.result_blob`, `jobs.bundle`), resolved through the key map. The node already knows which packs a file's blob values resolved to and sends them with the `FileRef`.

**Sweep.** Targeted GC (table, version, job) diffs removed vs kept manifests, with no LIST. The hourly background pass also LISTs once for orphans (uploads never committed). Every delete requires an unmarked object with `last_modified` older than the grace window, which replaces `UNCOMMITTED_GRACE` and `live.idle` and keeps R4's protection.

**Blob race.** A writer may resolve a hash through `known()` just before its pack is collected. Two phases close this: purge the dead pack's key-map entries, then re-mark and delete only after the grace window; a writer that resolved earlier has committed a file referencing the pack by then, so the re-mark keeps it.

**Partial packs** (architecture §5 keeps the rewrite). A pack whose `file_packs` referrers are few and old is rewritten: scan only those files' blob columns for the pack's hashes (O(referencing files), not O(rows)), PUT the live blobs as a new pack with its run, and drop the old pack through the two phases above. Cost +130 in `gc/sweep.rs`.

Files: `gc/mark.rs` 300, `gc/sweep.rs` 330, `gc/drop.rs` 300 (drop and forget plans for tables, caches and jobs, unchanged semantics) = 930.

## 4. Catalog: about 14 tables, typed rows, auth inside

**Today:** 30 tables, 105 bespoke functions (`catalog/db.rs` 1,884 nt), Any-driver decode helpers, and auth tokens plus store credentials in JSON files outside SQLite. Because of those files, snapshots miss them (R11).

**Table merges:** `jobs` absorbs `collected`, `limited`, `job_code`, `job_graphs`; `tables` absorbs `drops`, `disk_cached`, `table_docs`, `locations` and gains `owner`; `recipes` absorbs `codes`, `identities`, `kept`; `ops` absorbs `declared`; `shares` is deleted. New tables: `tokens` (grants, cert bindings, node policies), `credentials` (sealed store options), `runs` (§2) and `file_packs` (§3).

- **Row types.** Each table is a `#[derive(FromRow, Serialize)]` struct plus a `table!` macro that generates `CREATE`, insert, upsert, delete-by-key and select-by-prefix for both backends.
- **Hand-written queries.** Only the non-trivial ones stay: needed jobs, running inputs and cursors, writers, partitions.
- **Snapshots** (unbuilt, SQLite only): `sqlite3_backup_step` in 64-page steps via `lock_handle()`, zstd, conditional `head.json`. Auth lives in the catalog now, so the snapshot covers it. Postgres relies on its own backups.

| New file | nt |
|---|---:|
| `catalog/db.rs` (pool, backends, read barrier, counters) | 350 |
| `catalog/rows.rs` | 380 |
| `catalog/queries.rs` | 300 |
| `catalog/snapshot.rs` | 250 |
| `auth.rs` (tokens, grants, owner checks, policy) | 350 |
| `stores.rs` (sealed credentials, STS) | 150 |

Replaces `catalog/*` 2,151, `auth/*` 936, and part of `credentials.rs`.

## 5. SQL on DataFusion extension points; system tables as one generic provider

- **Names.** One lazy `CatalogProvider`/`SchemaProvider` resolves:
  - bare names against the current project;
  - `project.t` and `org.project.t`, with the owner/token check in the provider;
  - `fg.*`;
  - versioned names.

  This replaces the 35 `register_*` sites per query in `engine.rs`. Nodes keep catalog-free heads through `CatalogView`.
- **Versions.** sqlparser 0.62 cannot parse `FOR VERSION AS OF` (`rewrite.rs:78`). A ~60-line token pass rewrites `t FOR VERSION AS OF x` into a quoted name, `"t@x"`, which the lazy provider resolves.
- **Params.** Bound through DataFusion placeholders and `with_param_values`, which replaces AST literal substitution.
- **Recipe masking.** Moves into the table provider's scan. It projects NULL for cells whose `__fg_recipe_c` does not match the overlay, keeping field metadata. This removes the `__fg_current` UDF and its rewrite.
- **Functions.** `map_concat` stays; DataFusion 54 already ships `map_keys`. `datafusion-functions-json` replaces `json.rs`. That adds a dependency (R15); without it the JSON code stays at ~250 lines.
- **External tables** (`external.rs`, 1,009 nt) are deleted (owner decision).
- **System tables.**
  - One generic provider maps a raw catalog table to Arrow by declared column type. It streams pages with keyset pagination, fixing "catalog scans load whole result sets", and pushes `project = ?` down.
  - `fg.jobs`, `fg.ops`, `fg.recipes`, `fg.versions`, `fg.tables` and `fg.workers` become fixed DataFusion views (SQL text) over those raw tables. JSON columns become lists through the JSON functions, and `current` becomes a window expression.
  - Only `fg.edges` (`graph_flows`, ~220) and the coordinator-memory `fg.nodes` and `fg.projects` (MemTable) stay as Rust.

| New file | nt |
|---|---:|
| `sql/engine.rs` | 380 |
| `sql/names.rs` (lazy providers, access, versions) | 300 |
| `sql/parse.rs` (dialect, version tokens, params) | 150 |
| `sql/classify.rs` | 400 |
| `sql/classify_join.rs` | 50 |
| `sql/provider.rs` (Lance scan, late materialization, mask, key-map pushdown, pending rows) | 300 |
| `sql/functions.rs` | 100 |
| `sql/json.rs` (glue) | 60 |
| `sql/writers.rs` | 100 |
| `system/provider.rs` | 220 |
| `system/views.rs` | 200 |
| `system/edges.rs` | 220 |
| `system/logs.rs` (calls, errors, logs schemas and rows) | 80 |

Replaces `sql/*` (minus `refs.rs`) ~4,180 nt and `system.rs` 1,401.

## 6. I/O layer: plain-file cache, one GET, one upload, one commit handler

- **`disk.rs` 350.** Replaces `BlockCache` plus `Cached`, ~1,240.
  - Plain files: whole small objects, and fixed 4 MiB block files for packs and large objects.
  - An in-memory LRU index rebuilt from a directory scan at start, refcount pins, and priority by pinning (manifests, Blooms, `_id` pages).
  - `Cached` stays a thin Lance `WrappingObjectStore`.
- **`upload.rs` 250.** Replaces the store pipes and both multipart paths (D2, ~450). One node-wide byte window (128 MiB floor), single PUT ≤32 MiB, 16 MiB parts, abort guard.
- **`object.rs` 380.** Replaces `layout.rs`, `credentials.rs` and `sts.rs` (~906): paths, `_fieldgraph.json`, one GET helper (D1), retries, LIST and DELETE, credential provider.
- **`lease.rs` 150, unbuilt.**
  - Takes `_coordinator.lock` with `PutMode::Create`, then renews with `PutMode::Update` every 10 s off the commit path.
  - Publication stops at a local valid-until deadline (R5), so no GET per commit is added.
  - S3 needs `ETagMatch`; R2 `If-Match` must be verified.
- **`session.rs` 220.** Replaces `session.rs` plus `CreateOnlyCommitHandler` (D3, ~500). One `CommitHandler` with a `creating` flag keeps trusted heads and armed writes, so open, create and commit avoid LIST and HEAD (R1).
- **Table directories by stable table id** (`tables/<id>.lance`). Rename becomes catalog-only, and key-map payloads name a table by id.

## 7. Tables, commit, blobs, coverage, core

| Area | Today nt | Proposed files | nt | Main change |
|---|---:|---|---:|---|
| registry, heads, tags, placement | ~700 | `tables/heads.rs` | 380 | id directories, one tag LIST (D6) |
| open by version, manifest delta | 795 | `tables/open.rs` | 300 | one `get_whole` (D1), one `live_rows` (D5) |
| reads | 871 | `tables/read.rs` | 400 | one `unindexed` helper (D8); id takes via key map |
| writes, deletes, edits, literal sync | 1,224 | `tables/write.rs`, `tables/edit.rs` | 350 + 250 | late field ids kept (R13) |
| schema unify and casts | 668 | `tables/schema.rs` | 320 | arrow `cast` plus DataFusion coercion |
| system and internal columns | 246 | `tables/columns.rs` | 150 | |
| compaction | 632 | `tables/compact.rs` | 300 | `_pos`-run groups kept (R6); emits key-map runs |
| stored views as position refs | 605 | `tables/refs.rs` | 380 | `tables/refs` and `sql/refs` merged |
| sizes and sample | 575 | none | 0 | dead since `fg ui` removal; delete `peers.rs:1312-1320` too |
| commit | 1,743 | `commit.rs`, `commit_apply.rs` | 400 + 350 | no cache-dataset or index commits; Lance `Transaction` kept |
| coverage | 396 | `coverage.rs` | 300 | |
| blobs | ~1,220 left after §2 | `blobs/pack.rs`, `blobs/read.rs` | 380 + 300 | packs carry their run; `read_blob_range` with 256 KiB coalescing (unbuilt, ~150) |
| cell keys | 258 | `keys.rs` | 200 | bit-stable |
| core | 1,321 | ids, hash, error, config, partition, seal, update | 700 | `memory.rs` (463) moves to fg-node; 4 time helpers become 1 (D9) |
| lib and misc | ~120 | `lib.rs` | 100 | |

## 8. Totals and requests

| Group | Today nt | Proposed |
|---|---:|---:|
| §1+§2 key map (cache, ids, blob index, keyset) | ~2,880 (plus ~700 of GC and commit counted below) | 730 |
| §3 GC | 1,841 | 930 |
| §4 catalog and auth | 3,087 | 1,780 |
| §5 SQL and system | ~5,580 | 2,560 |
| §6 I/O | ~3,100 | 1,350 |
| §7 tables, commit, blobs, coverage, keys, misc | ~10,050 | 4,860 |
| core | 1,321 | 700 |
| **Total** | **28,269** (rows sum to ~27.9k; the rest is rounding of shared files) | **~12,910** (~12,360 without unbuilt) |

| Path (sequential RTT at 150 ms) | Today | After |
|---|---|---|
| Open input at a known version | 1 GET (0 with lease delta or disk hit) | same |
| Create table | 1 PUT | same |
| Commit cycle | data PUTs overlapped, then 1 conditional manifest PUT; the cache dataset commits separately (+1 manifest PUT per op per cycle) | 1 conditional manifest PUT; run rows ride the catalog transaction |
| 1→1 flush on node | 2 parallel PUTs (cell file plus cache fragment), value bytes ×2 | 2 parallel PUTs (cell file plus tiny run), value bytes ×1 |
| Cache probe of new rows | filter 0, index page 1 (0 pinned), value take 1 | Bloom 0, run pages 1 (0 pinned), take from cell file 1 (2 with a cold footer; footers of recent cell files are pinned) |
| Cache index delta (background) | scan unindexed fragments, index PUT, manifest PUT | GET tail runs, 1 PUT, catalog swap |
| Blob `known()` | filter 0, else BTree page probe 1–2 | Bloom 0, else 1 |
| Blob upload | pack PUT, `blobs.lance` fragment PUT, commit | 1 pack PUT (run in tail) plus a catalog row |
| Blob range read | 1 GET (0 cached) | same |
| Publish `_id` dedup | 0 (pinned `IdPages`) | 0 (pinned run pages) |
| Job tag | 1 put-if-absent | same |
| SQL over a table, system table | 0–1, 0 | same, 0 (streamed pages) |
| Targeted GC | LIST pages of 1,000 sequentially, plus manifests and DELETEs | manifests (1–2 parallel), DELETE batches; no LIST |
| Pack liveness | scan blob columns of every live version (O(rows)) | catalog `file_packs` (O(files), 0 network) |
| Lease renewal, snapshot | unbuilt | 0 on the commit path |

No path gains a sequential request (R1 holds). The write, probe and GC paths each lose requests or bytes.

## 9. Gap to 11k, with the cost of each cut

| Cut | Saving | Cost |
|---|---:|---|
| Coordinator P6 (cells by base table and `_pos`) | ~−250 in `commit.rs` | coordinator work |
| Stock Lance compaction where fragments are already in `_pos` order (CORE-MODEL §6 `[b,i]` writers), own grouping only for 1→1/1→N tables | ~−200 | R6 if order assumptions break |
| Lance stable row ids for `_id` payloads (no compaction re-emit) | ~−100 | depends on stable-row-id maturity in Lance 13 |

Together these cut ~550, to about 12.36k (11.8k without unbuilt). Getting below that means cutting the R1 latency paths (`session.rs`, `open.rs`, tags) or unbuilt features, which would break the 150 ms floor or the docs.

## 10. Risks

| # | Risk | Mitigation |
|---|---|---|
| K1 | Own run format is new code at 1B scale | Merge needs no in-memory sort. Fuzz-test merge and probe against a `BTreeMap` model. |
| K2 | Bloom disk footprint (~10 bits/key, ~1.25 GB at 1B keys) on small nodes | Without pins, a probe costs 1 RTT more per run |
| K3 | Hit reads from another table's old file depend on that file being retained | Liveness equals today's rule. A 404 counts as a miss. |
| K4 | Partial-pack rewrite depends on `file_packs` being complete for every blob holder | Mark lists every holder (§3); a missing holder is a data-loss bug, so test each one |
| K5 | Moving masking into the provider must keep `fg.*` field metadata | Same R-bug as `provider.rs` today |
| K6 | `datafusion-functions-json` pins DataFusion versions (R15) | Fallback is +190 lines |
| K7 | sqlx has no backup API | Unsafe `sqlite3_backup_*` through `lock_handle` (R11), or add rusqlite for snapshots only |
| K8 | Estimates are from reading, ±25%, not from writing code | |

Correctness fixes that fall out of the design: R2 (cell keys in RAM), D5 (three `live_rows`), D7 (two `jobs.outputs` parsers).
