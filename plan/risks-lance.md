# Lance, Arrow, DataFusion and object_store risks, settled from source (2026-11-25)

This file settles every open item in the plan that depends on how Lance 13 or object_store
behave. Each answer comes from reading their source. Nothing was run.

## How this was read

Versions come from `Cargo.lock`:

| Crate | Version | Notes |
|---|---|---|
| lance | 13.0.0 | `:3719` |
| lance-table, lance-io, lance-file, lance-index, lance-core | 13.0.0 | |
| datafusion | 54.1.0 | |
| arrow | 58.4.0 | |
| object_store | 0.14.2 | used by lance-io (`Cargo.lock:4099–4135`) and by `fg-store` (`Cargo.toml:38`, `crates/store/Cargo.toml:37`) |
| object_store | 0.13.2 | used only by DataFusion's external-table providers (`Cargo.toml:40`, `crates/store/src/sql/external/mod.rs:100–106`) |

Correction (2026-11-25, second read): an earlier version of this table said fg-store uses
0.13.2. It uses 0.14.2; R20's "fg's own object_store 0.13.2 clients (fg-store, DataFusion)"
applies to DataFusion's external tables only.

Path prefixes used below. All are under `~/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/`.

| Prefix | Directory |
|---|---|
| `L/` | `lance-13.0.0/src/` |
| `LT/` | `lance-table-13.0.0/src/` |
| `LI/` | `lance-index-13.0.0/src/` |
| `LIO/` | `lance-io-13.0.0/src/` |
| `LC/` | `lance-core-13.0.0/src/` |
| `OS/` | `object_store-0.14.2/src/` |
| `FG/` | `~/projects/fieldgraph/` |

Two read-only helper agents read the index code and the object_store / writer code. I re-read
the lines each verdict depends on. Facts I did not re-read myself say "(helper agent: …)". Where
a verdict leans on one of them, it is marked **inferred** or "unverified:".

Where the open items came from:
- `redesign-requests.md` §5 (O1–O8);
- `redesign-step4.md` §4.2, §5, §10;
- `plan/interfaces.md` §5.3 and §8 (Q5–Q7);
- `plan/latency-throughput.md` §5 (F5, F6, F8–F10, F19) and §6 (items 2, 5, 6, 9);
- `plan/usecases-storage.md` U2, U4, U6, U7, UD044, UD066, UD067, UD076;
- `plan/usecases-streaming.md` §14 item 1;
- `plan/usecases-api.md` (no Lance item beyond tags and U5).

## Summary: what changes in the plan

| # | Risk | Verdict | Plan change |
|---|---|---|---|
| R1 | O5: the coordinator answers Lance's "newer manifests" listing from memory | **confirmed**, and already built (`FG/crates/store/src/session.rs:155–345`, `HeadsHandler`) | interfaces §2.3/§5.3: reuse `HeadsHandler`; do not write a new `MemoryCommitHandler` |
| R2 | A commit is "data ∥ txn, then manifest": 2 sequential requests | **partly**: Lance does LIST → txn PUT → manifest PUT in sequence. It is 2 steps only if the handler's `commit()` waits for the data PUTs, otherwise 3 | step4 §4.2, interfaces §5.3: say how the overlap is made |
| R3 | Q6: does a commit do extra I/O (indices, lineage)? | **refuted for the steady state**, with four conditions that each add requests | interfaces §5.3: four rules (file sizes, rows, skip auto-cleanup, no version hint) |
| R4 | O3: 0.65 s before the conflict retry | **settled**: `SlotBackoff` uses 1.1 × the first attempt's time as its unit, with 4 random slots | requests §5 O3 closed |
| R5 | Manifest size at 15k fragments | **derived**: about 330 B per fragment (base + 3 op files), about 5 MB per commit. Lance 13 has no delta manifest | step4 §5, UD067, F19: numbers; the 100 ms rule is met only on ≥ 1 Gbit links |
| R6 | Op files go in with `Merge`; appended fragments need Append then Merge | **refuted**: Merge carries every fragment of the table and conflicts with compaction. `DataReplacement` adds a missing field's file. `Append` takes several files per fragment | step4 §4.1 Kinds, §5 Appended fragments; interfaces §5.3 |
| R7 | Q5: a `DataReplacement` after a deletion file | **confirmed allowed** | interfaces §8 Q5 closed |
| R8 | U2 / streaming §14.1: `Delete` and `Append` of one table in one version | **settled (second read)**: one `Update` carries deletes, appends and op files of several field sets, with one post-image per fragment, replaced fields tombstoned and `fields_modified` set | interfaces §5.3, §9.2: one `Update` per table per cycle; LJ016 900 / 620 |
| R9 | Fragment ids and row addresses | **settled**: ids are assigned at commit unless the writer sets them (non-zero). Row address = id << 32 \| offset. fg uses no stable row ids | interfaces §5.3: the coordinator may set ids itself |
| R10 | Tag `create` is one PUT; the handler answers the version lookup | **refuted**: `create` makes an unconditional HEAD of the manifest, then put-if-absent (2 sequential). Opening by tag is HEAD + GET of the tag, then the manifest | requests P4, step4 §4.4, interfaces §5.3: the coordinator PUTs the tag JSON itself |
| R11 | Transaction properties hold the publish records; a restart reads them | **confirmed**: no size limit. They are inlined in the manifest up to 20 MiB and also kept in the txn file. Reading them back costs a manifest read per version | UD076, step4 §4.5: cost per version |
| R12 | F9 / F10: retries and multipart | **partly refuted**: object_store gets 3 retries (not 10). Two more layers wrap it (AIMD 3, reader 3). Parts are 5 MiB with 10 in flight (env only) | latency-throughput F9, F10 |
| R13 | lt §6 item 6: adjacent column reads merged | **partly (second read)**: ranges within 64 KiB merge, up to 16 MiB per request, but only inside one `submit_request`; each column decoder submits its own (R14 section below) | lt §6 item 6: count one request batch per column |
| R14 | Index deltas via `num_indices_to_merge`; one page read per probe | **partly**: the default (`None`) merges and rewrites the last segment. A delta needs `Some(0)`. Every segment is probed. Second read: pages are 512 keys (op caches) or 4,096 (`__fg_id_idx`); a cold lookup is 6 sequential rounds | step4 §5 "Cache probes", F6; interfaces Q17, LJ052, LJ055 |
| R15 | F5 / lt §6 item 5: bloom filter as a per-segment membership filter | **refuted**: one filter per 8,192-row zone, about 16 KB each, all loaded and all tested. A hit returns the zone's rows to recheck | F5: drop the bloom filter; keep BTree |
| R16 | Opening from manifest bytes with no LIST/HEAD | **confirmed with conditions** (`with_serialized_manifest`); the index list still needs one GET. Second read: index hits outside a partial manifest are dropped silently | interfaces Lease, step4 §6 |
| R17 | Compaction beside concurrent Merge/DataReplacement | **settled**: a Rewrite always conflicts with a Merge, and with a DataReplacement only on shared fragments. Second read: remap reads and rewrites every index segment that touches a rewritten fragment, before the commit | step4 §4.2 Compaction, UD066, interfaces §4.2 |
| R18 | U4 / UD044: cleanup requests | **settled**: lists and GETs every tag, lists `_versions/`, reads every manifest in full, lists data dirs, then one DELETE per file | UD044 numbers; gc cost grows with tags and versions |
| R19 | A conditional PUT that succeeded but reported an error is taken as a conflict | **refuted**: Lance reads the target version back and compares transactions. Second read: the caller gets `Ok`; the handler is never told | interfaces §5.3: record the head from the returned manifest |
| R20 | DataFusion-specific risks | **none** in the listed lines; SQL latency is Lance opens (R16) | none |

---

## R1. O5: answering the "newer manifests" listing from memory

**Claim** (`redesign-requests.md` §5 O5, `redesign-step4.md` §4.2, interfaces §5.3:1417). Lance
asks the `CommitHandler` for manifests newer than the read version on every commit attempt. A
coordinator handler can answer from memory and still keep conflict detection.

**Source.**
- `L/io/commit.rs:1654`: every attempt calls `load_and_sort_new_transactions(&dataset)`, unless
  it is a strict overwrite. That calls `load_new_transactions` (`L/dataset.rs:3580`), which
  calls `dataset.commit_handler.list_manifest_locations_since(&base, store, manifest.version)`
  (`L/dataset.rs:3585–3589`).
- The trait method has a default (`LT/io/commit.rs:970–977`). That default lists `_versions/`
  (`:835–875`), or reads the version hint and probes with HEADs on stores whose listing is not
  lexically ordered (`:496–572`).
- With an empty stream, `load_new_transactions` returns the dataset unchanged
  (`L/dataset.rs:3654–3671`, the `latest_rx` error branch). No manifest or transaction is read.
- The other trait methods a handler can answer from memory:
  - `resolve_latest_location` (`LT/io/commit.rs:900`);
  - `resolve_version_location` (`:908`);
  - `version_exists` (`:922`);
  - `list_manifest_locations` (`:954`).
- The trait is `pub` with a "TODO: pub(crate)" comment (`:876–878`). That is a risk for later
  Lance versions only.
- **Conflict detection.** It stays in `commit()`.
  - `ConditionalPutCommitHandler::commit` (`LT/io/commit.rs:1624–1676`) writes the manifest
    with `PutMode::Create` (`:1654`).
  - It maps `AlreadyExists` and `Precondition` to `CommitConflict` (`:1661–1664`).
  - On S3 this is `If-None-Match: *`; on the local filesystem it is a staged write plus a hard
    link (helper agent: `OS/aws/mod.rs:260`, `OS/local.rs:434–435`).
- **Today's code already does this.** `FG/crates/store/src/session.rs:217–345` `HeadsHandler`:
  - `list_manifest_locations_since` returns an empty stream when the held head equals
    `since_version` (`:298–311`);
  - `resolve_latest_location` and `version_exists` answer from the head (`:226–282`);
  - `commit` delegates to `ConditionalPutCommitHandler` and forgets the head on any error
    (`:314–337`), so the retry lists for real;
  - it is switched on by `trust_heads` (`:68–73`).
- **Other ways to get there, and why not.**
  - The external manifest store (`LT/io/commit/external_manifest.rs:963–1011`) writes a
    staging manifest, records it in the external store, then copies it to the final path. That
    is at least 3 sequential requests, so it is worse.
  - `ManifestNamingScheme::V2` (`LT/io/commit.rs:83–90`) only makes the listing cheaper. It does
    not remove it.

**Verdict: confirmed.** The plain-Lance commit order on S3 is:

1. LIST `_versions/` (`L/io/commit.rs:1654`);
2. PUT `_transactions/{read_version}-{uuid}.txn` (`:1687`, `write_transaction_file` `:384–399`);
3. PUT the manifest with put-if-absent (`:1761` → `LT/io/commit.rs:1654`).

That is 3 sequential requests. With `HeadsHandler` trusted, step 1 costs nothing.

On the local filesystem and on S3 Express, step 3 is followed by a sequential PUT of
`_versions/latest_version_hint.json` (`LT/io/commit.rs:1667` → `write_version_hint` `:362–373`;
enabled when the listing is not lexically ordered, `:346–348`; local `LIO/object_store/providers/local.rs:135`):

```rust
// LT/io/commit.rs:1648-1667, ConditionalPutCommitHandler::commit
let res = object_store.inner.put_opts(&path, dummy_data.into(),
        PutOptions { mode: object_store::PutMode::Create, ..Default::default() })
    .await.map_err(|err| match err {
        ObjectStoreError::AlreadyExists { .. } | ObjectStoreError::Precondition { .. } =>
            CommitError::CommitConflict, _ => CommitError::OtherError(err.into()) })?;
write_version_hint(object_store, base_path, manifest.version).await;
```

**Plan change.**
- interfaces §5.3 step 2 and §2.3: keep `HeadsHandler` (rename it if wanted) instead of writing
  `MemoryCommitHandler`. Its `trusted` flag is the coordinator's "every write goes through me"
  (step4 §10 item 2).
- For test mode on the local filesystem, set `LANCE_USE_VERSION_HINT=0` (`LT/io/commit.rs:327–336`
  reads it once through a `OnceLock`, so the `_native` module init sets it before any Lance call;
  `:345–347` turns the hint on for the local filesystem). This removes the hint PUT (interfaces
  §6.7).

## R2. "Data ∥ txn, then manifest": how many sequential steps

**Claim** (requests §3 P2, step4 §4.2, interfaces §5.3). The data files and the txn file go up
in parallel, then the manifest: 2 sequential steps per commit.

**Source.**
- Inside one attempt the txn PUT is awaited before the manifest is built
  (`L/io/commit.rs:1686–1690`, then `:1761`).
- Data files are not Lance's concern. The caller writes them before `CommitBuilder::execute`
  and names them in the transaction.
- Lance never checks that they exist, unless a size or row count is missing (R3).
- The transaction file cannot be skipped from outside:
  - `disable_transaction_file` lives in the crate-private `ManifestWriteConfig`
    (`L/dataset.rs:4119–4126`);
  - its only setter is `#[cfg(test)]` (`:4151–4155`).
- The transaction is also inlined into the manifest when its encoding is ≤ 20 MiB
  (`L/io/commit.rs:401–403`, `:1681`; written by `LT/io/manifest.rs:195–206`).
- Readers prefer the inline copy (`L/dataset.rs:1293–1306`). So the txn file is redundant in
  practice, but it is still written.

**Verdict: partly.** The txn and manifest PUTs are always sequential. "Data ∥ txn" holds only if
the coordinator calls `commit` while its data PUTs are still in flight, and `HeadsHandler::commit`
awaits those PUTs before it delegates the manifest PUT. Lance gives the handler the manifest and
the base path, so a per-table "files durable" future can be awaited there.

The publish must carry `file_size_bytes` and `physical_rows` before the PUT ends. The node knows
both (R3). Done this way:
- data ∥ txn: 1 step;
- manifest: 1 step;
- total 2 sequential, as planned.

If the data PUTs end before `commit` starts, it is 3. That is the case for files the coordinator
writes from inline parts, unless it starts the commit first.

**Plan change.** interfaces §5.3 step 1–2 and step4 §4.2 "Cost": write the rule "the
coordinator starts the Lance commit as soon as the publish arrives. The handler's `commit()`
waits for the table's pending file PUTs before the manifest PUT". This is a short wait inside
one function, not a new mechanism.

## R3. Q6: extra I/O inside a commit

**Claim** (interfaces §8 Q6, §5.3:1419): `commit_transaction` may read index metadata or lineage
on each commit.

**Source.** In order, for one attempt with no newer versions:

1. **`checkout_version(read_version)`**: only if the dataset passed is not at the read version
   (`L/io/commit.rs:1601–1610`). fg passes the dataset at its head
   (`FG/crates/store/src/tables/handle/write.rs:369`, `CommitBuilder::new(Arc::new(ds))`).
   `CommitBuilder::new(uri)` would load the dataset first (`L/dataset/write/commit.rs` execute,
   `builder.load()`), so the coordinator must pass a `Dataset`.
2. **`load_all_indices(read_version)`** (`:1622`). This is a cache lookup keyed by (version,
   store, e_tag) (`L/index.rs:3105–3125`).
   - The commit that made that version inserted it (`record_successful_commit`,
     `L/io/commit.rs:1556–1566`), but only when the list is not empty.
   - An empty list means `index_section` is `None`, and `read_manifest_indexes` returns `vec![]`
     without I/O (`LT/io/manifest.rs:136–158`).
   - After an open from the store, the list is cached only if the index section lies in the
     manifest's last 64 KiB (`L/dataset.rs:818–843`).
   - The section is written **first** in the file (`LT/io/manifest.rs:183–208`), so for a
     manifest over 64 KiB the first commit after an open does one ranged GET.
3. **The listing**: R1.
4. **`TransactionRebase::try_new`**: for Append nothing. For Delete, Update, DataReplacement
   and Merge it calls `initial_fragments_for_rebase`, which reads only when the dataset is not
   at the read version (`L/io/commit/conflict_resolver.rs:2858–2875`).
5. **`load_current_lineage`**: CreateIndex only (`:396–399`).
6. **`finish_*`**: deletion files are read only when another transaction conflicts (`:2264–2290`).
7. **`build_config_for_attempt`**: reads row lineage for any Update whose new fragments lack
   writer-placed lineage, or that has `updated_fragment_offsets`, and for a DataOverlay
   (`L/io/commit.rs:1440–1470`); fg's Updates qualify. The read is
   `load_spilled_row_lineage`, which does no I/O when no fragment has spilled lineage
   (`L/dataset/rowids.rs:142–160`), and fg never spills it, so no request follows (review-5 N6
   corrected the earlier reason, "only with stable row ids"; §8 Q6's count stands).
8. **`prepare_attempt`**: `load_all_indices` again (cached), plus a FRI ledger decode only for
   Merge, DataReplacement or field-rewriting Update **and** a tagged fragment-reuse index
   (`:1480–1514`). That index exists only after compaction with `defer_index_remap`.
9. **`migrate_manifest`** (`:752–770`). If **any** fragment lacks `physical_rows`, or any data
   file lacks `file_size_bytes`, it runs `migrate_fragments`. That reads row counts and sizes
   (HEAD/GET per file, `:897–987`).
10. **`migrate_indices`** (`:1025–1130`). It LISTs an index's directory when `index.files` is
    `None` (`:1117–1124`), which is the case for indices written by old Lance. This happens once:
    the next manifest carries the sizes.
11. **The manifest PUT** (R1). On a conflict or error, `verify_commit_outcome` reads the target
    version back (R19).
12. **`record_successful_commit`** runs `auto_cleanup_hook` unless `skip_auto_cleanup`
    (`:1568–1578`). It cleans only when the table config has `lance.auto_cleanup.interval`
    (`L/dataset/cleanup.rs:1685–1700`). The `WriteParams` default is `auto_cleanup: None`
    (`L/dataset/write.rs:716`). When it runs, it is a full cleanup **on the commit path** (R18).

**Verdict: refuted for the steady state.** A commit at the held head makes only the txn PUT and
the manifest PUT, if four conditions hold:
- (a) every published `DataFile` has `file_size_bytes` and every fragment has `physical_rows`;
- (b) the commit uses `with_skip_auto_cleanup(true)` (`L/dataset/write/commit.rs:230`);
- (c) on the local filesystem `LANCE_USE_VERSION_HINT=0`;
- (d) the head `Dataset` from the previous commit is reused, so its index list is cached.

**Plan change.**
- interfaces §5.3: add (a)–(d) as rules of the group commit.
- The `Head` needs no extra fields. The Lance `Dataset` it keeps already holds the cached index
  list.
- unverified: whether today's store tables carry `lance.auto_cleanup.*` in their config. Python
  `lance.write_dataset` may set it. Rule (b) makes the question moot.

## R4. O3: 0.65 s before the conflict retry's LIST

**Source.**
- On `CommitConflict` the first time, `backoff.with_unit(start.elapsed() × 11 / 10)`
  (`L/io/commit.rs:1840–1846`).
- `SlotBackoff::next_backoff` picks a random slot in `0..2^(attempt+2)` and multiplies by the
  unit (`LC/utils/backoff.rs:128–159`).
- Defaults: 20 retries (`LT/io/commit.rs:1743`), and a 30 s budget (`L/io/commit.rs:88`,
  env `LANCE_COMMIT_RETRY_TIMEOUT_SECS` `:96`).

**Verdict: the mechanism is settled; the slot is a fit.** Derived: the requests before the first
conflict were the LIST, the txn PUT, the manifest PUT and the verify reads (`verify_commit_outcome`,
`L/io/commit.rs:1798`), about 4 × 0.15 s = 0.6 s at 150 ms. So the unit is about 0.66 s and the
sleep is 0, 0.66, 1.32 or 1.98 s. The trace's 0.65 s fits slot 1.

**Plan change.** requests §5 O3: closed. With one commit in flight per table (P2) the
coordinator never conflicts with itself. A foreign writer still pays this backoff.

## R5. Manifest bytes per fragment and per data file; cost at 15k fragments

**Claim** (step4 §5 "Manifest size"; UD067; interfaces Q7; lt §6 item 2 "80 B by the proto,
119 B by G4"; F19 "38 MB manifest").

**Source.**
- Proto: `LT/../protos/fragment_metadata.proto`:
  - `DataFragment` has `id` (field 1), `files` (2), `deletion_file` (3), `physical_rows` (4),
    overlays (11), and row-lineage fields 5/7/9/12–14, used only with stable row ids;
  - `DataFile` has `path` (1), packed `fields` (2), packed `column_indices` (3),
    `file_major_version` (4), `file_minor_version` (5), `file_size_bytes` (6), optional
    `base_id` (7) (`:90–182`).
- Lance's own file names are 50 characters (24 binary + 26 hex) plus `.lance`
  (`L/dataset/fragment/write.rs:47–68`).
- The manifest file layout is [index section][inline transaction][manifest proto][16-byte
  footer] (`LT/io/manifest.rs:176–208`). It is written whole on every commit: in memory, then one
  put-if-absent of the whole buffer, not multipart (`LT/io/commit.rs:1634–1660`).
- **No delta manifest exists in 13.0.0.**
  - `Manifest.fragment_tree` (`table.proto:47–50`) is reserved under `FLAG_FRAGMENT_TREE`.
  - That flag is marked unsupported (`LT/feature_flags.rs:85`, `:288`).
  - The test asserts it can be neither read nor written (`:426–427`).

**Derivation** (proto3 varints). P is the path length; n is the number of fields in a file,
with one column index per field, which is true of v2.x primitive columns.

| Part | Bytes |
|---|---|
| `path` | 2 + P |
| `fields` | 2 + n (field ids < 128; ids ≥ 128 take 2 bytes each, and ids are never reused after a drop) |
| `column_indices` | 2 + n |
| major and minor version | 4 |
| `file_size_bytes` | 5 (a 3–64 MB file needs a 4-byte varint) |
| wrapper inside the fragment | 2 |
| **one data file** | **P + 2n + 17**; with P = 56: **73 + 2n** |
| fragment `id` (< 16,384) | 3 |
| `physical_rows` (65,536 needs 3 varint bytes) | 4 |
| wrapper inside the manifest | 3 |
| **fragment overhead** | **10** |
| deletion file, when present | about 16 |

Example: a base file with n = 5 plus 3 op files with n = 3 each. That is the op column plus its
`__fg_key_*` and `__fg_recipe_*` (step4 §5 "Layout"); n is an assumption until the op-file
schema is fixed.

- per fragment: 10 + 83 + 3 × 79 = **330 B**;
- at 15,259 fragments: **5.0 MB** of fragment list per manifest;
- plus the schema (tens of bytes per field), the index section, and the inline transaction.

The inline transaction:
- an `Append` of one fragment: about 330 B;
- a `DataReplacement` over k fragments: about k × 80 B;
- a `Merge` repeats **every** fragment (R6), so it doubles the manifest to about 10 MB.

**Cost per commit.** Two round trips (txn, manifest), plus 5 MB over the coordinator↔store link,
plus encoding CPU:
- at 20 ms and 1 Gbit/s (125 MB/s): 40 ms + 40 ms = 80 ms;
- at 10 Gbit/s: about 44 ms.

Encoding CPU for 15k fragments: unverified (step 8.7). **Superseded: operations counted and
bytes recomputed with the real schema in "R5 settled" below (348 B per fragment at D = 4).** Lance also clones the fragment list per
build (`LT/transaction/manifest_build.rs:760–774`).

**Verdict: derived.**
- The proto estimate of about 80 B per data file is right for Lance-named files (P = 56, n = 3:
  79 B).
- `fast-rewrite-design.md` G4's 119 B per file is about 50% above the formula for 3-field files.
  It fits files with about 23 fields each.
- F19 and LT034 (`latency-throughput.md:770–776`) take 21 files per fragment at 80–119 B,
  giving 26–38 MB. By the formula, 21 three-field files are 10 + 21 × 79 ≈ 1.67 KB per fragment,
  so **25 MB**.
- The speech job's 16 files per fragment come to about 1.27 KB per fragment, so **19 MB**.
- The 5 MB example above is for 3 ops only. A table's manifest scales with its op count.
- For s4 §5's rule ("≤ 100 ms per commit at 20 ms to the store"): 65,536-row fragments pass on a
  1 Gbit coordinator link only while the fragment list stays under about 7.5 MB. That is
  (100 − 40) ms × 125 MB/s:
  - about 22k fragments with 3 ops;
  - about 5.9k with 15 ops.

  At 10 Gbit the limit is 75 MB.

**Plan change.**
- step4 §5 "Manifest size" and UD067: replace "bytes per entry unverified" with the formula
  above. Step 8.7 then only confirms it, plus the CPU.
- F19's per-table commit rate times 5 MB is still the binding cost: 25 commits/s × 5 MB =
  125 MB/s, a full 1 Gbit link. So F19's rule (commit at once only when someone waits) stands.
- interfaces Lease: about 330 B per leased fragment in `LeaseSpec.inputs`.

## R6. Kinds for op files: Merge, DataReplacement, Append with several files

**Claim** (step4 §4.1 "Kinds", §5 "Appended fragments"; interfaces §5.3). An op file for a
fragment that lacks its fields goes in as `Merge` with `files.push`. A later file for the same
fields goes in as `DataReplacement`. Appended fragments get the base in `Append`, then op files in
a `Merge` (two commits).

**Source.**
- **Merge carries the whole table.**
  - `merge_fragments_valid` refuses a Merge whose fragment list is shorter than the table's, or
    which misses any existing fragment (`LT/transaction/validate.rs:205–262`).
  - The Merge proto holds `repeated DataFragment fragments` (`protos/transaction.proto:153–158`).
  - So every Merge transaction is about as large as the manifest's fragment list, and it is
    inlined into the manifest (R5).
- **Merge conflicts with almost everything.** `check_merge_txn` returns a retryable conflict
  against Update, Append, Delete, Rewrite, Merge, DataReplacement and DataOverlay
  (`L/io/commit/conflict_resolver.rs:1892–1919`). The reverse checks say the same:
  - DataReplacement vs Merge (`:1647–1650`);
  - Rewrite vs Merge (`:1405–1406`).
- **A retryable conflict is not rebased.** `rebase.check_txn(..)?` returns it to the caller
  (`L/io/commit.rs:1659–1662`).
- **DataReplacement adds a missing field's file.**
  - `LT/transaction/manifest_build.rs:1250–1440`.
  - If the fragment's files cover none of the new file's fields, the new file is pushed as is
    ("SPECIAL CASE", `:1346–1351`).
  - If an existing file has exactly the same fields and version, its path and size are swapped
    (`:1330–1339`).
  - If the fields are a subset of what the fragment covers, they are tombstoned in place and the
    new file is appended (`:1360–1418`).
  - The fields must already be in the schema (`new_file.schema(&schema)`, `:1293–1303`).
- **One field set per transaction.** All new files must have the same fields (`:1262–1283`).
- **No row-count check.** Note `// TODO(rmeng): check new file and fragment are the same length`
  (`:1322`). The file must hold `physical_rows` rows, deleted rows included.
- **A warning per build.** It logs `"... not stable yet"` on every build (`:1251–1253`).
- **Append accepts several files per fragment.** For v2 files the only check is "each file has
  at least one field" (`LT/transaction/validate.rs:44–47` → `:137–153`). Append copies the
  fragments as given (`manifest_build.rs:760–774`).

Decisive lines:

```rust
// LT/transaction/validate.rs:209 (merge_fragments_valid)
if new_fragments.len() < original_fragments.len() { return Err(/* "Merge operation reduced fragment count" */) }
// LT/transaction/manifest_build.rs:1346-1351 (DataReplacement)
// SPECIAL CASE: if the column(s) being replaced are not covered by the fragment
// Then it means it's a all-NULL column that is being replaced with real data
if columns_covered.is_disjoint(&replacement_ids) {
    new_frag.files.push(new_file.clone());
```

Adding the fields to the schema is itself a `Merge` over every fragment. That includes
`add_columns(NewColumnTransform::AllNulls)`, which is metadata only but commits
`Operation::Merge { fragments, schema, .. }` (`L/dataset/schema_evolution.rs:360–380`, `:465–469`).

**Verdict: refuted as planned.**
- `Merge` per cycle is wrong. Each one rewrites a manifest-sized transaction (twice the manifest
  bytes). It also makes any compaction planned before it fail (R17).
- `DataReplacement` covers both "fragment lacks the fields" and "replace the file", without a
  schema change.
- `Append` can carry the base file and the op files of a new fragment in one commit.

**Plan change.**
- step4 §4.1 Kinds:
  - new fragments, with any op files already done → `Append`, with several files per fragment;
  - an op's file on an existing fragment → `DataReplacement`, one transaction per op (field set)
    per cycle;
  - `add_columns(AllNulls)` only when the table schema gains an op's fields, once per op
    definition. It is a Merge, so it runs when the op is defined or planned (before the job's
    first wave, or as the first commit of the table at job start), never in the last wave.
- step4 §5 "Appended fragments": one commit, not two.
- step4 §4.2 "at most 3 Lance commits per cycle": a job whose rows are all new stays at **one
  commit per table**. Its base and op files ride in one Append. This covers the speech bench
  N8/N9, so its gate does not move.
- The extra depth applies only when op files land on existing fragments in the same cycle. Then
  the cycle is Delete + Append + one DataReplacement per op with new files, sequential within a
  table: (2 + m) commits for m such ops, unless R8's `Update` carries them all.
- Each extra commit is a txn + manifest pair: 2 cs, which is 0.04 s at 150/170/20 and 0.30 s at
  150 everywhere.
- The coordinator checks the row count of each op file against `physical_rows`, because Lance
  does not.

## R7. Q5: DataReplacement on a fragment with a deletion file

**Source.**
- The build starts from `frag.clone()` of the **current** manifest's fragment, which keeps its
  `deletion_file` (`LT/transaction/manifest_build.rs:1306–1316`).
- On rebase, DataReplacement vs Delete conflicts only when the target fragment was removed
  outright (`L/io/commit/conflict_resolver.rs:1651–1667`). The comment there: "A delete only
  tombstones rows (deletion vector); our positional file stays aligned and the rebase preserves
  the deletion vector".

**Verdict: confirmed allowed**, in the next version and even concurrently. The new file must hold
all physical rows, deleted ones included.

**Plan change.** interfaces §8 Q5: closed. The order Delete, Append, (Merge), DataReplacement in
§5.3 step 2 works.

## R8. U2 / streaming §14 item 1: Delete and Append of one table in one version

**Source.**
- `CommitBuilder::execute_batch` merges only `Append` transactions
  (`L/dataset/write/commit.rs:577–625`).
- `Operation::Update` carries three things (`LT/transaction/operation.rs:163–200`):
  - `removed_fragment_ids`;
  - `updated_fragments`, post-images that replace existing fragments and so can carry a new
    deletion file or added data files;
  - `new_fragments`, which get ids and row ids like an Append (`manifest_build.rs:798–960`).
- This is how `merge_insert` writes a delete plus an insert in one version (operation doc
  `:165–175`).
- Fields in `fields_modified` withdraw those fragments from indices on those fields
  (`manifest_build.rs:929–930`, `prepare_indices`).

**Verdict: partly.** Plain `Delete` + `Append` are two transactions, so two versions in sequence:
+1 txn/manifest pair (2 cs) on the path. One `Update` can express the deletes, the appends and
even the op files on existing fragments in one version.

unverified:
- that an `Update` with empty `fields_modified` and post-images carrying only new deletion files
  and new files behaves exactly like Delete + DataReplacement + Append for readers and indices;
- that it rebases well against compaction (`check_update_txn`,
  `conflict_resolver.rs:583–836`, not read in full).

A use case in step 8.1 settles it: refresh of one parent with deletion plus append, checking SQL
and the cache index. **Superseded: settled by reading, see "R8 settled" in the second-read
section below; no use case is needed.**

**Plan change.** UD023, UD029, US006, US015, US059:
- count the two-commit sequence (+2 cs, +1 r at 150 ms), as their "else" branch already does;
- or adopt `Update` after the use case above.

The second choice also removes R6's (2 + m) depth.

## R9. Fragment id assignment, row addresses, stable row ids

**Source.**
- New fragments with `id == 0` get `max_fragment_id + 1, +2, ...` at build time. A non-zero id
  is kept (`LT/transaction/manifest_build.rs:126–139`, `:692–699`).
- The max is a high-water mark over the whole history (`:688–691`; `update_max_fragment_id`,
  `L/dataset.rs:4271`).
- Duplicates are refused by `check_fragment_ids`, which compares neighbours in the sorted list
  (`L/io/commit.rs:784–795`).
- Row address = `fragment_id << 32 | offset` (`LC/utils/address.rs:37–38`).
- Stable row ids are assigned at commit from `manifest.next_row_id`, and only when the table has
  the flag (`manifest_build.rs:719–748`; `assign_row_ids` `LT/transaction/row_version.rs:332`).
- fg never enables them: no `use_stable_row_ids` in `FG/crates`.

**Verdict: settled.** Row addresses of appended rows are fixed only at commit, unless the
coordinator sets the ids. It may, because it holds the head and is the only writer. Id 0 always
means "assign". A foreign Append between plan and commit would then collide and fail the commit
(not silently).

**Plan change.** interfaces §5.3: the coordinator sets fragment ids (head max + 1...) when the
publish needs addresses before commit. Otherwise nothing in the plan uses row addresses across a
commit; `_pos` and `_id` are fg's own columns.

## R10. Tag create cost and version resolution by tag

**Claim** (requests P4, step4 §4.4, interfaces §5.3:1457). Lance's tag `create` resolves the
version through the commit handler, so with the handler answering it is one PUT, sent in
parallel with the last manifest.

**Source.**
- `Tags::create` (`L/dataset/refs.rs:234–251`) calls `build_tag_content_by_ref` (`:323–378`):
  1. `commit_handler.resolve_version_location` (handler: free);
  2. **`self.object_store().exists(&manifest_file.path)`**: a direct HEAD on the store, not
     through the handler (`:357–361`);
  3. `size()`, a HEAD only if the size is unknown (`:363–367`).
- Then `put_ref_if_absent` (`:147–164`), which is `put_if_absent` on `_refs/tags/<tag>.json`
  (`tag_path` `:928–930`).
- `TagContents` is public JSON: `branch`, `version`, `created_at`, `updated_at`,
  `manifest_size`, `metadata` (`:758–771`).
- **Opening by tag** (`L/dataset/builder.rs:747–779`): `refs.tags().get(tag)` is HEAD (`exists`)
  then GET (`:218–232`). Then `load_by_uri` with that version: `resolve_version_location` (HEAD
  unless the handler knows it), then the manifest GET (`:887–925`). The tag's `manifest_size`
  is not used to skip the HEAD.
- `Tags::update` (`:268–296`) is HEAD + GET + PUT.

```rust
// L/dataset/refs.rs:345-361, build_tag_content_by_ref, called by Tags::create
let manifest_file = /* commit_handler.resolve_version_location(..) */;
if !self.object_store().exists(&manifest_file.path).await? {
    return Err(Error::VersionNotFound { .. });
}
```

**Verdict: refuted.**
- Lance's `create` is 2 sequential requests (HEAD, then PUT), and the HEAD fails until the
  manifest exists. So it cannot run in parallel with the manifest PUT.
- An open by tag is 3–4 sequential requests: HEAD tag, GET tag, [HEAD manifest], GET manifest.

**Fix.** The coordinator writes the tag file itself: one `put_opts(PutMode::Create)` of
`serde_json::to_vec_pretty(&TagContents{ version, manifest_size, .. })` to
`<table>/_refs/tags/<job>.json`. Lance readers (`Tags::get`, `checkout_version(tag)`) read it like
any tag.

- To keep it parallel with the manifest PUT, `manifest_size` must be known before the PUT. It is:
  the handler has the bytes in memory before `put_opts` (`LT/io/commit.rs:1634–1646`).
- If the manifest PUT fails, the coordinator deletes the tag.
- SQL and gc should resolve job refs from the catalog's (job, table, version), opening by version
  number with a known manifest size: 1 GET (R16). Do not use `checkout_version(tag)`.

**Plan change.**
- requests P4 and §6c: the tag stays 1 PUT, but only through this direct write.
- interfaces §5.3:1457: replace "Lance's tag `create` ... needs no read" with the direct write.
- step4 §4.4 and `engine.rs:773–774` usage: resolve by catalog version, not by tag.

## R11. Transaction properties: limit, place, read-back cost

**Source.**
- `CommitBuilder::with_transaction_properties(HashMap<String,String>)`
  (`L/dataset/write/commit.rs:264–270`).
- Stored as `map<string,string> transaction_properties = 4` in the transaction proto
  (`protos/transaction.proto:37`).
- No size check exists. The txn is inlined in the manifest when ≤ 20 MiB, and always written to
  `_transactions/` (R2).
- Reading a version's transaction:
  - `Dataset::read_transaction` checks the session cache, then the inline section, which needs
    the manifest and then a ranged read at `transaction_section` (`L/dataset.rs:1266–1306`);
  - a manifest load caches the transaction for free only if the section lies in the last 64 KiB
    (`L/dataset.rs:845–863`).
  - The txn section comes **before** the manifest proto (`LT/io/manifest.rs:195–208`). So for a
    manifest over 64 KiB, reading one version's properties costs a manifest GET (tail, plus
    parallel ranges for the rest, `LT/io/manifest.rs:75–100`) and one ranged GET.
- Txn file names are `{read_version}-{uuid}.txn` (`L/io/commit.rs:389`). A LIST of
  `_transactions/` finds them by read version. A file whose attempt lost (crash before cleanup)
  looks the same as a committed one; only the manifest's `transaction_file` tells them apart.

**Verdict: confirmed, with cost.** There is no limit that matters. Properties cost nothing on the
commit beyond their bytes, which are written twice (txn file and inline).

A restart reads, per table:
- 1 LIST (or nothing, if the head comes from a catalog record);
- then for each version read back: the manifest (about 5 MB at 15k fragments, R5) plus 1 ranged
  GET, in parallel across versions.

**Plan change.** UD076 and step4 §4.5 "Coordinator restart":
- read back only the versions after the catalog's last recorded version per table, not "recent"
  ones;
- the cost is 2 sequential cs plus manifest bytes × versions;
- keep the properties small: (job, generation, node, table, seq) and the ranges.

U6 is closed: the depth is the catalog's last recorded version.

## R12. Writer multipart, retries and backoff (F8, F9, F10, lt §6 item 9)

**Source** (verified lines; the helper agent's other findings are marked).

- **Object writer.**
  - Part size starts at 5 MiB (`LIO/object_writer.rs:28`). It is set by env
    `LANCE_INITIAL_UPLOAD_SIZE`, read once per process and clamped to 5 MiB–5 GiB (`:45–74`).
  - It grows by 5 MiB every 100 parts (`:305–312`), or stays constant on R2
    (`LIO/object_store/providers/aws.rs:74–77`).
  - Up to `LANCE_UPLOAD_CONCURRENCY` parts are in flight, default 10 (`:30–38`), env only (TODO
    comment at `:490`).
  - A file smaller than one part is a single PUT (`:470–488`, `:569–574`, helper agent).
- **object_store retry, as Lance builds it.** `RetryConfig { max_retries: client_max_retries(),
  retry_timeout: client_retry_timeout(), backoff: default }` (`LIO/object_store/providers/aws.rs:92–98`).
  - `client_max_retries` defaults to **3** (`LIO/object_store.rs:1749–1755`);
  - the timeout is 180 s;
  - backoff is 100 ms initial, 15 s max, base 2 (helper agent: `OS/client/backoff.rs:43–45`);
  - set them with storage options `client_max_retries` and `client_retry_timeout`, or env
    `OBJECT_STORE_CLIENT_MAX_RETRIES` (`LIO/object_store.rs:1705–1710`, helper agent).
  - object_store retries 5xx, 429, 408 and connect errors. Timeouts are retried only for
    idempotent requests. A `PutMode::Create` PUT is not idempotent (helper agent:
    `OS/client/retry.rs:345–460`, `OS/aws/mod.rs:254–272`).
  - Plain object_store's own default is 10 retries; that applies to fg-store's object_store
    0.13.2 and DataFusion.
- **The Lance AIMD layer** wraps put, multipart, get and range reads. On by default
  (`LIO/object_store/throttle.rs:190–206`):
  - 3 retries with a 100–300 ms random backoff;
  - initial rate 2,000 requests/s, maximum 5,000/s, burst 100;
  - storage option or env `lance_aimd_*` / `LANCE_AIMD_*`; `lance_aimd_max_retries=0` turns it
    off (helper agent: `:176`).
  - It sits **outside** object_store's retry loop. `throttled` calls the inner store call `f()`
    up to `max_retries + 1` times (`throttle.rs:459–500`).
  - It retries when `is_throttle_error` matches (`throttle.rs:72–90`). That includes the text
    `"retries, max_retries"`, which object_store puts in every give-up message:

    ```rust
    lowercase.contains("retries, max_retries") || lowercase.contains("slowdown") || /* 429, throttl… */
    ```
- **Reader retry.** `do_with_retry` (`LIO/object_reader.rs:118–133`) wraps the range GET:
  3 retries with no backoff, on any error. Body streams are retried `download_retry_count` (3)
  times (helper agent: `:141+`; default `LIO/object_store.rs:1740–1746`).

  ```rust
  async fn do_with_retry<'a, O>(f: impl Fn() -> BoxFuture<'a, OSResult<O>> + Clone) -> OSResult<O> {
      let mut retries = 3;
  ```
- **Connections.** object_store sets no connection limit per host;
  `pool_max_idle_per_host` = `None`, which is reqwest's default (helper agent:
  `OS/client/mod.rs:372–412`). HTTP/1 only by default.

**Verdict: partly refuted.**
- F9's "object_store 10 + Lance 3" is wrong for Lance's stores. It is 3 inside object_store, ×
  up to 4 AIMD attempts, × up to 4 reader attempts on reads.
- A range GET can be tried up to 4 × 4 × 4 = 64 times. The three layers nest: reader, then AIMD,
  then object_store. This happens for errors object_store retries and then gives up on; other
  errors stop at the reader's 4.
- unverified (helper agent only): no per-host connection cap in object_store. **Settled by the
  second read: `risks-network.md` N1 (object_store `pool_max_idle_per_host: None`, reqwest
  `usize::MAX`, no active-connection setting).**
- F10's numbers (5 MiB, 10 in flight) are confirmed. Both are process-wide env vars, fixed at the
  first upload.

**Plan change.**
- F9 "one retry layer in the `Pipe`" is reachable only partly by configuration:
  `client_max_retries=0` and `lance_aimd_max_retries=0` leave the reader's hard-coded 3
  (`do_with_retry`), which no option turns off.
- F10: set `LANCE_INITIAL_UPLOAD_SIZE` and `LANCE_UPLOAD_CONCURRENCY` in the node's environment
  before the first Lance write, not "at node start" from code that runs after a write.
- lt §6 item 9: closed. There is no pool cap, so 3,400 requests in flight open up to 3,400
  connections; the limits are Lance's `io_parallelism` (64 for cloud) and AIMD.

## R13. lt §6 item 6: are adjacent column reads merged?

**Source.**
- `is_close_together`: `range2.start <= range1.end + block_size` (`LIO/scheduler.rs:1172–1175`).
  Ranges in one `submit_request` are merged under that rule, then split at `max_iop_size`
  (helper agent: `:1196–1253`).
- `DEFAULT_CLOUD_BLOCK_SIZE` is 64 KiB and local is 4 KiB (`LIO/object_store.rs:87–98`).
- `DEFAULT_MAX_IOP_SIZE` is 16 MiB, env `LANCE_MAX_IOP_SIZE` (`:100–104`).
- Cloud I/O parallelism is 64 (`:81–83`).

**Verdict: confirmed**, within one request batch. Reads of the columns of one file that lie
within 64 KiB of each other become one GET of up to 16 MiB.

**Plan change.** None. F7's read budgets stand.

## R14. Index probes, delta segments, OptimizeOptions (P5, step4 §5, F6)

**Source.**
- **BTree layout** (`LI/scalar/btree.rs:91–94`): files `page_lookup.lance` and
  `page_data.lance`, with `DEFAULT_BTREE_BATCH_SIZE = 4096` rows per page.
  - The lookup holds `min | max | null_count | page_idx` per page (helper agent: `:701–702`,
    `:2890–2893`);
  - it is read whole on load (`:2104–2106`) and cached per session.
  - An equality probe binary-searches the lookup and reads the matching page or pages. Pages are
    cached individually (helper agent: `:1001–1035`, `:1763`, `:1785`, `:1867`).
  - **inferred** (helper agent):
    - a cold probe is about 4–5 GETs (lookup footer and data, page_data footer, one page);
    - a warm probe with the page cached is 0 GETs;
    - with the lookup cached but not the page, it is 1 ranged GET;
    - a nullable column with nulls also reads every page that holds a null (`track_nulls`
      default true).
- **Deltas.** Each segment covers a set of fragments. A query searches **every** segment in
  parallel and unions the results. Fragments in no segment are scanned in full.
  unverified (helper agent only): `L/index/scalar_logical.rs:150–162`, `:350–391`;
  `L/io/exec/filtered_read.rs:1116–1127`.
- **`OptimizeOptions`** (`LI/optimize.rs:12–62`): `num_indices_to_merge: None` by default. For
  scalar indices the effective default is `unwrap_or(1)` (`L/index/append.rs:400–403`): merge the
  last segment with the new rows.

  ```rust
  // L/index/append.rs:400-403, select_segments_to_merge
  let num_to_merge = options.num_indices_to_merge.unwrap_or(1).min(old_indices.len());
  ```

  The doc comment on the field (`LI/optimize.rs:14–16`) says `None` "will create a new delta
  index if no partition is split". That describes vector indices. The scalar path above is what
  runs for BTree. For BTree that rewrites the merged segment whole
  (`:500–522`, `btree.rs` update/merge).
  - `OptimizeOptions::append()` (`Some(0)`) builds a new delta segment over the unindexed
    fragments only;
  - `merge(n)` folds the last n.

**Verdict: partly.**
- step4 §5's "index grows in the background by a delta segment" is right only with `Some(0)`.
  The default rewrites the last segment every time, so cost grows with segment size.
- Each delta adds one probe per lookup (in parallel). F6's "tiered merges" maps to:
  - `append()` per cycle;
  - `merge(k)` when k deltas of similar size exist.
- A BTree probe is one page of 4,096 entries, not one key. Page bytes = 4,096 × (key + row
  address). Byte size unverified: it depends on the key width. **Superseded: see "R14 settled"
  below (cold lookup 6 sequential rounds; 512 or 4,096 keys per page).**

**Plan change.**
- step4 §5 "Cache probes": name `OptimizeOptions::append()` for deltas and `merge(k)` for tiers.
- F6: the number of live segments per index is a probe-fan-out cost; cap it (for example ≤ 8).
- P5's "index page lookups from the node's disk cache" stays: a warm page is 0 requests.

## R15. Bloom filter for single-key probes (F5, lt §6 item 5)

**Source.**
- `LI/scalar/bloomfilter.rs`: one row per zone (`fragment_id, zone_start, zone_length,
  has_null, bloom_filter_data`).
- Zone size 8,192 items (`:762–768`, env `LANCE_BLOOMFILTER_DEFAULT_NUMBER_OF_ITEMS`), false
  positive rate 0.00057 (`:771–775`). The comment there references a 16 KiB filter for
  n = 8,192.
- unverified (helper agent only): all zones are loaded into memory (`:167–176`).
- The search tests every zone. It returns `SearchResult::at_most` of whole zones, so the 8,192
  rows are rechecked:

  ```rust
  // LI/scalar/zoned.rs:261-276
  metrics.record_comparisons(zones.len());
  for zone in zones {
      if zone_matches(zone)? { /* insert the zone's whole row-address range */ }
  }
  Ok(crate::scalar::SearchResult::at_most(row_addr_tree_map))
  ```
- Other scalar index types in 13.0.0 (helper agent: `lance-index-core-13.0.0/src/scalar.rs:47–58`):
  - **Bitmap**: exact, but one bitmap per distinct value with the value map in memory
    (`LI/scalar/bitmap.rs:125–132`). It suits low cardinality only, not unique keys.
  - **ZoneMap**: min/max per 8,192-row zone; returns `AtMost`, like the bloom filter.
  - NGram, Inverted, LabelList, RTree, Fm and MinHashLsh: not for exact key lookups.
  - So BTree is the only fit for unique-key probes.

**Verdict: refuted.**
- At 1B keys that is 122k zones × about 16 KiB, about 2 GB held per index.
- Each probe makes 122k filter tests.
- A hit reads 8,192 rows.

It is not a cheap per-segment membership filter.

**Plan change.**
- F5: drop "Lance bloom-filter index". Keep BTree, and probe only uncovered rows (step 1).
- If a membership filter is still wanted, it is fg's own: per index segment, built at segment
  build. That is new code. unverified whether F5's 1M random probes/s case needs it once probes
  are limited to uncovered rows.

## R16. Opening a dataset from manifest bytes with no LIST/HEAD

**Source.**
- `DatasetBuilder::with_serialized_manifest(&[u8])` decodes a `pb::Manifest`
  (`L/dataset/builder.rs:292–299`).
- `load_by_uri` with a manifest (`:874–885`) then:
  - calls `commit_handler.resolve_version_location`: a HEAD by default; free when
    `HeadsHandler` knows the size (`named`, `FG/crates/store/src/session.rs:173–193`);
  - opens the manifest file only when the schema has dictionary types (`:880–883`);
  - `checkout_manifest` makes no request.
- The index list is not in `pb::Manifest`. It sits in the manifest **file** at `index_section`
  and is read on the first index use (`L/index.rs:3105–3118` → `LT/io/manifest.rs:131–158`):
  one ranged GET, unless that segment's GET is already cached (fg's block cache:
  `layout.rs:333–345` `version_files`).
- Opening by version with a known size: no HEAD, one GET of the last 64 KiB (`L/dataset.rs:750–770`).
  More ranged GETs in parallel if the manifest is larger (`LT/io/manifest.rs:75–100`).
- Opening latest without the handler: on S3 a LIST then that GET.

**Verdict: confirmed with conditions.** A node can open a leased view with 0 requests if all of
these hold:
- (a) the lease carries the `pb::Manifest` bytes. That may be a manifest holding only the leased
  fragments, because the builder takes any valid manifest;
- (b) the node's handler knows the version's size;
- (c) the schema has no dictionary columns;
- (d) the index section bytes come with the lease or from the node's disk cache.

**Plan change.** interfaces Lease / `LeaseSpec.inputs`: send a `pb::Manifest` with only the
leased fragments, plus the index section bytes (or rely on P5's cache).

unverified: that scans of a partial manifest ignore index segments whose bitmaps name fragments
not in it. The scalar segment filter intersects coverage with the queried fragments
(`L/index/scalar_logical.rs:350–391`), which suggests yes. A use case in step 8.1 settles it.
**Superseded: settled by reading, see "R16 settled" below.**

## R17. Compaction beside Merge and DataReplacement (UD066, step4 §4.2)

**Source.**
- Compaction commits `Operation::Rewrite` through `commit_compaction`
  (`L/dataset/optimize.rs:3156–3600`).
- `CompactionPlan { tasks, read_version, options }` has public fields
  (`:1283–1287`). fg already plans its own (`FG/crates/store/src/blobs.rs:1010–1042`,
  `tables/handle/write.rs:483`), so leased fragments can be left out.
- Conflicts, in both directions:
  - Rewrite vs Merge: always (`conflict_resolver.rs:1405–1406`, `:1911–1919`);
  - Rewrite vs DataReplacement: only if a replaced fragment is in a rewrite group
    (`:1387–1399`, `:1732–1745`);
  - Rewrite vs Append: none (`:1265–1271`, `:1598–1610`).
- Without `defer_index_remap` (default false, `optimize.rs:356`), `commit_compaction` remaps
  every index that covers rewritten fragments before it commits (`:3187–3449`). That reads the
  old index and writes a new one. Request count unverified.

**Verdict: settled.** With the target's rule (one commit in flight per table, compaction skips
leased fragments):
- a compaction planned at version r survives any number of Appends and of DataReplacements on
  other fragments committed before its Rewrite;
- **one** Merge in between makes it fail with a retryable conflict, and its rewrite is wasted.

That is a second reason for R6. A job's wave waits behind the compaction's commit only (2 cs), not
its rewrite, if the coordinator queues only the commit. The index remap happens before the
commit and is off the queue.

**Plan change.**
- step4 §4.2 "Compaction" and UD066: the job's extra wait is 2 cs only if the remap and rewrite
  run before the compaction takes its turn in the table queue.
- UD066: add "remap I/O per indexed fragment: unverified, step 8.7". **Superseded: see "R17
  settled" below (remap reads and rewrites each touched index segment whole).**

## R18. U4 / UD044: Lance cleanup requests

**Source** (`L/dataset/cleanup.rs`).

`CleanupTask::run` (`:465–537`):
1. `find_referenced_branches`;
2. `tags().list()`: a LIST of `_refs/tags`, then a **GET of every tag file**, 10 at a time
   (`refs.rs:167–194`: `TagContents::from_path(..)` per name, `.buffer_unordered(10)`);
3. `process_manifests`: `list_manifest_locations` (LIST `_versions/`), then **for every
   version** `read_manifest` plus `read_manifest_indexes`, 64 at a time (`:539–575`);
4. `delete_unreferenced_files`: `read_dir_all` of each data, deletion, index and txn directory
   (`:697–735`), then one DELETE per file (`:855–865`), optionally rate-limited.

**Verdict: settled.** Per table and per gc the cost is:
- 1 LIST + T GETs for T tags;
- 1 LIST + V manifest reads for V versions kept on disk. Each read is a full manifest, about
  5 MB at 15k fragments (R5);
- LISTs of the data dirs plus one DELETE per removed file.

The sequential depth is about 4 waves, but the bytes are V × manifest size, and T grows by one
per job.

**Plan change.** UD044:
- "≥ 6 sequential requests per table" stands for depth;
- add the bytes: V × manifest + T × tag;
- gc keeps tag count bounded by deleting collected jobs' tags first, as UD044 step 2 already
  does;
- with F19's 2.16M versions a day, cleanup must run often enough that V stays small.

## R19. A conditional PUT retried after a lost success

**Concern** (helper agent). object_store and AIMD retry a `PutMode::Create` that succeeded on the
server. The retry gets 412, which Lance maps to `CommitConflict`.

**Source.**
- On `CommitConflict` or another error, `commit_transaction` calls `verify_commit_outcome`
  (`L/io/commit.rs:1798`, `:1868`).
- That reads the manifest at the target version and compares its transaction with this attempt's
  (`:259–300`). If they match: `Ours`, and the commit succeeds (`:1807–1820`).

**Verdict: refuted** as a correctness risk. It costs 2 reads on that rare path.

**Plan change.** None. `HeadsHandler` forgets its head on the error, but Lance returns success.
The handler then relearns the head on the next `resolve_latest_location` (1 LIST).

unverified: whether `HeadsHandler::commit` should record the head after an `Ours` verification.
Today it only learns it lazily. **Superseded: see "R19 / review-1 N4 settled" below.**

## R20. DataFusion

None of the listed open items depends on DataFusion internals. The SQL latency in
usecases-storage `:1202` ("Lance latest open per query (LIST + ...)") is a Lance open (R16):
- LIST + GET on a node or client;
- 0 + GET (cached: 0) on the coordinator with `HeadsHandler` trusted.

fg's own object_store 0.13.2 clients (fg-store, DataFusion) use object_store's default of 10
retries unless fg sets `RetryConfig` (no `with_retry` found in `FG/crates`).

Arrow: no listed item depends on it.

---

## Second source read (2026-11-25): items the reviews said reading settles

review-1 B4, B7 and review-2 B8 listed items this file left to "step 8.1/8.7" runs. Each is
re-read here. Read only; nothing was run. Two read-only helper agents traced the Lance paths;
every line a verdict rests on was re-read by me unless marked "(helper)". Extra prefixes:
`LF/` = `lance-file-13.0.0/src/`, `LE/` = `lance-encoding-13.0.0/src/`, `LA/` =
`lance-arrow-13.0.0/src/`. Store-client connection items are in `risks-network.md` N1–N4.

### R8 settled. One `Update` carries deletes, appends and several op files

- **Question.** Can one Lance `Update` carry, in one version: deletion files on existing
  fragments, op files of several field sets on existing fragments, and new fragments with all
  their files? How do readers and indexes see it, and how does it rebase against compaction?
- **Source.**
  - `Operation::Update { removed_fragment_ids, updated_fragments, new_fragments,
    fields_modified, compacted_sstables, fields_for_preserving_frag_bitmap, update_mode,
    inserted_rows_filter, updated_fragment_offsets }` (`LT/transaction/operation.rs:174–196`).
    Its doc: "A horizontal update adds new columns. In this case, the updated fragments may have
    fields removed or added ... If any fields are modified in this way then they need to be added
    to the fields_modified list" (`:160–172`).
  - Build (`LT/transaction/manifest_build.rs:810–858`): `updated_fragments` are keyed by id
    (`entry(fragment.id).or_insert(fragment)`, so a duplicate id keeps the **first** entry,
    `:814–818`); each live fragment with an entry is **replaced by the post-image verbatim**
    (`updated.clone()`, `:830–831`), keeping only the current overlays (`:837`) and dropping
    files whose fields all left the schema (`:842–847`); overlay tombstoning only for
    `update_mode = RewriteColumns` (`:848–853`). Unlisted fragments are kept (`:855–856`).
    New fragments go through `fragments_with_ids` like an `Append` (`:929–931`; non-zero ids
    are kept, R9).
  - Validation for v2 files: only "each data file has at least one field"
    (`LT/transaction/validate.rs:136–148`). No check for two files covering one field id at
    commit. `FileFragment::validate` reports "Field id {} is duplicated", but only when called
    (`L/dataset/fragment.rs:1770–1797`); negative ids (tombstone −2) are skipped (`:1770–1776`).
  - Reading a fragment whose files repeat a field: the per-file batches are folded left to right
    (`LT/utils/stream.rs:145–155`, `batch = batch.merge(&next)`), and `merge` keeps the
    left-hand column on a name collision ("otherwise, just use the field on the left hand side",
    `LA/lib.rs:1293–1299`). Files are read in `files` order (helper: `L/dataset/fragment.rs:1581`).
    So an old file not tombstoned **wins silently** over the new one.
  - Fields missing from every file of a fragment read as nulls (helper: `L/dataset/fragment.rs:1610–1615`).
  - Index maintenance: for an `Update` with non-empty `fields_modified`, every fragment in
    `updated_fragments` is withdrawn from every index on those fields; indexes on other fields
    keep their coverage, including fragments that only got a new deletion file; new fragments
    are added to no index (helper: `LT/transaction/index_maintenance.rs:28–90`, `:112–119`,
    `:173–180`, `:397–421`; `manifest_build.rs:489–513`). This is the same withdrawal
    `DataReplacement` gets, which derives the fields from the new file (`:123–136`).
  - Conflicts (`L/io/commit/conflict_resolver.rs`): a pending `Update` against a committed
    `Rewrite` is retryable if a rewritten fragment is in its `updated_fragments` or removed ids
    (`:745–755`); against `DataReplacement` the same (`:756–766`); against `Append` it passes
    unless it carries `inserted_rows_filter` (helper: `:730–737`); against `Merge` retryable
    (helper: `:807–809`). A pending `Rewrite` against a committed `Update` is retryable on the
    same overlap (`:1276–1290`). A retryable conflict is returned to the caller, not rebased
    (`L/io/commit.rs:1667–1669`, helper).
- **Answer.** Yes. One `Update` per table per cycle can carry every deletion file, every op file
  on an existing fragment (any number of field sets, on the same or different fragments) and
  every new fragment with its base and op files. It is one transaction, one txn PUT, one
  manifest PUT. Three rules make it equal to Delete + DataReplacement + Append:
  1. **One post-image per fragment.** The coordinator merges every change to a fragment (new
     deletion file, op files of several ops) into one `Fragment` before building the `Update`;
     a second entry with the same id is ignored without error.
  2. **Replaced fields are tombstoned.** When an op file replaces an older file of the same field
     set, the post-image sets those field ids to −2 in the old `DataFile` (or drops the old file
     when all its fields are replaced), exactly what `DataReplacement` does
     (`manifest_build.rs:1330–1339`, `:1360–1418`, R6). Otherwise readers keep reading the old
     values. A field set the fragment lacked is just appended to `files`.
  3. **`fields_modified` = every op field whose file was added or replaced in this
     `Update`.** That withdraws index coverage of those fragments for those fields, the same as
     `DataReplacement` (review-1 N6). Base columns are not listed, so `__fg_id_idx` keeps its
     coverage when only a deletion file changes.

  `update_mode`: `None`. `RewriteColumns` only adds overlay tombstoning and row-version stamping
  (`:848–853`, `:871–925`), and `RewriteRows` only matters with stable row ids
  (`index_maintenance.rs:28–90`, helper); Fieldgraph uses neither overlays nor stable row ids
  (R9). `inserted_rows_filter`: `None` (it would make every concurrent `Append` conflict).
  Rebase against compaction is the same as `DataReplacement`'s: the later of the two fails on
  overlapping fragments, and a compaction that skips leased fragments (§5.3) never overlaps.
- **Plan change.**
  - interfaces §5.3 step 2 and §9.2 "O10 decision": one `Update` per table per cycle carries
    the Delete, the Append and every DataReplacement (rules 1–3 above). Kinds that stay
    separate: `Maintenance` (CreateIndex, Rewrite, `Widen`). (Superseded by review-5 B4: there is
    no `add_columns` Merge; a cycle that adds fields is one `Merge` carrying the whole cycle,
    deletes included, because `merge_fragments_valid` checks only kept fragments and their
    `physical_rows` (`LT/transaction/validate.rs:204–252`) and deletion-file changes are not rewrites
    (`:177–183`); interfaces §2.3.)
    `CommitBatch` keeps its parts; `transactions(batch)` becomes 1 for data parts.
  - interfaces §9.4 LJ016 row and req §5 O10: the "if R8 holds" numbers apply: 9 steps,
    C 900 / D 620. R6's (2 + m) depth is gone.
  - interfaces §8 Q5 and §9.2's "not needed, so the plan does not use it": replace with the
    above. No step 8.1 use case is needed for R8. The read-side check (old file tombstoned) gets
    a unit test, not a design run.

### Version model: what readers can see between transactions of one cycle (review-1 B11)

- **Question.** Can a reader see a partial state between transactions of one cycle, and what does
  Lance guarantee?
- **Source.**
  - Every version's manifest holds the whole fragment list (`LT/format/manifest.rs:56`, helper).
    `checkout_latest` loads the highest version (helper: `L/dataset.rs:562–566`, `:2701–2707`);
    `versions()` lists and reads every manifest (helper: `:2627–2643`). No reader-side filter
    exists.
  - The only ways to put several operations in one version: `execute_batch`, which refuses
    anything but `Append` ("Only append transactions are supported in batch commits",
    `L/dataset/write/commit.rs:582–589`, helper; R8 above cited `:577–625`), and one `Update`.
  - Detached commits ("will never show up in the dataset's history", helper:
    `L/dataset/write/commit.rs:191–199`) and branches (helper: `L/dataset.rs:609–645`) exist,
    but no way to promote either atomically into the main history was found.
- **Answer.** Each committed version is a complete snapshot that any reader can open, by
  "latest" or by number. A writer that commits Append, then Delete, then DataReplacement as three
  versions exposes the two intermediate versions to every reader that opens latest in between,
  and a crash between them leaves them as the head. Within one table, the only atomic carrier of
  a mixed cycle is one `Update` (R8 above). **Across tables** (a job's outputs, `fg.calls`, op
  caches) Lance has no atomic commit at all.
- **Plan change.**
  - interfaces §5.3 step 2: with R8, a table's cycle is one version, so review-1 B11's in-table
    cases close: a `drop_after` withdrawal and the yields it withdraws land together (FRI 14);
    an upsert and a delete of one `_id` in one cycle are ordered by the coordinator inside one
    post-image (the delete wins if it came later), FRI 33; a crash leaves the whole cycle or none
    of it, FRI 6.
  - Across tables, the rule must be Fieldgraph's (interfaces §5.3/§5.5, a new paragraph):
    readers that must see a consistent job state (SQL over `fg.*` with outputs, `t.of(T)`,
    followers) open the versions the coordinator names in `Committed`/the catalog's
    `table_versions` for one cycle, not "latest" of each table; tags are written only for the
    job's last cycle; after a coordinator crash between tables of one cycle, §5.6 recovery
    rolls the cycle forward from the publish records (transaction properties, §4.6) of the tables
    that did commit. This is design, not a source question; it is recorded here because Lance
    cannot provide it.

### R19 / review-1 N4 settled. The handler after a lost-success commit

- **Source.** On a `CommitConflict` that `verify_commit_outcome` finds to be ours,
  `commit_transaction` returns `Ok((manifest, location))` (`L/io/commit.rs:1807–1825`). On an
  `OtherError` found to be ours, it returns `Err` only if
  `commit_handler.propagate_commit_error_after_success()` (`:1865–1891`). The trait default is
  `true` (`LT/io/commit.rs:892–898`); `ConditionalPutCommitHandler` overrides it to `false`
  (`impl` at `:1615`, override `:1620–1621`). `HeadsHandler` delegates it to its inner handler
  (`crates/store/src/session.rs:222–223`). The handler gets no success callback; only
  `record_successful_commit` runs, which updates the session caches (`L/io/commit.rs:1532–1574`, helper).
- **Answer.** The caller gets `Ok` with the committed manifest in both cases. `HeadsHandler`,
  which forgot its head on the error (`session.rs:314–337`), learns nothing from Lance.
- **Plan change.** interfaces §5.3 step 4: after every `Ok` from `commit_transaction`, the
  coordinator records the head from the returned manifest (version, size), never from the
  handler's own `commit()` result; the rewrite's handler must keep delegating
  `propagate_commit_error_after_success` (a custom handler that does not gets the default `true`
  and turns a landed commit into an error). The "1 LIST" of R19 then goes away.

### Tag JSON as a contract (latency-jobs X1)

- **Source.** `pub struct TagContents` (`L/dataset/refs.rs:756–771`, module public:
  `L/dataset.rs:84` `pub mod refs`): `#[serde(rename_all = "camelCase")]`; `branch:
  Option<String>`, `version: u64`, `createdAt`/`updatedAt` skipped when `None`, `manifestSize:
  usize` (required, no default), `metadata` with `#[serde(default)]`. No format-version field.
  Path `_refs/tags/{name}.json`, parsed with `serde_json::from_str`; checkout by tag uses only
  `version` and `branch` (helper: `refs.rs:920–965`, `L/dataset.rs:539–542`).
- **Answer.** The format is a public Rust type. The coordinator should serialize
  `lance::dataset::refs::TagContents` itself rather than write JSON by hand: a field change in a
  later Lance then breaks the build, not the stores.
- **Plan change.** interfaces §4.5 and R10's fix: "PUT `serde_json::to_vec_pretty(&TagContents{..})`"
  using Lance's type; latency-jobs X1's "unverified across Lance versions" is closed by the
  compile-time tie.

### Lance's conflict texts and today's `is_stale` (risks-fieldgraph 8a, D)

- **Source.** A retryable conflict displays "Retryable commit conflict for version {v}: This
  {op} transaction was preempted by concurrent transaction {other} at version {v}. Please
  retry., {location}" (`LC/error.rs:227–228`; `conflict_resolver.rs:321–331`; op names from
  `Display`, helper `LT/transaction/operation.rs:286–293`). After the retries run out:
  "Commit conflict for version {v}: Failed to commit the transaction after {n} retries."
  (`LC/error.rs:210`, helper `L/io/commit.rs:1917–1925`). Today's
  `is_commit_conflict` matches `"commit conflict"` or `"preempted by concurrent transaction"`
  (`crates/store/src/tables/handle.rs:427–430`), case-sensitive.
- **Answer.** A `DataReplacement` that loses to a compaction (and the reverse) gives
  "This DataReplacement transaction was preempted by concurrent transaction Rewrite ...", which
  today's check **does** match. The exhausted-retries text starts with a capital "Commit
  conflict" and has no "preempted", so it is **not** matched, nor is `TooMuchWriteContention`.
- **Plan change.** risks-fieldgraph 8a row D: "partly" becomes "matched for the retryable text;
  the exhausted-retries text is not". The rewrite matches Lance's error variants
  (`Error::RetryableCommitConflict`, `CommitConflict`), not message text.

### review-1 N5 and N7 confirmed

- `Fragment::num_rows()` is `None` when a deletion file has `num_deleted_rows: None`
  (`LT/format/fragment.rs:573–587`, helper; R3 cites `:573–585`). Rule for interfaces §4.2: every
  deletion file the coordinator writes sets `num_deleted_rows`.
- `Manifest::max_fragment_id()` returns the stored high-water mark when set
  (`LT/format/manifest.rs:78`, `:452–463`, helper). Rule for interfaces §5.3: assigned ids
  start at `max_fragment_id() + 1`.

### R14 settled. BTree page bytes and cold lookup reads

- **Question.** How many bytes is an index page, and how many store requests is a cold `_id`
  or cache-key lookup?
- **Source.**
  - Page size is `BTreeParameters.zone_size` (`LI/scalar/btree.rs:3563–3566`), default
    `DEFAULT_BTREE_BATCH_SIZE = 4096` (`:93`); it is stored in the lookup schema and read back on
    load (`:2108–2112`).
  - Fieldgraph's two BTrees differ:
    - op caches `__fg_key_idx`: `zone_size = KEYS_PER_PAGE = 512` (`crates/store/src/cache/store.rs:423–428`);
    - tables `__fg_id_idx` and `__fg_btree_<c>`: `ScalarIndexParams::default()`, so 4,096
      (`crates/store/src/tables/indexes.rs:403`).
  - `page_data.lance` holds `values` (the key type) and `ids` (UInt64)
    (helper: `btree.rs:2931–2937`); `page_lookup.lance` holds `min`, `max`, `null_count`,
    `page_idx` (helper: `:2885–2900`).
  - Index files are written with `FileWriterOptions::default()`: no general compression; v2.1+
    picks FSST for strings of ≥ 32 KiB of data and bitpacking for integers (helper:
    `LI/scalar/lance_format.rs:546–560`, `LE/compression.rs:643–689`, `:511–523`).
  - Cold path (sizes known from `index.files`, so 0 HEADs, helper:
    `L/dataset/index.rs:190–200`, `LI/scalar/lance_format.rs:575–585`):
    1. the index section of the manifest, free when it lies in the manifest's last 64 KiB, else
       1 ranged GET (R3, R16);
    2. `page_lookup.lance` tail: 1 GET of the last 64 KiB, which holds footer, schema and column
       metadata unless they spill (helper: `LF/reader.rs:691–699`, `:863–890`);
    3. the whole lookup is read (`btree.rs:2103–2106`): a page-initialization round for the
       column metadata buffers (`LE/encodings/logical/primitive.rs:5081–5106`), then a data round;
    4. `page_data.lance` tail: 1 GET, opened only on a page miss (helper: `btree.rs:1217–1253`);
    5. the page: an initialization round, then a data round, one range per column (helper:
       `btree.rs:1830–1848`, `LI/scalar/lance_format.rs:297–327`).
  - Ranges merge only within one `submit_request` call (`LIO/scheduler.rs:1217–1232`); the
    column decoders submit separately (helper).
- **Answer.**
  - Page bytes before encoding: `__fg_key_idx` 512 × (16 B key + 8 B row id) = **12 KB**
    (≈ 10 KB after bitpacking the ids, as its code comment says); `__fg_id_idx` 4,096 × (id
    bytes + 4 B offset + 8 B row id): with 32-character ids **180 KB**, less after FSST (ratio
    depends on the ids: unverified, data-dependent). latency-jobs L8 (4,096, `_id`) and
    latency-throughput §2 (512, cache keys) are both right, for different indexes (review-1 B5).
  - Cold lookup: **6 sequential rounds, about 10–12 GETs** (7 rounds when the index section is
    not in the manifest's tail). Warm lookup (lookup decoded and file metadata cached): 1–2
    rounds (data, plus an initialization round when that disk page's metadata is not cached).
    R14's "inferred 4–5 GETs" was low.
- **Plan change.**
  - interfaces §8 Q17 and §9.4 (LJ052, LJ055): a fully cold `__fg_id_idx` lookup on the
    coordinator is 6 CS round trips, not 1 (+100 ms at D's 20 ms CS, +750 ms at C over the 1
    counted today). The
    coordinator must keep the lookup file decoded in memory and every `page_data` file's
    metadata cached (the lookup is one row of `min`, `max`, `null_count`, `page_idx` per page,
    ≈ 2 × key + 8 B: at 1B rows, 244k pages × ≈ 72 B ≈ 18 MB in memory), so a page miss is
    1–2 rounds; Q17 (b)'s "size the cache" must name these two caches, not only `FG_DISK_CACHE`.
  - **Gate consequences, stated with their conditions** (C = 150 ms, D's CS link = 20 ms):
    - Conditions for "1 round per `_id` page": (i) the coordinator holds the `page_lookup`
      decoded and (ii) has initialized every disk page of `page_data` once (one batched read
      of the initialization buffers right after it opens or builds the index), so a page miss is
      the data round only.
    - LJ052 (delete, 1B rows, after idle): with (i)+(ii), C 1,200 against 1,200 (passes at the
      limit, as interfaces §9.4 says); without (ii), +1 round: C 1,350, a miss; fully cold (after
      a coordinator restart, neither holds), +5 rounds: C 1,950. D: +20 / +100 ms, 310 / 390
      against 380 (the second misses).
    - LJ055 (point lookup, cold page): "cold" must mean "page not cached, lookup and page
      metadata warm" (i)+(ii): C 300–600 holds. A lookup right after a coordinator restart pays 6
      index rounds plus the data reads: C ≈ 1,200 against 600, a miss, unless the coordinator
      warms (i)+(ii) for every `__fg_id_idx` before it serves lookups after a restart.
    - Edits (interfaces §9.4 "cold page 600"): with (ii) the page miss is 1 round, C 600; without
      it 750, exactly the allowed 750.
    - All after-idle numbers also assume the store connection is still pooled
      (`risks-network.md` N1, N2: pool timeout set ≥ idle time, and the provider keeps the
      connection; the latter is open). Otherwise add +2 round trips per store link once.
  - P5 / LJ013–LJ014 / LT006 (node cache probes): with `IndexPages` pushed (§8 Q10) the lookup
    and metadata are warm; each missed page costs 1–2 rounds. The page window bytes use 512 keys.
  - Size of what Q10 pushes: an op-cache `page_lookup` has one row per 512 entries of
    `min` + `max` (16 B each, FixedSizeBinary(16)) + `null_count` + `page_idx` ≈ 40 B per page,
    so ≈ 78 MB per 1B cache entries (1.95M pages), ≈ 5 MB per 65M. That is what `IndexPages`
    carries at join (interfaces §8 Q10, K-IDXJOIN): it must go on striped bulk connections, never
    in the lease (≤ 14 KB, review-1 B6), and nodes keep it in memory per cache.
  - latency-jobs L8 (`SargableQuery::IsIn`): `IsIn` goes to `pages_in`, one pass over the
    in-memory lookup that returns the pages holding any value, sorted and deduplicated
    (`btree.rs:2509–2511`; helper `:807–858`). Missing pages are then read by
    `search_missing_pages` in **sequential chunks of 128 pages** (`PAGE_PREFETCH_CHUNK_SIZE`,
    `:1216`, loop `:1840–1848`), one `read_record_batches` per chunk. So k keys on m uncached
    pages cost ⌈m / 128⌉ × (1–2) sequential rounds, not ⌈m / (cores − 2)⌉. LJ014's ≈ 998
    pages: 8 chunks, 8–16 rounds, in Lance's own probe path (the plan's P10 probe through the
    `Pipe` replaces it, so this only fixes today's count). With `track_nulls` (default) every
    page holding a null is added (helper: `:2563–2578`); key columns are never null.
  - R13 is corrected: adjacent ranges merge only inside one request batch; different columns
    of one read are separate batches (helper). Whether the root I/O queue merges across batches
    was not traced; it is readable in `LIO/scheduler.rs` (no run needed).

### R16 settled. A partial manifest and index segments

- **Source.** A segment is used when its `fragment_bitmap` intersects the dataset's fragments
  (helper: `L/index/scalar_logical.rs:243–248`, `:262–267`); results are combined unfiltered
  (`:151–162`); the filtered read plans only the dataset's loaded fragments and intersects the
  index result with each (helper: `L/io/exec/filtered_read.rs:877–921`, `:1066–1127`);
  `MaterializeIndexExec` keeps only manifest fragments (helper: `L/io/exec/scalar_index.rs:1027–1028`,
  `:1067–1085`); the prefilter blocks bitmap fragments missing from the manifest (helper:
  `L/index/prefilter.rs:319–356`).
- **Answer.** Row addresses in fragments outside a partial manifest are dropped silently, never
  read and never an error. A segment that covers none of the leased fragments is not searched.
- **Plan change.** interfaces Lease (`LeaseSpec.inputs`): a partial `pb::Manifest` with only the
  leased fragments is safe for indexed scans. No step 8.1 use case is needed.

### R17 settled. Index requests during compaction

Superseded in mechanism by interfaces.md §4.2 "Compaction" (reviews 7-8, S5): fieldgraph does
not call `commit_compaction` or commit an `Operation::Rewrite`. Rewrite groups are written off
the commit slot and ride the next ordinary `Update` (its `removed_fragment_ids` and
`new_fragments`, `manifest_build.rs:798-830`), checked at take; no index segment is remapped:
index hits on fragments not in the head are ignored (effective coverage), the new fragments'
rows enter the `__fg_id_idx` tail, and tier merges drop dead entries (lance-13.0.0
`index/append.rs:125-240`). The reading below stays as the reason the remap is not used.

- **Source.** Without `defer_index_remap`, `commit_compaction` calls `remap_indices` before the
  `Rewrite` commit (helper: `L/dataset/optimize.rs:3428–3447`, `:3583–3593`). It walks every
  index **segment** (`IndexMetadata` entry) and remaps one when its `fragment_bitmap` touches a
  rewritten fragment, one segment after another (`L/dataset/index.rs:81–101`).
  `BTreeIndex::remap` opens the segment's `page_data` and streams **all** of it
  (`LI/scalar/btree.rs:2664–2701`, `io_parallelism` read-ahead), then `train_btree_index`
  writes a new `page_data.lance` and `page_lookup.lance` (`:2722–2725`). Each file is one PUT
  under 5 MiB, else a multipart upload (R12).
- **Answer.** Per touched segment: the cold open (R14, about 3 rounds) plus a full read of
  `page_data` in ranged GETs of up to 16 MiB, 64 in flight, plus 2 file writes. The cost is the
  size of the segments that touch the rewritten fragments, not the rewritten rows. A compaction
  of fragments covered by one big `__fg_id_idx` segment (≈ 24 GB at 1B rows, LJ055) rewrites
  that whole segment. Segments run one after another. All of it happens before the `Rewrite`
  commit, so it is off the table's commit queue.
- **Plan change.** interfaces §4.2 "Compaction" and UD066:
  - compaction picks small fragments that no segment covers yet, or that only small delta
    segments cover (the 65,536-entry deltas of §4.3 and K-INDEX); it never rewrites fragments of
    a merged large segment. Index deltas are built after compaction of the small appended
    fragments, not before;
  - the remap I/O of UD066 is "Σ size of touched segments", replacing "unverified, step 8.7".
  - `defer_index_remap` stays false: it adds a fragment-reuse index, and R3 item 8 shows every
    later field-rewriting DataReplacement/Update then decodes its ledger in `prepare_attempt`
    (CPU on every commit; whether that also reads the store was not traced).

### R5 settled. Manifest bytes with the real schema, and the CPU work to build one

- **Question.** Bytes per manifest entry with the plan's own schema (interfaces §4.2), the
  ≈ 40 KB of schema and index section that interfaces §9.3 rule 2 leaves room for, and the
  CPU operations Lance does to build and encode a manifest of F fragments (counted, not timed).
- **Source (bytes).** Base file = system columns + user columns. `system_fields()` has six
  columns (`crates/store/src/tables/columns.rs:127–138`); in the leaf count Lance writes for
  format "2.2" (`crates/store/src/layout.rs:15`) they are 10 leaves (`_cursor` is a struct of 5,
  helper: `columns.rs` `cursor_type`). interfaces §4.2 also lists `_source`, which
  `system_fields()` does not have: one more leaf if kept. An op cell file has n = 3
  (`c`, `__fg_key_c`, `__fg_recipe_c`, interfaces §4.2). Proto field sizes as in R5 above
  (`fragment_metadata.proto:82–172`, helper re-derivation).
- **Answer (bytes).**
  - One data file: 73 + 2n B (Lance's 56-character names); base file with 10 system + 4 user
    leaves (n = 14): **101 B**; op file (n = 3): **79 B**.
  - One fragment: 10 B + 101 + 79 × (D − 1): **348 B at D = 4** (base + 3 ops), **1,296 B at
    D = 16**. R5's 330 B assumed a 5-field base file. `physical_rows` = 2^21 needs a 4-byte varint
    (+1 B).
  - A deletion file: ≈ 19–22 B (its random u64 id is a 9–10 byte varint, helper:
    `LT/io/deletion.rs:75`), not 16.
  - Schema: ≈ 23 + name + type-string bytes per top-level field (`parent_id` −1 is a 10-byte
    varint), ≈ 150 B per op (three fields), ≈ 400 B for the system columns (helper:
    `file.proto:123–200`).
  - Index section: per BTree segment ≈ 158 B + name, of which the fragment bitmap is 15 B for
    any contiguous id range below 65,536 (roaring run container; helper: roaring-0.11.5
    `serialization.rs:16–23`, `:85–95`). 3 indexes × 8 live segments ≈ 4 KB.
  - Inline transaction: Append of one fragment ≈ 540 B at D = 4; a one-row Delete carries the
    whole post-image fragment, ≈ 620 B at D = 4; plus ≈ 150 B of Fieldgraph's properties per node.
  - **LJ052 (1B rows, 541 fragments, D = 4):** 541 × 348 = 188 KB + schema ≈ 1 KB + index
    section ≈ 4 KB + inline txn ≈ 1 KB + fixed ≈ 0.1 KB ≈ **194 KB**. It is under the 219 KB that
    3 extra round trips carry (interfaces §9.3 rule 2), with 25 KB to spare. At D = 16 (Q14):
    541 × 1,296 ≈ 701 KB, as Q14 says (≈ 690 KB).
- **Source (CPU).** The Append path, in order (each re-read where marked, else helper):
  clone of the fragment list, O(F·D) with D path strings per fragment
  (`LT/transaction/manifest_build.rs:760–761`, re-read); sort by id (`:1573`); remove
  tombstoned files (`:1576`, `:1923–1930`); `compute_fragment_offsets` (`LT/format/manifest.rs:117–128`);
  `apply_feature_flags` twice (`LT/feature_flags.rs:147–197`); `update_max_fragment_id` twice
  (`LT/format/manifest.rs:422–445`); the `migrate_manifest` check, O(F·D) (`L/io/commit.rs:758–762`);
  **`fix_schema`**: one `HashSet` insert per field id per file of every fragment, skipped only
  when every fragment has ≤ 1 file (`L/io/commit.rs:805–823`, re-read), so it always runs for
  Fieldgraph; the storage-contract check twice (`L/dataset/versions/mod.rs:400–427`, `:542–570`);
  `check_fragment_ids`, one pass (`L/io/commit.rs:784–795`); `pb::Manifest::from` with 3
  allocations per file (`LT/format/fragment.rs:282–293`, `:871–907`); prost encoding, which
  computes each file's length 4 times and writes once (`lance-io-13.0.0/src/traits.rs:84–93`);
  about 3 copies of the bytes (encode, writer buffer, the conditional-put buffer,
  `LT/io/commit.rs:1634–1660`); SigV4 SHA-256 over the body on S3 (`object_store-0.14.2/src/aws/credential.rs:205–214`);
  `deep_size_of` on the session-cache insert walks every file (`L/io/commit.rs:1545–1554`).
  A `DataReplacement` finds each replaced fragment with a linear `find` over all fragments
  (`manifest_build.rs:1302–1306`, re-read): O(k·F). A one-row `Delete` adds ≈ 4F hash operations.
- **Answer (CPU), with Σn = field ids per fragment (14 + 3 × (D − 1)):** per commit ≈ F × (2 + 4D)
  allocations, ≈ F × (Σn + 4D) hash operations, ≈ 10 × F × Σn varint operations, about 18 light
  O(F) passes, 3 copies and one SHA-256 of the manifest bytes.

  | F, D | allocations | hash ops | varint ops | manifest bytes |
  |---|---|---|---|---|
  | 15,000, 4 | 270k | 585k | 3.5M | 5.2 MB |
  | 15,000, 16 | 990k | 1.85M | 8.9M | 19.4 MB |
  | 541, 4 | 9.7k | 21k | 124k | 188 KB |
  | 541, 16 | 36k | 67k | 319k | 701 KB |

  A `DataReplacement` of all 15,000 fragments adds ≈ 1.1 × 10⁸ compares (k·F/2); at 541,
  ≈ 1.5 × 10⁵. (Order of magnitude only, not measured: ~10⁶ allocations and hash operations
  are tens of ms; at F = 541 well under 1 ms.)
- **Plan change.**
  - interfaces §9.3 rule 2 and Q7: replace "330 B, step 8.7 must confirm" by 348 B per entry
    (D = 4) and ≈ 194 KB at 1B rows. The manifest term of LJ052 is settled (3 extra round trips,
    25 KB to spare); LJ052's total still depends on the `_id` page read being 1 round trip, which
    holds only under the conditions in "R14 settled" (gate consequences). "unverified:
    bytes per entry" is removed. Decide `_source` (keep it in `system_fields()` or drop it from
    §4.2): +2 B per fragment either way.
  - interfaces §9.4 "Framework CPU at 0.2 ms" and review-1 B1: at the plan's ≤ 541 fragments (now ≤ 485 at rest, interfaces.md §4.2 "Manifest bound", so the 541 figures here are upper bounds) a
    manifest build is ≈ 10⁴–10⁵ operations (about 150k at D = 4), against ≈ 10⁶–10⁷ at 15k
    fragments. Against the A gates (done path allowed 1.8 ms) even 10⁵ operations can be a
    visible share, so the CPU budget per step that review-1 B1 asks for must carry this count;
    its time is the one part that needs a run. With R8's single `Update` the O(k·F) `find` of
    `DataReplacement` is not used (the `Update` path keys by id in a `HashMap`,
    `manifest_build.rs:814–818`).
  - risks-lance R5 "Encoding CPU ... unverified (step 8.7)" is closed as a count; the wall time
    per operation still needs a run (reading cannot time CPU).

### R12 settled

`is_throttle_error` matches `"retries, max_retries"` among other texts
(`LIO/object_store/throttle.rs:72–90`, re-read; review-2 B8 read the same lines). R12's verdict
stands without the "helper agent only" mark. Connections: object_store sets no per-host limit
and reqwest has no active-connection limit (`risks-network.md` N1).

---

## Still unsettled

Updated by the second read (2026-11-25). Items closed by reading are listed with where; only
the rows marked **open** remain, each with why reading cannot settle it.

| Item | Status | Where / why |
|---|---|---|
| R8 `Update` as the single carrier of delete + append + op files | settled by reading | "R8 settled" above |
| Partial states between transactions of one cycle (review-1 B11) | settled by reading for one table; cross-table is a design rule | "Version model" above |
| R5 bytes per entry, schema and index section bytes | settled by reading | "R5 settled" above: 348 B per fragment at D = 4, ≈ 194 KB at 1B rows |
| R5 encode CPU | operations counted; **open** only for wall time | reading counts operations, it cannot time them; a 541- and 15k-fragment build timed once |
| R14 BTree page bytes and cold GET count | settled by reading | "R14 settled" above: 6 sequential rounds cold; 512 / 4,096 keys per page |
| `__fg_id_idx` page bytes after FSST | **open** | the ratio depends on the ids' contents; raw size is known (180 KB per 4,096 32-char ids) |
| latency-jobs L8 `IsIn` loop | settled by reading | R14 section: sequential chunks of 128 pages |
| R16 partial manifest and index coverage | settled by reading | "R16 settled" above |
| R17 index remap request count | settled by reading; moot since interfaces.md reviews 7-8 (no remap, compaction rides an `Update`) | "R17 settled" above |
| Transaction file needed by readers (review-7 N4) | settled by reading: no | every reader and the conflict path take the inline transaction (`L/dataset.rs:1293-1310`, `L/io/commit.rs:281`, `:334-356`); the disable switch is test-only (`L/dataset.rs:4151-4155`); fieldgraph does not write the file (interfaces.md §2.3 `Committer::commit`) |
| R12 AIMD retry of object_store give-ups | settled by reading | `LIO/object_store/throttle.rs:72–90` |
| R13 merging of reads across columns | partly settled; root queue not traced | readable in `LIO/scheduler.rs` (no run needed); left unread on purpose (review-9 N11): every read count in interfaces.md assumes merging within one `submit_request` at most, so each is an upper bound whatever the root queue merges; a merge could only lower LJ056 and P18 (interfaces.md §9.6, last paragraph); step 8.7 counts the reads from the store log |
| R19 handler after a lost success | settled by reading | "R19 / review-1 N4 settled" above |
| Tag JSON contract (latency-jobs X1) | settled by reading | "Tag JSON as a contract" above |
| Conflict texts (risks-fieldgraph 8a D) | settled by reading | "Lance's conflict texts" above |
| interfaces §5.3 :1726 "can the next txn PUT overlap the previous manifest" | settled by reading: no | each attempt targets `dataset.manifest.version + 1` after loading new versions (`L/io/commit.rs:1653–1691`); a txn started before the previous manifest lands targets the same version and conflicts. Moot with one `Update` per cycle |
| Store connection reuse and reconnect (review-1 B7) | settled by reading | `risks-network.md` N1, N2 |
| Provider-side idle close of keep-alive connections | **open** | in the provider, not in any source here; provider documentation or one run |
| R3 `lance.auto_cleanup.*` on today's tables | moot | `with_skip_auto_cleanup(true)` always set; old stores are reimported (README) |
