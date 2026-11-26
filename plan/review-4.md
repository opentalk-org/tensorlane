VERDICT: REJECT

# Review 4 of the rewrite plan (2026-11-25)

Scope: plan/README.md, interfaces.md (all of §1-§11), redesign-requests.md §6c-§6g,
redesign-step4.md §7, redesign.md §4, and the parts of risks-lance.md, latency-jobs.md and
coverage.md that the verdicts below rest on. I re-checked the library claims against
`~/.cargo/registry/src`. These hold as cited:

- lance-table-13.0.0 `transaction/manifest_build.rs:810-858` (post-image keyed by id, first entry
  kept) and `:126-140` (`fragments_with_ids` keeps non-zero ids);
- lance-13.0.0 `dataset/builder.rs:295` (`with_serialized_manifest` decodes a full `pb::Manifest`);
- `io/commit.rs:403` (inline txn 20 MiB outside `cfg(test)`), `:1516` and `:1654`;
- lance-table `io/commit.rs:325` (`LANCE_USE_VERSION_HINT`) and `:970`;
- `dataset/refs.rs:758` (`TagContents`) and `dataset/write/commit.rs:230`;
- lance-io `object_reader.rs:119` and `object_writer.rs:33/57`, plus `throttle.rs:306`;
- object_store-0.14.2 `client/mod.rs:397/754` and `lib.rs:2016`;
- `crates/store/src/session.rs:156/217` (`HeadsHandler`).

The Lance work is careful. The blocking issues are design gaps and arithmetic, not library facts.

## Blocking issues

### B1. `_pos` uniqueness (invariant 10) and catalog counters do not survive a crash

- **What is wrong.** `_pos` ranges are reserved in the catalog and handed out before that
  reservation is durable, and nothing rebuilds the counter after a crash. A crash can therefore
  hand the same `_pos` to two rows of one table.
- **Where.**
  - interfaces §2.3 `CatalogTx::reserve_positions` (`interfaces.md:924`).
  - §4.7 `tables.next_pos` (`:1656`).
  - §11.1 "catalog transaction at submit … runs after the lease is sent" (`:2298`).
  - §11.1 "No fsync on any reply path: SQLite … `synchronous=NORMAL`; Postgres …
    `synchronous_commit = off`" (`:2312`).
  - §11.12 R1-N12: "`_pos` of edits comes from `tables.next_pos`, read at open and advanced in
    the edit's catalog transaction" (`:2465`). That catalog transaction runs after the Lance
    commit (§5.3 step 6).
  - §5.6 step 3 and the `Recovered` struct (`:2413`) rebuild seqs, prefixes, calls, covered rows
    and failed counts. They do not rebuild `next_pos`. `grep next_pos plan/*.md` finds only
    `:1656` and `:2465`.
- **Evidence.** Three ways to reuse a position:
  1. The coordinator sends a lease with `positions`, then dies before the submit catalog
     transaction commits. The nodes then commit rows with those `_pos` values; Lance holds them
     in `fg.ranges`, but only while that job runs.
  2. An edit commits in Lance, then the coordinator dies before the catalog transaction that
     advances `next_pos`.
  3. An OS crash loses committed but unsynced catalog transactions, which §11.1 accepts on
     purpose ("restart rebuilds them from the versions after the catalog's last
     `table_versions` row").

  In all three cases the next edit or job reserves positions that already exist in Lance.
  notes-digest:130 says "`_pos` … is unique" (invariant 10), and table order, `limit=` and the
  committed-prefix logic all depend on it. The `counters` row `tombstone:<op>` (`:1680`) has the
  same flaw.
- **Fix.** Pick one, and state it in §5.6 and §11.6:
  - On restart, set each table's `next_pos` to max(catalog `next_pos`, highest `_pos` in any
    version after the catalog's last `table_versions` row, every `hi` in `fg.ranges`). To make
    that possible, put the table's reservation high-water mark into every transaction's
    properties, beside `fg.ranges`.
  - Or reserve `_pos` in fsynced blocks, as §11.6 already does for generations (`GenBlock`).

  Do the same for the tombstone counters.

### B2. The duplicate-`_id` check cannot be built for node-written parts, and its bound is wrong

- **What is wrong.** The coordinator is told to check ids it is never sent. The check's memory
  bound and its request count are also wrong.
- **Where.**
  - §5.2 step 2b (`:1721`) and §11.7 "Duplicate `_id` check" (`:2367`). Checked parts are
    "editable appends, source and writer rows with given ids, and 1→N yields with `key="id"`".
    The coordinator compares "the ids of parts received and not yet committed".
  - §2.2 `Part` (`:481-497`).
  - §5.1 bound "≤ 65,536 + uncommitted rows per table" (`:1699`).
- **Evidence.**
  - `Part` has no ids field. A part over 256 KB is a node-PUT file named only by its `FileRef`
    (§9.3 rule 4). Sources and 1→N yields of real jobs are mostly that size. The coordinator
    would have to GET each file's `_id` column, and no request count in req §6c or §6d, and no
    step in any path, has that GET.
  - The "≤ 65,536-row unindexed tail" bound does not hold with the plan's own fragment rule.
    One `Append` adds a fragment of up to 2^21 rows (§11.3 F). New fragments in the single
    `Update` join no index (risks-lance "R8 settled", index maintenance). So up to 2M ids per
    fragment sit outside `__fg_id_idx` until a delta is built, and they must be held in memory
    or read back.
  - When `__fg_id_idx` gets its deltas is also unclear: `index_ids` is "past 50k rows" (`:785`),
    while §11.7 says "a delta at 65,536 unindexed rows". The delta is built by reading those
    rows again.
- **Fix.**
  - Give `Part` an `ids` payload: a sorted, compressed `_id` list in the body for any part that
    brings ids by value. Count its bytes on the node → coordinator link.
  - Or state that the node checks its own parts against a coordinator-pushed id filter, and
    count that.
  - Bound the tail by rows, not fragments: the delta is built as soon as an Append lands, and
    its CS requests are counted in req §6c.
  - State the path cost of the check for a source of N given ids.

### B3. Blob location lookup, `blobs.lance` index upkeep and pack count are unspecified and uncounted

- **What is wrong.** Nothing in the plan says how a node finds where a blob is stored, who keeps
  the blob index current, or what bounds the number of packs.
- **Where.**
  - §2.3 `Blobs` (`:875-889`) has `put_pack`, `put_file`, `known`, `fetch`, `path` and `prune`,
    and no hash → (pack file, offset, len) lookup.
  - §2.1 `BlobFetch` takes `BlobRange { hash, offset, len }` with the offset inside the blob.
  - §4.4 (`:1609-1616`).
  - req §6c "blob reads: 1 + ⌈size / 8 MiB⌉ each" has no lookup term.
  - coverage.md:430 and :794 list "no hash → (pack, offset, len) lookup" as a gap. §9.1 says
    §2.1 decides it, but §2.1 does not.
- **Evidence.**
  - Today a fetch runs `lookup` over `hash_idx` plus the unindexed packs, then
    `take_blobs_by_addresses`, before any byte GET (`crates/store/src/blobs.rs:555-590`). That
    is at least 2 sequential store rounds per batch at 170 ms, and none of it is in any path or
    count.
  - Today `hash_idx` is kept current by `BlobStore::index` (`blobs.rs:388-420`). The new
    maintenance list names op caches and `__fg_id_idx` only (§4.3, §4.2 Indexes,
    `Maintenance::CreateIndex`), so lookups would scan every unindexed pack: work grows with the
    table, not the change.
  - Every publish that carries small blobs creates one pack, which is one `blobs.lance`
    fragment (§5.2 step 3). The only merge is gc's `prune` (hourly, `GC_INTERVAL`). 100 nodes
    publishing every 10 s add about 36,000 fragments an hour. That breaks the ≤ 219 KB manifest
    rule (§11.3 F), which covers user tables, and every blob commit then PUTs a manifest of
    megabytes.
- **Fix.**
  - Specify the lookup: who does it (node from pushed `hash_idx` pages like `IndexPages`, or the
    coordinator putting (pack, offset, len) in the lease or in `Committed`), its requests, and
    its place in the read-ahead.
  - Add `blobs.lance` index deltas to the maintenance triggers.
  - Bound the `blobs.lance` fragment count and manifest bytes with a compaction trigger, as §11.3
    F does for tables.
  - Add the lookup term to req §6c and §6e.

### B4. Binary fields of control messages have no specified encoding (criterion 1)

- **What is wrong.** The rule says binary fields travel in the frame body, but the types put
  them in the JSON header and no message layout says otherwise.
- **Where.**
  - These fields are serde `Vec<u8>`: `InputHead.manifest` and `index_section` (`:655-662`),
    `IndexPages.lookup` (`:668`), `Committed.fragments` (`:599`), `Sealed(Vec<u8>)` (`:652`),
    `YieldPoint.fragment`, and `TailKeys.keys` (`:2394`, `:2403`).
  - §11.4 O6 says "every `Vec<u8>` of a control message travels as bytes in the frame body, never
    as a JSON array" (`:2343`).
  - §11.2 "Lease size" gives byte budgets (`inputs` ≤ 160 KB of raw manifest entries) for a
    256 KB lease, and that bound gives the ½ round-trip claims after idle.
- **Evidence.**
  - A frame has one JSON header and one body, and the body is one Arrow IPC stream or a shm
    reference (`crates/protocol/src/frame.rs` `BodyKind` 0-3; plan §3.1).
  - Only `Publish` (body columns `part`, `ipc`) and the `rows` "body index" fields say how they
    map into the body. For the lease, `Committed`, `IndexPages` and `LeaseMore` the plan never
    says which body column holds which field.
  - With the types as written, `serde_json` emits arrays of numbers, about 3.5 bytes per byte;
    today's code uses base64, 1.33× (`crates/protocol/src/graph.rs:710-728`). A 160 KB manifest
    becomes about 560 KB or about 213 KB. The first breaks the 256 KB lease bound and with it
    LJ040/LJ044-class after-idle numbers; the second eats the other fields' budgets.
- **Fix.** Define one body layout for control messages, for example a body batch of
  `(field: Utf8, index: UInt32, bytes: Binary)`. Change every `Vec<u8>` field above into a body
  index, as `Committed.rows` already is, and recount the 256 KB lease budget in the chosen
  encoding.

### B5. "Rerun, nothing new" misses its 0.2 ms gate on the plan's own budgets

- **What is wrong.** The rerun's CPU sum at A leaves out a step the plan itself puts on the path.
- **Where.** §11.1 rerun row: allowed A 0.8 ms, network 0.6 ms, CPU budget 0.2 ms (`:2283`). The
  sum is "rerun 60 + 30 + 70 (tiny `fg.calls` file, txn, manifest) + 30 + 10 = 200 ≤ 200"
  (`:2310`).
- **Evidence.**
  - The same table budgets "catalog transaction at job end | coordinator | 100" (`:2307`).
    §5.5 runs that transaction (step 5) before the reply (step 6).
  - §5.3 step 6 also writes the `table_versions` row of the `calls/recent` commit in a local
    catalog transaction. It must precede the reply, or `FOR VERSION AS OF '<job>'` and restart
    replay break (§11.6).
  - The rerun sum includes neither. With the job-end transaction alone the path is
    0.6 + 0.3 = 0.9 ms against 0.8 ms allowed (0.53 × 1.2 = 0.64, rounded up to 0.8). That is a
    miss beyond the 20% tolerance under criterion 3.
  - The other sums (first row 500, done 890, LJ016 1,070) include the catalog. The rerun sum is
    the only one with no slack at all.
- **Fix.** Merge the per-commit and job-end catalog writes of a rerun into one transaction and
  find 100 µs elsewhere, or show a sound way to run it beside the manifest PUT. Lance must stay
  ahead of the catalog. Then restate the A verdict with the real sum. If it cannot fit, record
  the miss and the fix the owner's rule asks for.

### B6. The known-bug fixes C1-C7 are "left out" of a rewrite that replaces their code

- **What is wrong.** The rewrite replaces the files that hold these fixes, but carries no rule
  for most of them.
- **Where.**
  - coverage.md:660: "Closed and left out … C1–C7".
  - interfaces §11.11 (`:2441-2455`) gives rules for W1, W2 and 4c items. It gives none for C1,
    C2, C4, C5 or C6.
  - The code that holds those fixes is rewritten with a smaller budget: `execution/view.rs` 500
    lines (from `E/` view code), `tables/read.rs` "version diff" (from `diff.rs`, `changes.rs`),
    `sql/classify.rs` 953 → 300, `sync_literal`.
- **Evidence.** These are the fixes in `~/fieldgraph-handoff/correctness-backlog.md:8-14`:
  - C1: edited rows are checked against the view's committed rows by hash and `_pos`.
  - C2: follow deletes carry the full old rows.
  - C4: a query that reads one table twice is not monotone.
  - C5: diffs and row hashes include `_pos`.
  - C6: writing literal rows drops earlier `literal-*` tags.

  The plan mentions only `ViewShape::RowLocal{monotone}` (`:948`, with no rule for when it is
  false) and `literal-<hash24>` (`:1625`, `:1893`, with no tag-drop rule). The plan is meant to
  be coded in one pass and tested once (criterion 1, memory note `rewrite-process`), so these
  rules must be written where the coder works. Criterion 6 asks for known bugs to be handled,
  not only once fixed in code that is being deleted.
- **Fix.** Add one rule and one named test per item to §11.11. The tests already exist in the
  backlog (`tests/test_sql.py::test_edits_to_a_listed_editable_table_reach_a_stored_view` and
  the others), and C3 and C7 are already mapped in coverage.

## Non-blocking issues

1. **Superseded commit text is still in the authoritative file.** The precedence rules settle
   it, but the coder meets the stale text first:
   - `CommitBatch`: "at most one transaction per entry … each its own Lance version" (`:791-793`).
   - `Committer::transactions` "several DataReplacement field sets count one each" (`:824-827`).
   - `PartKind::DataReplacement` "One field set per part" (`:506-508`).
   - §4.2 "one transaction per op's field set" (`:1588`).
   - §5.3 `k_t` "3 DataReplacement versions in sequence" (`:1750`).

   §11.9 also says `transactions()` counts `AddColumns`, while §2.3 says maintenance is "alone
   in its cycle". Give one explicit mapping, `CommitBatch` → one `Operation::Update` (plus a
   separate Merge or Maintenance), and say what `commit()`'s `Vec<u64>` returns and how the tag
   version is computed.
2. **k_open is per peer in one sentence and per node in the next.** §11.2 says a bulk pipe keeps
   k_open "to each peer it streams to", then "k_open is per node over all peers (shared through
   `PipeBudget`)" (`:2317`). LJ022 and LJ058 assume one peer gets all 803.
3. **The final cycle can wait behind an in-flight commit.** `Count(1)` per table plus "commit at
   once when someone waits" (§5.3) means an intermediate publish's cycle can be in flight when
   the last publish arrives. LJ016 at C:
   - m1's cell commits t+75…375 and m2's and m3's parts wait for it, so done is about 1,050,
     not 900;
   - this still passes (1,800 allowed).

   Throughput-job and speech "done" paths can likewise add up to 2 CS round trips. State the
   term in §6d.
4. **The manifest bound leaves out the inline transaction and the cumulative properties.**
   "≤ 219 KB" (§11.3 F) counts fragments plus about 6 KB. The inline transaction of a cycle's
   `Update` repeats every post-image (about 350 B per touched fragment). `fg.publishes` and
   `fg.ranges` at 100 nodes, plus per-commit `fg.calls`/`fg.covered` JSON, sit in the same
   manifest. A final cycle touching about 100 fragments gives about 260 KB, which is +4, not +3,
   CS rounds after idle. Verdicts still pass, but the bound should count these.
5. **Missing from the storage layout.** `calls/recent.lance` (§11.5) is not in §4.1.
6. **Pinned id pages make the coordinator a data holder.** About 45 GB per 1B-row editable
   table, outside the LRU, re-downloaded before "ready" after a disk loss (§11.3 LJ052). That
   delays coordinator boot ("instant boot") and grows with data, not change. Test mode on a
   local store would also copy pages already on local disk; say whether it pins.
7. **Provider-side idle close (risks-network N2) is still open.** Every "after idle" number
   assumes pooled store connections live 5 min. That is a measurement at step 8.7, so it is not
   settled by source.
8. **The 16 blob prefixes have no Lance mechanism (§4.4).** `DataFile.path` resolves through
   `data_file_dir_for_base(base_id)` (lance-13.0.0 `src/dataset.rs:2258/2452`). Either register
   16 base paths or show that a `/` in the path works. LJ025's scattered-blob case was recorded
   as a store limit (latency-jobs LJ025) and is absent from req §6g.
9. **Lance's upload buffers cannot be counted.** "a writer holds ≤ 480 MiB in flight, counted
   against `Budget`" (§11.2) is buffered inside Lance's `ObjectWriter`, which fg cannot meter.
   Several concurrent Lance writers (compaction, index, `put_pack`) multiply it.
10. **New CLI flags are missing from §6.5.** `fg node --bandwidth` (§2.1 `PipeBudget`, §11.2)
    and `fg server --check` (§11.3) do not exist in `apps/fg/src/lib.rs` and are not in the CLI
    map.
11. **Cancel durability is stated two ways.** §5.7 step 1 says the cancel flag is "durable at
    once", while §11.1 says `jobs.json` lines are not fsynced except `GenBlock`. A lost cancel
    flag weakens "a cancel flag wins over a later `succeeded`".
12. **Stale cite in req §6f.** It says fg's own object_store clients are 0.13.2; they are
    0.14.2 (`Cargo.toml:38`, `Cargo.lock:4809`), and 0.13.2 is DataFusion's copy. interfaces
    §11.12 R1-N1 has it right; req is not updated.
13. **Commit-handler wiring is not shown.** The rule "the commit handler awaits the table's
    pending inline PUTs before the manifest PUT" (risks-lance R2) is the reason data ∥ txn is
    one step. `Committer::commit(batch)` shows no way to hand those futures to `HeadsHandler`.
14. **Some edit refusals are not shown.** `sync_literal`, `write_edit` and `lookup` run on the
    coordinator through `__fg_id_idx` pages pinned on its disk, but no interface shows how test
    mode (in-process `ProjectHost`, local store) gets those pages, or how they reach a
    coordinator whose disk cache was never filled.
