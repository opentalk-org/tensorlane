VERDICT: REJECT

# Review 8 of the rewrite plan (2026-11-25)

Nothing was run. Every claim below was checked against the cited source with read-only commands.

**Read in full:** `plan/README.md`, `plan/interfaces.md` (all 2,907 lines), `redesign-requests.md` (all 878 lines).

**Read in part:**
- `plan/risks-lance.md`: R17, "R17 settled", the start of "R5 settled", the status table.
- `plan/usecases-storage.md`: UD066 and UD067.
- `plan/notes-digest.md`: §1c, §1d (the FRI list) and §1e.
- `redesign.md` §4; `redesign-step4.md` §7.
- `~/fieldgraph-handoff/correctness-backlog.md`.
- `python/fieldgraph/__init__.pyi`: the API listing, `Project.table`, `Job`.

**Sources checked:**
- lance-table-13.0.0: `transaction/validate.rs`, `manifest_build.rs`, `index_maintenance.rs`, `operation.rs`.
- lance-13.0.0: `dataset/fragment.rs`, `io/commit.rs`.
- lance-io-13.0.0: `object_store.rs`, `providers/aws.rs`, `providers.rs`, `Cargo.toml`.
- lance-file-13.0.0: `versions/mod.rs`.
- object_store-0.14.2: `client/mod.rs`, `aws/builder.rs`, `lib.rs`.
- fg: `crates/store/src/session.rs`, `crates/store/src/tables/indexes.rs`, `crates/store/src/tables/handle/cells.rs`, `crates/store/src/tables/handle/write.rs`.

**Confirmed claims.** I recomputed these numbers and found them right:
- k = 60 / 48 / 217 and k_open = 803 / 2,911.
- The ramp formula, LJ022 (2.28 s) and LJ058 (675 ms).
- The 452 KB = 31 × 14.6 KB manifest bound, and 485 × 427 B = 207 KB.
- Widen 954 + 2 requests.
- LJ016 at D (660 ms), the rerun (170 ms at D), and the A CPU sums (500 / 790 / 160 / 40 µs).
- The tolerance roundings.

I confirmed these library claims in source:
- `Merge` validation keeps fragments and `physical_rows` and has no materialization check for new paths (`validate.rs:202-252`, `:257-357`). `schema_fragments_modern_valid` only checks that each file has a field (`:136-149`).
- `NullReader` reads fields missing from every file of a fragment (`fragment.rs:1603-1615`).
- The reader maps columns only through `DataFile.fields` and `column_indices` (`fragment.rs:1457-1465`).
- An `Update` keeps nonzero new-fragment ids (`manifest_build.rs:125-138`).
- An `Append` with no fragments commits (`io/commit.rs:3044-3084`).
- `HeadsHandler` gives an empty listing only when the read version equals its head (`session.rs:297-310`).
- `pool_idle_timeout` reaches the S3 client through the `Client(key)` fallback (`aws/builder.rs:562-564`, lance-io `object_store = 0.14.1`).

The plan is thorough. Two correctness holes remain, and each can silently lose or corrupt data (B1, B2). Two small specification gaps also remain (B3).

---

## Blocking issues

### B1. Compaction drops `__fg_id_idx` coverage, so duplicate `_id`s and missing-id checks go wrong; and the rewrite's concurrency rule is unspecified and contradictory

**What is wrong.**

1. *Index coverage.* On a table without stable row ids, Lance's `Rewrite` changes index metadata only through `rewritten_indices`:
   - The build calls `handle_rewrite_indices` (lance-table-13.0.0 `transaction/manifest_build.rs:1096-1101`).
   - That function loops over `rewritten_indices` alone (`index_maintenance.rs:691-729`). With an empty list, every index keeps its old `fragment_bitmap`, which names the fragment ids the rewrite removed, and its row addresses, which point into those fragments. The new fragments are covered by no index.
   - The other branch (`drop_rewritten_fragments`, `manifest_build.rs:1074-1095`) applies only with stable row ids. fg uses none: notes-digest §1c rule 9 says "no stable row ids", and `crates/store/src` has no `stable_row_id` setting.
   - The `Operation::Rewrite` fields are at `operation.rs:84-96`.

   The plan's `Maintenance::Rewrite(Vec<RewriteGroup>)` with `RewriteGroup { old, new }` (interfaces §2.3, line 1041) carries no index remap. `compact()` (line 977) and `Committer::commit` say nothing about one either. Lance's own `remap_indices` runs only inside `commit_compaction` (risks-lance "R17 settled"), and the plan does not use that path: fg plans its own groups and commits them through its queue.

   The plan still asserts "(risks-lance R17 settled: a `Rewrite` remaps every touched segment whole)" (interfaces §4.2, Compaction rule 1). R17 itself lets compaction pick fragments that "only small delta segments cover". Those are exactly the fragments of tables that take ids by value, because they get a `__fg_id_idx` delta after every cycle (§4.2 "Indexes").

   - The id check reads only the id tail and `__fg_id_idx` (§5.2 step 3.1).
   - The id tail holds rows that were not yet indexed; rows leave it when the delta covering them commits (§5.2 step 3.4).
   - The next delta for such a table is due only after "a cycle that added rows with ids by value". A compaction cycle is not one.

   So after a compaction the merged rows are in the tail only through stale index entries. The check never scans a fragment the index does not cover. Today's code does scan them ("each commit scans those (a lookup of its `_id`s)", `crates/store/src/tables/indexes.rs:28-30`). Two windows follow:
   - **Until the next id-bearing cycle's delta covers the new fragments.** The first id-bearing part after the compaction is checked against an index whose entries for those ids point at fragments that are gone. An editable append or a source row repeating such an `_id` is then either appended silently or fails reading a dead address. A silent append breaks FRI 7, "Duplicate `_id` raises `DuplicateId` … Break: silent duplicates".
   - **After that delta.** The old segments still hold the dead addresses beside the new entries. `existing_rows` (§5.2 step 3.2) reads a row address in a fragment that no longer exists for every later upsert, `update` or `delete` of a compacted id, until a tier merge rebuilds those segments. The plan does not say whether a merge drops dead entries.

   The trigger is ordinary. Every editable edit makes a small fragment, and rule 1 merges every 8 of them.
2. *Concurrency of the rewrite with the table's queue.* The rewrite reads fragments and PUTs new files. Where that I/O runs is stated two ways:
   - interfaces §4.4 ("Fragment count") puts the GETs, PUT and commit inside the table's `Count(1)` slot ("4 sequential steps … parts that arrive meanwhile wait").
   - usecases-storage UD066 and risks-lance R17 say the queue must hold only its commit, and the rewrite is planned "from the held head".

   *If the I/O runs outside the slot:* `Committer` builds every batch on the current head (§2.3). Lance's `handle_rewrite_fragments` then replaces the old fragments by id, with no check of their deletion files or op files (lance-table `index_maintenance.rs:732-781`). So deletes and op files committed between the read and the commit are lost:
   - editable deletes, upsert deletes and `drop_after` withdrawals on the rewritten fragments;
   - rows resurrect (FRI 2, FRI 14, FRI 33).

   *If the I/O runs inside the slot:* an edit can wait behind a whole compaction. LJ012 at C would then be 450 + 600 = 1,050 ms against an allowed 750 on the edit that follows every 8th edit, and §9.2 does not count that wait.

**What would fix it.** State one mechanism in interfaces §2.3, §4.2 and §5.3. Either:
- (a) compaction returns `rewritten_indices` by remapping the touched small segments, with their requests counted; or
- (b) after a `Rewrite` of a table that takes ids by value, the rewritten rows enter the id tail before the next id check. The coordinator wrote the new files, so it has their `_id`s; equally, a `__fg_id_idx` delta over the new fragments can be queued ahead of the next id-bearing part.

Also state where the rewrite I/O runs. If it runs outside the slot, the batch must carry its read version and be dropped or re-planned when any old fragment changed since. Lance's own resolver does this if the transaction keeps its read version, because `HeadsHandler` then lists for real (`session.rs:297-310`). Then re-derive LJ012 and LJ051 with the wait, and add a test: "an append repeating an `_id` of a compacted fragment fails with `DuplicateId`".

### B2. After an OS crash, lost `table_versions` rows are never rebuilt for tables with no running job: gc can delete live files and job refs resolve wrong

**What is wrong.**

- Every catalog transaction except counter blocks is unsynced (interfaces §4.7 "Sync mode"). Its claimed soundness is: "restart rebuilds them from the versions after the catalog's last `table_versions` row".
- But the restart only does that "per table that a running job writes" (§5.6 "Coordinator restart" step 4).
- Commits of tables with no running job also write `table_versions` only in that unsynced transaction (§5.3 step 6). These are editable edits (`job` NULL), the final cycles of a job that ended, and maintenance.

So an OS crash within the async-commit window (Postgres `synchronous_commit = off`) loses those rows for good. Two consequences:

1. **gc deletes live data.** `gc::collect` "uses the per-version file list in `table_versions.files` instead of reading manifests". It "deletes files older than `FG_RETENTION` that no version and no live part names" (§2.3 `collect`; §9.7 row "files PUT and never published").
   - An edit's data or deletion file is named by the head manifest but by no `table_versions` row. So once retention passes, gc deletes a file the head reads.
   - Outcome: the table is broken. The editor got a version number in its reply, so that edit was durable.
2. **`FOR VERSION AS OF '<job>'` and `head{at: Job}` go wrong.** They resolve from `table_versions` `cycle_end` rows only (§4.5, §4.7, §5.4). A job whose `Ended` line survived but whose last rows were lost resolves to an earlier version or to none. That breaks FRI 3 ("Break: wrong pin") and FRI 37. `fg.versions` also misses the edit.

The same window can leave the job's catalog status `running` with its recipes and identities lost. §4.7's "A lost `succeeded` status re-plans the job" only holds while `jobs.json` lacks the `Ended` line, and that line is also unsynced (§4.1).

This is also a contradiction inside interfaces.md, against criterion 1. Three places describe the rebuild differently:
- §6.6, row "partitions: rebuilding the catalog", says `ProjectHost::open` rebuilds "from Lance versions, tags and `fg.codes`/`fg.publishes` properties".
- The `ProjectHost::open` docstring (§2.5) lists no rebuild: it opens the catalog, loads coverage, reserves counters and opens `IdPages`.
- §5.6 step 4 limits the rebuild to tables a running job writes.

**What would fix it.** Make §5.6 step 4 run for every table of every project at restart, not only the tables of running jobs. `Tables::head` already reads the head once; compare it with the catalog's last `table_versions` row, then read only the newer manifests, as now. Also make gc never delete a file the current head manifest names: the coordinator holds `Head.manifest`, so this costs nothing. Add a test: "after a lost catalog transaction, restart rebuilds `table_versions` of an edited table, and gc keeps its files".

### B3. Two message paths the code needs are not specified (criterion 1)

Each fix is small. They block because the owner's bar is "every type, signature, message … specified, with no contradictions", and both are direct misses.

1. **`LeaseMore` has no type, and two files give it different fields.**
   - It is named in `message.rs` (§1.2) and in the `LeaseSpec` docstring as `LeaseMore{job, generation, inputs, tail}` (§2.2).
   - The §3.2 table gives `inputs`, `files`, `tail`.
   - No struct is defined. Nothing says how a node knows the lease is complete before it opens its inputs: a count in `LeaseSpec`, or a `last` flag.

   Fix: define `pub struct LeaseMore { job, generation, inputs, files, tail, last: bool }`, or give `LeaseSpec` a `more: u32` count. State that stages wait for the last one.
2. **Edits over 16 MiB have no route to the coordinator.**
   - §3.1 "Edits" and §3.3 say larger edits "upload the rows as a file first through `Upload` and name it".
   - `Upload` is client → data node (§2.1 links table).
   - The coordinator writes the edit (`write_edit`), but no request, file location or format says how it gets those rows, or whether the data node PUTs them to the store first.

   Fix: name the path, for example: the data node PUTs the upload as a file under `data/`, the `append` request names it, and the coordinator reads `_id`/`_pos` from it for the id check. Count its requests in §9.2.

---

## Non-blocking issues

1. **`Committed` fan-out is unbounded.** This is the same class as the removed `Committed.blobs`. `Committed.fragments` and `Committed.rows` go to every node that needs the notice, the job's nodes included (§2.2, §5.3 step 6). The whole message is capped at ≤ 263 KB (§3.2). At 100 nodes that is still up to ≈ 26 MB of coordinator egress per cycle per table, with no per-second bound. Cursor holders need only the version. Send header-only notices to them, and the fields only to nodes that open the version (SQL servers, followers, live loop readers). Then bound egress as §4.4 did for blobs.
2. **FRI 32 is mapped to compaction, but the invariant is about retries.** Today `carry_cells` keeps the cells "a row written again unchanged by its job at its `_pos` (a retry)" already has (`crates/store/src/tables/handle/cells.rs:405-409`). The plan makes that case an upsert: delete plus append of a bare row (§4.2 "Ids and upserts").
   - After a re-lease, `Peers.moved` makes downstream redo the rows above the committed prefix (§5.6), so that path is covered.
   - The plan does not say what keeps the downstream cells when such a retry crosses a publish inside one generation, with no `Peers.moved`. An example is a worker restart that re-yields an already published row. There, downstream inboxes drop positions they already passed (§2.6 `Inbox`).

   Simplest fix: a same-job, same-`_pos`, same-values row is a no-op, not an upsert.
3. **A-level CPU budgets depend on library behaviour.** They are not settled by reading: "open input from manifest bytes" is 30 µs and "input decode + probe" is 120 µs (§9.5). Lance's scanner builds a DataFusion physical plan, and the file reader opens and decodes metadata per file. The first-row margins at A are 7-30%. State which Lance or DataFusion entry points the first-row path may use (for example `FileReader` directly, with no `Scanner`/`SessionContext`) so the budget is a code rule, not a hope.
4. **R13 is a library risk marked readable but not read (criterion 5).** risks-lance lists it as "partly settled; root queue not traced | readable in `LIO/scheduler.rs` (no run needed); not read in this pass". It is non-blocking only because §9.6 says no count relies on Lance merging reads across requests. Reading it would settle whether scan request counts (LJ056, P18) are lower than stated.
5. **Edge acks at the end of a stream.** Edge `Ack`s are "at most one per MiB received" (§3.1). Nothing says the receiver acks at the stream's end, so a tail under 1 MiB is never acked and stays in the sender's resend set and spill. Add "and on end".
6. **Struct child order.** `data_file_columns` is filled "by column name" for top-level columns only (§4.2 "Field ids"). For struct columns, state that children keep the file's order mapped to head ids by path, including a newly added child.
7. **Op-file rewrites of fragments up to 65,536 rows.** These are rewritten whole every `commit_interval` while new cells come (`CellWriters::due`). For a slow op that is up to (fragment time / 10 s) rewrites of a growing file, which is write amplification. Neither §9.6 nor req §6c counts it.
   - req §4 row 5 and §6c "Throughput" still assume 65,536-row fragments and 2 PUTs per fragment. They are stale against the 2^21-row fragment rule.
8. **`Window::Bytes` with `floor` above `cap`.** `floor: STORED_WINDOW` (64 MB) can exceed `cap: share` when one peer pair carries many `Stored` edges. `clamp` is then undefined. Say which one wins; F12 in req §6e already flags 6.4 GB for 100 edges.
9. **Zone maps.** §4.2 "Indexes" says `__fg_zone_<c>` exists "for `index=`". The stub gives every other scalar column a zone map (`__init__.pyi:131-133`), and so does today's code (`indexes.rs:33-35`). Restate the rule so the feature is kept.
10. **The id-check probe at 1B random ids.** It reads ≈ 22 KB pages at ≈ 133k pages/s from a 3 GB/s disk, against the 109k rows/s that LJ020 needs. That leaves 18% headroom, and only if the disk does 3 GB/s of random 22 KB reads. Say so, or name the bound.
