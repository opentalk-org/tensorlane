# Mechanism inventory: fg-coordinator + fg-graph

Scope: `next/crates/coordinator/src/` (all 13 files) and `next/crates/graph/src/` (all 10 files). Read-only. Nothing was built or run.

**Baseline:** 27,200 lines in total. That is 24,238 non-test lines plus 2,962 in `#[cfg(test)]` modules.
- Coordinator: 20,837 lines (19,627 non-test).
- Graph: 6,363 lines (4,611 non-test).

**Bottom-up estimate for the rewrite:** about 14,500 non-test lines (coordinator ≈ 11,300, graph ≈ 3,200), plus tests. Each "target" in the tables is a per-row guess, and the targets add up to that figure.

**Classes:**
- (a) Generic sequencing, planning or plumbing. It survives the rewrite but can be deduplicated.
- (b) Per-op-shape special-casing that a single call model would remove.
- (c) Required and irreducible: a feature or correctness property that any design must keep.

**Honest headline.** Most of `publish.rs` branches on `PartKind` and on the table kind (`fg.*`, `cache:*`, `blobs.lance`, `calls_recent`), not on op shape. A call model therefore removes little of the publisher outright.

The call model mainly deletes planning-side branches: call/loop hits, resume, orphans, view restore, incremental views, `finish_hit_only`, and the three skip-set passes. These (b) rows hold about 3.7k lines, and the rewrite would remove about 2.3k of them. The rest of the savings comes from deduplication (see the duplications section) and from collapsing the six `WaitKey` kinds. Collapsing the wait kinds has a prerequisite, explained under P6.

---

## 1. `publish.rs` section split (5,933 lines; 5,235 non-test)

| Lines | Section | Contents |
|---|---|---|
| 1-39 | header | Imports and constants `BLOBS`, `CALLS_RECENT`, `CALLS_RECENT_MOVE_FRAGS=32`, `RECORDS_COALESCE_MAX=50ms` |
| 40-344 | state types (305) | `Publisher`, `PublishDeps`, `FenceWhy`, `Recovered`, `JobTotals`, `GenState`. Also `State`, `FlightPart`, `TableState` (31 fields), `LeaseQueue`, `QueuedPart` (21 fields), `WaitKey` (6 variants, 187-216). Also `PendingAck`, `JobPub` (22 fields, 235-259), `Prefix`, `TailRow`, `RowPlace`, `JobRefs`, `Extra`, `Reply`, `Cycle`, `Built` |
| 345-383 | `new`, `check_generation` | |
| 384-604 | `submit` (221) | Node publish intake: `fg.calls`→`calls_recent` rename, `resend` dedupe, `gen_check`, per-part done/committed_seq/acks skip, `PendingAck`. Also the `fg.errors` first-error scrape (480-520), `enqueue`, the `lease_done` state flip, propagating `now`/`lease_done` to the generation's queued parts, the records-only path (no new part), `mark_ready`, and `maybe_start` |
| 605-699 | `submit_*` extras (95) | `submit_batch`, `submit_rewrites`, `submit_edit`, `submit_parts(_with_schemas)`, `submit_records` |
| 700-781 | `settle` (82) | Forces waiting parts, waits until `open`/`catalog_open` reach 0, awaits pending records and the final tags, then waits for blobs indexing |
| 782-959 | `recover` (178) | Rebuilds publisher memory from Lance version properties after a coordinator restart: `fg.ranges`, `fg.codes`, `fg.pending_from`, Job→Id fragment refs, coverage rows, job outputs |
| 960-1033 | setters and getters | Column writers, `of_bases`, codes, index specs, `open_fragments_for` |
| 1034-1358 | maintenance spawners (325) | `maybe_compact` 1034, `maybe_upkeep` 1089, `spawn_blobs_index` 1167, `spawn_cache_index` 1204, `maybe_move_calls`/`move_calls_once` 1245-1357 |
| 1359-1452 | GC protection | `set_lease_fragments`, `open_fragments`, `rename_table`, `is_idle`, `live_files` |
| 1453-1533 | `lease`, `ranges` | Leased/committed `_pos` prefix per (job, table, producer); marks the job running on its first lease |
| 1534-1567 | `fence`, `settled` | |
| 1568-1637 | accessors | `job_version`, `first_errors`, `end_job`, `deleting`, `pending_records`, `store_for` |
| 1638-1683 | `push_extra`, `wait_for` (a 50 ms poll on Notify), `write_catalog` | |
| 1684-1797 | `enqueue` (114) | Deferred PUT for `_cursor` and partial-`_pos` parts (1697-1707), `waits_of`, `tail_check`, `id_task` spawn, FIFO insert by seq |
| 1798-1928 | `id_task`, `check_ids` | Probes committed rows for `_id` upsert, duplicate and no-op handling |
| 1929-1970 | `inline_put` | |
| 1971-2037 | `maybe_start` | Commit timing: run now on (a)-(e), otherwise `commit_interval`, never before the last probe's duration |
| 2038-2114 | `run_cycle`, `after_noop` | |
| 2115-2689 | `build` (575) | Test-mode head refresh 2119. Batch path 2126-2177. Create-direct fast path 2179-2331. General path 2332+: `build_part` loop, edits 2370-2524, blob pack 2525-2556, rewrite groups 2557-2607, fragment-id prediction plus coverage resolution 2608-2689 |
| 2690-2811 | `apply_part_schema`, `widen_column` | |
| 2812-2983 | `build_part` (172) | BlobGone check, partial-`_pos` OpFiles merge, inline PUT, schema at the part's `schema_version`, `cache:` recast safety net, `file_schemas`, deletes (noop + pos + upserts), blob hash dedupe |
| 2984-3366 | `after_commit` (383) | `refs.ids`/`refs.committed`, cells/packs/`table_max_pos` done sets, `calls_recent` pending, coverage resolution, notice, version-row columns, blobs/cache index triggers (3215-3290), catalog txn, compact/upkeep/move triggers |
| 3367-3418 | `notice` | Manifest delta, schema change, pending records, appended fragments |
| 3419-3502 | `maybe_spawn_final_tags`, `tag_alone` | |
| 3503-3685 | `merge_partial_cells`, `single_i64_pos`, `read_physical` | |
| 3686-3779 | `inline_fragment`, `ensure_table_head(_locked)`, `same_data_type_shape` | |
| 3780-3898 | `table_mut`, `new_ack`, `gen_check`, `resend`, small predicates | |
| 3899-4065 | `tail_check`, `untail`, `leave`, `drop_parts`, `fail_part` | |
| 4066-4156 | `ack_due`, `apply_ranges`, `files_max_pos`, `part_max_pos` | |
| 4157-4297 | `waits_of`, `met`, `wait_table` | |
| 4298-4500 | `WaitProviders` | Indexed wait carriers |
| 4501-4713 | `mark_ready` | Met waits plus forced mutual-wait cycles (reverse-edge peeling) |
| 4714-4819 | `drain` | Drops parts whose waits can never be met after a fence |
| 4820-4946 | `take`, `fail_cycle` | |
| 4947-5013 | `properties` | `fg.ranges`, `fg.pending_from`, `fg.codes` |
| 5014-5235 | helpers | `push_part`, `place_delete`, `pending_events_batch`, decode/ipc/`keys_of`, range math, `open_fragments_in` |
| 5236-5933 | tests (698) | |

---

## 2. Mechanism table

Line counts are approximate and exclude tests. "Target" is the estimated size in a rewrite that keeps the write path.

### 2.1 Publisher, the commit path (`publish.rs`)

| # | Mechanism | Where (lines) | Purpose | Feature | Class | What a generic version must still handle; notes | Target |
|---|---|---|---|---|---|---|---|
| P1 | Publish intake and idempotent resend | `submit` 384-604 (221); `resend` 3799-3850 (52); `gen_check` 3790. Total ≈273 | Accept a node `Publish` once; answer resends from pending/done/`committed_seq`; refuse a fenced generation | Fenced commits, stale retries | c | Resend after ack, resend while pending, empty `lease_done` resend, a resend past the fence (answered before `gen_check`, 6.6 before 6.5). The `fg.errors` scrape (480-520) is a side job that belongs in progress/records | 150 |
| P2 | Non-node submit paths | 605-699 (95); `push_extra` 1638-1650 (13) | Edits, maintenance batches, rewrite groups, records, literal parts | Edits, compaction, GC | a | Five entry points into one `extras` queue; could be one `submit(Extra)` | 40 |
| P3 | Per-(table, generation) FIFO and ack accounting | Types 40-344 (305); `new_ack` 3784; `leave`/`drop_parts`/`fail_part`/`ack_due` 4011-4094 (84). Total ≈389 | Order parts by seq per generation; a multi-table ack completes when all its parts leave; one failed part drops its later seqs | Ordered commits, partial failure | a/c | Seq order per generation (5.17, 6.13a); budget backpressure (`inline_bytes` vs `budget`) | 150 |
| P4 | Enqueue and inline PUT | `enqueue` 1684-1797 (114); `inline_put` 1929-1969 (41) | Start the data PUT early, compute waits, insert into the queue | Streaming publish | a, with one b branch | Deferred PUT when `_cursor` and a `DependsOn::Rows` are present, or for a partial `_pos` OpFiles (1697-1707). Shape-driven, but the `_cursor` ordering must survive | 80 |
| P5 | `_id` tail and committed probe | `tail_check`/`untail` 3899-4010 (112); `id_task`/`check_ids` 1798-1928 (131); `RowPlace`, `place_delete` 5029 | Detect duplicate `_id`; turn an append into an upsert (delete old row); treat a same-job, same-`_pos` re-publish as a no-op; reject a child under a different `_parent` | Deletes/upserts, stale retries, 1→N `_parent` | c | Uncommitted tail plus committed probe (IdPages, then `existing_rows`); same-job retry no-op; cross-job upsert; `_parent` conflict. A past redesign failed exactly here | 150 |
| P6 | Cross-part waits and ordering | `WaitKey` 187-216; `waits_of`/`met`/`wait_table` 4157-4296 (140); `WaitProviders` 4298-4500 (203); `mark_ready` 4501-4712 (212); `drain` 4714-4817 (104); prefix tracking `Prefix` 261, `lease()` 1453-1516, `ranges()` 1518, `apply_ranges` 4095, `prefix_of`/`merge_range` 5145-5188. About 830 in total | Commit a part only after what it read is committed: `Rows` (producer prefix > pos), `Call`, `Cells`, `Append` (Job fragment committed), `BasePos` (Of table behind base), `BlobPack`. Force mutual waits within a job; drop lost waits after a fence | Committed reads between steps, follow/loop ordering | **b, with a hard c core** | Rows, BasePos and Call collapse to one wait: "producer P of table T committed past pos". Append and Cells exist only because column files address `FragmentRef::Job{g,n}`, which becomes a fragment id only after commit. That resolution is threaded through `refs.ids`, `pending_covered`, `cycle_refs` prediction (2608-2625), `recover` 790-806, `open_fragments_in` and `build_part` 2833-2847. **Prerequisite:** column parts address rows by (base table, `_pos`) instead of by fragment; then Append and Cells go too. BlobPack stays (or blobs commit before parts). The generic version still needs mutual-wait forcing across one job's tables (otherwise a deadlock between two tables' queue heads, test at 5710), lost-wait drop on fence (5879), and linear-time scaling (5807) | 300 |
| P7 | Commit cycle scheduler | `maybe_start` 1971-2036 (66); `run_cycle`/`after_noop` 2038-2113 (76); `take` 4820-4926 (107); `fail_cycle` 4928 (18). Total ≈267 | One cycle in flight per table; coalesce parts and extras; split before an `Edit::Update`; a `Batch` rides alone | Throughput, edit isolation | a | `take` claims a multi-table ack's records with its last part (`c.whole`); `last_of` blocks tags during Relet/Handoff | 150 |
| P8 | Version builder | `build` 2115-2689 (575) | Turn a cycle into a `CommitBatch`: batch path, create-direct path, general path, edits, blob packs, rewrite groups, records, properties | All writes | a + c | Create-direct (2179-2331) duplicates the tail of the general path. Edits 2370-2524 duplicate Append and Update. Rewrite groups must skip open fragments and fragments mutated in this cycle (5.23-5.24) | 250 |
| P9 | Partial column-cell merge | `build_part` 2812-2983 (172); `merge_partial_cells` 3503-3627 (125); `single_i64_pos` 3628 (26). Total ≈323 | Merge `_pos`-keyed partial cells onto a committed fragment's rows; the `cache:` recast safety net (2903-2925) | Column streaming before a fragment completes | b/c | Needed while 1→1 columns commit sub-fragment chunks. It goes away if the node writes whole-fragment cell files or uses positional addressing (same prerequisite as P6). The `cache:` TypeConflict swallow (2896, 2236-2240) is a workaround | 120 |
| P10 | Schema evolution | `apply_part_schema`/`widen_column` 2690-2810 (121); `same_data_type_shape` 3758 (21); `ensure_table_head` 3697-3756 (60) | Widen columns with their own `Maintenance::Widen` version; add new fields; read a part at its `schema_version`; lazy declare with fixed system schemas | Schema unify (5.12-5.15) | c | | 130 |
| P11 | Post-commit bookkeeping | `after_commit` 2984-3365 (382) | Record Job→Id refs and done sets that feed P6; `calls_recent` pending; coverage resolve/park; notice; version row; index/compact/upkeep/move triggers; catalog txn after unlock | Notices, coverage, catalog | a | Blob and cache index triggers are copy-paste (3215-3251 vs 3253-3290). The two coverage passes 3100-3157 repeat the version assignment twice | 150 |
| P12 | Committed notice | `notice` 3367-3417 (51) | Manifest delta, schema change, appended fragments, ranges, `calls_recent` pending rows | Live readers, follow | c | Ranges drive `LiveLog::committed` eviction on nodes | 40 |
| P13 | Output tags | `maybe_spawn_final_tags`/`tag_alone` 3419-3500 (82); settle tag part 739-770 | Job refs (`t@job`) once every writer is Done or Cancelled, never during Relet | Version refs | c | `is_final_writer` duplicated (3423, 4916) | 50 |
| P14 | Settle and job end | `settle` 700-780 (81); `wait_for` 1651 (13); `end_job` 1587 (20). Total ≈121 | Wait until queues, catalog writes, records and tags are done | Job completion | a | `wait_for` polls every 50 ms in addition to the Notify | 60 |
| P15 | Restart recovery from Lance | `recover` 782-958 (177); `properties` 4947-5012 (66) | Rebuild prefixes, outputs, codes, pending calls and coverage from version properties | Coordinator restart / catalog loss | c | `fg.codes` and `limited` are written to the catalog at plan time (`plan.rs:2325`, `2453`) and again copied from properties to the catalog in `recover` 879-888. Keep one source of truth or document why both exist | 120 |
| P16 | Background maintenance loops | 1034-1271 (238) | Compact, index upkeep, blobs `hash_idx`, cache `__fg_key_idx`, `calls_recent` move | Maintenance | a | Five copies of the same dirty/running/respawn loop. Table-kind checks by string prefix appear 13 times (1035, 1090, 3349, …) | 120 |
| P17 | `calls_recent` sidecar and pending records | `move_calls_once` 1272-1357 (86); `pending_events_batch` 5042 (33); `CALLS_RECENT` paths in submit/after_commit/properties | Hit-only and records-only calls reach `fg.calls` followers within ≈50 ms without an `fg.calls` commit each | Follow on `fg.calls` | c (shape) / a (impl) | Keep the latency guarantee; the mechanism can be a generic "log table with move" | 80 |
| P18 | GC/compaction protection | `open_fragments*` 1020, 1371-1413, 5189-5234; `live_files` 1435; `deleting` 1608. Total ≈200 | Never compact or GC fragments a running column writer or a queued OpFiles part still targets; refuse parts whose blobs GC is deleting | GC safety | c | | 100 |
| P19 | Codec helpers | Remaining setters, accessors and helpers: 960-1033, 1568-1637, 3655-3696, 3780-3898 small fns, 5014-5144. Total ≈447 | | | a | | 50 |

### 2.2 Planning (`plan.rs`, 3,526 non-test)

| # | Mechanism | Where (lines) | Purpose | Feature | Class | What a generic version must still handle; notes | Target |
|---|---|---|---|---|---|---|---|
| L1 | Submit | `plan_as` 106-238 (133) | Blob/bundle uploads, `RunningCalls` claim loop, restore views, `record_plan`, publisher setup | `p.run` | a | Post-plan setup (`outputs`/`job_column_writers`/`job_of_bases`/claim/`jobs.start`) is duplicated in `server.rs` `recover_jobs` ≈680-719 | 90 |
| L2 | Plan orchestration | `plan_at` 249-600 (352) | Listed/live tables, fixed versions, key inputs (tombstones, recorded identities), streaming plan, hits, resume, recipes, value-node inputs, stores, slices, view keys, then the downstream passes | Planning | a (plus b calls) | Becomes one pass: per call, compute key → decide hit/continue/rewind/new | 200 |
| L3 | Lease spec construction | `lease_spec`/`lease_local`/`prepare_lease`/`build_lease(_with)` 601-1081 (480) | Heads, caches, credentials, secrets, bundle, routes per lease | Leasing | a | `prepare_lease` re-runs `orphans` (catalog reads) on every lease | 280 |
| L4 | `keep=` | `kept_keys` 1082-1166 (85); `stored_op_key` 1167 (24) | Map new code to a stored key; refusals | `keep=` | c (refusals are b) | The "only plain per-row 1→1" refusal (1112) is shape special-casing that a call model could lift (the contract's per-parent requirement) | 80 |
| L5 | Upstream and stale checks | `check_upstream` 1191-1514 (324); `uncomputed_and_readers` 3012-3123 (112) | Version refs valid; stored prerequisites not stale or uncomputed; incomplete samples | Refusals | c | Texts are API-visible (`PlanError`) | 250 |
| L6 | Input resolution | `declared`, `reopened_editable_reads`, `external_inputs`, `read_heads` 1515-1645 (131) | | Run rule, external snapshots | a | | 100 |
| L7 | Stored view restore and incremental views | `incremental_views` 1646-1804 (159); `restorable_view_version`/`restore_views` 2545-2686 (142); `view_facts` 2936-3003 (68) | A view's call key hit restores version v; a row-local view maintained incrementally | Stored views | b | In a call model a view is a call: restore = hit, incremental = continue over cursor. Must keep: drops since v, unread-column-only commits, `SetBased` refusal (2983) | 150 |
| L8 | Skip sets and coverage | `uncovered` 1805-2013 (209); `coverage_of` 2014-2135 (122); `skipped_hits` 2136-2218 (83); `consumer`/`coverage_key` 3169-3236 (68) | Decide which stages run and which fragments are covered; count hits | Per-row cache, fragment coverage | b + c | Three passes re-derive the same "skipped" set (hit loops, call hit, Of-of-hit). Fragment coverage itself is c (it avoids reading unchanged fragments) | 200 |
| L9 | 1→N orphans | `orphans` 2219-2293 (75); `expand_calls` 3307-3327 (21) | Children tables whose last writer was another job | Expand | b | Call model: obsolete tails = the `replaces` rule | 30 |
| L10 | Job record | `record_plan` 2294-2466 (173) | Job row, graph, code, views, tables, recipes, `keep_cells`, ops, identities, codes, writers | History | c | | 140 |
| L11 | Head and version helpers | `input_head`, `cache_head`, `rows_in_lease`, `current_recipes`, `fixed_table_state`, `sibling_table_version` 2467-2544, 2687-2820 (≈212) | | | a | | 150 |
| L12 | Refresh slices | `evaluate_slices` 2821-2893 (73) | `refresh={op: view}` | refresh | c | | 60 |
| L13 | Free helpers | 2894-3526 rest (≈456) | `stored_code`, `external_reads`, `step_name`, `defined_recipes`, `upstream_*`, `outputs`, `job_column_writers`, `job_of_bases` (Of-table→base for BasePos), `find_yield_fragment` | | a | `job_of_bases` exists only for P6 BasePos | 150 |
| L14 | Running-call claim | `RunningCalls` 47-69 (23) | A second job with the same call key waits, then replans | Stale/duplicate work | c | | 25 |

### 2.3 Streaming planning (`coordinator/src/streaming.rs`, 1,471)

| # | Mechanism | Where (lines) | Purpose | Feature | Class | What a generic version must still handle; notes | Target |
|---|---|---|---|---|---|---|---|
| S1 | `CallPlan`s and identities | `plan` 44-147; `loop_plans` 186; `worker_count`/`ranks`/`code_key`/`recorded_op_key` 149-184. Total ≈162 | CallPlan only for Source/single-call/RowStream/ExpandStream/Actor (65-70); write identities | Streaming keys | b | In a call model every op gets a CallPlan. `worker_count` duplicates `keys.rs:485`; the writers hash (118-119) re-implements `keys.rs:377` `writers_key` | 80 |
| S2 | Call and loop hits | `call_hits` 208-263; `loop_hits` 267-296. Total ≈92 | Catalog `find_call`/`latest_call` per key; per-bucket for `by=`; skip actors | Cache | b | One hit lookup per call key. `by=` needs a batched lookup (the 4,096-bucket comment at 226) | 30 |
| S3 | Resume decision, single call | `resume_points` 302-568 (267) | Actor/refresh/no-resume `replaces`; diff → `resume_rule`; killed-run recovery from `last_yield_of_type`; the unwritten-call path | Resume/continue/rewind | b + c | `replaces = (prev.id, MIN, MAX)` written 5 times; `find_call`→`latest_call` fallback twice (333, 402); same-key identity check twice (495, 560). Must keep: killed run committed checkpoints without a catalog row; the Of-table cap `max_call_pos` | 450 (S3-S7 together) |
| S4 | Input diff | `diff_single_call` 592-699 (108); `resolve_old_version` 569 (23) | Grew / changed-before offset / any-change / force-new via `changed_ids` | Rewind on edits | c | Arrival-order passes always rewind to 0 (611; per bucket at 1020). Multi-pass → new call | ↑ |
| S5 | Resume decision, `by=` buckets | `resume_by_buckets` 700-1097 (398) | The S3/S4 logic re-implemented per bucket, with batched diffs | `by=` | b (duplicate) | A generic rule over (call key, cursor, checkpoint) applied per bucket subsumes it. Must keep: the batched diff (one diff per (table, old_v), 775-800) | ↑ |
| S6 | Committed yields and cursor helpers | `committed_yields` 1098-1186; `first_changed_offset`; `bucket_of`; `batch_id_pos_bucket`; `max_call_pos`; `last_unwritten_call` 1187-1357. Total ≈260 | Read checkpoints from yields tables | `_cursor` | c | | ↑ |
| S7 | Hit pruning | `drop_missing_hits` 1358-1437 (80); `cursor_positions` 1438 (34) | Drop hits whose stored output is gone | Cache correctness | b | | ↑ |

### 2.4 Leases (`leases.rs`, 1,639 non-test)

| # | Mechanism | Where (lines) | Purpose | Feature | Class | What a generic version must still handle; notes | Target |
|---|---|---|---|---|---|---|---|
| E1 | Job and lease state | `Jobs`/`JobState`/`LeaseRecord`/`LeaseStatus`/`LeaseClock` 28-157 (130) | | Leasing | a | `LeaseStatus{Running,Done,Fenced}` (68) mirrors the publisher's `GenState` (`publish.rs:84`). Generation state is tracked twice (`JobState.leases` and `JobPub.leases`) and synced by calls | 80 |
| E2 | Partitioning | `partition_leases` 158-210; `tiles`/`give`/`narrow`/`set_input`/`splittable_set`/`worker_nodes_for`/`set_fragments` 211-509. Total ≈352 | Split sets by fragments or rows across nodes; keep previous boundaries | Scale-out | a | | 250 |
| E3 | Lease a job | `lease_job` 566-839 (274); `start_lease` 840-946 (107) | Placement → per-node sets → generations → routes → `LeaseSpec` push | Leasing | a | Active-stage filter duplicated (725, 1130, 1218; `plan.rs` 205, 637, 3416) | 250 |
| E4 | Release / relet / rejoin / done | `release` 947-1014; `rejoin`; `lease_done`; `maybe_end` 1015-1115. Total ≈169 | Fence → settle → replan → re-lease | Fenced commits, stale retries | c | Replan after fence must see committed ranges (`publisher.ranges`) | 140 |
| E5 | Work stealing | `rebalance` 1116-1173; `shrunk` 1174-1309; `progressed`. Total ≈214 | Shrink a holder, lease the tail to an idle node | Throughput | a | | 150 |
| E6 | Liveness | `watch_leases` 1330-1477; `node_lost`; `stalled`; `node_is_silent` 1636. Total ≈237 | Evict silent nodes or stalled leases | Resilience | c | | 170 |
| E7 | Cancel and end | `cancel_job`/`end_job` 1561-1633 (73) | | | a | | 60 |

### 2.5 Jobs, host, server and the rest

| # | Mechanism | Where (lines) | Purpose | Feature | Class | Notes | Target |
|---|---|---|---|---|---|---|---|
| J1 | Job records and progress | `jobs.rs` 82-351 (270) | In-memory job records, progress persist, recipe conflict | Job API | a | | 180 |
| J2 | Finish | `jobs.rs` 352-477 (126) | Settle, status, outcome, input tags, compaction | Job end | c | | 100 |
| J3 | Owner lock / orphan fail | `jobs.rs` 59-81, 478-571 (117) | Test-mode crash detection | Embedded mode | c | | 80 |
| J4 | status/wait/cancel/pin/progress | `jobs.rs` 572-669 (98) | | Job API | a | | 80 |
| J5 | Error recording | `jobs.rs` 670-733 (64) | | errors | a | | 40 |
| J6 | Hit-only job records | `finish_hit_only` `jobs.rs` 734-862 (129) | Writes `fg.calls` rows for loop hits and call hits when nothing ran | Cache visibility | b | With one call model, hits are recorded by the same path as run calls | 30 |
| J7 | Input tags | `tag_inputs`/`tag_input_table` `jobs.rs` 920-991 (72) | `t@job` for read-only inputs, including cross-project | Version refs | c | Second tag writer beside `publish.rs` `tag_alone` | 50 |
| J8 | Progress JSON, outcome | `jobs.rs` 1008-1086 (79) | | | a | | 60 |
| H1 | ProjectHost open | `host.rs` 41-552 (512) | Store, catalog, tables, `CounterBlock`, `CatalogView`/`Fleet` adapters | | a | | 350 |
| H2 | Store options, definitions, actor `call` | `host.rs` 553-739 (187) | | Actors | a | | 140 |
| H3 | Declare and indexes | `host.rs` 743-951 (209) | `declare`, `define_view`, store placement, `upkeep_indexes` | Tables | c | `upkeep_indexes` 918 duplicates `publish.rs` `maybe_upkeep` 1089 | 150 |
| H4 | Edits and metadata ops | `host.rs` 952-1291 (340) | `edit`, `sync_literal`, `blob_rows`, `drop`, `delete_recipe`, `rename_column`, `rename_table` | Storage API | c | Deletes go through `submit_edit` → P7/P8 | 260 |
| H5 | GC | `host.rs` 1292-1400 (109) | Uses P18 protection | GC | c | | 100 |
| H6 | SQL, stored recipes | `host.rs` 1401-1515 (115) | | SQL | a | | 90 |
| H7 | Diagram glue | `host.rs` 1516-1600, 2046-2362 (~400) | Status fill, history merge, samples | `fg graph` | a | Overlaps `graph/diagram.rs` | 200 |
| H8 | Secrets, worker registration | `host.rs` 1612-1643 (32) | | | a | | 30 |
| H9 | Blob ingest | `host.rs` 1644-1857 (214) | `put_blobs`, `put_blob_bytes`, `put_blob_bytes_bg`, `blob_path`, `call_blob`… | Blobs | a | Four ingest entry points | 120 |
| H10 | Head at version/job ref | `host.rs` 1858-1942 (85) | | Version reads | c | | 80 |
| H11/H12 | Live status; test-mode `ControlPlane` | `host.rs` 1943-2045 (103) | | Embedded mode | a | | 70 |
| V1 | Server state and `JobLog` | `server.rs` 47-210 (164) | Durable job queue file | Restart | c | | 120 |
| V2-V4 | Credentials, control push pipe, `ConnCtx`, `inline_ids` | `server.rs` 210-500 (290) | | Transport | a | | 230 |
| V5 | Start and recover jobs | `server.rs` 501-719 (219) | Replan and requeue after a coordinator restart | Restart | c | Duplicates `plan_as` post-plan setup | 170 |
| V6-V7 | Connections, auth, RPC dispatch | `server.rs` 719-1405 (687) | | | a | | 480 |
| V8 | Publish pipe | `on_publish` `server.rs` 1406-1562 (157) | Per-pipe reorder (`accept`/`released`), reply cache for duplicates, ordered submit chaining, ownership check (lease node = sender) | Fenced commits, stale retries | c | A second dedupe layer beside P1 `resend`. Candidate merge; not proven redundant (reconnect may need both) | 120 |
| V9-V10 | Uplink, upload, routing, relay, tickets, store RPCs | `server.rs` 1563-2230 (668) | | | a | | 500 |
| N | Nodes, fleet, store probes | `nodes.rs` 1-1017 (1,017) | | Fleet | a | | 750 |
| PL | Placement | `placement.rs` 1-665 (665) | Labels, GPUs, memory, producers first | Placement | a | `placement.rs:625` repeats the hit predicate | 500 |
| AC/SE/VE | Actors, secrets, version | `actors.rs` 142, `secrets.rs` 124, `version.rs` 104, `lib.rs` 26 | | | a/c | | 346 |

### 2.6 fg-graph (4,611 non-test)

| # | Mechanism | Where (lines) | Purpose | Feature | Class | Notes | Target |
|---|---|---|---|---|---|---|---|
| G1 | `GraphIndex`, run rule, stage sets | `index.rs` 1-725 (725) | Lookups, `inputs`, `listed` (476-600, the run rule), `editable_reads`, `stage_sets` 670 | Run targets | c (rule) / a (lookups) | | 500 |
| G2 | Reads, deps, loops | `loops.rs` 1-389 (389) | Reads/deps per node, SCCs, SQL text scan (`selects_all` 249-382) | Feedback loops | c | `selects_all` is a hand-written SQL scanner; check it against `fg_store::sql::classify` (not verified) | 250 |
| G3 | Call keys | `keys.rs` 1-523 (523) | `Identities`: node, table, column, loop, writers keys; tombstones; `derive` | Cache keys | c | Shape-dependent parts are small (whole rows vs whole stream, ranks) | 400 |
| G4 | Plan refusals | `checks.rs` 23-360 (`PlanError` + `Display`), 362-1107; 1,107 in total (`loop_and_follow` 583, `listing` 648, `keep_refresh` 718, `stale` 737, `views` 875, `writers` 958, `costs`, `workers`) | Every refusal that needs no I/O | Refusals | c | `step_name` duplicates `plan.rs:3004`. `LoopOwnStream` (590) is shape-specific but a real refusal | 800 |
| G5 | Cursor and resume rule | `streaming/cursor.rs` 1-166; `streaming/resume.rs` 1-99 (265) | `CallCursor` (passes, order, skipped), `resume_point`, `resume_rule` → Hit/Continue/Rewind/New | `_cursor`, resume | c | This is already the "one rule" of the call model; the coordinator's S3-S7 is the glue around it | 250 |
| G6 | `LiveLog` | `streaming/live.rs` 1-650 (650) | In-job live log with spill, arrival/table order, edits rewrite (`delete` 188), eviction on commit (`committed` 330) | Follow, live reads, deletes in live inputs | c | Runs on the node, not in planning; it is misplaced in the "no I/O" crate (it spills to a file) | 500 |
| G7 | Diagram | `diagram.rs` 1-920 (920) | `fg graph` boxes and edges | `Project.diagram` | a | Combine with H7 | 500 |

---

## 3. Duplicated logic (file:line)

1. **Whole-ack claim and coverage `FragmentRef::Job` resolution, four copies.**
   - `publish.rs:2284-2320` (create-direct path)
   - `publish.rs:2626-2665` (general path)
   - `publish.rs:3100-3157` (after_commit, which itself repeats the version-assignment block twice)
   - `publish.rs:790-806` and `836-845` (recover)
2. **Five copies of the dirty/running background loop:** `publish.rs:1034`, `1089`, `1167`, `1204`, `1245`. The blobs and cache index *trigger* blocks are copy-paste: `publish.rs:3215-3251` vs `3253-3290`.
3. **Edit Append vs Edit Update** in `build`: `publish.rs:2390-2465` vs `2466-2524`. The `file_schemas` insert loop appears at 2259, 2455, 2496 and 2940.
4. **Error tails of `run_cycle`:** `publish.rs:2047-2058` vs `2073-2084`.
5. **`is_final_writer` closure:** `publish.rs:3423` and `4916`.
6. **"Tables holding this job's queued parts" scan:** `publish.rs:708`, `1551`, `3445`, `4266`.
7. **Table kind by string prefix** (`fg.`, `cache:`, `BLOBS`, `CALLS_RECENT`): 13 sites in `publish.rs` (1035, 1090, 2206, 2237, 2896, 2904, 3253, 3349, …). This should be an enum.
8. **Hit predicate `by.is_none() && hits.contains(&0)`:**
   - `plan.rs:416`, `817`, `1824`, `1840`, `2039`, `2164`
   - `streaming.rs:357`, `1380`, `1395`, `1418`
   - `placement.rs:625`
9. **Refreshed closure:** `plan.rs:359`, `streaming.rs:280`, `310`, `1370`.
10. **Resume-path repeats in `streaming.rs`:**
    - `replaces = (prev.id, [MIN], [MAX])`: 5 sites
    - `find_call`→`latest_call` fallback: `streaming.rs:333` and `402`
    - same-key identity check: `streaming.rs:495` and `560`
    - single-call diff vs per-bucket diff: `streaming.rs:592` vs `700`
11. **Active-stages set:** `plan.rs:205`, `637`, `3416`; `leases.rs:725`, `1130`, `1218`.
12. **Skip-set derivation, three passes:** `plan.rs:1805` (`uncovered`), `2014` (`coverage_of`), `2136` (`skipped_hits`). The loop-hit count appears at 2030 and 2149.
13. **Graph helpers:**
    - `worker_count`: `coordinator/streaming.rs:149` = `graph/keys.rs:485`
    - `step_name`: `plan.rs:3004` = `checks.rs:396`
    - writers key: `coordinator/streaming.rs:118-119` re-hashes `graph/keys.rs:377-390`
14. **Post-plan job setup:** `plan.rs:190-235` vs `server.rs` `recover_jobs` ≈680-719.
15. **Generation state:** `leases.rs:68` `LeaseStatus` vs `publish.rs:84` `GenState`.
16. **`fg.codes`/limited:** persisted to the catalog at `plan.rs:2325` and `2453`, then copied back from Lance properties in `publish.rs:879-888`.
17. **Index upkeep:** `host.rs:918` `upkeep_indexes` vs `publish.rs:1089` `maybe_upkeep`.
18. **Orphans:** computed in `plan_at` and again in every `prepare_lease` (`plan.rs:712+`).
19. **Publish dedupe:** `server.rs:1406-1450` (pipe reply cache) and `publish.rs:3799` `resend` plus per-part skips in `submit` 437-466. This is a candidate, not proven redundant.

---

## 4. Must keep: the failure points of earlier redesigns, mapped to today's code

- **Deletes and upserts.**
  - Code: `tail_check` `publish.rs:3899`; `id_task`/`check_ids` 1798-1928; `resolve_deletes`/`resolve_pos_deletes` (fg-store) called from `build` 2382, 2427 and `build_part` 2930.
  - `take` splits a cycle before an `Edit::Update` (`publish.rs:4859-4873`), so an update reads committed rows.
  - The same-cycle append+delete resolves against `x.earlier`.
  - The obsolete-tail `replaces` rule (`streaming.rs` S3).
  - `LiveLog::delete` (`live.rs:188`), so live readers see deletes of rows already in the log.
  - A generic sequencer needs an "earlier writes in this cycle" view and a committed-id probe.
- **Follow and loop ordering.**
  - Code: leased/committed `_pos` prefix per (job, table, producer) (`publish.rs:1453`, `4095`, `5167`); the `Rows` wait; the `BasePos` wait for Of tables (`waits_of` 4157, `met` 4252); notice `ranges` → `LiveLog::committed` (`live.rs:330`); loop SCCs (`loops.rs:164`); `loop_and_follow` refusals (`checks.rs:583`).
  - Forced mutual waits (`mark_ready` 4501) prevent deadlock when two tables of one job wait on each other.
- **Stale retries.**
  - Code: `gen_check`; `GenState::Fenced`; `fence` → `drain`; `resend` with `done`/`committed_seq`; the pipe reorder and reply cache (`server.rs:1406`); the owner check (lease node = sender, `server.rs` ≈1490); `RunningCalls` (`plan.rs:47`).
  - No final tags during Relet/Handoff (`take` 4910-4925).
  - The same-job same-`_pos` no-op in `tail_check`.
  - Killed-run checkpoint recovery (`streaming.rs` ≈470-540, `last_yield_of_type` plus identity check).
- **`_cursor`.**
  - Code: deferred PUT of cursor-bearing parts until their `Rows` dependency is met (`publish.rs:1697-1707`); `committed_yields` (`streaming.rs:1098`); `cursor_positions` (1438); the Of-table cap `max_call_pos` (1281); `CallCursor` passes, order and skipped (`cursor.rs`).
  - Arrival-order passes always rewind to 0 (`streaming.rs:611`, `1020`).
- **Set-based readers in the same log as inputs.**
  - Code: `ViewShape::SetBased` (`plan.rs:2983`); `checks.rs` `views` 875 and `loop_and_follow`/`not_followed` 533-648; `LiveLog::order` arrival vs table (`live.rs:323`); `FollowNeedsComplete`.
  - A set-based consumer of an endless live op output is refused; grouping over unlisted editable inputs is allowed.
- **Also keep:**
  - Widen/new-field versions (P10).
  - Coverage `carry`/`abort_carry` around rewrites (`publish.rs:2060`, `2071`).
  - `recover` from Lance properties (P15).
  - Output and input tags (P13, J7).
  - Hit-call records reaching `fg.calls` followers within ≈50 ms (P17).
  - GC/compaction protection of open fragments and in-flight files (P18).
  - `JobLog` plus `recover_jobs` (V1, V5).
  - Lease liveness (E6).
  - All `PlanError` texts (G4).

---

## 5. Estimate summary (non-test lines)

| Group | Now | Target | Removed mainly by |
|---|---|---|---|
| `publish.rs` | 5,235 | ≈2,300 | Dedup (#1-#7), collapsing P6 wait kinds (needs positional column addressing), dropping the P9 partial merge under the same prerequisite |
| `plan.rs` | 3,526 | ≈1,900 | One skip/hit pass (L8), views as calls (L7), no orphans (L9) |
| `coordinator/streaming.rs` | 1,471 | ≈560 | One resume rule applied per bucket (S3-S7) |
| `leases.rs` | 1,639 | ≈1,100 | One generation-state owner, shared active-stage helper |
| `jobs.rs` | 1,086 | ≈620 | No `finish_hit_only` |
| `host.rs` | 2,362 | ≈1,590 | One blob-ingest path, diagram glue merged |
| `server.rs` | 2,230 | ≈1,620 | Shared post-plan setup, transport kept |
| `nodes`/`placement`/`actors`/`secrets`/`version`/`lib` | 2,078 | ≈1,600 | Small |
| **coordinator** | **19,627** | **≈11,300** | |
| **graph** | **4,611** | **≈3,200** | Diagram merge, helper dedup; `LiveLog` and the resume rule stay |
| **total** | **24,238** (+2,962 tests) | **≈14,500** | |

**Where the ≈9.75k removed lines come from.** These figures sum (now − target) over the rows of each class. About 345 non-test lines in leases, jobs, host and server are not attributed to any row.

| Class | Now | Target | Removed |
|---|---|---|---|
| (b) shape special-casing | ≈3,700 | ≈1,390 | ≈2,310 |
| (a) generic | ≈12,300 | ≈7,480 | ≈4,830 |
| (c) required | ≈7,890 | ≈5,620 | ≈2,280 |

The (b) removal breaks down as:
- S1-S7: ≈1,010.
- L7-L9: ≈570.
- J6: ≈100.
- P6 + P9: ≈730. This part depends on the prerequisite that column parts address rows by (base, `_pos`).

The (a) and (c) reductions come from deduplication (§3), merged plumbing and shorter code. The call model does not remove them. They are estimates, not measured, and they assume the deduplications in §3 are actually done.
