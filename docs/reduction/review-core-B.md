# Review B of next/CORE-MODEL.md (2026-11-30)

**Verdict: REJECT. 9 blockers.**

The direction is sound: one change model (deltas plus read logs), and one hit/continue/rewind/new rule. As written, though, the model depends on three things that do not hold:

- `_pos` is a deterministic, collision-free function of what was read.
- The generation fence is the only check the sequencer needs.
- Table order is the only order readers need.

Each of the five earlier failure categories reappears in a concrete scenario. The line budget also assumes that mechanisms still required are removed.

## Earlier failure categories

| Earlier failure | Resolved? | Where |
|---|---|---|
| Deletes slipping past checks | No | B3 (in-flight cell resurrects a deleted or updated row; no `_id` uniqueness), B8 (cell commits as deltas) |
| Follow/loop ordering | No | B4 (endless producers never release in table order), B2 (yield order ≠ `_pos` order) |
| Stale retries | No | B1 (non-deterministic `_pos` defeats idempotent replace), B5 (obsolete tails survive a retry) |
| `_cursor` validity | No | B6 (read log ≠ today's cursor; checkpoints can commit ahead of the input they read; O(rows) read log) |
| Set-based readers committed alongside inputs | Partly | B7. Reading committed snapshots fixes the old bug. "Covers" is undefined, the cost is O(table) per advance, and a documented refusal is silently lifted |

## Blockers

### B1. Derived `_pos` is not deterministic, so "idempotent replace" does not dedupe (§2.2, §2.6)

§2.6 removes all three dedup sites on the grounds that "the same input always gives the same positions". The one-stream rule `call_pos ++ [pass] ++ last_read_pos ++ [k]` makes a yield's position depend on how far the call had read when it yielded. For calls that read in a background thread, that is timing.

`test_loops.py` shows the pattern: `play` wraps `checkpoints` in `Latest`, which iterates on a daemon thread. DataLoader-style prefetch, async generators and agent tools behave the same way.

Scenario:
1. Gen 1 runs `play` for player 0 and yields `_id "0:5"` after its thread has read checkpoint `[3]`, so `_pos = [0, 0, 3, 2]`.
2. The 1→N/stream chunk containing `0:5` commits.
3. The node is partitioned away. The coordinator fences gen 1 and leases gen 2.
4. Gen 2 replays `play` (no `resume`), and its thread has only read checkpoint `[2]` when it yields `0:5`. So `_pos = [0, 0, 2, 5]`.

Result: two rows with `_id "0:5"` in `episodes`. Nothing in §2.6 notices, because the positions differ. This contradicts:
- contract/model.md "Duplicate ids are rejected"
- `test_sim_a_lost_machine_leases_move_and_rows_commit_once`
- `test_a_killed_producer_leaves_the_consumer_no_duplicates_or_gaps`

The same happens with `call_pos ++ [r, k]` when several live inputs are interleaved by arrival time.

The doc must either keep an `_id`-based reconciliation (P5 tail plus committed probe) or prove positions deterministic. It cannot prove that while Python may read on another thread (see §8 Q2).

### B2. The position table is neither prefix-free nor order-preserving, and positions collide (§2.2)

- **Yields before the first read.** `last_read_pos` is empty, so the position is `[pass, k]`.
  - Trace: pass 0 yields A, so A is at `[0,0]`. It yields B, so B is at `[0,1]`. It reads input row `[0]` and yields C, so C is at `[0,0,0]`.
  - Lexicographic order is A `[0,0]` < C `[0,0,0]` < B `[0,1]`. Table order is A, C, B instead of A, B, C.
  - `[0,0]` is a prefix of `[0,0,0]`, so the "Invariant (needs review)" is false.
- **Collision across `by=` buckets.** A bucket is a call with empty `call_pos` that uses the one-stream rule.
  - Two buckets that each yield once before reading both produce `[0, 0]`.
  - §2.6 treats the second publish as an "idempotent replace", so bucket B's row silently overwrites bucket A's.
  - The same thing happens when buckets yield after a read of the same input row. That cannot happen with one `by=` input, but it can when buckets also read a shared non-partitioned stream.
- **Out-of-order reads.** When reads are not in table order (arrival order; see B4), a later yield gets a smaller position than an earlier yield of the same call. The call's own output is then reordered.
- **Views are not covered.** The table has no row for views: `UNION ALL` of two tables gives two rows at `[0]`, and joins are also missing. Today's code knows views with several sources emit separate arms (`node/src/execution/runtime.rs` `emits_unordered`: `NodeKind::View { sources }`). The implementer would have to invent the rule, which breaks criterion 5.
- **Writer index.** `writer_index` assignment is unspecified. If it follows definition order, adding or removing a writer renumbers every row of the table, which then counts as a full delete plus insert.

### B3. Deletes and updates slip past the only fence; `_id` uniqueness is gone (§2.1, §2.6)

The generation fence rejects only stale leases. A part from a current lease that was computed from an input version older than a committed delete or update is applied unchecked. Updates keep `_pos`, and computed columns are keyed by `_pos` (§5), so the stale value lands on the new row.

**Scenario U (update):**
1. Follow job with `t["y"] = f(t.x)`. Row `a` is at `_pos [0]` with `x=1`, and worker W1 is computing `f(1)`.
2. The client calls `update("a", x=2)`, which commits as v2 (delete plus insert at `[0]`). The node schedules `f(2)` on W2.
3. W2 finishes first and commits `y=f(2)` at `[0]`.
4. W1's part `y=f(1)` at `[0]` arrives. Its generation is current, so §2.6 applies it as an "idempotent replace".

Final table: `x=2, y=f(1)`. That is wrong, and SQL shows it, because the recipe is unchanged.

Today `take` splits the commit cycle before `Edit::Update` and checks ids (inventory §4, "Deletes and upserts"). The model has no replacement.

**Scenario D (delete, live reader):**
1. `items` (editable) → `clean` (1→1) → `train` (stream, follow).
2. The client appends `a`. `clean` computes `a'`, and `train` reads `a'` from the live edge.
3. The client deletes `a`. The `clean` stage turns the delete delta into the retraction "delete `_pos [n]`", which commits before the in-flight `a'` part.
4. The `a'` part is applied after the retraction, so `a'` is resurrected.

Result: `clean` keeps a row for a deleted input forever. `train` read `a'` but never sees a retraction, so it does not rewind. This contradicts `test_follow_job_derived_rows_follow_deletes` and `test_a_follow_job_rewinds_when_a_row_it_read_is_edited`.

The same applies to 1→N chunks of a parent deleted mid-expansion: orphan children commit after the prefix retraction.

**Fix the doc needs:**
- Every part carries the input version(s) it was computed from.
- The sequencer drops or retracts rows whose input positions were deleted or updated in (that version, head].

This is the P5/P7 work ("earlier writes in this cycle" plus a committed probe), and it is not budgeted.

**`_id` uniqueness:**
- Two 1→N parents, or two `by=` buckets, that yield the same `key` produce two rows with one `_id`. The contract says "duplicate output ids can fail execution", and P5 rejects a child under a different `_parent`.
- An editable `append` of an existing id gets a fresh `[n]` and duplicates the id. Contract: "Duplicate ids are rejected".
- The model removes the committed-id probe with no replacement.

### B4. Table-order release below the live frontier starves or deadlocks endless producers (§2.5, §3 "Ordering across calls")

§2.5 says the live frontier is "the lowest input position it has not finished; a reader that needs table order releases rows below it. This is the only reorder rule."

Scenario (`test_rl_loop_runs_as_one_node_and_ends_when_the_trainer_returns`):
1. `play` is a row-plus-stream call per player. Player 0 is at `[0]` and player 1 is at `[1]`. Both are endless.
2. `play`'s live frontier is `[0]` forever.
3. Every episode of player 0 has `_pos [0, …]`, which is not below `[0]`. Read literally, nothing is ever released.
4. `train_rows` → `batches` → `train` never gets a batch. The loop never ends and the test hangs.
5. If the rule is relaxed to "release the unfinished call's own rows in order", player 1's episodes (`[1, …]`) are still never released while player 0 runs. The trainer trains on one player, and `test_co_training_two_trainers_read_each_other` and every multi-actor RL setup change meaning.

Today this works because a live log switches to `ReadOrder::Arrival` when rows arrive out of table order (`graph/src/streaming/live.rs:321,506`), and producers with concurrent arms are marked `emits_unordered`. The cursor records arrival-order passes, which always rewind to 0 (inventory: `streaming.rs:611`).

The model deletes arrival order without saying what an endless multi-call producer's reader sees. Reintroducing it breaks the B2 position rule (non-monotone `last_read_pos`), and it also breaks the B6 read-log compression.

### B5. Obsolete tails survive retries and continuations (§2.4, §2.6)

§2.4 retracts outputs only when input deltas trigger a rewind or a new call. Neither a stale retry within a job nor a "Continue from the last checkpoint" retracts the previous attempt's outputs after the checkpoint.

**Scenario R (retry):**
1. A stream trainer with `resume` yields `Loss` rows 0..199 and a checkpoint at row 99.
2. Rows up to 199 commit, then the lease is lost.
3. Gen 2 continues from the checkpoint at 99. It is non-deterministic (shuffled sampling or `Latest`), so it yields different counts or reads per step. It writes rows at positions that partly overlap the old ones and partly do not.

Result: old rows at positions gen 2 never rewrites stay in `metrics`, interleaved with the new attempt. This contradicts:
- contract streaming.md: "Rewinding replaces invalid output tails; it does not simply append another copy of the old attempt's yields"
- `test_a_restarted_trainer_keeps_only_its_last_attempts_yields`
- `test_a_first_run_whose_trainer_restarts_keeps_only_the_last_attempts_yields`
- `test_failure_without_resume_restarts_and_replaces_yields`

**Scenario C (continue):**
1. The trainer returns after reading `[9]` and yields a final `Summary` at `[0, 9, 1]`.
2. Five rows are appended, and the call continues from a checkpoint at `[8]`.
3. The new run yields `Loss` at `[0, 9, 0]` and then a `Policy` at `[0, 9, 1]`, which "replaces" the old `Summary` with a row of a different type.
4. `run.of(Summary)` now shows nothing for the old row, and `run.of(Policy)` gains a row with the old row's `_id` lineage.

Chunked 1→N has the same problem: gen 2 yields 150 children where gen 1 committed 200, so children `[x, 150..199]` remain. The contract says "remove obsolete tails".

Every restart, retry or continuation must first retract the call's committed outputs after the restart point. Per call, that requires the `_call` column plus a position range (see N4 for its cost).

### B6. `_cursor` validity: the read log is not today's cursor, can run ahead of committed input, and is O(rows) (§2.4, §2.6)

- **It is not today's cursor.** §2.4 says the read log "is the `_cursor` it already stores". It is not: `_cursor` exposes `{"table": "train_rows", "offset": 20}` (`test_rl_loop_runs_…`, last assertion). That is an offset per pass, not a list of `(input, _pos)`. Changing it is a user-visible system-column change (CLAUDE.md rule 3), and offsets and positions behave differently under deletes (offset 20 shifts, a position does not). The doc must say which one `_cursor` shows.
- **Size.** An "ordered list of (input, `_pos`) it consumed" for a trainer over 1B rows is 1B entries. It only compresses to (version, last position) ranges for table-order reads. Arrival-order reads (B4) cannot be compressed, so per-row state would land in call records.
- **Checkpoints ahead of committed input.** §6 claims "Each further step in the same job: 0 round trips; commits overlap", and §3 drops the `Rows` wait.

  Scenario:
  1. Source S (with `resume`) feeds trainer T live in one job.
  2. T reads S rows `[0..99]` from the live edge and commits checkpoint `ck@[99]` and its outputs.
  3. S has committed only up to `[49]`, together with its own page checkpoint at 49. The job is killed.
  4. On rerun, S continues from 49. Its external source has changed (a new page), so rows `[50..99]` have different content at the same derived positions. In the delta these are plain inserts, not updates.
  5. §2.4 classifies them as "otherwise → new call" only if the planner compares against the read log, not against "appends after the read log".
  6. If S is unlisted, it does not run, so T's input delta is empty. T "hits", and its output reflects rows that no committed S version contains.

  `FOR VERSION AS OF call-…` (`test_version_as_of_a_call_is_what_it_read`) then names an S version that does not contain what T read. T's as-of vector cannot be stated, because §2.1 requires the version "whose changes it fully reflects", and no such version exists.

  Fix: either the commit of a part whose read log reaches past a producer's committed range waits (the `Rows` wait, i.e. today's deferred `_cursor` PUT, `publish.rs:1697-1707`), or the doc states another rule. The single reorder rule in §2.5 covers reads, not commits.

### B7. Set-based views under follow: behaviour change, undefined "covers", O(table) per advance (§2.5, §3, §4)

- **Behaviour change.** contract/streaming.md and the tests refuse set-based consumers of endless live op outputs (`test_continuous_jobs_reject_a_set_based_view_over_an_op_output`, `test_continuous_jobs_reject_an_unstored_set_based_view_over_live_inputs`). §3 instead says "recompute when the snapshot advances". The meaning of a currently refused plan changes, and the doc does not say whether the refusal stays.
- **Cost.** The recompute is in full (§8 Q4). The view is `SELECT player, avg(reward) FROM episodes GROUP BY player` over 1B episodes under follow, with a 10 s commit interval. Every 10 s it rescans 1B rows, so work scales with table size rather than with the change (criterion 2). The same holds for `test_follow_job_keeps_a_group_by_over_an_unlisted_editable_table_up_to_date` at scale.
- **"Covers" is undefined.**
  - Scenario: a view joins outputs A and B of two ops over one live editable table `items`. A commits with as-of `items@10` and B with `items@12`.
  - If "covers" means ≥, picking `items@10` with B's version mixes edits 11–12 into one side, so the snapshot is inconsistent.
  - If it means =, B may never have committed a version with as-of 10. Under continuous edits with independent commit cadences, matching versions may never exist, so the view never advances (livelock).
- **Missing per-column as-of.** Computed columns live in their input table, whose as-of vector is empty (editable). §2.1 has no per-column as-of, so a "complete" reader cannot tell that column `y` covers the rows of `t@v`. That is `test_follow_job_never_shows_a_row_appended_while_it_settles_without_its_cells`. The processed-through record in §3 is the natural carrier, but the doc does not connect them.

### B8. Processed-through replaces fragment coverage and loses partial progress; cell commits pollute deltas (§3 "Fragment skipping", §5)

- **Lost partial progress.** "Each (op key, input) records the version it last fully processed." Partial runs never advance that record:
  - A 1B-row run that fails at 99%.
  - A run with `limit=`.
  - `refresh={op: slice}`.
  - A cancelled follow job.

  Scenario: `t["y"] = f(t.x)` over 1B rows. Node 37 of 100 OOMs repeatedly on one partition, so the job ends `partial`. The rerun reads the delta "since never", i.e. all 1B rows, and probes 1B cells, even though 99% are done.

  Today fragment coverage skips covered fragments (`test_a_run_reads_only_the_fragments_edits_changed`, `test_a_rerun_after_an_append_reads_only_the_new_rows`, `test_compaction_keeps_the_coverage_of_what_it_merges`). This breaks "work scales with what changed". The record must be per (op, input, range), which is fragment coverage under another name.
- **Cell commits in deltas.** §2.1 says each version's delta is "rows inserted and positions deleted". A commit of op Y's column cells into `t` is neither, unless it is encoded as updates.
  - If cells are updates, op Z over `t` sees spurious updates on every Y commit and recomputes (contradicting `test_another_ops_cells_in_the_same_fragments_change_no_coverage`), and stream readers of `t` rewind on every computed column.
  - If they are not deltas, readers of column `y` cannot find new cells by delta.

  The doc must define column-level deltas.

### B9. The line budget is not realistic (§7)

| Area | §7 budget | Inventory (with call model already credited) | Gap |
|---|---:|---:|---:|
| node | 15k | ~20.6k (execution 14.3k + rest 6.3k) | ~5.6k |
| coordinator + graph | 10k | ~14.5k | ~4.5k |
| store + core | 12k + share of 4k | 15.2k base / 13.5k aggressive | ~1.7–3.2k |
| Python | 4.5k | ~4.9k | ~0.4k |

REDUCTION.md says the ~63k estimate *already* includes the call model's removal of the per-shape engines (~7.6k node, ~2.3k coordinator). §7 counts that removal a second time.

The remaining items it lists as removable are each still required:
- the dedup sites (B1, B3)
- the wait kinds (B6)
- the reorder variants (B4)
- fragment coverage (B8)
- per-shape resume (B5 tail retraction)

New mechanisms are also unbudgeted: delta records and their compaction, snapshot selection, frontier reporting, per-call retraction, and part input-version checks. A realistic figure is ~58–63k.

## Non-blocking issues

- **N1.** "Editable append `[n]` from a per-table counter advanced once per append batch" reads as every row of a batch getting `[n]`. It should be `[n+i]`, with the counter advanced by the batch size.
- **N2.** Deleted positions "as a bitmap object": positions are `list<int64>`, so the bitmap must be over row addresses. Compaction rewrites those, and so do added fragment ids. A delta-range reader spanning a compaction needs a stable row id (Lance stable row ids and `_row_created_at_version`) or a remap. This is unspecified.
- **N3.** `refresh=` as "synthetic update entries" must be local to the op. If they enter `t`'s delta, every other consumer of `t` recomputes. Refresh must also bypass the cell-cache probe and replace cache entries (`test_refresh_ignores_the_cache`, `test_refresh_replaces_the_cache_entries_of_the_cells_it_computes`). Otherwise an "update" just hits the same cell key.
- **N4.** Rewinding a `by=` bucket retracts "outputs after the checkpoint's position". Bucket outputs interleave with other buckets', so the retraction must filter by `_call` over the table tail. That is O(tail) per bucket rewind, not O(bucket output), and it hurts `test_a_delete_rewinds_only_its_bucket_and_the_others_read_nothing_again` at scale. It needs an index on `_call` or per-call output ranges.
- **N5.** "GC keeps versions named by … processed-through records": an op not rerun for months pins its old version and all pre-compaction fragments, which can double storage. It needs a bound or a rebase rule.
- **N6.** §6 "0 round trips per further step" in a multi-node job: an ordered reader on node B needs producer frontiers from nodes A1..An. Routed through the coordinator, each frontier advance adds a 150 ms hop of latency. It should be piggybacked on the peer data edge.
- **N7.** Actors: "the call log is a table the client writes". If each call must commit before the actor sees it, every call costs at least 2 RTT (300 ms at 150 ms). That contradicts `test_calls_run_before_their_rows_commit` and direct-to-node calls (`test_calls_go_straight_to_the_node`). Who detects the mismatch (client or node) is unspecified, and so is the requirement that a `resume`-typed reply commits before it returns (`test_a_resume_reply_commits_before_it_returns`).
- **N8.** Loop completion: "endless members are stopped with reason 'consumer done', which counts as complete". The doc needs to state that a completion-dependent reader *outside* the loop of such a member (e.g. a later finite run listing `episodes`) sees a complete-but-truncated table, and whether `fg.calls` status stays `cancelled`/`succeeded` as the test asserts.
- **N9.** The doc does not say where per-call read logs and checkpoints live for `by=` with millions of keys. If they live in catalog rows, that is per-row-scale coordinator state. Batched per-(table, old_v) diffs (S5) must stay.
- **N10.** `keep=` for 1→N via "inherit processed-through" needs the parent-complete marker, so that partial parents are not inherited as complete. The doc mentions this only for chunked 1→N hits.

## Answers to §8 open questions

1. **Prefix-free invariant: no.** Counterexamples: pre-first-read yields (`[pass,k]` vs `[pass,lrp,k]`); `by=` buckets yielding before reading (identical positions); `UNION ALL` views. Under arrival-order reads it is also not order-preserving. Fix: tag the position components, e.g. `[pass, 0, k]` before any read and `[pass, 1] ++ lrp ++ [k]` after, and add `by=` bucket and view-arm components. Even then, B1 remains.
2. **Deterministic replay of background-thread reads: no.** The read log records which rows were read, not when the reads happened relative to yields. Replay re-executes Python with different thread timing, so `last_read_pos` at each yield differs, positions differ, and duplicates and gaps follow (B1). Either positions must not depend on read progress for such calls, or reconciliation must be by `_id`.
3. **Caching in-loop per-row calls: safe only for pure 1→1 cells with no live stream argument.** Their cell key covers everything they read. It is not safe for row-plus-stream calls in loops (`tool(question, history=questions)` in `test_a_per_row_op_reads_a_live_stream_inside_a_loop`), whose results depend on live-read timing. It is a documented, tested behaviour change ("cached as a whole", `test_nothing_inside_a_loop_is_cached_on_its_own`), so it needs owner approval and a contract and test change in the same step.
4. **Full recompute of set-based views at 1B rows under follow: no** (B7). Keep the refusal for endless op outputs. For maintained editable inputs, use incremental maintenance for decomposable aggregates (count/sum/min-max with retraction) and refuse the rest.
5. **Delta reads over many versions.** At a 10 s commit interval, one day is 8,640 versions. A reader catching up does one catalog query over 8.6k records and one bitmap GET per version with deletes. That is fine if parallel, but it grows without bound. Add merged range deltas (periodic roll-ups keyed by version range) and a cap per read, and define behaviour across compaction (N2).
6. **Column parts keyed by `_pos` vs the take path.** A sort-merge on `list<int64>` keys for every column read is slower than a positional take, especially for point lookups by `_id`. With updates reusing `_pos`, old parts also attach to new rows (B3 scenario U). Prefer parts attached to fragments at commit, or keyed by Lance stable row id plus row version. Measure before deciding.
7. **Live frontier without per-row coordinator state: yes.** It is one scalar per (lease, producer), and the min over leases is O(leases). It must travel on the peer data edge, not through the coordinator (N6). It does not solve endless multi-call producers (B4), and it says nothing about commits ahead of input (B6).
