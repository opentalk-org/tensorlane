# Review A of next/CORE-MODEL.md (2026-11-30)

**Verdict: REJECT, 12 blockers.**

The direction is right. Deriving positions instead of allocating them, using one hit/continue/rewind rule and one generation fence are all good ideas. The problem is that the draft removes the mechanisms that handled the five historical failure classes, and it does not say what replaces them. Some of those mechanisms are the P5 `_id` probe, the P6 commit-order waits, `Covering`, coverage, arrival-order reads and incremental views. In the scenarios below, a removed mechanism has either no replacement in the doc, or a replacement that gives a wrong result. Where a blocker depends on how the text is read, it says "under the literal text". Where no current test exercises a race, the blocker says so.

Reviewed against these sources:
- the API stub `docs/api/fieldgraph.pyi`;
- the `docs/contract/*` pages;
- `docs/design.md` and `docs/architecture.md`;
- the inventories `next/REDUCTION.md` and `next/reduction/*.md`;
- the tests in `next/tests/test_{loops,streaming,actors,sql,jobs}.py`.

## Historical failure classes

| Class | Resolved? | Where |
|---|---|---|
| Deletes and edits slip past checks | No | B3 (cell keyed by `_pos` lands on the updated row), B4 (children of a deleted parent, downstream orphans), B6 (duplicate `_id`) |
| Follow and loop ordering | No | B1 (pre-read yields invert order), B2 (unbounded `_pos` depth in loops), B7 (multi-writer and UNION ALL ordering) |
| Stale retries | Partly. The generation fence is good. | B5 (tails are never retracted on continue or retry, several-stream positions depend on timing), B6 (replace-by-`_pos` needs a per-row lookup), B12 (actor replay) |
| `_cursor` validity | No | B4 (cursor over uncommitted live input), B8 (killed or failed calls restart from zero, loop retraction cascade) |
| Set-based readers committed with their inputs | No | B9 (as-of vectors cannot express same-table computed columns, full recompute per change) |

## Blockers

### B1. Yields before the first read break order and collide across `by=` buckets (§2.2)

Under the one-stream rule, a yield before any read has an empty `last_read_pos`, so its position is `[pass, k]`.
1. A call yields twice before reading anything. The yields get `[0,0]` and `[0,1]`.
2. The call then reads input row `[0]` and yields. That yield gets `[0] ++ [0] ++ [0] = [0,0,0]`.
3. In lexicographic order, `[0,0] < [0,0,0] < [0,1]`. The post-read yield sorts **between** the two pre-read yields. `[0,0]` is also a prefix of `[0,0,0]`, so the §2.2 invariant is false.

The tests hit this pattern directly:
- **The agent loop** in `test_an_agent_talks_to_a_tool_through_a_loop` yields `q0` before calling `next(it)`.
- **The players in `test_loops.py::play`** yield episodes before the `Latest` thread has read any checkpoint.
- **`by=` buckets:** each bucket that yields a header before iterating gets the identical `_pos` `[0,0]`, because `call_pos` is empty for whole-table and bucket calls. Under §2.6 a duplicate `_pos` is an "idempotent replace", so bucket B's header silently overwrites bucket A's. That is data loss.

The contract this breaks:
- "Output readers still observe table order" (streaming.md, "by and count");
- the yield order of `Table.of`.

A sentinel would fix it. Since positions are signed, `[pass, -1, k]` could stand for "no read yet", together with a bucket-key component for `by=`. The doc has to state it.

### B2. Positions grow without bound in feedback loops (§2.2, §3 "Loops")

The one-stream rule embeds the input position in the output position. In a loop, the input is a descendant of the output.
- **The agent and tool test** (`test_an_agent_talks_to_a_tool_through_a_loop`):
  - The agent yields `q0` at `[0,0]`.
  - It then reads its own row `q0` (the tool fills the answer column), so `q1` = `[0] ++ [0,0] ++ [0]` = `[0,0,0,0]`.
  - It reads `q1`, so `q2` = `[0,0,0,0,0,0]`.
  - The depth grows by 2 per round.
- **The RL loop:**
  - Each round of the loop nests one position inside the next:
    - a checkpoint's position embeds the `train_rows` position the trainer last read (through the `store=False` batcher, which adds its own `[pass] … [k]` layer);
    - that `train_rows` position is an episode position;
    - an episode position embeds the checkpoint position the player last read.
  - Depth therefore grows linearly with the number of checkpoint generations, which is one every 3 steps in `test_loops.py`.
- **Cost at scale:**
  - A long RL or agent job gets `_pos` lists whose length is proportional to its loop rounds.
  - Storage and comparison are then O(rounds) per row, and O(rounds²) for the whole table.
  - The exact constant does not matter. The growth is unbounded.

This breaks criterion 2 and "`_pos` is a lexicographically ordered list of signed 64-bit positions" in a usable form. It also adds a self-reference that §2.5 has to resolve (see B10). Loop tables need a position rule that does not nest the read position, for example an epoch or attempt counter plus a yield counter, with the read log kept separately.

### B3. A cell keyed by `_pos` survives an update that keeps `_pos` (§2.1, §5)

An update is "delete plus insert with the same `_id` and `_pos`". Computed columns are "column parts keyed by `_pos`".
1. The job reads row `r` with `text="a"` at v5 and computes `upper("a")`.
2. The client calls `update("r", text="b")`, which commits v6 with the same `_pos`.
3. The cell part `upper("a")`, keyed by `r`'s `_pos`, commits after v6. The lease is still current, so the §2.6 generation fence does not stop it.
4. SQL now returns `text="b", transcript="A"`. In a follow job, the recompute `upper("b")` and the stale `upper("a")` are two commits at the same `_pos` with no ordering rule between them, so the stale one can win permanently.

Today the cell attaches to the fragment id, and the updated row lives in a new fragment, which avoids this. The model needs a cell to carry the input row version or value hash it was computed from, checked at commit or at read.

This breaks "results depend only on what was read" (CLAUDE.md rule 5, cache.md "What determines identity"). No current test exercises this race: the follow tests, such as `test_a_follow_review_queue_changes_only_the_rows_edits_touch`, check the state after the edit settles. The race is the scenario above, under the literal text of §2.1 and §5.

### B4. Retractions race with commits, and cursors point at uncommitted input (§2.4, §2.5, §2.6)

§2.6 says "commits overlap". §5 removes the Append and Cells waits. The doc never says whether the P6 rule "a part commits only after what it read is committed" survives.

**(a) Resurrected children.**
1. A 1→N op reads parent `P` at v5 and starts yielding children `P ++ [i]`.
2. The client deletes `P` at v6. §2.4 retracts by prefix, but nothing under `P` is committed yet, so the retraction removes nothing.
3. The children commit at v7.
4. The children of a deleted parent are now in the table. No later delta deletes them, because the parent delete has already been processed.

This breaks expansion's "remove obsolete tails" and the meaning of a delete. `test_follow_job_derived_rows_follow_deletes` deletes only after the children committed, so it does not cover this race. The scenario follows from the literal text of §2.4 and §2.6.

**(b) Downstream orphans.**
1. Step 2 reads step 1's live edge and commits rows derived from children that step 1 has not committed.
2. Step 1's node crashes.
3. On retry, step 1 yields fewer children. Examples: the archive listing differs, or the parent was deleted in between.
4. Step 2's rows now refer to children that never existed in any committed version. There is no delete entry that could retract them.

**(c) `_cursor` validity (the inventory's `Covering`, node-execution #13).**
1. A trainer reads live `train_rows` 0..20, which are not yet committed, and yields a checkpoint with cursor 20. The checkpoint commits.
2. The upstream node dies before committing rows 10..20.
3. On recompute, rows 10..20 come back with different values, or not at all.
4. On resume, the trainer continues from cursor 20. Its state reflects input that no committed version ever held.
5. §2.4 has no row for "an insert at a position the read log already covers". The case falls to "Otherwise" or is silently ignored.

The model needs one explicit commit rule. For example: a part commits only when every input position it read is at or below that input's committed frontier, and a retraction is recorded as a durable prefix tombstone that later commits are checked against. Saying "keeps today's semantics" while deleting the waits is not that rule.

### B5. Stale tails are never retracted on retry or continue, and some positions are not reproducible (§2.4, §2.6)

§2.6 makes deduplication depend on "the same input always gives the same positions". Two cases fall outside that.

**(a) A smaller retry.**
1. A trainer without resume, or a 1→N parent, yields 1,000 rows (`[..,k]` with k = 0..999). The rows commit, then the lease is lost.
2. The new generation yields 900 rows. This happens with nondeterministic code, timing, or a changed archive listing.
3. Rows 900..999 stay in the table, because no rule retracts them. §2.4's "Continue" row has no retraction, and "partial parent is not a hit" says nothing about tails.

This breaks:
- streaming.md, "Rewinding replaces invalid output tails";
- the expansion requirement "remove obsolete tails".

The existing restart tests are deterministic: each attempt yields the same rows at the same derived positions, so they would pass. The failing case is a nondeterministic retry that yields fewer rows than the attempt it replaces. That case is real (sampling, timing, changed external input), and no current test covers it.

**(b) Several-stream calls.** For these, `r` counts reads "over all inputs" in arrival order. Arrival order is timing, not data.
1. Run 1 reads A, B, A, B and its yields get `r` = 1..4.
2. The retry after lease loss reads A, A, B, B. The same logical yields get different `[r,k]`.
3. Old and new rows then coexist, because idempotent replace never matches.

The background-thread reads in `Latest` (§8 Q2) have the same problem.

The doc needs a call attempt id, plus a rule that a new attempt retracts everything the call wrote after its restart point, at commit.

### B6. "One dedup rule" drops the `_id` checks and needs a per-row lookup (§2.6)

The three sites §2.6 merges are `dedup_ids`, `Inbox::in_order` and `__fg_row`. They are not the whole story.

**Lost check 1: the same `_id` at another `_pos`.**
- Today `dedup_ids` raises `DuplicateId` for this case (node-execution #22).
- **Example:** a source yields `key="x"` twice, at `[3]` and `[9]`.
- **Result:** the table gets two rows with `_id='x'`. "Identity" is then false, and `update`/`delete` by id become ambiguous.
- **Breaks:** "duplicate output ids can fail execution" (sql.md) and the P5 committed `_id` probe.

**Lost check 2: cross-job upsert and the `_parent` conflict check (P5).**
- A later job re-yields an existing `_id` at a different position.
- The doc does not say whether that is an upsert or an error.

**Cost of "idempotent replace at the same `_pos`".** A resent part has to find the rows already committed at those `_pos` to delete them. That takes either:
- a `_pos` index probe on every commit, which is a store round trip on the commit path at 150 ms; or
- a coordinator-resident `_pos`/`_id` map, which is per-row state (criterion 3).

Today, resends are deduplicated by part id and sequence (P1, V8), which needs neither. The doc should keep part-level resend dedup and an `_id` index probe, and say where each lives.

### B7. Multi-writer tables and UNION ALL views have no workable order (§2.2, §2.5)

**(a) Starvation.** A multi-writer position is `[writer_index] ++ …`, so every row of writer 0 sorts before writer 1. Under §2.5, an ordered reader releases only rows below writer 0's live frontier.
- **Follow job:** two follow sources write `samples`, and a stream reads `samples`. The reader never sees any writer-1 row while writer 0 is live. That is starvation.
- **Finite job:** writer-1 rows wait until writer 0 has finished, so streaming is lost.
- **Test:** `test_a_stream_over_writers_produced_in_its_job_continues_over_every_row_once` documents that today this reads in arrival order, interleaved. The model's "this is the only reorder rule" removes arrival order.

**(b) UNION ALL.**
- §2.2 has no row at all for SQL views.
- `SELECT … FROM a UNION ALL SELECT … FROM b` takes `_pos` from both inputs, which are `[n]` from separate counters, so the positions collide.
- §2.6 then turns the `b` row into a "replace" of the `a` row, which is silent loss.
- Today, "timing, not the order of the arms, picks the order of a UNION ALL" (`test_sql.py:428`). Arm order cannot be derived from inputs alone.

The doc needs a stated `_pos` rule for each view shape (row-local, join, union, set-based) and a defined arrival-order mode.

### B8. Killed or failed calls restart from scratch, and loop retractions cascade (§2.4, §3 "Loops")

**(a) No row for an interrupted call.** §2.4 has no row for "the call did not return (killed, failed, lease lost), and a usable checkpoint exists".
- **Inputs unchanged:** "None, call returned" does not apply, and neither does "Only appends". The case falls to "Otherwise: New call; retract all old outputs".
- **Inputs appended:** continuation needs "one complete pass", and an interrupted trainer reading a live loop table never completed its pass.
- **Tests this fails under the literal text of §2.4** (the table never says whether it also governs retries within a job):
  - `test_failure_with_resume_continues_from_the_last_checkpoint`, which asserts `starts == ["start 0", "start 30"]`;
  - `test_a_failed_source_with_resume_continues_from_its_last_page`, which asserts `["start 0", "start 3"]`;
  - `test_a_killed_loop_resumes_the_trainer_from_a_checkpoint`, whose assertions are "resumed from a checkpoint" and that the old episodes are kept.
- **Today:** this case is S3 "killed-run recovery from `last_yield_of_type`".

**(b) Cascade even with that row added.** In a loop, rewinding the trainer to checkpoint `c` retracts the checkpoints after `c`.
1. The players' `Latest` threads read those checkpoints, so the players' read logs now cover deleted positions.
2. The players have no checkpoints, so they become new calls and retract **all** their episodes, including the episodes the trainer consumed before `c`.
3. The trainer's read log now covers deleted positions before `c`, so it rewinds further.
4. This continues back to zero.

So a killed RL loop always restarts from step 0, and the old episodes are deleted. The model needs a loop-scoped rule, such as treating reads of loop-internal live tables as non-invalidating, with the whole loop as the cache unit as today.

### B9. Set-based readers: as-of vectors miss same-table columns, and every change recomputes everything (§2.1, §2.5, §3, §4 "Views")

**(a) Readers of a row whose computed columns have not arrived.**

*Row-local readers.* Take `test_follow_job_never_shows_a_row_appended_while_it_settles_without_its_cells`. The `train` view is a row-local identity `LEFT JOIN` over `samples`, which §4 runs "on the delta batch":
1. `samples` commits row `r` at v10. `transcript` is not yet computed.
2. The v10 delta carries `r`. Nothing in the model makes a row-local reader wait until `r`'s computed columns are present.
3. `train` emits `r` with `text = NULL`.
4. The test's poller sees `count(*) != count(text)`, and the test fails.

*Set-based readers.* Take `SELECT k AS _id, sum(score) FROM samples GROUP BY k`, where `score` is a computed column of `samples`. "Editable tables have an empty vector", so `samples@v10` counts as a consistent snapshot even though `score` is missing for `r`. The view commits a sum that leaves out `r`.

The as-of record has to be kept per computed column, mapping column to base version, not per table. Row-local readers need the same per-column frontier.

**(b) Full recompute per change.** "Set-based SQL runs on a consistent snapshot … recompute when the snapshot advances; output delta = new result minus old, by `_id`".
- **Example:** a follow job keeps `counts = SELECT k, count(*) FROM t GROUP BY k` over a 1B-row `t`, and one row is appended per second.
- **Cost per append:**
  - a 1B-row scan for the recompute;
  - a full diff against the old result.
- **Result:** the job falls permanently behind.
- **Breaks:** criterion 2 ("work scales with change"). Today `test_follow_job_keeps_a_group_by_over_an_unlisted_editable_table_up_to_date` is maintained incrementally (L7 incremental views, node #19 maintain).

**(c) Unclear refusals.** §3 says set-based views under follow are handled by snapshots. The doc does not say whether the refusal in `test_continuous_jobs_reject_a_set_based_view_over_an_op_output` still applies. Criterion 1 requires it to be stated.

### B10. Version-granular "processed-through" breaks failure retry and scale-with-change (§3 "Fragment skipping", §6)

"Each (op key, input) records the version it last fully processed". There are two readings of how that record treats rows that failed or never ran:
- **The version advances past them.** A row that failed in run 1 is never retried. Run 2 sees "no delta", which takes 1 round trip and no store request. That breaks "Failed rows are not cached as successful outputs" (cache.md) and `test_stored_view_replays_unchanged_rows_to_retry_failed_downstream`.
- **The version does not advance.** Then any of these makes every later rerun read and cache-probe the whole input:
  - one permanently failing row among 1B;
  - a job cancelled at 50%;
  - one lost partition.

  The second reading breaks criterion 2. Today, per-(table, consumer, fragment) coverage limits the re-read to the affected fragments. The inventory calls coverage required (node-execution #4, store #18).

`limit=N` cannot be expressed as a version either: "first N rows of v" needs a position frontier.

The record has to be (version, position frontier, failed-set reference) at fragment or range granularity. That is coverage again.

### B11. The line budget is not realistic (§7)

- **The gap.** The inventory estimates ~63k for a rewrite that already uses the call model. §7 attributes the further 14.5k to removing:
  - the publish wait kinds;
  - the dedup sites;
  - the reorder variants;
  - fragment coverage;
  - the per-shape resume code.
- **What those removals are worth.** The inventory's rewrite targets for those mechanisms sum to about 1.9k:

  | Mechanism | Target lines |
  |---|---:|
  | P5 | 150 |
  | P6 | 300 |
  | P9 | 120 |
  | S3–S7 | 450 |
  | L7 | 150 |
  | L8 | 200 |
  | L9 | 30 |
  | J6 | 30 |
  | Coverage (store) | 300 |
  | Coverage (node) | about 125 |

- **What cannot be removed.** Several of those mechanisms must stay in some form, as shown in B4, B6 and B10:
  - the commit-order rule;
  - `_id` probing;
  - coverage;
  - the resume rule.

  The inventory also calls `ReorderBuffer` "needed by any ordered-input design".
- **New mechanisms with no lines budgeted:**
  - per-commit delta records and delta reads over many versions;
  - as-of vectors and consistent-snapshot selection;
  - live-frontier reporting and propagation;
  - tail retraction;
  - per-shape view position rules;
  - a loop rule;
  - incremental set-based maintenance (B9b).
- **Per crate** against the inventory, whose estimates carry ±25%:

  | Crates | Budget | Inventory |
  |---|---:|---:|
  | Coordinator plus graph | 10k | about 14.5k |
  | Node, protocol and Python | about 21.5k | about 30.2k |

  Store plus core (about 14k budgeted against about 15.2k) is inside the error band, so it argues nothing either way. The other two gaps are well outside it.

A realistic floor is about 60k, or the doc must name further concrete deletions.

### B12. The actor mapping does not give replay, rewind or truncation (§4 "Actors", criteria 1 and 5)

§4 says the call log "is a table the client writes" and that "a mismatched call is a delete plus insert", so §2.4 rewinds. As written, that cannot work.

**Replay never matches.**
1. Session 1 makes calls `add(1), add(1), save()`. Under §2.2 editable appends, they get positions `[0]`, `[1]`, `[2]`.
2. Session 2, a rerun, makes the same three calls. They are new appends, so they get `[3]`, `[4]`, `[5]`.
3. Nothing compares call `i` of session 2 with call `i` of session 1. The calls are never recognised as matching, so the actor replays from `init` and recorded replies are not reused.

This breaks:
- actors.md, "Matching call histories reuse recorded replies; a changed call … can rewind the history";
- `test_a_rerun_with_the_same_calls_is_all_hits`;
- `test_catch_up_keeps_logged_replies`;
- `test_a_different_call_rewinds`.

**Latency.**
- If the actor reads its log only at committed versions, every call waits for a commit. That is 2 or more round trips, at least 300 ms at 150 ms, against a floor of 1 round trip.
- That also fails `test_calls_run_before_their_rows_commit`, where 10 calls answer under a 10-minute commit interval.
- If the actor reads the client's live edge, the doc must say so, and must say how that live edge is fenced and bounded. Today that bound is 64 unanswered calls and 64 MiB of retained arguments.

**Truncation.** §3 lists "actor truncation" but never defines it.

The model needs:
- call-log positions of the form (session, call index);
- a match rule comparing call `i` of the new session with call `i` of the old;
- a stated live path from client to node.

## Non-blocking issues

1. **Append positions (§2.2).** "Editable append `[n]` … advanced once per append batch" gives every row in a batch the same `_pos`. It presumably means `[n, i]` or a per-row counter. Positions are assigned at commit, but the data PUT happens before the commit (§6, "Append from the client"), so the data file cannot contain `_pos`. The doc has to say whether files are rewritten or positions are implicit as base plus offset.
2. **Deletion bitmap (§5).** "Deleted positions as a bitmap object" is undefined over list-valued `_pos`. Lance deletion vectors address fragment offsets, so mapping a deleted `_id` or `_pos` to a row address needs an index probe. The doc has to say where that probe lives, without coordinator per-row state.
3. **`refresh=` (§4).** "Synthetic update entries for all rows" must not be materialised per row at 1B rows. It should be an op-level "recompute range" record.
4. **§6 round trips.** "One per-row op over new rows: 6 round trips" stands against an arguable floor of 4: submit, read, write, commit. At the 20% tolerance, rounded up, the gate is 5. "Each further step: 0" holds only on one node. Ordered cross-node readers need every producer lease's frontier (see Q7).
5. **Version retention.** "GC keeps versions named by processed-through records" lets one stale op pin every version since it last ran, because delta reads need every intermediate delta. The doc needs delta compaction or a fallback to a full re-read with coverage.
6. **Read log size (§2.4).** The read log as "the ordered list of `(input, _pos)`" is O(rows read). It must be stated as per-pass ranges, which is what `_cursor` is today.
7. **Rank groups and OOM split.** These are fine as described. `keep=` for 1→N inheriting "cells" needs per-parent completion, which the doc does not define.
8. **Live frontier for sources (§2.5).** "Lowest input position it has not finished" is undefined for a source, which has no input. For a running whole-stream call, the output frontier must be derived as `[pass] ++ next_unread ++ [0]`, and that is circular when the call reads its own output (B2). Under the literal text, rows from a running source or agent are never released to ordered readers. The frontier must be defined in output-position space for every writer rule.

## Answers to §8

1. **Is the prefix-free invariant true?** No. Yields before the first read break it, and so do `by=` buckets, row-plus-stream calls with early yields, and nested loop positions (B1, B2). Multi-writer prefixes are prefix-free only if `writer_index` is assigned once per writer name and never reused after `drop`.
2. **Do background-thread reads replay deterministically?** No. `last_read_pos` at yield time depends on thread scheduling, so a replay writes different positions and the old rows are not replaced (B5). Positions must be recorded, not re-derived, and tails retracted by attempt.
3. **Are in-loop per-row calls safe to cache?** Not without owner approval. It inverts `test_nothing_inside_a_loop_is_cached_on_its_own`. "Cached as a whole" is asserted by that test and the `test_loops.py` docstring, not by `docs/contract`. Either way it is a user-visible change under criterion 1. Semantically it is sound only for pure per-row ops whose stream parameters are part of the read log. Loop members are often impure (environments, sampling).
4. **Is full recompute within the floor at 1B rows?** No. A follow job over 1B rows recomputes and diffs everything per snapshot advance (B9b). The doc needs incremental maintenance for decomposable aggregates and the join shapes, and refusal elsewhere.
5. **What do delta reads over many versions cost?** O(versions) catalog rows plus one bitmap GET per version with deletes. A follow job catching up after a day at a 10 s interval reads about 8.6k versions. The doc needs merged delta checkpoints, for example a per-op delta compaction at the same cadence as table compaction, and a bound on the GETs (one batched query, parallel GETs).
6. **What do `_pos`-keyed column parts cost to read?** As separate datasets merged by `_pos`, every read of a computed column becomes a sort-merge join over list-typed keys, worse than today's take path. They also lose the row-version binding (B3). The doc should attach parts to fragments at commit and bind each to the base row version.
7. **Can nodes report the live frontier without per-row coordinator state?** Yes, as a per-lease low watermark, which is bounded by lease count. But an ordered reader needs the minimum over every producer lease, so each cross-node hop adds frontier propagation latency, and one slow or idle lease holds back every reader. The doc must also define the frontier for sources and whole-stream calls (non-blocking issue 8).
