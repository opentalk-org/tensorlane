# Review D of CORE-MODEL.md v2

**Verdict: REJECT, 10 blockers.**

v2 has a much better shape than a list of per-shape engines. Its central rules still give wrong results in common cases:
- R3, R4 and R5 work over position ranges.
- The column frontier is one scalar per column.
- Set-based views are numbered by `_id`.

The budget counts the deduplication savings twice. I accept §9 and the crash model as given. None of the blockers below depends on them.

Sources checked: CORE-MODEL.md, `docs/api/fieldgraph.pyi`, `docs/contract/*`, design.md, architecture.md, REDUCTION.md and the four inventories, plus `next/tests` and `node/src/execution/{view,stream}.rs`, `store/src/sql/classify.rs`. I did not read the earlier reviews.

---

## Blockers

### B1. Set-based view positions `[i]` sorted by `_id` drop `ORDER BY` table order (§3, §7; criterion 1)

Today a set-based view numbers its rows in query result order. `view.rs:941` (`check_pos` for the `ORDER BY` reason) keeps those positions on recompute. Python stream readers read in table order. §3 numbers set-based view rows by sorted `_id` instead. §9 does not list this change.

Failing cases:
- `test_sql.py::test_order_by_gives_positions`: `SELECT _id, score FROM t ORDER BY score DESC`, then `SELECT score FROM ranked ORDER BY _pos`. The scores come back in `_id` order, not descending.
- `test_streaming.py::test_a_batch_plan_streams_into_training_stored_or_recomputed`, which is a training-batch plan:
  - The plan view is `SELECT … FROM samples ORDER BY b, _id`, and `samples` s0..s5 have b = 2,2,1,1,0,0.
  - With `_id` order, `group_batches` reads s0..s5 and yields `[p0,p1],[p2,p3],[p4,p5]`.
  - The expected result is `[p4,p5],[p2,p3],[p0,p1]`.
  - Every user who orders a view to drive a stream (shuffles, curricula, batch plans) gets the wrong order with no error.

Fix: number rows by the query's output order. When there is no `ORDER BY`, any deterministic order works.

### B2. Row-local is narrower than today: fixed-table joins and lookups become set-based and are refused under follow (§7; criterion 1)

§7 lists row-local views as filter, projection, identity/parent join and `UNION ALL`. Every other join counts as set-based. Today the classifier (`classify.rs:51`, `arm()` 250-420) also treats these as row-local:
- Any join where only one side is live, such as a live table joined to a fixed lookup table.
- Subqueries over complete live inputs read as lookups.
- Keyed `[NOT] IN (SELECT _id …)` filters.
- `LEFT JOIN … ON _parent = _id`.

Failing test: `test_streaming.py::test_continuous_jobs_take_a_set_based_view_over_fixed_inputs`.
- `joined` is `SELECT u._id, c.n FROM u JOIN counts c ON u.k = c._id`. `u` is live and `counts` is a stored view that is not listed.
- The job is run with `follow=True`. Today the view streams.
- Under v2 the join is not an identity or parent join, so it is "other joins", hence set-based, and decision 10 refuses it.

Decision 10 approves refusing set-based views under follow. It does not approve moving views from row-local to set-based. The same applies to the common "skip already processed" form `WHERE _id NOT IN (SELECT _id FROM done)`.

Finite runs break too, without follow. Today a fixed-lookup join is row-local and takes the driving row's `_pos`. Under v2 it is set-based, so §3 renumbers it by `_id`. Its table order is lost, which is the same failure as B1.

Fix: define row-local as "exactly one streamed relation per arm, every other relation read as a fixed or complete lookup", which is today's rule.

### B3. Deleted input rows do not retract outputs that are not cells of the same row (§4 R5, §5, §6; criterion 1)

Where retractions happen in v2:
- R5 drops only parts that are in flight.
- The §5 rule acts only on calls the planner enumerates.
- §6 coverage rereads changed fragments. A deleted row is never read, so no call is made for it and no "new call replaces the old prefix" happens.

Nothing removes 1→N children, multi-writer copy rows, or stored row-local view rows of a deleted input row in a later finite run. Today this is done by L9 `orphans`, `expand.rs:704` and the view diff (`view.rs` ~976). v2 drops all of them and says R5 fixes "children of deleted parents".

Failing tests:
- `test_tables.py::test_a_deleted_parents_ids_are_free_for_a_new_parent`:
  1. `docs.delete("a")`, then `docs.append(b)`, then rerun `words`.
  2. `a`'s child `docs:0` is never deleted.
  3. `b`'s call yields `docs:0`, R6 raises `DuplicateId`, and the job fails. Expected: `[("docs:0","b")]`.
- `test_cache.py::test_expand_over_unstored_view_after_prior_drop_…`: after `ds.delete("d1")`, 12 child rows remain where 9 are expected.

The same gap exists inside a job (§13 Q1). Scenario:
1. A parent is deleted while its 1→N call is mid-expansion.
2. R5 drops the in-flight part and "reschedules the call".
3. The input row is gone, so no call runs, and the already committed chunks stay as orphans.
4. Grandchildren (1→N of children) and their downstream outputs need the same cascade.

Fix: name the mechanism. One option: a deleted input position p retracts the output prefix `p ++ *` of every per-row writer and every row-local writer reading that input, with a cascade. That needs a rule and a budget line.

### B4. R5 position ranges are too coarse (§4 R5; criteria 1 and 2)

**(a) `by=` buckets lose independent rewind.**
- A `by=` shard reads a hash-selected subset of its input, so its read set as position ranges is the whole input range.
- A delete or update of any row, in any bucket, falls inside every shard's read set. Every shard's parts are dropped, and the §5 rule rewinds every shard.
- streaming.md says: "Edits can rewind affected buckets independently."
- Scenario: `by="user"` over 10M events in 4,096 buckets. Updating one event rewinds all 4,096 buckets, so the work is O(table), not O(change).
- Checking the bucket needs the deleted row's `by` value. The §2 delta holds only Lance row addresses, so R5 would need extra reads on the commit path.

**(b) One update drops a whole per-row part.**
- For 1→1 and 1→N, a part's read set is the rows it covers. An `update` is delete plus insert at the same `_pos` (§2), so it hits R5 even when it changes a column the op does not read.
- Each update therefore drops the whole part, about 65k cells, so wasted work is O(part size) per update, not O(change).
- On small, hot tables this becomes a livelock:
  - `follow=True` with `t["d"] = op(t.x)` on a ~200k-row table; parts of about 65k cells; a 10 s commit interval.
  - About 10 updates land on a part's rows during its lifetime, so roughly 98% of parts are dropped and rescheduled.
  - The job commits almost nothing while it burns compute.
- If per-cell cache entries commit separately from the dropped part, a reschedule costs a probe and a rewrite of the 65k-cell file instead of a recompute. It is still O(part), and the doc does not say which case applies.
- Today a stale cell is committed and hidden by its base-row version. §2 even keeps "the base row version it was computed from", and that is enough for per-row outputs.
- R5 should apply only to calls with stream inputs. For per-row outputs it should drop only the affected rows.

**(c) The delta cannot answer R5 cheaply.**
- R5 compares deletes, stored by row address, with read sets, stored as `_pos` ranges.
- In editable tables, updated rows move to new fragments with their old `_pos`, so fragment position ranges overlap.
- Mapping addresses to positions needs either a read of `_pos` per check (one GET each at 150 ms) or positions stored in the delta. §2 specifies neither.

### B5. Live reads of rows that never commit: stale attempts and unstored inputs (§4 R1, R3, R5, §5 live reads; criteria 1 and 5)

**(a) Rows from a fenced attempt, read live, never commit.**

errors.md ("Recovery limits") promises: "Generation fencing and publication acknowledgements prevent stale lease work from being accepted through the ordinary commit path." v2 breaks this.

Scenario:
1. Stream S runs on node A at generation 5 and sends rows r = 81..120 over a live edge to stream T on node C, which reads in arrival order. A has not committed them yet (10 s interval).
2. T consumes them and yields outputs and a checkpoint. T's parts wait under R3.
3. A vanishes. S is relet to B at generation 6 and continues from checkpoint r = 80.
4. B yields fewer rows than A did, for example because S's inputs arrive in a different order. T's read positions never all commit, so R3 waits forever. The bounded queue fills and the job hangs.
5. If B yields the same positions with different content (LLM sampling, RL players), R3 is satisfied. R5 sees no delete, because A's rows never committed. T's output, built from generation-5 rows that never committed, then commits. That is stale lease work accepted through the commit path.

The read set has to record the producer (call, attempt or generation) of rows read live. R3 must require those exact attempts to commit, and otherwise drop the part.

**(b) Unstored inputs never commit.**
`test_a_batch_plan_streams_into_training_stored_or_recomputed[plan_store=False]` runs a stream (`group_batches`) over a `store=False` view that carries a computed column (`decoded["dec"]`):
- The view's rows never commit, so under R3 the stream's parts wait forever.
- §2 gives no home for cells of a `store=False` view, since there is no base fragment.

The doc must say which inputs enter read sets, and how resume and R5 treat unstored inputs.

### B6. R3 deadlocks in feedback loops; mutual-wait forcing was dropped (§4 R3, §5 loops; criterion 1)

The inventory (coordinator-graph P6) lists forced mutual waits (`mark_ready` 4501) as required: "otherwise a deadlock between two tables' queue heads" (test at publish.rs:5710). v2 has no such rule and says only "Loops keep today's semantics".

Scenario from `test_loops.py::test_co_training_two_trainers_read_each_other`:
- Trainer a writes `a_ckpts` and reads `b_ckpts` live; b does the reverse.
- With commit coalescing, a's part P_a holds yields both before and after it read b's row 5. So P_a waits for b5, which is in P_b.
- P_b holds b5, yielded after reading a's earlier yield y1, which is in P_a. So P_b waits for P_a.
- Neither part commits. Both per-table FIFOs block, and the loop hangs.

R3 needs either an exemption for reads of loop-internal tables (matching "never invalidate a member") or today's cycle forcing.

### B7. Column frontier stalls on failed rows and is ill-defined for updates and unlisted producers (§2, §7; criterion 1)

The frontier is "the committed position up to which every row has that column". §5 says failed rows "are not covered" and never get a cell.

Scenarios:
- **Failed row.**
  - `follow=True`, `t["d"] = op(t.x)`, and a stored row-local view `SELECT _id, d FROM t WHERE d > 5`.
  - Row 3's call fails after `retries`, so the frontier stops at row 2.
  - The view emits nothing for rows 4..N, forever under follow. A finite run either hangs or ends with rows missing.
  - errors.md requires "Successful siblings can commit and continue downstream."
- **Update.** An update is delete plus insert at the same `_pos`, so the new row has no `d` yet. One scalar either does not move back, and the view emits `d` = NULL as if computed, which errors.md forbids. Or it moves back to p and re-blocks every later row.
- **Unlisted producer.** `d` is partly computed because new rows were appended and the producer is not listed. The contract says "Its committed output is read" and the uncomputed cells read as NULL. Under v2 the view waits on a frontier that this job never advances.
- **Scale.** With 100 machines leasing fragments, one slow lease holds back the frontier for every other fragment. The coordinator also needs done ranges beyond the frontier to know when it can advance, so one scalar is not enough state.

Define readiness per row or range, including "failed" as a final state, rather than as one scalar.

### B8. Per-copy restart of cooperating `count=N` copies (§8; criterion 1, not covered by §9)

Today any rank's death stops the whole group (`Group::stop`). Decision 12 approves sharding input and the environment variables. It does not approve "only it restarts". §8 also does not say what the surviving copies do.

Scenario:
1. `count=4` DDP training with `resume=`. The common checkpoint is at step 600.
2. Rank 2's node vanishes at step 700.
3. Rank 2 restarts on another host from step 600.
4. Ranks 0, 1 and 3 sit in an allreduce at step 701 that rank 2 will never rejoin, and their `PEERS` lists still hold the old host. They hang until the NCCL timeout, then fail and restart one at a time at different checkpoints, and never meet again.

Even without collectives:
- R4 deletes rank 2's rows after step 600.
- Ranks 0, 1 and 3 keep rows from steps 600..700 that depended on rank 2's old state.
- The committed output then matches no single execution.

Rule needed: a crash of any cooperating copy rewinds all N copies to the common checkpoint, with a fresh `PEERS`. Independent `by=` copies can keep "only it restarts".

### B9. R4 deletes and reinserts completed 1→N chunks, which contradicts "completed chunks survive" (§4 R4, §5; criteria 1 and 2)

streaming.md requires: "Completed chunks survive interruption; child ids and `_pos` remain stable … reconcile previously published children, remove obsolete tails." Design §2 requires "durable chunk progress". R4 for 1→N deletes "all older children of that parent" when the retry commits, then writes them again.

Scenario:
1. `unpack` (1→N over 40 GB archives) feeds `train` (a stream with `resume=`, reading the children live in arrival order) in a follow job.
2. Archive A's call commits 10k children, then its node vanishes.
3. Attempt 2 of `unpack(A)` commits its first chunk, and R4 deletes all 10k children.
4. `train` read those positions, so R5 drops its part.
5. §5 makes arrival-order passes "always rewind to 0 on change", so `train` restarts from scratch.

Today a re-publish by the same job at the same `_pos` is a no-op (`tail_check`, P5). 1→N positions `parent_pos ++ [i]` are deterministic, so v2 can do the same: same `(_id, _pos)` and same content is a no-op, and only the tail beyond the new attempt's last index is deleted. As written, one retry of an upstream parent restarts every downstream stream, so work scales with the number of retries times the downstream history. Downstream column files on the deleted children are also lost and must be written again, which is an extra copy.

### B10. Budget §12 counts the density savings twice and leaves mechanisms out (criterion 4)

The inventories already assume the deduplications, merged plumbing and the 400-line cap:
- store-core: "assume the 400-line-per-file cap".
- coordinator-graph §5: "assume the deduplications in §3 are actually done".

Taking a further 20% for "density rules" applies the same cut twice. The "~10k of decisions" is also too high.

My estimate of the §9 savings from the inventory rows is about 4k:

| Decision | Saving |
|---|---:|
| External tables | ~0.5k |
| Cross-org sharing | ~0.3k |
| Diagram | ~0.5k |
| Docker/k3s/daemonless images | ~0.6k |
| Disk cache | ~0.4k |
| Actor replay | ~0.5k |
| Followed set-based views | ~0.5k |
| `count` | ~0.2k |
| Crash recovery (P15, V1, V5) | ~0.5k |

v2 also adds mechanisms: per-commit deltas and their retention, R5 evaluation, column frontier, shard env/`PEERS`, and the actor reuse limit.

Per crate:

| Crate | Inventory estimate | §12 | Gaps in §12 |
|---|---:|---:|---|
| node | 14.3k + 6.3k = 20.6k | 11k | No line for: Follower and LiveLog (~1k); runtime wiring (~1.5k); fixed reader and `CallFeed` (~0.6k); cell writers (~0.5k); launcher, env and bundle (~1k); host join and project open (~0.8k); memory budgets (0.3k); reorder and spill (~0.5k); actor serving residue (~0.6k) |
| coordinator | 11.3k | 7k | "jobs and server 1.2k" covers ~4.6k of inventory: jobs ~0.6k; server RPC and transport ~1.6k; `host.rs` ProjectHost (edits, declare, drop, rename, blob ingest, SQL, GC glue) ~1.6k; `nodes.rs` fleet ~0.75k |
| graph | 3.2k | 1.8k | `checks.rs` alone is ~0.8k, because `PlanError` texts are API-visible |
| store + core | 15.2k base / 13.5k aggressive | 11.8k | |
| protocol | 3.6k | 2.8k | |
| Python | 4.9k | 4k | |
| apps | 3k | 2.6k | |

A realistic total is **~52–58k**. 41k would need cutting mechanisms that v2 itself says it keeps.

---

## Non-blocking issues

1. **R1 before R2 reverses today's deliberate order.** Today a resend past the fence is answered before `gen_check` (inventory P1, "6.6 before 6.5"). With fence first, a part that was applied but whose ack was lost gets "dropped". A node that then records `fg.errors` for those rows would misreport the job as partial. Put R2 first.
2. **When R4 fires is undefined if the new attempt writes nothing.** Example: attempt 2 resumes at checkpoint r = 50 and returns without yielding. Attempt 1's committed tail r = 51..100 then stays. The call return, or an empty part, must carry the replace.
3. **R4 range deletes cost requests on the commit path.** Finding rows by `_pos` prefix needs a `_pos` index or zone stats. Say which one, and that it adds no sequential GET.
4. **Part granularity (§4 vs §5).** "A part is from one call attempt" and "a per-row call is one row" together mean either one part per row, which is per-row sequencer state, or parts that mix calls, which R4/R2 do not describe. Define a per-row part as one batch of calls with per-row attempts.
5. **`limit=` is not mentioned.** By the §5 table, "Inputs unchanged, call returned → Hit" makes a full run after `p.run(s, limit=10)` a hit on the 10-row result unless the read set or key records the sample. The contract's "Sample isolation" case requires a refusal. State that the hit condition is "read set = the whole input at that version", or that limit enters the key.
6. **§11 "0 per further step" is wrong for job completion.** R3 orders commits along a chain of K tables, so completion costs one commit round trip per hop (K−1 extra × 150 ms). Reads do pipeline. Correct the table, or state that the floor counts one manifest PUT per table hop.
7. **Positions missing from §3:** actor log rows, `fg.calls/errors/logs`, derived ids for shard outputs (they must include the shard), and the storage of return values for `Table.result` / reduce Values ("consumers in the same job wait for the return").
8. **The loop depth claim** ("no rule nests an unbounded chain") is false if a 1→N op can read rows of a loop table it writes into: `parent_pos ++ [i]` grows every turn. State the check that refuses this, or bound it.
9. **P9 partial-cell merge.** "Column files attached to the base fragment at commit, as today (take path)" does not say whether the partial merge stays. Row-split leases (`Pace` give/shrink) produce column files covering part of a fragment.
10. **Stream reads of tables with computed columns in a job.** `test_loops.py::test_a_per_row_op_reads_a_live_stream_inside_a_loop` needs `reply["seen"]`. Say whether live stream reads wait for the selected columns (frontier) or not.
11. **Compaction commits** must be excluded from R5 deltas explicitly, and delta records need retention.
12. **Set-based stored views over 1B rows** are recomputed in full after any input change. That is acceptable only if stated as a known O(table) path.
13. **OOM split/retry and "OOM twice at the same positions fails"** for streams are assumed but not stated. They belong in §5's attempt rule.

---

## Answers to §13

1. **Is R5 enough?** No.
   - It misses deletes when no part is in flight (B3), including the mid-expansion parent delete, whose committed chunks stay as orphans.
   - It misses replaced rows that were read live but never committed (B5a).
   - For `by=` it cannot tell buckets apart, so every shard rewinds (B4a).
   - For per-row parts it is too coarse. One update drops a whole part, and small hot tables livelock under follow (B4b).
   - Parent updates mid-expansion work, through "new call replaces prefix".
2. **Does R3 keep live pipelining at 0 extra round trips with bounded queues?**
   - Reads: yes.
   - Completion: no. Expect one commit round trip per table hop (non-blocking 6).
   - Correctness: no. It deadlocks in loops (B6), waits forever on unstored inputs and on fenced attempts' rows (B5), and the doc does not say how a full wait queue pushes back to nodes. That backpressure is a second deadlock path in loops.
3. **Does any contract behaviour depend on interleaved order?** No contract text requires interleaving, and `by=` is already bucket-major. Consequences to state:
   - Rows appended to shard 0 land in the middle of the table. A downstream stream's table-order cursor then sees an insert before its offset and rewinds instead of continuing, so continuation over a growing sharded output is lost.
   - `limit=N` over a sharded table samples only shard 0.
4. **Is reply reuse up to the latest checkpoint consistent with the call log?** Yes, provided that:
   - (i) A crash restart and every failed or pending call end the reusable prefix, so reuse never crosses a history break.
   - (ii) Log entries after the reuse point are replaced, not appended, to keep "no duplicate log ids".
   - (iii) It is stated that an actor without `resume=` gets no reply reuse at all. This changes the conformance case "Actor replay" and should be added to §9 explicitly.
   - (iv) For multi-rank actors, it is stated whose checkpoint counts.
5. **Is 41k realistic?** No. About 52–58k for the mechanisms v2 keeps (B10).
