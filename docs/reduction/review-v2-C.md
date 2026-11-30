# Review C of next/CORE-MODEL.md (v2)

Verdict: **REJECT**. 14 blockers.

I read the doc, the pyi, every contract file, design.md, architecture.md, REDUCTION.md, the four inventories, the current set-based view code (`node/src/execution/view.rs`) and the related tests. I did not read the earlier reviews. I accepted the §1 crash model and the §9 decisions as given. Every blocker below is either a change outside §9 or a §9 change that contradicts itself.

## Blockers

### B1. Set-based views lose `ORDER BY` and renumber every row (§3 set-based row, §7). Not in §9.
- §3 says a set-based view's positions are `[i]` with rows sorted by `_id`. Today an `ORDER BY` view keeps its SQL order as its positions (`view.rs:941-942`). For views without `ORDER BY`, today's code keeps the old positions of unchanged rows (`next_pos`, `view.rs:1029-1039`).
- Failing scenario 1: `tests/test_sql.py:479` `test_order_by_gives_positions` runs `SELECT _id, score FROM t ORDER BY score DESC` and checks that reading `ORDER BY _pos` returns scores in descending order. Under v2 they come back in `_id` order.
- Failing scenario 2: `tests/test_streaming.py:2065` streams the view `plan ... ORDER BY b, _id` into the `group_batches` training op. It expects `[p4,p5],[p2,p3],[p0,p1]`. Under v2 it gets `[p0,p1],[p2,p3],[p4,p5]`.
- Criterion 2 also fails. Insert one row into the input of a 1B-row set-based view and every later `i` shifts, so every output fragment changes. Downstream fragment coverage then misses everywhere and every cell key is probed again. A downstream stream reader sees a change before its cursor and rewinds (or starts a new call, see B7).
- Fix: positions follow the query's `ORDER BY` when it has one. Unchanged rows keep their positions.

### B2. A scalar column frontier stalls or lies (§2, §7). This breaks criteria 1, 2 and 3.
§2 defines the frontier as "the committed position up to which every row has that column", one scalar per column, and §7 holds back every row-local view row until the frontier reaches it. Each of these cases fails:
- **A failed row.** `f` fails row 5 permanently (it goes to `fg.errors` and is not covered). The frontier never passes 5. A row-local view over `t` selecting `t.f`, in a `follow=True` job, never emits rows 6 and up.
- **An unlisted producer.** `t` has 200 rows and `t.c` was computed for 100 of them by an op that is not listed. `p.run(p.view("v", "SELECT _id, c FROM t"))` waits forever for the frontier to reach 200. Today the rows are emitted and `c` is NULL; `test_sql.py:488` asserts "rows not yet computed read as NULL".
- **An update below the frontier.** `t.update("a", x=…)` is a delete plus an insert (§2), and the new physical row has no cell. The frontier stays past it, so the view emits `a` with a missing or stale column. Lowering the frontier instead stalls every row after `a`.
- **100 nodes.** The frontier moves at the pace of the slowest leased range. Rows the other 99 nodes have finished must be buffered without bound (rule 6), or back-pressure stalls those nodes (criterion 2).
- **Latency.** The frontier is a *committed* position, so every live row-local view waits one commit cycle (default 10 s) per hop. That contradicts §11: "0 on the critical path (live edge)".
- Fix: define per-row readiness (computed, failed, or not scheduled) instead of one committed scalar. Give finite runs over unlisted producers the NULL semantics they have today.

### B3. R3 checks that a range is committed, not that the committed rows are the ones the part read (§4 R3, R1).
Failing scenario:
1. Stream op `s` on node A (nondeterministic, e.g. sampling) yields rows at positions `[0,1,0]..[0,10,0]` in part P1.
2. In the same job, the per-row op `g` on node B reads those rows live and sends cell part G1. G1's read set is `s-table` ranges `[0,1,0]..[0,10,0]`.
3. Node A loses its lease, so R1 drops P1. Attempt 2 runs on node C and commits P2 at the same positions with different values. Positions are deterministic from the read count, so they match.
4. G1 passes R3 (the range is now committed). It passes R5 (no delete was ever committed, because P1 never was). It passes R6.
5. Result: cells `g(v)` are committed next to rows holding `v'`.

Today this is prevented because the `Rows` wait is on the producer's (job, table, producer) prefix, and a fence `drain`s the consumer parts whose waits can no longer be met (coordinator-graph.md P6). v2 removed that link.

The read-set definition has two more gaps:
- For live reads, the read set is "version read and the position ranges read". An uncommitted row has no version, so R5's "after the version it read" is undefined.
- Reads in arrival order (§5) are not contiguous in `_pos`. Example: children of concurrent 1→N parents arrive interleaved. The claim "Reads are ranges, so a part's read set is O(ranges)" fails, and the read set grows with the number of rows.
- Fix: the read set must name the producer's attempt and generation (or call, attempt and sequence), and a fence must drop the dependent parts.

### B4. R3 deadlocks feedback loops. §4 says "and nothing else", which drops today's mutual-wait forcing.
Failing scenario, a loop of `env` and `policy` (§5 Loops):
1. `env`'s part E1 holds obs 0..19 and has read act 0..18.
2. `policy`'s part P1 holds act 0..19 and has read obs 0..19.
3. Each part waits under R3 for a range in the other part. They sit in different per-table sequencers, so neither ever commits.

Batched parts in a loop always form cycles like this. coordinator-graph.md P6 calls this the "hard c core": `mark_ready`'s forced mutual waits, with a deadlock test at `publish.rs:5710`. v2 must state a cycle rule (commit a strongly connected set of waiting parts together) or a part-cutting rule that keeps the wait graph acyclic.

### B5. R5's granularity is wrong for per-row parts, stream calls and `by=` (§4 R5). This breaks criterion 2.
- **Per-row parts.** "Drop the part and reschedule the call" drops a whole batch. Take `follow=True` over 1M rows with 10 updates/s spread evenly, and 8k-row batches that take 30 s. A batch sees about 300 updates, so P(a batch contains an updated row) = 1 − e^(−2.4) ≈ 0.91. About 91% of batches are thrown away and recomputed, so work grows with batch size times edit rate, not with the change. A 1→1 cell on a deleted row is invisible anyway (it is attached to the deleted row), so R5 is not even needed for 1→1 cells. Drop only the affected rows.
- **Stream calls.** If a part's read set is only that part's own ranges, the scenario fails. A running-sum op's part 2 (rows 10..19) commits a total that includes row 3, which was deleted while part 1 was in flight. Downstream live readers have already used part 2. If the read set is cumulative instead, every edit reschedules the whole call, and v2 does not say which it is.
- **`by=` buckets.** A bucket's read set is "range [lo,hi] filtered by key bucket b". The deltas hold row addresses only. To decide whether a delete affects bucket b, the sequencer must read the deleted row's key (I/O on the commit path). Otherwise every delete reschedules every bucket, against the contract's "Edits can rewind affected buckets independently".
- **Addresses vs. positions.** §2 deltas are "by Lance row address", but read sets are `_pos` ranges. Comparing them needs the `_pos` of each deleted row. Record deleted `_pos` ranges in the delta.
- **Cost over time.** R5 checks "the commit deltas since the read version". A follow job that has been reading live for a week, with 10 s commits, checks about 60k deltas per part, so commit work grows quadratically with job age. This needs an index of deleted positions since the oldest open read version.

### B6. Nothing retracts outputs that are already committed (§4 R4/R5, §5). The claimed fixes for A-B4a/b do not hold.
R4 fires only when a part of a later attempt commits. R5 acts only on parts that are not yet committed.
- **A deleted parent, between runs.** `kids = split(parents)` holds children of `a`, then `parents.delete("a")`, then rerun. No call exists for `a`, so no "new call replaces the prefix" fires. `a`'s children stay in `kids`, and in any stored row-local view over `kids`. The contract requires removing obsolete outputs (streaming.md, cache.md per-parent).
- **A deleted parent, mid-expansion.** `a` expands to 10k children in chunks of 1k. Chunk 1 commits at v5 and `a` is deleted at v6. R5 drops chunk 2, but "reschedule the call" has no input to run on, so chunk 1's 1k children stay forever.
- **An idle stream call under follow.** A `follow=True` stream op `summary(t)` has committed a summary over 100 rows and is waiting for input. Then `t.delete(row 5)`. No new part is sent, so R5 never runs and the committed summary still includes row 5. Today the `Follower` delivers `Deleted` and the call rewinds (`Next::Edited`).
- **An attempt that yields nothing.** A stream op yields one row per input row with checkpoints every 10. Run 1 reads 100 rows. Rows 50..99 are deleted, the rerun rewinds to checkpoint 50, reads nothing more, and returns. No part is committed, so R4 never deletes yields 50..99. Sliced `refresh=` of a 1→N parent that now yields 0 children fails the same way.
- **Cascades.** A stream rewind's R4 tail delete removes rows of table S. The 1→N children of those S rows, in table C, are orphaned.
- **Attempt numbers across jobs.** `refresh={split: view(a)}` with `key="name"`. If job 2 starts again at attempt 1, R4 ("attempts < a") deletes nothing. The R6 exception ("a later attempt") does not apply, so the re-yielded children raise `DuplicateId`. v2 does not say where attempt numbers persist.
- Fix: make "void prefix p from version v" an explicit output that carries no rows. It is sent at call start or return, and when an input row is deleted. Prefix positions let it fan out to child tables.

### B7. §5 narrows rewind to "a delete or update" (a behaviour change not in §9).
- The contract (streaming.md, "Resume decision") says: "Previously read input changed; a valid earlier resume-type yield exists → rewind to the last checkpoint before the affected reads".
- In v2, an *insert* before the cursor is not "a delete or update" and not "appends after the cursor", so it falls to "Otherwise → New call". The call starts from scratch and loses its checkpoints.
- Failing scenario: a multi-writer table `events` with writers `w0` and `w1`, so positions are `[writer_id] ++ …`, and a resumable stream `train(events)` that has checkpoints. `w0` appends one row, which lands before all of `w1`'s rows. Today `train` rewinds to the checkpoint before that row. v2 starts a new call and retrains on the whole table.

### B8. Shard-major order breaks incremental continuation downstream (§3, §9 "Order", §5). This answers §13 Q3.
- The order change itself is approved. Its consequence is not.
- Under shard-major order, new rows of shard 3 land *before* the existing rows of shards 4..N-1, so every rerun after new input is a mid-table insert for any reader of a sharded output.
- Failing scenario: `sessions = by_user(events, by="user")` feeds a resumable `train(sessions)`. Daily appends touch all users. Every rerun of `train` hits B7 and starts a new call over the whole table, or at best rewinds to about shard 0.
- Today a bucket takes a stride of the lease's `_pos` range (node-execution.md #11), so later output sorts after earlier output and `train` continues.
- Work grows with table size, not with the change (criterion 2).

### B9. §8 `count=N` crash handling contradicts itself, and so does decision 12.
- "Copies: cooperate" plus "A copy crashes: only it restarts, from the latest checkpoint number every copy has" cannot hold together.
- Failing scenario: ranks 0, 1 and 3 are blocked in an allreduce at step 1000 while rank 2 restarts from checkpoint 900. The collective desyncs or hangs until NCCL times out. If rank 2 is placed on another machine, `PEERS` (host:port) changes under the running copies.
- Fieldgraph does not call the framework (§8), so it cannot roll back the survivors. The only consistent rule is to restart the whole group from the common checkpoint.
- Rewind on a delete is also undefined. v2 does not say whether only copy i's share rewinds (which breaks the shared model state) or the whole group does.
- Actors with `count=k` (pyi: "count=k runs each call on all ranks; rank zero replies") are not addressed.
- `Table.result` of a `count=N` op now has N returns, and §9 does not list that change.

### B10. Aligned `by=` shards route rows to the wrong shard (§8 "Aligned shards").
- "Same `by` column" does not mean that op1's output rows from shard i hash to shard i under op2's split. Op1 can rewrite, drop or multiply the key column.
- Failing scenario: `op1(by="user")` yields rows whose `user` column is the *recommended* friend. `op2(by="user")` reads them through the aligned shm link from shard i, but the rows belong to other shards. Rows with equal keys then land in different op2 copies, against the contract's "equal keys are handled together".
- Fix: either check every row's key at runtime and fall back to a network shuffle, or define the split by the first `_pos` component (the shard id). The second only works for `count=`.

### B11. Decision 2 (actors) cannot be followed as written (§9 #2). This answers §13 Q4.
- **Divergence before the latest checkpoint.** The log has c1..c10 with a checkpoint after c5. A new session sends c1..c3, which match, so their replies are reused. It then sends c4′, which differs. The actor needs the state after c3. The only checkpoint is at c5, and "no replay into a new process, no rewind" forbids rebuilding c1..c3 from init. Replies are reused one call at a time, so the actor cannot know in advance that the history will diverge. v2 must state what happens: fail c4′ loudly, or allow replay up to the divergence point.
- **Stop and idle.** The decision covers crashes only. Failing scenario: `Counter` with no `resume=`, call `inc()` 3 times, idle past the default `idle="10m"`, call `inc()` again. It returns 1 and no error is raised. Today it replays and returns 4. The pyi `Actor.stop` still says "replaying the logged calls after it", and actors.md says idle stop does not discard the log. A silent loss of state also breaks §1 "Loud failures".
- **After a crash.** Calls answered after the last checkpoint have had their effects lost, but later calls run as if nothing happened. The next call must fail loudly, or the log after the checkpoint must be voided and reported.

### B12. `limit=` is missing, and the §5 hit rule then gives wrong results (criterion 1).
- §5: "Inputs unchanged, call returned → Hit". Failing scenario: `p.run(mean_of(t), limit=100)` runs a stream call that reads 100 rows and returns. Then `p.run(mean_of(t))` runs with `t` unchanged. The call key and inputs are the same and the call returned, so it is a hit, and the full run reports the 100-row mean.
- The contract says "a computation reading a whole sample has different input identity", "stored results record sample provenance" and "full runs reject stored samples". None of the three appears in v2. The hit rule must require that the cursor covers the whole input version.

### B13. Live identity and parent joins are not specified (§7). This breaks criteria 3 and 5.
- §7 says identity and parent joins "run on each batch, live or committed". Under `follow` or a live edge, a child can arrive before its parent, or the row of one side before the other.
- Today this is `ParentIndex`/`seen_ids`: per-row state on the node with no bound (node-execution.md #18, flagged as breaking rule 6). v2 removes it without saying what replaces it, so the A-B9a fix covers only the column part.
- A bounded design is needed, for example: wait on the other side's committed frontier, then do a committed lookup by `_id`. That is a new mechanism the implementer would have to invent.

### B14. The §12 budget is not realistic (criterion 4). This answers §13 Q5.
- **Double counting.** All three inventories say their estimates already assume the deduplication and the 400-line cap (store-core.md header: "assume the 400-line-per-file cap"; node-protocol-python.md: "every proposed file stays at or under 400 lines"; coordinator-graph.md §5: "they assume the deduplications in §3 are actually done"). The §10 density rules ("one helper per job", "fewer types") are that same deduplication, so a further 20% counts it twice.
- **Decision savings are overstated.** The inventory total is about 63k (REDUCTION.md), not 60k. Priced from inventory rows, the §9 removals come to about 3–4k, not about 10k: external tables about 500 (store #37), daemonless images, docker and kube about 700 (N7/N8), diagram layout about 300 (G7/H7), actor replay and rewind about 400 (#14), followed set views and settle markers about 400 (#17, part of #16), plain-file disk cache about 300 (#6), coordinator job recovery about 300 (V5/P15). That gives about 59k before any density rule.
- **v2 adds work the inventories did not price.** Postgres stays (§12 catalog "SQLite+Postgres"). New: aligned shards over shm, gang start with `PEERS`, sharded `count=` inputs, R4 attempt replace, R5 delta checks, the column frontier, and the B6 retraction mechanism v2 still needs. The ~1.7k of unbuilt required features (range reads, FUSE, the RSS monitor, `profile=` sizing, per-call temp dirs, preflight, lease, snapshots) are not visible anywhere in the §12 node and Python lines.
- Per crate, using inventory rows minus the §9 removals:

| Crate | v2 | Inventory-based | Gap |
|---|---:|---:|---:|
| node | 11,000 | ≈19,000 (exec 14.3k − ~1.1k decisions + top level 6.3k − 0.7k + unbuilt ~1.1k) | −42% |
| coordinator + graph | 8,800 | ≈13,500 (14.5k − ~1k) | −35% |
| store | 11,000 | ≈13,500 (15.2k − external 0.5k − disk 0.3k − ~0.5k sharing; SQL alone ≈2.9k vs 2k budgeted) | −19% |
| protocol | 2,800 | ≈3,600 (striping must stay for the 150 ms floor, node-protocol risk 1) | −22% |
| Python | 4,000 | ≈5,000 (worker loop alone ≈1.4k vs 0.8k budgeted) | −20% |

- Total realistic: about 55–59k. Reaching 41k needs mechanism removals (owner decisions), not density.

## Non-blocking issues

1. R6 names only the "committed `_id` probe". P5 also checks the uncommitted tail: two parts in the same commit cycle with the same user `key` would both commit. Say that the tail check is kept.
2. Per-generation sequence FIFO (P3) and "one cycle in flight per table" are not among the "nothing else" rules, but R4 (first part of attempt a deletes the old tail) and the splitting of edits depend on them.
3. The column frontier, R2's applied sequences and the table counters must survive a coordinator restart (committed state). Recomputing a frontier means scanning the column.
4. `_pos` depth is not bounded for a feedback loop of 1→N members over a multi-writer table (a crawler: pages → links → pages). Each hop prepends `writer_id` and appends `i`. Prefix-freeness still holds, but the "Depth is bounded" claim is false.
5. The effect of an editable `update` of an *unrelated* column (e.g. `label`) on cells computed from other columns (e.g. `emb` from `text`) is not stated. If cells do not move with the inserted row, every update hides every computed column of that row until an unlisted producer is run again.
6. A failed-row retry and a sliced `refresh=` rewrite the whole column file of a 2M-row fragment for each retried row (the P9 merge). This should be budgeted and bounded, or cells for small slices should go to sidecar files.
7. R3 adds one commit cycle per hop to end-to-end visibility. State how parts waiting in the coordinator are bounded (an unacked publish window per lease), as part of §13 Q2.
8. The P17 latency (`fg.calls` followers see hit-only calls within about 50 ms) is not mentioned.
9. Decisions 5 and 8 touch the frozen CLI and API: `fg share TABLE --to ORG|public`, `fg node --runtime docker|k3s`, and `docker://` validation in `p.worker`. List which names stay, change meaning, or go, and update the pyi and design.md together (coding rule 3).
10. Decision 6: the pyi promises "groups, and preview data". Say whether these stay.
11. Keeping a typed OOM flag (instead of matching error text) and the `oom_killed` chain should be stated, since OOM split/retry depends on them.

## §13 answers

1. **Is R5 enough?** No.
   - Once something is committed, R5 does nothing: deleted parents' children, an idle follow stream, zero-yield attempts and cascades (B6).
   - Its granularity is wrong for per-row parts, stream state and `by=` buckets (B5).
   - Deltas are addresses but read sets are positions (B5).
   - 1→N mid-expansion is only half handled: the in-flight chunk is dropped, but the committed chunks are orphaned (B6).
   - It also does not catch content swapped at the same positions after a fence (B3).
2. **Does R3 keep live pipelining at 0 RTT while bounding queued parts?** Reads stay at 0 RTT only if row-local views do not wait on the committed frontier, and today they do (B2). Commits are delayed by one cycle per hop. The queue bound is unstated (non-blocking 7). R3 deadlocks loops (B4) and accepts a re-run producer's different content (B3).
3. **Does anything depend on interleaved order?** Yes. Incremental continuation of downstream stream readers depends on new output sorting after old output (B8). Nothing in the contract needs a specific interleaving, but "work scales with change" needs appends to stay appends.
4. **Is actor reply reuse up to the latest checkpoint consistent?** Only for a history that matches through the checkpoint. Divergence before the checkpoint cannot be handled without replay, stop and idle silently lose state, and the pyi `Actor.stop` text contradicts the decision (B11).
5. **Is 41k realistic?** No. About 55–59k for the mechanisms v2 keeps; the density rules repeat savings the inventories already counted (B14).
