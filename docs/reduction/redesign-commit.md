# Write/commit path redesign: generation streams, round commits

Status: proposal, 2026-11-30, read-only study. Scope: `coordinator/src/publish.rs`, `leases.rs`, `node/src/execution/{publish,writers,edge}.rs`, `store/src/commit.rs`, `store/src/tables/write.rs`.
Baseline: **13,241 non-test lines** (14,770 with tests). The task brief says ~12k; this is the `wc` figure up to each file's first `#[cfg(test)]`.
Estimate: **~6.3k** (the §3 rows sum to 6,260). About 4.3k of that is the commit mechanism; ~2.0k is lease placement, stealing and liveness, edge transport and `writers.rs`, which this design barely touches. 5k is not reached (§3, last row).

Positions, `_cursor`, the resume table, views and the API are **unchanged**. This proposal changes who owns what in the commit path, the unit of commit and the fence. It changes no row semantics, so none of v3's `[b, i]` order or void blockers (E B6/B7, F B4/B5) apply.

## 1. Mechanism

**R1. A stream is the unit of publication: `(gen, table)`.** A generation (`gen`) is one lease of one job, as today. Each node writes one FIFO of parts per (gen, table) with seq 1, 2, …, without gaps. Client edits and coordinator maintenance are one-part streams with their own ids. Today's identity is the same (`control.rs:111` "Part identity: (generation, table, Part.seq)"). What changes is that every other mechanism below uses this key too.

**R2. Fragment ids are real from the start.** The coordinator keeps one `next_fragment_id` counter per table, starting at 1. Lance renumbers id 0 (`lance-table manifest_build.rs:134`). Each lease gets a block of ids per output table: 16 at first, doubling up to 1,024, with refills carried on acks. The coordinator draws from the same counter for its own fragments: edits, compaction, restore/move, create (`commit.rs:294, 852, 1101`, `write.rs:483`).
- Lance keeps a nonzero id it is given and recomputes `max_fragment_id` from the fragments (`manifest.rs:422`). `commit_once` uses `with_max_retries(0)` (`commit.rs:1190`), so Lance never rebases and renumbers.
- `FragmentRef::Job{g,n}` disappears, along with everything that resolves it after a commit: `refs.ids`, the 4 copies of the whole-ack/coverage resolution (inventory dup #1), fragment-id prediction (`publish.rs:2608-2625`), `job_refs`, `parse_job_file`, and the `Append`/`Cells` wait kinds.
- Data files are named `data/f<id>-<uuid>.lance`. Uncommitted files keep today's GC grace window (`UNCOMMITTED_GRACE`).
- u32 bound (the counter is per table): the waste is at most one partly used block per fenced gen. At 100 nodes × 1 relet/node/hour that is 876k gens a year; with 1,024-id blocks that is ≈9e8 ids per table per year, which reaches u32 in under 5 years. Capping blocks at 64 once a job has relet more than 8 times gives ≈5.6e7 per table per year.

**R3. A dependency means "fragment f of table T exists", and the coordinator derives it.** A part's deps are:
- (a) the fragments its op files target;
- (b) the fragments it read live that were not committed in the last notice its node saw. This is a short explicit list, bounded by the producers' uncommitted window. It is not a max id, because one gen can have several bases of one table open at once: `Outlets.bases` is per stage (`stage.rs:1741`, `open` 2126), and several stages of a lease can write one table. Edge messages already carry the fragment (`edge.rs:26` `rows(batch, fresh, fragment)`). Unstored stages pass their input stamps through to their outputs (F B8).
- (c) for `Of` tables and blob rows, the base or `blobs.lance` fragment they reference.

The coordinator maps f to its owning gen through the block table (a few entries per gen). The dep is met when f is in that gen's committed-id set or in the round's taken set. The committed-id set is a sorted run list per (gen, table), sized by the fragments the gen made, and dropped when the job ends. This one test replaces all six `WaitKey` kinds (`publish.rs:187-216`), as well as `Rows` by `_pos` and `BasePos`. Compaction cannot break the test, because the test never looks fragments up in the head.

**R4. Commits happen in rounds: one multi-table commit at a time over everything closed.** A round takes, per stream, the longest seq prefix of pending parts. It then repeats until nothing changes: cut a stream at the first part with a dep that is neither committed nor inside the taken set. This greatest fixed point keeps cycles. In a loop, the player part and the learner part that need each other commit together. Today this needs mutual-wait forcing (`mark_ready` 4501-4712) and lost-wait draining (`drain` 4714-4817).

Within a round:
- **Per table:** one Lance transaction, as today (`CommitBatch`). A table with maintenance (widen, index, drop, move) takes the maintenance alone, and its data parts wait for the next round. A table's slot ends before a client `Update` (today's `take` split, 4859-4873).
- **Order inside a table:** parts are applied in stream order, with streams in arrival order. A **derived** delete (a `PosRange` from an op stream) resolves against committed rows and earlier parts of **its own stream** only. A **client** edit resolves against committed rows and every earlier part in the round (today's `x.earlier`).
- **Slow tables:** a table whose build passes a deadline (1 s or 2 RTT) leaves the round. The closure is recomputed without it, and its dependents wait too.
- **Commit sequence:**
  1. Build every table and validate (schema, `_id`, BlobGone) **before any PUT**. A validation error fails the part's gen (R6) and the closure is recomputed.
  2. Write a synced local intent row: `round r: tables [...]` (SQLite, no network).
  3. PUT all manifests in parallel. Each carries `fg.round=r` and `fg.round_n=k`.
  4. The round is committed once **every manifest has landed**. Transient PUT errors retry under `Retry::STORE`, as today (`commit.rs:1140`). If a manifest fails permanently, the round is abandoned: the tables whose manifest landed get a `Restore` manifest, and no ack or notice is sent.
  5. Send acks and notices.
  6. Write catalog version rows asynchronously, as today.
- **Scheduling:** triggered as today (interval, `now`, budget). A second round may start while one is in flight, provided its tables are disjoint from the in-flight round's and none of its parts depends on an in-flight part. So `ReaderWaits`, `flush` and a `resume`-type actor reply wait one manifest, as today, rather than a whole round. Since every hop is in the same round, commit lag is at most one interval plus one round. Coordinator state is pending parts (bounded by the node windows), per-stream counters and the block table. Nothing is kept per row or per batch of history (E B4/B12, F B2/B7).

**R5. Acks are cumulative and the reply is idempotent.** The coordinator answers a publish with `(committed_seq, committed_fragment, committed_pos_hi, error_at_seq?)` per stream, plus block refills. The node drops every part ≤ `committed_seq` and resends the rest after a reconnect. The coordinator ignores any seq at or below the highest it has received. A resend of parts that committed before a fence gets the committed answer, because the per-stream counters live until the job ends (P1 note "6.6 before 6.5").

This removes `resend`/done-sets/`PendingAck` (`publish.rs:384-604`, 3799-3850), the per-part version list in `PublishAck`, and the server pipe's reply cache (V8 `server.rs:1406-1450`, outside this budget). It does not remove the pipe's ordering.

**R6. Fence a gen, then fence the gens that read its lost data.** `fence(g)` happens on lease loss, node loss, a failed part, or job cancel:
1. Refuse g's parts that arrive after the fence. Parts already received still commit when their deps close, since they came from the then-current lease.
2. Wait for any round in flight to finish.
3. Set g's final frontier to (committed, plus what is received and closable).
4. Every live gen with a dep on (g, f > final frontier), pending or arriving later, can never commit. It is fenced the same way. This repeats until nothing changes.
5. Broadcast the frontier, so that consumers whose inbox read past it abort at once instead of at their next publish.
6. Relet only once the fenced gen has **no pending parts**: each one has committed or been dropped as dead. Otherwise old-gen rows committing after the new gen's tail delete would survive it (E B3). A received part whose deps are still open waits at most one interval plus one round. Then relet each fenced gen's sets from committed state: coverage, checkpoints, and `committed_pos_hi` for `_pos` counters, which replaces `publisher.ranges(job)` at `leases.rs:817`.

Rules around the fence:
- A `count=N` group fences together.
- A `Shrink`/steal is **not** a fence: the holder keeps its gen, and the tail gets a new gen.
- A coordinator restart fences every gen (crash model: running jobs fail).

**R7. The node owns its retries, and its stream order carries them.** Each of the following is published into the gen's own stream ahead of what it affects, so FIFO enforces it:
- **Restart from a checkpoint:** a call restarted at checkpoint k (relet or op crash) first publishes `delete _call=c, _pos > k`, or all of the call's rows when there is no checkpoint. A shorter or empty retry therefore leaves no tail (E B3, A B5, Core-B B5).
- **1→N retry:** a retried 1→N parent with c committed children skips yields i < c. c comes from `CommittedMeta` (`expand.rs:347`, 960-1062), as today. Children of one parent commit as a stream prefix, so exactly [0, c) is committed. On return it deletes `P++[n..]` if n < c. If the skip were wrong, the `_id` check fails loudly with `DuplicateId`; it never duplicates silently.
- **Input deletes and updates:** these enter the stage queue behind in-flight batches (`stage.rs:596-627`, seq-ordered `Queued`), so outputs come out before their retractions.
- **Input updates must reach one lease as one message:** delete and insert go out as one `Update` part (`commit.rs` `UpdatePart{deletes, appends}`). §5 risk 4 covers this.

## 2. What it replaces (non-test lines)

| Current code | Lines | Fate |
|---|---:|---|
| `publish.rs` 40-344 state types (31-field `TableState`, `QueuedPart`, `JobPub`, `GenState`) | 305 | → `Gen`/`Stream` (~90) |
| `publish.rs` 384-699 submit + 5 extra entry points; 3780-3898 `gen_check`/`resend`; 4011-4094 ack/leave/drop | ~520 | → intake + cumulative ack (R5) ~200 |
| `publish.rs` 1453-1567 `lease`/`ranges`/`fence`; 4095-4156 `apply_ranges`; 4157-4817 `waits_of`/`met`/`WaitProviders`/`mark_ready`/`drain`; 5145-5188 range math | ~980 | → closure + fence (R3/R4/R6) ~220 |
| `publish.rs` 1684-1797 `enqueue` (deferred `_cursor` PUT 1697-1707), 1929-1969 `inline_put` | 155 | deps are uniform: a cursor part's data PUT may happen early and is GC'd if fenced. The reason for the deferral is undocumented (one squashed commit, 4389e052) and must be verified. Inline rows are dropped (§5 risk 6). |
| `publish.rs` 1971-2114, 4820-4946 scheduler/`take`/`fail_cycle` | ~290 | → round scheduler ~150 |
| `publish.rs` 2115-2689 `build` (create-direct 2179-2331 duplicates general path), 2812-2983 `build_part` | ~750 | → one build path, no Job refs ~380 |
| `publish.rs` 2984-3418 `after_commit` + `notice` | ~435 | → notice/catalog ~150 |
| `publish.rs` 782-958 `recover`, 4947-5012 `properties` | 243 | → round reconcile ~120 |
| `publish.rs` 1034-1358 five maintenance loops | 325 | → one loop ~150 |
| `publish.rs` 3503-3685 partial cells, 2690-2811 schema, 1798-1928 + 3899-4010 ids, 3419-3502 tags, rest | ~1,230 | kept, deduplicated: cells 140, schema 150, ids 180, tags+protection 110, helpers 50 |
| `leases.rs` (1,640) | 1,640 | ~1,000: one gen owner (`LeaseStatus` 68 = `GenState`); `release`/`rejoin`/`lease_done` 947-1097 → fence + relet ~80; partitioning, stealing and liveness deduplicated only |
| node `publish.rs` (1,958): `close` 1040-1448, `sender`/`apply` 1449-1636, `dedup_ids` 1692-1740, `PublishLink` 29-176 | 1,958 | ~750: one close rule (any trigger closes every open part; a full window closes and blocks production, never sending); cumulative ack; no `dedup_ids` (R7) |
| `edge.rs` (1,175): `Inbox::accepted` 919-954, `in_order` 979-1014, generation switching in `deliver`/`merge` | 1,175 | ~800: inbox merges current producers in table order; a fenced producer aborts the consumer (R6) instead of being stitched with `_pos` drops |
| `writers.rs` | 264 | ~200, unchanged mechanism (`writer_pos` stays) |
| `commit.rs` (1,743): create-direct 268-330, `job_refs` 685, Job resolution in `build`, `next_fragment_id` 1563 | 1,743 | ~850: counter ids; `Restore` on orphan; one build path |
| `write.rs` (1,225): `data_file_name`/`parse_job_file` 756-776, `next_edit_fragment` 483 | 1,225 | ~600 (inventory target; resolves deletes as today) |

## 3. New files (each ≤400)

| File | Lines | Contents |
|---|---:|---|
| `coordinator/src/commit/streams.rs` | 300 | `Gen`, `Stream`, block table, intake, cumulative ack, budget |
| `commit/round.rs` | 330 | scheduler, closure, table slots, intent row, parallel PUT, abandon/Restore |
| `commit/fence.rs` | 160 | fence, dead deps, cascade, group fence, broadcast, settle and job end on `Notify`, output tags |
| `commit/build.rs` | 380 | parts → `CommitBatch`: appends, op files, deletes (own-stream/client rule), updates, blob dedup, rewrite groups, coverage |
| `commit/cells.rs` | 140 | partial-cell merge (P9), without the `cache:` recast swallow |
| `commit/ids.rs` | 180 | `_id`: in-round set + committed IdPages probe, upsert, DuplicateId, `_parent` conflict, after the round's earlier deletes |
| `commit/schema.rs` | 150 | widen, new fields, ensure head (P10) |
| `commit/notice.rs` | 150 | `Committed` with per-stream frontiers instead of `ProducerRange`; `calls_recent` pending rows; async version rows |
| `commit/reconcile.rs` | 120 | restart: intent tables, adopt complete rounds or `Restore`; snapshot restore via `versions_since` (open.rs:121) and `fg.round_n` |
| `commit/upkeep.rs` | 150 | one dirty/running loop for compact, index, blob index, cache index, calls move; GC/compaction protection of open fragments |
| `coordinator/src/leases/{place,partition,watch}.rs` | 1,000 | today's E2/E3/E5/E6/E7, with relet = fence + replan |
| `node/src/execution/{outbox,send}.rs` | 750 | open parts, seq, id blocks, deps stamps, triggers, spill, cumulative ack, cache/ids uploads, `drop_after`/`drop_from` |
| `node/src/execution/edge/{local,remote,inbox}.rs` | 800 | edges, spill, push pipes, table-order merge, fence abort |
| `node/src/execution/writers.rs` | 200 | unchanged |
| `store/src/commit/{txn,maintain,fields}.rs` | 850 | Lance transaction, maintenance txns, field-id mapping at take (late binding kept, R13) |
| `store/src/tables/write.rs` split ×2 | 600 | |
| **Total** | **~6,260** | mechanism ~4,260 (coordinator commit 2,060 + store 1,450 + node outbox 750); barely touched ~2,000 (leases 1,000, edge 800, writers 200). Reaching 5k needs cuts outside this mechanism, mainly leases and edge transport. |

Call-end records and coverage keep riding the round's manifests (properties/sidecar, as today), so restoring a snapshot through `versions_since` brings back what the adopted rounds carried. Per-part errors (TypeConflict, BlobGone, DuplicateId) already fail the node's gen today (`publish.rs:1599-1636` `apply` sets `failed`), so R4's "fail the gen" changes nothing.

Consumers of `ProducerRange` are re-keyed, not removed: `LiveLog::committed` (`live.rs:330`), `Covering` (`resume.rs:365`), and the actor log (`actor.rs:426`) read `(table, gen) → fragment/pos frontier` from the notice instead. Each is about the same size.

## 4. Review failure cases walked through

| Case (review) | Handling |
|---|---|
| Stale retry after lease loss: A1 alive, A2 relet (E B1-B, F B1) | A1's parts after the fence are refused (R6). A1's fragment ids sit in A1's block, so a consumer that read A1's rows has a dep on A1 past its frontier, and that consumer is fenced too. Two contents can never share an id. |
| Nondeterministic or shorter retry, tails (E B1-A/B2/B3, A B5, Core-B B5) | No content comparison and no seq reuse. The new gen first deletes the call's rows after its checkpoint (R7). Batch boundaries do not matter. |
| Update races an in-flight cell (Core-B B3-U) | An update is delete plus append in a new fragment (`UpdatePart`). The stale `f(1)` cell is positional on the old fragment, where its row is deleted, so it is invisible. `f(2)` is computed for the new fragment. |
| Delete races derived rows (Core-B B3-D, A B4a) | The delete is queued behind in-flight batches (`stage.rs:596-627`), and the derived delete follows the outputs in the same stream. A derived delete never touches another stream's rows in the same round (R4), so it cannot remove rows a different lease re-made. Finite jobs over a fixed version keep today's behaviour: output reflects the read version, and the next run's delta removes orphans (`plan.rs` `orphans` 2219). |
| Parent deleted or updated mid-expansion (E B8, F B5) | The delete waits behind the running parent's batch, so the children commit and are then deleted by `P++*` scoped to the old `_call`. The new P's children have a new call and survive. Cost: the old expansion finishes before its delete (today the same). |
| Downstream orphans after producer crash (A B4b) | Step 2's parts depend on step 1's fragments. Step 1 is fenced, step 2's dep is dead, step 2 is fenced and relet from committed state. Rows never commit on lost input. |
| `_cursor` ahead of committed input (A B4c, Core-B B6) | The checkpoint part depends on every fragment read and commits in the same round or later. If the producer is lost, the trainer is fenced and resumes from its committed checkpoint. A round is a consistent multi-table snapshot, so `FOR VERSION AS OF call` names versions that hold what was read. |
| Loops, mutual waits, deadlock (C B4, D B6) | The closure keeps cycles (R4), so no forcing is needed. Node windows close and send parts when full and never wait for a commit to send, so no cycle of full windows can block. |
| Unbounded commit lag (E B4, F B7) | All hops are in one round. Lag is at most one interval plus one round. Held data is the node outbox, bounded by its window (a full window triggers a round). |
| Consumer retention of inputs (E B5) | None. A consumer that read lost data is fenced and recomputes from committed input. |
| `_id` uniqueness (E B9, F B3, A B6) | `ids.rs` runs at build: the in-round set plus the committed probe, after the round's earlier deletes. A same-job duplicate fails the gen loudly. A cross-job re-yield upserts. `_parent` conflicts are checked. |
| 1→N chunk retries (D B9, F n4) | Committed chunks stay. The retry skips exactly [0, c) and deletes the shorter tail (R7). A parent counts as complete only when its call-end record, which rides its last part, commits. |
| Set-based readers (A B9, Core-B B7) | They read committed versions, so their parts have no live deps. Planning is unchanged. |
| Unstored nodes (F B8) | Stamps pass through unstored stages, so deps name the nearest stored fragments. |
| `refresh=` children (E B11, F B6) | Refresh deletes are ordinary scoped deletes in the refreshing gen's stream, so they are table deltas. |
| Copy/multi-writer deletes (E B7) | `writer_pos` rank prefix as today. The source delete becomes a rank-prefixed range in the writer gen's stream. |
| `count=N` partial crash (D B8) | The group fences as one unit (R6). |
| Partial PUT, restart, snapshot loss (store R5/R11) | Validation runs before any PUT, so a permanent failure abandons the round and Restores the tables that landed. Restart checks the intent tables. A snapshot restore adopts complete rounds from Lance. Acked data is never rolled back. |

## 5. Requests at 150 ms (sequential round trips on the commit path, interval wait excluded)

| Path | Today | Proposed |
|---|---:|---:|
| Node part to durable ack (data PUT, publish, manifest, ack) | 3 | 3 |
| D-hop live chain, last hop durable | ≈ D+2 (each table's manifest waits for its producer's) | **3** |
| One loop iteration (2 tables) visible | ≥ 4 | **3** |
| 1→1 cells over new rows (one hop after the base) | 4 | 3 |
| Client append (RPC, data PUT, manifest) | 3 | 3 |
| Client update/delete by id (+ committed probe on an IdPages miss) | 3-4 | 3-4 |
| Rerun, nothing changed | 0 | 0 |
| Fence + relet | wait for in-flight round + lease push | the same |

Added costs:
- With a remote **Postgres** catalog, the synced intent row costs +1 per round. SQLite costs a local fsync of about 1-5 ms.
- After a coordinator crash: +2 (conflict, then `Restore`), once per affected table.
- Block refills ride acks: +0.
- A round waits for its slowest table, up to the per-table deadline.

## 6. Risks and items to verify before coding

1. **Cascade cost.** With `by=` fan-in, one vanished producer fences every consumer shard that read its unpublished rows: up to 100 gens × (interval + round), which is ≤20 s of work each at the default 10 s. In a loop, the whole loop restarts from checkpoints. Bound: when a node is suspected (first missed heartbeat), commit a round at once so received parts commit before the fence, and shorten the interval for follow loops. This is the price of dropping `Inbox::in_order` stitching, which was only correct for deterministic producers.
2. **u32 fragment ids** (R2): block caps on frequent relets. Verify that nothing assumes fragment id order equals commit order or `_pos` order: `fragment_partition` (`edge.rs:462`), compaction runs (`compact.rs:444`), coverage.
3. **Global rounds serialize tables.** One slow build (delete resolution reading rows) delays the others up to the deadline. Compaction PUTs stay outside the round.
4. **Update routing.** `route()` sends by fragment partition (`edge.rs:476`). An update's delete (old fragment) and insert (new fragment) can reach different leases. For derived **row** tables with unscoped positions (writer copies), a later-round delete from lease A could then remove lease B's re-made copy. Today's per-table FIFO across generations has the same exposure. Fix: route an update as one message by its old fragment. This needs a test written to fail first.
5. **Deferred `_cursor` PUT** (`publish.rs:1697-1707`): the reason is not recorded. Before deleting it, check whether a coordinator-side rewrite of `_cursor` at PUT time depends on the met dep.
6. **Inline rows dropped.** Nodes always PUT their own files: same round-trip count, but more small objects for tiny follow appends (about 1 per node per interval). Small blobs stay node-packed. Client edits are still written by the coordinator.
7. **Catalog no longer recovers from Lance properties on a normal restart.** `fg.codes` and `limited` must live in the catalog only (inventory dup #16).
8. **Two manifests in one table per round** (Merge then Update, `commit.rs:241`): the intent row lists the final version, and reconcile must treat the pair as one.
9. The estimates are from reading, ±25%. Nothing was built.
