# Node execution redesign: region-owning calls

Scope: `next/crates/node/src/execution/` + `node/src/batching.rs`. Today **22,411 source lines** (24,559 with ~2,150 test lines; counted with `wc -l` up to `#[cfg(test)]`). Proposed: **~11.7k source (range 10.5–13k)**, plus ~2k tests. That is ~1.7k over the 10k allowance. §8 lists the three external changes that would bring it to ~10.5k. Every new file is ≤400 lines.

**This is a node-internal redesign.** Every earlier rejected model (A–F) failed on cross-crate semantics: positions, commit, fencing and `_id`. This one changes none of them. These invariants stay byte-for-byte:

| # | Frozen invariant | Where today |
|---|---|---|
| I1 | `_pos` schemes: input `_pos` for 1→1 and row-local views, `parent_pos++[i]` for 1→N (also inside loops), producer lease range for streams with `by=` bucket strides, writer rank prefix (`writer_pos`) | stream.rs ~1044, writers.rs:141, expand.rs |
| I2 | Publisher: per-table seq order; the same `_pos` keeps the last attempt (`dedup_ids`); the same id at another pos is `DuplicateId` | publish.rs:748, 1692 |
| I3 | `Inbox` generation fence and `in_order` drop of already-seen `_pos`; lease generations | edge.rs:861–1015 |
| I4 | Commit protocol: parts, `DependsOn` (loop tables excluded), `PosRange` deletes, coordinator `DuplicateId` | coordinator publish.rs:1839 |
| I5 | Coordinator decides `CallPlan.hits/resume/replaces`, `LoopPlan.key`, `slices`, keep maps | protocol graph.rs:595 |
| I6 | `_cursor` format; `Covering` (a cursor names only committed ranges); fragment coverage per (table, consumer, fragment) | resume.rs:367, stage.rs:2720 |
| I7 | `LiveLog`, bucket routing (`bucket_of` hash, bucket b on process b mod count), group restart of all ranks | stream.rs:125, 558 |
| I8 | SQL row-local/set-based classifier (`store/src/sql/classify.rs`) | unchanged |

## 1. Why the current engine is big

There are eight `Variant`s (`RowOp`, `ExpandOp`, `StreamOp`, `ActorOp`, `ViewOp`, `OfOp`, `WritersOp`, plus `RowOp::with_stream`). Each re-implements the same five concerns its own way: hit/miss, retry, voiding its old output, the call record, and order. The stage `Loop` (stage.rs 281–1575) carries per-kind branches so all of them fit (`Queued::{Msg,Settle,Batch}`, `drain_any`, `is_of`, `META_*` markers). The inventory lists the result: 8 hand copies of "void my output from p" (D1), 3 retry policies (D3), 2 checkpoint searches (D4), 4 committed-row comparisons (D5), 7 call-record builders (D6), 2 implementations of RowStream and of the fixed reader (D7), and 3 value resolvers (D8).

## 2. The model

**M1. An op is data, not a type.** Every op compiles to one `OpPlan`:
- `split`: how input rows form calls;
- `region`: which `_pos` set a call owns in its output;
- `cache`: how a call hits;
- `exec`: which executor runs a call.

There are three executors: `Worker` (all Python shapes), `Sql` (DataFusion/Arrow transforms) and `Actor`. The shape enum selects plan values. It no longer selects code paths.

**M2. Calls own regions, and the engine (not the op) owns cache, resume, retry and voids.** A region is one of:
- `Cell(pos)`: 1→1, RowStream, row-local view, `Of`;
- `Prefix(pos)`: 1→N children, a writer's `[rank]`;
- `Range(lo, hi)`: a stream, source, `by=` bucket stride or actor log, from I1;
- `Table`: a set-based view.

One rule, the **region rule**, replaces D1 and D5 and most of expand.rs. It is in §4.

**M3. Edges carry three event kinds:** `Rows{batch, fragment, replayed}`; `Void{ranges: Vec<PosRange>}` (today's `Deleted` + `META_DELETES`); and `Mark` (`Settled(v)`, `End(region)` (generalizes `ParentEnded`), `FragmentEnd`, `Blobs`).

The engine maps an input `Void` through the op's region function (§4 R5). It passes `Mark`s through as order barriers. Executors see only rows and feeds. They never see markers, and never see positions except through `Sink`.

**M4. Producers never re-emit committed output.** A consumer's feed reads committed rows up to the version in its lease, then the live log (a **two-phase feed**). This removes `replay_kept` (stream.rs:1634, an O(table) scan) and `Replayed` replays of stream hits. Per-row 1→N hits are interleaved with misses, so the producer still replays them from cache entries in `_pos` order.

## 3. Operator interface (sketch)

```rust
pub enum Split  { PerRow, Bucket { by: String, procs: u32 }, Group { ranks: u32 }, Single }
pub enum RegionKind { Cell, Children, Range, Writer(u32), Table }
pub enum CacheRule { Cells, Entries /* per child + end sentinel */, Planned /* CallPlan.hits */, View(Key), Loop /* none per call */ }
pub struct OpPlan { split: Split, region: RegionKind, cache: CacheRule, exec: Arc<dyn Exec>,
                    feeds: Vec<FeedSpec>, resume_type: Option<String>, retries: u32, timeout: Option<Duration> }

pub struct Call { key: StoredKey, attempt: u32, region: Region, start: Start /* Fresh|Resume(YieldPoint,value,starts)|Hit */,
                  rows: Option<RecordBatch> /* per-row: many calls vectorized, one per row */ }
#[async_trait] pub trait Exec: Send + Sync {
    async fn start(&self, calls: CallBatch, feed: Option<Arc<Feed>>) -> Result<Box<dyn Run>>;
}
#[async_trait] pub trait Run: Send {
    async fn next(&mut self) -> Result<Option<Out>>;   // rows (+`__fg_row` for per-row batches), cursor, errors, logs, gpu
    async fn result(&mut self) -> Result<Option<RecordBatch>>;
    async fn abort(&mut self);
}
pub struct Sink { /* one per (call attempt); columnar for per-row batches, no per-row objects */ }
impl Sink {
    fn write(&mut self, out: &Out) -> Result<()>;      // region rule R2: confirm or write, first divergence voids
    fn checkpoint(&mut self, cursor: CallCursor, value: RecordBatch);
    fn end(self, status: CallStatus, result: Option<RecordBatch>) -> CallRecord; // R3 tail void, End mark, one call record (D6)
}
// WorkerPool collapses to one method (dependency, §9 R1): start(Request{rows?, feed?, values?, resume?, starts, rank, ranks, partition, mode: Values|Yields})
```

The **stage** is a single loop with no per-kind branches. It reads events, groups rows into calls by `split`, and probes the cache (`CacheRule`). It runs misses through `Exec`, writes through `Sink`, and finishes in seq order (`order.rs`). It keeps a **call table keyed by input `_pos`** so that an input `Void` can cancel the calls it covers (R4).

## 4. Rules (the engine, once)

- **R1 Hit.** The `CacheRule` decides a hit:
  - `Cells`: value entry.
  - `Entries`: every child entry plus the **end sentinel**. Today's childless null sentinel becomes "returned with n children", so a partial parent is a miss.
  - `Planned`: `CallPlan.hits`.
  - `View(Key)`: the view key.

  A hit writes nothing. A per-row hit replays its cells or children downstream. A stream hit is served by the consumer's two-phase feed (M4). `keep=` maps the key before the probe. A `refresh=` slice forces a miss for its ids.
- **R2/R3 One void per re-executed attempt.** `Cell` regions never void: a new cell at the same `_pos` replaces the old one. A `Children`/`Range` attempt starts at `s` (0, or `point.pos+1` on resume) and emits **exactly one** `Void(region, from = d)`:
  - Before the first divergence, a row whose kept entry at its pos has an equal value hash (from R1's probe) is *confirmed* and not rewritten. `Range` regions have no hashes, so for them `d = s`.
  - `d` is the first non-confirmed pos. The void rides the part of that write; if the attempt writes nothing new, it rides the end, with `d = next`.
  - Consecutive parents of one batch coalesce into one `PosRange`, as `ranges()` does today (expand.rs:1442).
  - The void is emitted only for a **re-execution**, decided by today's predicate (I5):
    - parents in the coordinator's `lease.replace_children` fragments, or all of them on refresh/`lease.rerun`;
    - rows already sent in this lease;
    - rows that arrived after an input `Void`;
    - `CallPlan.resume/replaces` for streams.
  - When the plan cannot tell, it errs toward voiding (`replace_all`). A range void needs no old extent, so there is no scan. New appended parents emit nothing.
- **R4 Input void.** Order of steps:
  1. Abort the `Single`/`Bucket`/`Group` calls whose input pos is in the void. Per-row calls share a worker batch, so they are *revoked*, not aborted: their results are dropped.
  2. Revoke their `Sink` (a later `write` is dropped).
  3. Drop the unsent parts: streams use `publisher.drop_from(call, s)` (publish.rs:618, needs `open_call`). Per-row parents have no `CallState`, so they use `Outlets::drop_ranges_returning` (stage.rs:2335).
  4. Emit `Void(region)`. Per-table seq order (I2) commits it after any part of the old call that was already sent.
  5. A following `Rows` at the same pos (an update) starts a new attempt.
- **R5 Void mapping by region kind:**
  - `Cell` and `Writer`: the same or rank-prefixed ranges.
  - `Children`: the prefix.
  - `Range`: resume decision. Rewind to the last checkpoint before the read (`ResumeLog`), else a new call; for `by=`, only the void row's bucket.
  - `Table`: recompute in the next run.
  - Follow streams get voids through the same event, so an idle stream rewinds.
- **R6 Attempts (one policy, D3):**
  - Per-row: failed rows resend up to `retries` with capped backoff.
  - OOM on a batch: the `Batcher` splits it. The split is key-neutral.
  - Stream: restart from the last committed checkpoint. OOM twice at the same cursor fails the call.
  - Deaths: a cap of `retries*4`, shared with actors.
  - The waits use deadlines, never `sleep` loops.
- **R7 Loops are carved out.** Members use `CacheRule::Loop`: no per-call hit, feeds read in-loop tables live, and the component is one unit under `LoopPlan.key`. `LoopState` handles termination.
  - This keeps today's rule that the per-call rule does not apply inside loops (inventory "breaks" #3).
  - RowStream and ExpandStream inside loops run on the **same** per-row worker path with `Feed::Live`, so `StreamOp::row_call` goes away (D7).

## 5. Op shapes

| Shape | split / region / cache / exec | Notes |
|---|---|---|
| 1→1 (`Batch`, `concurrency=`, `cost=`) | PerRow / Cell / Cells / Worker | Rows go through the `Batcher` (packing, cost sort, OOM halves). The vectorized sink writes cells to `CellWriters`. |
| 1→N chunked | PerRow / Children / Entries / Worker | Entries are written per chunk, plus the end sentinel at return. Children are at `parent_pos++[i]` with given or derived ids (`rows_from_entries`, kept). An `End(P)` mark feeds LEFT parent joins. |
| row+stream (RowStream/ExpandStream) | PerRow / Cell or Children / Cells+`CallPlan.streams` / Worker + feed | Inside and outside loops, one path. |
| Stream N→M, reduce N→1, Value | Single / Range / Planned / Worker + feed | Cursor and checkpoints as today (resume.rs). The value goes through `put_value`. `Table.result` is unchanged and still rejects `by=`. |
| Source | Single / Range / Planned / Worker, no feed | `limit=` caps rows and ends the call `Partial`. |
| `by=` | Bucket / Range(stride) / Planned per bucket / Worker | Bucket routing, keys, strides and independent rewinds per I1, I7. |
| `count=N` group | Group / Range / Planned / Worker ×N | Rank 0 yields and checkpoints. Any rank failure stops the whole `Group` (kill) and it restarts. Ranks are in the key. |
| Actor | Single / Range(log) / per-call replay / Actor | See below. |
| Row-local view, `Of`, writers | PerRow(batch) / Cell or Writer(rank) / View / Sql | `Of` becomes a row-local view with a generated `WHERE type = T`; that view also projects T's fields and drops all-null columns. Writers tag `_source`, check types and use `writer_pos`. Parent joins keep `ParentIndex` (view.rs:83–190). Its parents are evicted on `End(P)`, as `ParentEnded` does today. |
| Set-based view | Single / Table / View / Sql | Replace, maintain, refs and `check_unique` move as they are. Inputs are read as committed versions through `LanceViewProvider` (§9 R4). |
| `follow=True` | — | `Follower` turns editable commits into `Void`+`Rows`+`Settled` events. `FollowedView` and the settle barriers are kept. |
| `keep=` / `refresh=` / `limit=` | R1 / R1+R3 / feed + record | `limit` is a root feed cap; the call record stores sample provenance (I5). |
| resume / rewind / continue | R2, R5, I5, I6 | One checkpoint search (`last_resume`), also used by actors (D4). |

**Actors.** An actor is a `Range` call whose feed is its own call log. Matching works like the cache: a call hash equal to log entry k means the logged reply is a per-call hit. On a mismatch at k:
1. `Void(log, from=k)` truncates the input log.
2. The process restarts from `last_resume ≤ k`.
3. The feed replays log rows `[ckpt, k)` into it. This is `catch_up` expressed as a feed offset.

The registry, link, single driving handle, the 64-call/64 MiB window, reply `fit` and the commit-before-return of a `resume` reply all stay in `exec/actor*.rs`. Calls are fanned out to every rank, as `CallRows` does today.

## 6. Review failure cases, by root cause

| Root cause (cases) | Answer |
|---|---|
| Position order, block reservation, production order, literal-sync order, shard-major insertion, positions growing in loops, UNION ALL order (A-B1, A-B2, A-B7, B-B2, C-B1, C-B8, D-B1, E-B6, E-B10, F-B4) | Unchanged: I1. No `[b,i]` positions and no reordering. A `by=` bucket keeps its stride, so later output sorts after earlier output (C-B8). |
| Batch identity, attempt fence, stale lease, two contents under one id (E-B1, F-B1, D-B5) | Not introduced. There is no batch id. A stale attempt is stopped by I3 lease generations, and the same `_pos` keeps the last attempt (I2). R4 revokes the `Sink` of an aborted attempt. |
| Commit lag, lineage, retention, unstored nodes, committed-batch state (E-B4, E-B5, E-B12, F-B2, F-B7, F-B8, B-B4, C-B3, C-B4, D-B6) | Unchanged commit protocol (I4). Nothing new is held. |
| Nondeterministic retry, batch boundaries (E-B1A, E-B2, B-B1) | Positions are per row (yield index from the checkpoint's recorded pos), never per batch. A differing row is a divergence and voids from p (R2). |
| A shorter retry leaves a tail (E-B3, A-B5, B-B5) | R2/R3: a re-executed attempt voids `[d, ∞)`, where `d` is at most `next`. This holds even after an empty attempt. Code change with no `keep` (v1 had 5 children, v2 has 3): `replace_children` lists those fragments, so `P++[3..)` is voided. |
| Completed 1→N chunks must survive (D-B9) **with the same rule** | On retry the parent re-runs from the start. Chunks equal to their per-chunk entries are confirmed and not rewritten. The one void starts at the first divergence. |
| Parent deleted or updated mid-expansion (E-B8, F-B5) | R4 order: abort, revoke, `drop_from`, void; the update then starts a new attempt. |
| Void kinds: copies, multi-writer rows, writer drop, bucket tails (E-B7, F-B5) | Regions: `Writer(rank)` is a prefix (writer drop = prefix void). A copy row's pos is rank++source pos, so a source void maps directly. A bucket tail is a `Range` inside its stride. |
| `refresh=` not being a table delta (E-B11, F-B6) | Refreshed calls write and void through R2/R3. These are committed table deltas, so downstream coverage sees them. |
| Cell surviving an update (A-B3), deleted inputs retracting non-cells (D-B3), coarse retractions (C-B6, D-B4, B-B3) | An update is `Void(p)` + `Rows(p)`. R5 maps it per region. The new content has a new key, so its cell is computed. |
| `_id` uniqueness (E-B9, F-B3, A-B6) | I2/I4 unchanged. Stored views rely on the commit check, and `seen_ids` is kept only for `store=False` row-local views that may repeat ids (§9 R5). |
| Cursor over uncommitted input, read logs, `limit` (A-B4, B-B6, C-B12) | I6 `Covering` is unchanged. `limit` is a feed cap plus a sample record. |
| Set-based under follow, row-local narrowing, live parent/identity joins, column frontier (A-B9, B-B7, C-B2, C-B13, D-B2, D-B7) | The classifier is unchanged (I8): fixed-side joins and `[NOT] IN` lookups stay row-local (D-B2). There is no frontier. `ParentIndex`, `Settles` and `FollowedView` are kept. |
| Shards and groups (C-B9, C-B10, D-B8) | I7 unchanged: routing by hash per row with no aligned shortcut (C-B10), and a whole-group restart. |
| Actors (A-B12, C-B11, F nb9) | Replay and rewind are kept (§5). The log is truncated by `Void` before re-execution. |
| Scale-with-change coverage (A-B10, B-B8) | I6 coverage is kept in `engine/cache.rs`. |
| Unrealistic budgets (A-B11, B-B9, C-B14, D-B10) | §7–8 give a source-only count from `wc -l`. |

## 7. What it replaces (source lines, tests excluded)

**Deleted outright (structural):**

| Code | Lines | Why it goes |
|---|---:|---|
| `RowOp`, `RowOp::with_stream` (row.rs) | 795 | Becomes PerRow/Cell on the worker executor. ~120 lines of `merge`/`scatter` move to the `Batcher`. |
| `ExpandOp`: `CommittedMeta`, `ParentMeta`, `Tri`, `split_committed*`, `orphans`, `delete_orphans_not_in`, `parents_deleted`, `replaced`, `with_ranges`, `hits_from_addrs`, `scan_committed_subset` (expand.rs) | ~1,850 of 2,133 | Replaced by the region rule plus the end sentinel. `rows_from_entries` and `children` stay (~280). |
| `StreamOp::row_call` and `replay_kept` (stream.rs 1890–2075, 1634–1680) | ~230 | D7 and M4 |
| `OfOp` (of.rs) | 264 | Becomes a row-local view |
| `WritersOp` (writers.rs) | ~230 | Becomes a Sql transform with `Writer(rank)`; `writer_pos` stays |
| The `Variant` trait, `Unit`, `UnitKind`, `Produced`, per-kind `Queued` branches, duplicate split path (stage.rs 64–275, 925–990), `variant()` dispatch (runtime.rs 1322–1402) | ~600 | The stage is shape-agnostic |
| D1 (8 rewind copies), D3 (3 policies), D4 (`resume_before`, actor.rs:871), D6 (7 builders), D8 (3 resolvers), D9 (follow repeats) | ~1,100 | One `Sink::void`, `attempts.rs`, `last_resume`, `Sink::end`, `keys.rs` |
| `ViewOp::logged`, `seen_ids` for stored views | ~70 | Committed-version reads and the commit-time id check (§9 R4, R5). The `fixed_tables` MemTable fallback for externals stays. |

**Shrunk (same mechanism, less code):**
- stage.rs `Loop`/`Outlets`: 3,382 → ~1,450 (`stage`, `order`, `sink`, `outlets`, `keys`, `cache`).
- stream.rs: 2,493 → ~800.
- runtime.rs: 2,568 → ~1,650. `Wiring` shrinks because live/fixed is decided once (D2), and `is_hit_skipped` and the per-variant branches go.
- view.rs: 2,343 → ~1,100.
- actor.rs: 1,337 → ~650.
- follow.rs: 969 → ~550.
- edge.rs: 1,174 → ~850.
- publish.rs: 1,957 → ~1,100 or ~1,500 (§8).
- cells.rs: 577 → ~400.
- `CallFeed` plus `read_input`/`FragCursor`: ~830 → ~600, as one `Feed` (D7).

## 8. New files and estimates (each ≤400)

| File | Lines | Content (today's source) |
|---|---:|---|
| engine/events.rs | 200 | `Event`, `Mark`, `Region`, region→`PosRange`, `writer_pos`, scope ranking (expand.rs:34–80, writers.rs:141) |
| engine/stage.rs | 400 | The one loop: split, call table, inflight cap, pace credits, ticker, cancel (stage.rs 281–1575) |
| engine/order.rs | 300 | Seq-ordered completion, drain-any for cells, spill (`Queued` + reorder.rs) |
| engine/keys.rs | 300 | `keys`, `call_args`, values (D8), init key, seeds (stage.rs 2845–2980, stream.rs:80, runtime.rs:2377) |
| engine/cache.rs | 400 | Probes for the four rules, hit replay, keep/slices, fragment coverage (stage.rs 2720–2845, expand hits) |
| engine/sink.rs | 400 | R2/R3/R4, checkpoints, the call record (D6), progress/`Hits` (stage.rs 3093–3300) |
| engine/outlets.rs | 350 | Fan-out to readers, base-file open/close (stage.rs 1736–2535) |
| engine/resume.rs | 350 | Cursor column, `Covering`, `last_resume`, `ResumeLog` (resume.rs) |
| engine/attempts.rs | 200 | R6 (stage.rs 2982–3055, stream.rs 1432–1538, actor.rs 595, 862) |
| engine/batch.rs, batch_queue.rs | 450 | `Batcher`, `RateSizer`, merge/scatter (batching.rs 1–530, row.rs 369–454) |
| engine/feed.rs, feed_fixed.rs | 600 | Fixed/live/two-phase reads, rank/bucket select, `own_rows`, limit, prefetch |
| engine/pace.rs | 250 | Rebalance `give`/`shrink` (runtime.rs 131–275, 1797–1846) |
| exec/worker.rs | 150 | `WorkerPool`, `Request`, `Run`, `Out`, plus adapters for today's 4 methods |
| exec/call.rs | 400 | The per-row driver (1→1, 1→N, row+stream): `__fg_row` mapping, child pos/ids |
| exec/stream_call.rs | 400 | Stream/source/value, buckets, `Group`, limit, in-job rewind |
| exec/actor.rs, actor_log.rs | 650 | Registry, link, ownership, window, reply wire, log match/truncate |
| exec/sql_rows.rs | 400 | Row-local per batch, `Of`, writers, `ParentIndex`, `seen_ids` (`store=False`) |
| exec/sql_set.rs, sql_set_store.rs | 700 | Set compute, replace, maintain, refs, `check_unique`, provider |
| exec/loops.rs | 250 | `LoopState`, returning members, loop record |
| exec/follow.rs, settle.rs | 550 | `Follower`, system-table follow, `Settles`, `FollowedView` |
| publish/{publisher,close,send}.rs | 1,100 | Pending parts, triggers, spill, acks, `dedup_ids`, cache/ids uploads |
| publish/cells.rs | 400 | `CellWriters` |
| publish/{edge,remote,inbox}.rs | 850 | Local edges with spill, remote push and health, `Inbox` merge/fence |
| lease/{lease,wiring,wiring_kinds,ctx}.rs | 1,300 | `LeaseRun`, wire/finish, edge kinds, `reads_in_order`, `Ctx` |
| util.rs | 350 | `SpillFile`, Arrow helpers |
| **Total** | **~11,700** | Tests ~2,000 (mostly ported). Range 10.5–13k. |

**The publisher has two numbers.** ~1,100 assumes REDUCTION.md's coordinator-side change (column files addressed by (base, `_pos`); it removes two commit-wait kinds and the partial merge). Without it the publisher is ~1,500 and the total ~12,000.

**Reaching ~10.5k needs changes outside this area** (§9): the single streaming worker `start` (−300, the adapters go) and the publisher change (−400). Set-based views reading committed versions are already counted.

## 9. Risks, dependencies and behaviour changes

1. **The worker interface is a dependency, not a free win.** `start()` for per-row calls needs pool.rs and `workers/worker.py` to stream yields per row. That work is outside this area, its cost is not in the 11.7k, and it is the only way to build the contract's bounded 1→N chunks (`call_expand` returns one chunk per parent today). Until then `exec/worker.rs` adapts `call_rows`/`call_expand`, and 1→N keeps per-parent buffering.
2. **The end sentinel and per-chunk entries change how `OpCache` entries are written** (store area, small). R2 confirm needs entry value hashes in the probe result. If the probe does not return them, confirm degrades to void-from-start: D-B9 would fail and downstream would recompute retried parents.
3. **The two-phase feed (M4) replaces producer replay.**
   - Risk: a live row at a pos at or below the committed extent. The `Inbox` `in_order` drop (I3) and R5 must treat it as an update, not a duplicate.
   - Needs tests for hit producer + listed consumer, partial hit with resume, and `by=` with mixed hit buckets.
4. **Set-based views read committed input versions (`settle_through` first) instead of `logged()` materializing live logs (view.rs:680).** This bounds memory (rule 6) but adds **one commit round of latency** to finite set-based views over live inputs. That is a performance change for the owner to approve. The alternative is to keep `logged()` (+150 lines and a known rule-6 violation).
5. **`seen_ids` moves to commit time for stored views.** Verify first that `check_ids` (coordinator publish.rs ~1806) runs for view output tables; if it does not, keep `seen_ids` (+40). The duplicate-id error then appears at commit (`DuplicateId` with identity evidence), not at emit. `store=False` views keep an O(distinct ids) set, which is still unbounded; that is flagged, not fixed.
6. **D2 precedence.** `Feed::source(table)` picks one order: lease version, then `plan.fixed`. The three copies today disagree, and whether they can actually differ was not verified. Verify before the rewrite.
7. **Performance.**
   - The per-row sink must stay columnar: one `Sink` per call *batch*, with region per row computed by vector operations.
   - Events carry `RecordBatch` (Arc), so there is no added copy.
   - No new sequential request: voids ride existing parts (R2/R3), and the two-phase feed reads committed fragments that `replay_kept` scanned anyway.
   - R2/R3 add at most one coalesced `PosRange` per batch of re-executed parents, as today. New parents get none, so the cost scales with change.
8. **Loops stay special** (R7). The per-call rule is not claimed inside a component. The 200 ms `finish_loop` poll (loops.rs:351) stays until the coordinator sends a member-returned notice (coordinator area).
9. **Rewrite risk.** A single wave of ~11.7k lines. Order:
   1. events, sink, order and the stage with the worker executor (1→1, 1→N);
   2. streams, buckets and groups;
   3. Sql, follow, loops and actors;
   4. the publisher shrink.

   Record the bench and [lc] baselines first. Every step must pass the [lc] tests of its shapes before the old `Variant` is deleted.
