# Review F of next/CORE-MODEL.md v3

Reviewer F. This is an independent, adversarial read. Sources: the doc; docs/api/fieldgraph.pyi; docs/contract/*; design.md; architecture.md; REDUCTION.md and reduction/{coordinator-graph,node-execution,node-protocol-python,store-core}.md; and spot checks of `store/src/sql/classify.rs` and `node/src/execution/view.rs`. Earlier reviews were not read.

## Verdict: REJECT (8 blockers)

The batch idea is a good direction. Fetch-by-id, the lineage commit rule, and voids as the only retraction are the right shape. But in v3 the batch *identity* cannot tell two attempts apart. Batch *addressing* and *committed state* are not specified at 1B-row scale. `_id` uniqueness has lost its mechanism. The `[b, i]` position scheme contradicts the doc's own "appends stay appends". Several void sources have no well-defined meaning.

---

## Blockers

### B1. `(call, seq)` cannot be both the fence and the replacement key, and it cannot tell attempts apart (§2, §3, §4)

§4 has two rules that conflict:
- It says "the coordinator accepts for each `(call, seq)` only the first batch it commits".
- It says a re-produced batch with a different hash voids "the kept batch and its tail" and is "replaced". The replacement has the same `(call, seq)`.

The id contains no attempt number, although §4 calls "the call attempt" the fence. Lineage and cell alignment also name batches only by `(call, seq)`.

Scenario (nondeterministic stream op `S`, e.g. sampling; consumer `F` is a 1→1 op):
1. `S` produces `(S,5) = X`. `F` fetches X peer-to-peer and computes cells aligned to `(S,5)`. X is uploaded and committed.
2. `S`'s node vanishes. The retry restarts from checkpoint 3 and re-produces `(S,5) = Y ≠ X`.
3. Under the fence rule, Y is refused as a second `(S,5)`. The void has already retracted X, so row 5 is lost.
4. Read the other way (Y replaces X), F's committed cell batch still says it is aligned to `(S,5)`. The reader now joins cells computed from X onto the rows of Y, which gives wrong values.
5. If F's per-row work has finished, nobody receives the void message ("voids reach running consumers"). The stale cells stay for the rest of the job.

Stale attempt after lease loss:
- The old node is alive but fenced, and it is still serving `(S,7)` with content X7 from memory.
- The new attempt holds `(S,7)` with content Y7.
- "A reader fetches a batch by id from the nearest holder". So consumer C1 reads X7 and consumer C2 reads Y7.
- Both outputs carry lineage `(S,7)`. Both pass the commit rule once either version is committed. The downstream tables become mutually inconsistent, and this is silent.

Required fix: put the attempt in the id, or the content hash in every lineage and alignment reference. Then state precisely what is committed, what is voided, and what is replaced.

### B2. Committed-batch state and batch addressing grow with table size (§2, §3; criteria 2, 3, 5)

The doc says coordinator state is "bounded by the bytes in flight". But three of its rules need durable state for every batch ever committed:
- The commit rule must decide, for any lineage, whether each referenced batch "is committed". Lineage can name batches committed long ago, in earlier jobs or before a restart.
- The first-wins fence must remember every committed `(call, seq)`.
- "A reader fetches a batch by id ... else object storage" requires a mapping from batch id to object location.

The doc does not say how a batch maps onto Lance. Both readings fail:
- **One fragment per batch.** 1B rows in 1–16k-row batches is 60k–1M fragments. Chunked 1→N, single-row `append` and `update` batches, and 1-row failed-row retries push this to millions. Every commit rewrites a manifest that lists all fragments. The cost then scales with table size, not with the change, and object-store reads explode.
- **Compacted fragments.** Compaction destroys batch boundaries. Fetch-by-id, "cells aligned to their input batch", and lineage joins (§8) then need a persistent index from batch to fragment and offset, which the doc never mentions. "Compaction carries coverage" says nothing about batch ids.

A watermark per call (committed seq prefix) would bound this. But the doc lets batches commit out of seq order (kept batches with holes, OOM halves), and never defines what a "call" is for per-row ops:
- If a call is one per lease, OOM halves and retries renumber seqs.
- If a call is one per input batch, a stream consumer's lineage over a 1B-row table becomes about 1M ranges.

Fix: lineage names committed inputs as (table, version) and only uncommitted inputs as batch ids. State per-call seq-ordered commit, and specify the batch↔fragment mapping, including what compaction does to it.

### B3. `_id` uniqueness has no mechanism (§3, §8, §12; criterion 1)

conformance.md:50 requires: "Duplicate editable/generated ids; definition or job fails with identity evidence". sql.md says duplicate view output ids fail.

Today this is enforced by:
- the publisher's `_id` tail plus committed probe (P5);
- node `dedup_ids` (publish.rs:1692);
- `seen_ids` for views (view.rs:74).

v3 lists `seen_ids` as removed (§12) and never mentions P5 or any `_id` check on commit. Failing scenarios:
- Source op `yield {"id": "a"}; yield {"id": "a"}`, or two `by=` buckets that each yield `id="x"`. Both rows commit with `_id = "a"` (or `"x"`), at different `[b, i]` positions.
- View `SELECT p._id, c.x FROM p LEFT JOIN c ON c._parent = p._id`, row-local per the classifier, with two children. It emits `p._id` twice, and nothing fails.
- Cross-job re-yield of an existing id: today this is an upsert. In v3 it is either a silent duplicate or unspecified.
- `delete(id)` and `update(id)` need an id→`_pos` lookup. The doc assumes this lookup but does not budget it.

Fix: keep P5 (committed `_id` index probe at commit, same-call retry no-op, cross-call upsert or error). Say which `_id` index the commit path uses and how many round trips it costs.

### B4. `[b, i]` block reservation breaks "appends stay appends" and table-order reads (§6, §11 "Order")

§6 says "every new batch of any writer sorts after earlier batches of that table". It also says "nodes reserve blocks of `b` (one request per 1,024 batches)". Both cannot hold.

Scenario: `by="user"` has 2 shards on nodes A and B. A reserves `b ∈ [0, 1024)` and B reserves `[1024, 2048)`. A `follow=True` stream consumer `R` reads the output in table order.
1. B emits b=1024. R reads it, and its cursor passes 1024.
2. A then emits b=3. That is "an insert before a cursor", so by §6 R rewinds. This repeats for every batch A emits, which is a rewind storm.
3. The alternative is to read in `_pos` order. Then R must know that A will never use 4..1023 of its block. That is a watermark/settle mechanism, and §12 removes settle markers without a replacement.
4. Reading in arrival order instead breaks "Python stream readers use table order" (model.md). It also breaks the resume rule's "only appends after the cursor", because committed `_pos` order is not the order R read. Every rerun then becomes a rewind or a new call.

§11 approves "production order". The scheme gives *reservation* order, which is neither production order nor deterministic. Other order changes that §11 does not approve:
- **Literal sync.** Literal redefinition must follow the supplied order (storage.md; test_jobs.py:401). Redefining `[a, c]` as `[a, b, c]` gives `a, c, b` under `[b, i]` appends, unless `c` is voided and re-inserted. The doc says neither.
- **Actor log.** The actor log's `_pos` writer is missing from the §6 table.
- **1→N inside loops.** It switches to `[b, i]`, which loses parent grouping in `_pos`. That is an order change, and §11 does not list it.

Fix: assign `b` at commit (the coordinator already sequences commits per table), with live readers ordering by `(commit round, producer, seq)`. Or keep a per-producer watermark and say so. Either way, budget the reorder layer that §12 claims to remove.

### B5. Void semantics are undefined, and several retractions have no void (§5)

"A void of a position prefix in a table, from a version on" can be read two ways, and both break:
- **The void persists** and hides future rows under the prefix:
  - `update(id)` is defined as "delete plus insert at the same `_pos`", so it hides its own insert.
  - Sliced `refresh` for 1→N re-yields children at `parent_pos ++ [i]`, and those children are hidden.
- **The void is one-shot.** Deleting a parent mid-expansion breaks:
  1. `docs.delete("P")` arrives while chunked 1→N `extract(P)` is at chunk 100 of 1000.
  2. The 1→N consumer voids `P.pos ++ *` up to now.
  3. Chunks 101–1000 keep coming. Their lineage is P's input batch, which is committed and was not voided as a batch, so they pass the commit rule.
  4. The result is 900 committed children of a deleted parent.
  5. The doc never says the running parent call is cancelled.

Retractions that are not position prefixes:
- 1→N *inside loops* uses `[b, i]`, so a deleted parent's children cannot be voided by prefix.
- "A call's outputs after the checkpoint", for a `by=` bucket, a multi-writer table, or a stream call sharing its output table, is a scattered set of `b` values interleaved with other writers' rows. It is not a prefix.
- `p.drop(source)` ("removes that source's contributed rows from writer tables") and replacing a writer of the same name are not in the void table.
- A delete in a table that a *copy writer* reads (`p.table("all", t1)`) must void the copy row. The copy row's `[b, i]` has no relation to the source `_pos`, so the mapping needs an index by `_id`. The consumer table gives no action for copy writers, `Table.of` projections, or actor logs.

Voids versus commit: the doc never says a consumer's void may commit only after the void that caused it. Suppose C's void (removing its outputs) commits and the upstream void does not (coordinator restart drops uncommitted work). Then C has lost outputs for upstream rows that still exist, and C's coverage claims they are covered.

### B6. `refresh=` voids are "op-local, not a table delta", which breaks dependent invalidation (§5, §7)

cache.md says: "The planner ... invalidates dependent reuse accordingly". Sliced 1→N refresh "removes obsolete child outputs".

Scenario:
- `t["emb"] = embed(t.text)` and `stats = mean_stream(t.emb)` (a stream op returning a Value). Run 1 completes.
- Run 2: `p.run(stats, refresh=[embed])`, where `embed` depends on an external model or service whose change is not in the key.
- §7's table says "inputs unchanged, call returned, reads covered the whole input → Hit". The planner finds changes only "from the deltas since each consumer's coverage", and a refresh void is "not a table delta".
- So `stats` is a hit and returns the old mean over the re-computed embeddings.

The same holds for a stream consumer of 1→N children after a sliced refresh replaces them. Refresh retractions must be table deltas with the normal cascade.

### B7. Commit lag in feedback loops is unbounded, and the retention rule is unbounded (§3; criteria 2, 3)

The doc commits "per table, in rounds". A batch may enter a version only if its lineage is committed "in this or an earlier commit", meaning one of *that table's* commits. So the committed frontier advances one hop per round.

Scenario:
- A `follow=True` loop: trainer reads `E`, writes `C`; generator reads `C`, writes `E`.
- Each loop iteration is 2 hops, so 2 sequential rounds of a manifest PUT plus a catalog transaction. That is ≥300–600 ms at 150 ms per round trip.
- If the loop iterates at 10 Hz, uncommitted work grows by about 8 iterations per second, without bound.

Under §3 bullet 4 ("a consumer keeps every batch it read until its own outputs that depend on it are committed"), that growth lands in consumer memory. If consumers drop batches after upload, it lands in uploaded-but-uncommitted objects and in coordinator per-batch state. Either way it is unbounded. The only alternative is a backpressure rule the doc does not state, which would cap loop throughput at the commit rate.

Separately, as written, a stream call that returns a Value or reduces (N→1 over a 1B-row input, or any `follow=True` reducer) commits its dependent output only at the end. It must therefore keep its whole input. The rule needs "or until the batch itself is committed (then object storage is the holder)".

Fix: either commit a set of tables in one round, with the catalog transaction as the commit point and manifests PUT in parallel before it, or state the backpressure and accept the loop rate.

### B8. Unstored nodes break the commit rule (§3)

Several node kinds never commit:
- `store=False` views;
- unnamed or unstored prerequisites, which "execute inside the consuming computation";
- co-located graph steps that "pass data in memory".

The rule "every batch in its lineage is committed" then never holds for their consumers. Example: `v = p.view("v", sql, store=False)` with `t2["y"] = f(v.x)` stored. Every batch of `y` depends on batches of `v`, which never commit, so `y` never commits.

The way out is to upload and commit every intermediate. That violates "no extra copies" and adds a commit round per hidden hop. The doc must define lineage through unstored nodes, for example lineage flattened to the nearest stored ancestors.

---

## Non-blocking issues

1. **Cell alignment.** "Cells are batches aligned to their input batch" does not hold for:
   - `Batch(cost=…)`, which packs a sorted window *across* input batches;
   - OOM halves;
   - failed-row reruns, which produce 1-row cells;
   - `update`, which produces 1-row cells.

   Say whether cells are split back per input batch, how several cell batches for one input batch take precedence (latest commit wins?), and how they are compacted. Today's P9 partial merge does this work, and the doc does not budget it.
2. **LEFT JOIN of children on `_parent` with zero children.** The reader needs "the parent call returned" to emit the parent with NULLs. Lineage cannot express this, and today `ParentEnded` provides it.
3. **Live work distribution.** Nothing says which consumer node computes which batch of a live table when 100 nodes run one per-row op. Is it leases by `b` range, work stealing, or a producer push? Also unspecified: how new batch ids are announced, and how queue bounds apply to those announcements.
4. **1→N retry.** Is a per-row 1→N parent a "per-row call (no state)" or a stream call (checkpoint + hash compare)? Restarting from the start recomputes every kept chunk of a 40 GB archive. The completed chunks survive, but the compute is redone.
5. **Hash compare and `_pos`.** Say whether the content hash covers `_pos`. If it does, a retry on another node gets a new `b` from its own reservation, and *every* retry voids its tail.
6. **Commit latency per hop.** §13's "commits trail by one round per hop" puts a D-step job's end at D sequential commit rounds, where one multi-table round would be the floor. That is at most 1/D of floor for D ≥ 2 at 150 ms, and it also multiplies the batches consumers hold.
7. **§9 routing.** "Routing is always by key hash" contradicts `count=N`: "N shares by `_pos`".
8. **`Table.result` for `by=`.** §9 says `Table.result` is "per bucket" for `by=`. The pyi and model.md say `Table.result` *rejects* `by=` calls. That is an unapproved API change, or a wording error.
9. **Actor log rewinds (§10).** The log: c1 c2 c3(ckpt) c4 c5. A new session matches c1–c4. Calls c1–c3 get logged replies. c4 is re-executed from the c3 checkpoint, so the log's old c4 and c5 rows must be voided. That is a log rewind, while decision 2 says "no rewind". State the rule for the log table.
10. **`Table.of` is not specified anywhere.** Its positions, voids and readiness (today's `BasePos` wait, P6) are missing.
11. **§11 is missing doc updates:**
    - pyi `Project.actor` docstring ("Matching histories reuse replies; divergence rewinds. Replay can execute functions again"), for decision 2;
    - pyi `Project.view` ("Stored external reads require a snapshot") and sql.md "Versions and names", for decision 4;
    - streaming.md "Output readers still observe table order rather than worker completion order", for "Order";
    - storage.md and model.md on literal order, if B4 changes it.

---

## Answers to §15

**1. Lineage rule deadlock and bounded consumer-held batches.**
- The rule is deadlock-free at batch level. Lineage only points to earlier batches, so the graph is acyclic. That holds only if lineage cannot name an unstored node's batches; see B8, where consumers of `store=False` or unnamed nodes never commit, which is a livelock rather than a deadlock.
- Bounded: no. Per-table rounds advance one hop per round, so feedback loops accumulate unbounded uncommitted work (B7). N→1 and reducer calls retain their whole input under the rule as written (B7). Committed-batch state also grows with table size (B2).

**2. Do voids cover every retraction?** No.
- Deleted parent mid-expansion: children keep committing after the void (B5).
- Deleted parent between runs: OK outside loops, but not inside loops, where children use `[b, i]` (B5).
- Idle `follow` streams: OK as described, but only for consumers that are still running (B1, scenario 5).
- Empty attempts: OK, since the void is emitted at rewind start.
- Cascades: missing commit ordering between a void and the void it causes (B5).
- `by=` buckets: the bucket's tail is not a position prefix in `[b, i]` (B5). Old values exist only for deletes; tail voids must read voided batches by time travel, which works but is unstated.
- Also missing: writer drop or replace, copy writers, and refresh as a non-delta (B6).

**3. Does content-hash comparison give the contract's tail and duplicate behaviour for nondeterministic ops?**
- Semantically almost: a different batch voids the tail, which matches "rewinding replaces invalid tails". But it fails on three counts:
  - the replacement collides with the first-wins fence;
  - concurrent stale attempts serve two contents under one id;
  - lineage and cell alignment cannot tell X from Y (all B1).
- Even for deterministic ops, batch boundaries set by size or time flush, or a `_pos` included in the hash after `b` is re-reserved, make "equal" rare. That turns every retry into a tail void plus downstream recompute.

**4. Does any contract behaviour depend on the old order?** Yes.
- Table-order stream reads, `_cursor` continuation ("only appends after the cursor"), and `follow` readers of `by=` and multi-writer outputs all break under block reservation (B4).
- Literal-sync order (storage.md, test_jobs.py:401) is an unapproved change.
- 1→N inside loops loses parent grouping.
- streaming.md's "table order rather than worker completion order" sentence must change with decision "Order".
- `p.get(Column)` (which reads in `_pos` order) and `limit=` samples of `by=` outputs become nondeterministic across reruns. The decision covers this, but it should be stated.

**5. Is §14 right, and which mechanisms could the batch model remove further?**
- §14 is optimistic. The §12 savings must be subtracted from the inventory *targets*, not from today's line counts:

  | Mechanism | Target saving |
  |---|---|
  | P6 (only the wait kinds; a commit rule remains) | ~150–300 |
  | Inbox and duplicate drops | ~200 |
  | `ParentIndex`/`seen_ids` share of the view target | ~200 |
  | Follower delete path (editable commits must still become void messages) | ~150 |

- That totals about 1–2k, not 4–6k. Settle markers belong to decision 10, so counting them in §12 counts them twice.
- Things that must stay:
  - the reorder/watermark layer (B4);
  - P5 `_id` checks (B3);
  - P9-like cell precedence (non-blocking item 1).
- New work beyond the 1.5k allowance:
  - durable batch addressing and committed state, plus behaviour under compaction (B2);
  - holder discovery and broadcast;
  - attempt fencing and hash compare;
  - void mapping for 5+ consumer kinds and writers;
  - void commit ordering.

  Realistically that is 3–4k.
- Honest total: **~53–59k**, not 48.8k.
- Further removals the model does allow:
  - V8's per-pipe reorder/reply cache, and P1 `resend`, if `(call, seq, attempt)` makes publishes idempotent;
  - L9 orphans and S5 duplicate per-bucket resume (one rule per call or bucket);
  - V5 job recovery and part of P15 (`recover`), under the approved crash model;
  - G6 `LiveLog` (650 lines now, target 500), replaced by holders plus fetch-by-id, if the B4 watermark is small;
  - the actor `catch_up` replay (decision 2).
