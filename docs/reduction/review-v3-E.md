# Review of next/CORE-MODEL.md v3 (reviewer E)

**Verdict: REJECT. 12 blockers.**

The batch idea (immutable batches, fetch by id, lineage) is a sound base. The three rules that carry correctness are not yet consistent with each other or with the contract: the retry fence (§4), the commit rule (§3) and the position/void scheme (§5/§6). Several blockers come from one root cause: a batch id carries no attempt, batch boundaries are not deterministic, and `[b, i]` positions are not derived from the source row. Each blocker below gives a scenario.

## Blockers

### B1. §4: the fence contradicts void-and-replace, and has no attempt number

§4 says the coordinator "accepts for each `(call, seq)` only the first batch it commits". It also says that when content differs, "the kept batch and its tail are voided and replaced". The replacement has the same `(call, seq)`, so the fence refuses it.

- **Scenario A (rows lost).**
  1. A nondeterministic stream op (sampling) commits `(c,5)` = X. Its node dies.
  2. The retry re-produces `(c,5)` = Y ≠ X.
  3. X and `(c,6..)` are voided. Y is refused because `(c,5)` was already committed.
  4. Positions 5 onward are now empty, and the call reports success.
- **Scenario B (stale retry after lease loss).**
  1. Attempt A1 runs on a partitioned node. Its lease has expired, but A1 keeps running and uploading.
  2. A2 starts on another node.
  3. The id is `(call, seq)` with no attempt or generation, so A1's `(c,9)` and A2's `(c,9)` look the same. Whichever commits first wins.
  4. The table now holds A2's seq 0–8 followed by A1's seq 9. A1's generator state has diverged by then. For a stream that rewound because its input changed, A1's seq 9 was computed from the old input.
  5. This breaks the contract's stale-retry rule ("an obsolete lease must not publish as the current producer", architecture §3).
- **What the doc needs.** The batch id must include an attempt number, and the coordinator must reject batches from attempts that are no longer current. It must also define how a replacement after a void is named, for example a new attempt with the same seq, or voids that clear the fence entry.

### B2. §4: batch boundaries are not deterministic, so the hash comparison misfires and can lose or duplicate rows

A producer cuts batches by bytes, rows or time (architecture §6: 64 MiB, row targets, time flush). Dynamic packing and OOM halves also move boundaries. §4 compares batches with the same `seq` by content hash.

- **Scenario (deterministic op, no new behaviour).**
  1. A stream op yields r0…r99 and a checkpoint at r50. All 100 rows plus the checkpoint fit in one batch, seq 0.
  2. The node dies after seq 0 is uploaded, before the call returns.
  3. §4.2 restarts from the checkpoint (r50), which lies at or before the last kept batch.
  4. The first re-produced batch starts at r51.
  5. If it is numbered seq 0, its hash differs, so seq 0 is voided. r0–r50 are lost and never recomputed, because the restart began at r50.
  6. If it is numbered seq 1, rows r51–r99 appear twice.
- **Second scenario.** A deterministic stream op with time-based flushing re-cuts its batches differently on retry. Every batch after the first changed boundary differs by hash, so the whole tail is voided and every downstream consumer rewinds. That breaks "kept batches are not recomputed" and "work scales with change".
- **What the doc needs.**
  - A resume-type yield closes a batch.
  - The checkpoint records the next seq.
  - Seq boundaries are a deterministic function of the yields, or the comparison is done by row and `_pos` range rather than by batch.

### B3. §4: a retry that produces fewer batches leaves an obsolete tail

The tail is voided only when a re-produced batch differs. If attempt 2 returns after producing seq 0–7, all equal to the kept batches, then the kept seq 8–9 are never compared and stay in the table.

Example: a source over a bucket listing loses its last file between attempts, and that file was exactly the last batch. The contract requires that retry "remove obsolete tails and produce the same final output as a successful run" (streaming.md). On a successful return, the doc must void every kept seq above the last one produced. §5 has this rule only for rewinds ("an attempt that yields nothing still clears its old tail"), not for §4 retries.

### B4. §3: commit lag grows without bound in loops and deep pipelines, and so do held batches and coordinator state

A batch can commit only after its lineage is committed "in this or an earlier commit". A commit is per table ("one conditional manifest PUT plus one catalog transaction"). So a cross-table chain commits at most one table hop per commit step, and §13 itself says "commits trail by one round per hop".

- **Scenario (feedback loop).**
  1. A player reads loop table A and writes B. A learner reads B and writes A, at 50 iterations per second.
  2. Each iteration adds two hops to the lineage chain.
  3. With 10 s commit rounds (the default `FG_COMMIT_INTERVAL_MS`), the committed frontier moves about 2 hops per round, but the loop adds about 1,000.
  4. Even at one manifest PUT per hop with no interval, the rate is about 3 hops/s at 150 ms.
  5. The uncommitted backlog grows linearly with job age. So do the producer- and consumer-held batches (§3: "keeps every batch it read until…"), and so does the coordinator's per-batch state.
  6. The only alternative is backpressure, which caps loop throughput at the commit round-trip rate. That breaks the 75–80% performance target (criterion 2).
- **Plain pipelines.** A 5-hop chain holds at least depth × round × throughput bytes: 5 × 10 s × 1 GB/s = 50 GB of uncommitted batches pinned in memory or disk.
- **What the doc needs.** Either a multi-table atomic commit (one round commits a whole lineage-closed set across tables), or loop-internal tables exempt from the lineage rule. In both cases it must state the retention bound.

### B5. §3: as written, consumer retention covers the whole input

"A consumer keeps every batch it read until its own outputs that depend on it are committed."

Scenario: an N→1 training stream over a live 1B-row upstream returns only at the end, and has no `resume=` yields or only rare ones. It must keep every input batch until it returns, which means the whole table, against the rule "nothing loads a whole table".

If the intent is "until the input batch itself is committed by anyone", the doc must say so, and B4 then bounds how long that takes. Q1 ("are consumer-held batches bounded?") is open until both are fixed.

### B6. §6: block reservation breaks "appends stay appends" and "production order"

"Nodes reserve blocks of `b` (one request per 1,024 batches)."

- **Scenario.**
  1. `by=` shards on node A and node B write one table. A reserves b 0–1023 and B reserves b 1024–2047.
  2. B's batch b=1024 commits. A follow reader's cursor passes it.
  3. A's batch b=3 commits later and sorts before the cursor.
- **Two outcomes, both wrong.**
  - Per §6 ("Inserts before a cursor … rewind the reader"), the reader rewinds. This repeats on every such interleave, possibly forever.
  - Alternatively, a reader that reads in `b` order waits for b=3…1023. A slow or idle shard (rare keys) may take hours to fill its block: head-of-line blocking.
- **Other effects.**
  - Multi-writer tables and concurrent client appends have the same problem.
  - The §11 "production order" decision is not what this produces. The order is reservation order, interleaved per 1,024-batch block.
- **What the doc needs.** `b` assigned at commit time (the coordinator orders committed batches), or a reader rule that does not treat out-of-block commits as inserts. Either way it must be stated.

### B7. §5/§6: "one retraction mechanism, a void of a position prefix" cannot express several retractions

Several writers use `[b, i]`, which is not derived from the source row's `_pos`. The following cases cannot be expressed as a prefix void.

- **Copies and multi-writer tables.** In `p.table("all", [t1, t2])`, `t1.delete("x")` must remove the copied row. Its `_pos` in `all` is `[b, i]`, unrelated to x's `_pos` in t1. Finding it needs an id→pos lookup (an index) or a table scan. Today `writer_pos` prefixes the writer rank, so a prefix void over the copied source positions works.
- **Removing a whole writer.** `p.drop(t1)` and a writer replaced by a new definition (pyi: "A table a writer reads leaves with that writer's rows") must remove every row of one `_source`. Under production order these rows interleave with other writers' rows. Neither case is in the void source table.
- **Rewinding a stream call or a `by=` bucket.** The rewound tail is a set of `b` values interleaved with other buckets and writers, not a prefix.
- **What the doc needs.**
  - Name the void kinds it actually has: prefix, batch-id range and `_source`.
  - Give the delta record format for each.
  - Say how a consumer maps each kind (row → copy).
  - Bound each kind's cost by the change.

### B8. §5: deleting or updating a parent during its expansion leaves stale or colliding children

- **Scenario.**
  1. A 1→N op expands parent P in chunks. Children `P++[0..4]` are emitted, and chunks 5–9 are in flight.
  2. The user calls `t.update("P", ...)`, which is "delete plus insert at the same `_pos`".
  3. The void hits `P++*` from version v.
  4. Nothing cancels the running call for the old P. Its chunks 5–9 have committed lineage (the old P batch was committed), so the §3 commit rule accepts them after v.
  5. The new P's expansion writes `P++[0..]`. Children of the old and new content now share the prefix P, with colliding `_pos` and colliding derived ids (parent `_id` + index).
- **The other reading.** If a void instead applies to every future row "from a version on", it hides the new P's children as well.
- **What the doc needs.** A void must cancel in-flight calls whose input batch it covers, and the commit rule must reject batches whose lineage was voided. Q2 asks exactly this ("deleted parents … mid-expansion").

### B9. `_id` uniqueness is not enforced

Today the coordinator rejects duplicate ids at commit (`crates/coordinator/src/publish.rs:1839`, `DuplicateId`), and the publisher keeps the later attempt at the same `_pos` (`dedup_ids`). The pyi says views "must select unique `_id` values", and literal or append rows reject duplicates.

v3 removes the dedup sites (§12) and puts nothing in their place.

- **Scenario.** Two `by=` shards both yield a record with `key="k1"` into one table. With `[b, i]` positions they land at different positions, both commit, and SQL returns two rows with `_id = k1`.
- **What the doc needs.** It must say where uniqueness is checked (commit, with an id index), and that the check costs per new row, not per table.

### B10. Behaviour changes not listed in §11

| Change in v3 | Today / contract | Missing from §11 |
|---|---|---|
| 1→N inside loops gets `[b, i]` (§6) | Uses `parent_pos` (`crates/node/src/execution/stream.rs:1958`). Output is in parent order. | Order change |
| `Table.result` "per bucket" for `by=` (§9) | pyi and model.md: `Table.result` **rejects** by-partitioned calls | API meaning change |
| Literal sync gives new rows `[b, i]` (§6) | storage.md: "synchronizes the table to the supplied contents/**order**". Redefining `[1,2,3]` as `[1,4,2,3]` now yields order 1,2,3,4. Keeping the supplied order means repositioning, which is O(table). | Order change |
| Actor divergence raises | pyi `Project.actor`: "Matching histories reuse replies; divergence rewinds. Replay can execute functions again" | §11 #2 lists only `Actor.stop` text and actors.md |
| `by=` output in production order | streaming.md: "Output readers still observe table order rather than worker completion order" | §11 "Order" lists only model.md |
| `UNION ALL` view `_pos = [arm] ++ row _pos` | view.rs today matches arms by `_id`, and an arm changing `_id` renumbers rows (`view.rs:550`) | Not checked by the doc. State whether order changes. |

### B11. §5: `refresh=` voids are "op-local, not a table delta"

For a 1→N op, sliced refresh "replaces their child outputs, including removal of obsolete children" (cache.md). Those children are rows of another table with their own consumers.

- **Scenario.**
  1. `split` is 1→N and `embed` is 1→1 over its children.
  2. `run(embed, refresh={split: docA_view})`. The new run yields two children for doc A, where the old run yielded three.
  3. If the void is not a table delta, embed's coverage does not see it.
  4. Embed's cell for child `A++[2]` stays, and a later run never voids it.
- **The 1→1 case.** Consumers of a refreshed 1→1 column must recompute ("invalidates dependent reuse accordingly", cache.md). §5 explicitly excludes that from the delta mechanism the planner uses between runs (§5 last paragraph, §7).

### B12. Criterion 3/5: unbounded or unspecified state

- **Coordinator state.** §3 bounds it by bytes in flight. But "the coordinator knows which batches are committed" grows with history unless it is compressed per call. Batch count is not bounded by bytes: 1-row appends, 1→N chunks of a few rows, and 50 ms follow flushes each make a batch. At 1B rows with small batches, this is per-row state in practice.
- **Per-row ops have no call id.** §4 says "per-row calls have no state", but a 1→1 cell batch covers 8,192 rows. If `call` means one row, lineage "as `(call, seq)` ranges" for a downstream batch lists 8,192 calls: per-row lineage. The id for per-row op outputs must be defined, for example `(op-instance in job, input batch id)`.
- **Batches in object storage.** §2 says a reader fetches "by id … else object storage", but the doc never says how batches become Lance fragments. If each batch is its own object, small batches become millions of PUTs. If batches are coalesced into fragments, an id → file/row-range index is needed, kept through compaction, and it is per-batch store state for the life of the table. An implementer would have to invent this.
- **Fixed-side joins and `[NOT] IN (SELECT _id …)` lookups** run "per batch" (§8). The doc gives no mechanism for reading the fixed side without materializing it. Today's `fixed_tables` (`view.rs:436`) collects whole inputs, which REDUCTION flags as breaking rule 6.

## Non-blocking issues

1. **`ORDER BY` views get `[i]`.** One early insert renumbers every later row. Every downstream cell and cursor of that view is then voided, and work scales with the table. Today's behaviour may be the same; if so, say it is a known cost.
2. **"Kept batches are not recomputed"** (§4.1) is misleading. A stateful call without a checkpoint near the tail recomputes everything since its checkpoint and only discards duplicates. Say that kept batches avoid re-upload and downstream recomputation, not user-code execution.
3. **OOM halves of a 1→1 cell batch.** They need ids and an alignment rule. §8 joins "each base batch with its aligned cell batch". Halves and failed-row retries must reassemble into exactly one aligned batch before readiness.
4. **Per-cell reuse through slices or views** (cache.md: "per-row call bases avoid table identity to allow reuse through slices/views") has no stated mechanism in v3 beyond §7 coverage. Coverage is keyed per input table, so a view or slice over a different table must still probe keys.
5. **Hash cost.** Content-hashing every batch is extra CPU on the hot path. It is not a copy, but count it against the 75–80% target for high-throughput 1→1 paths.
6. **Holder discovery.** "One broadcast per failure" to 100 nodes is fine. The doc should also say how a reader finds a live holder in the normal case without coordinator state (presumably the producer's node, known from the lease) and what happens after the producer evicts an uploaded but uncommitted batch.
7. **§13 "Append from the client: 2"** needs a `b` block in hand. State whether the client or the coordinator reserves it.

## §15 answers

1. **Deadlock and bounds.** The rule is deadlock-free: lineage is acyclic, so some batch always has committed parents. It is not bounded. Commits trail one hop per per-table commit, so loops and deep pipelines accumulate uncommitted batches without limit (B4). Consumer retention as written covers the whole input of a long N→1 call (B5). Bounding both needs a multi-table lineage-closed commit, or loop tables exempt from the rule, plus retention "until the read batch is committed".
2. **Voids.** They do not cover every case.
   - Deleted parents mid-expansion: no cancellation of the in-flight call, and voided lineage still commits (B8).
   - Copies and multi-writer rows, writer drop or replacement, and stream or bucket tails are not position prefixes (B7).
   - Sliced refresh of 1→N children is excluded from deltas (B11).
   - Retries that produce fewer batches leave tails (B3).
   - Idle follow streams and empty rewinds are covered as written. `by=` buckets are covered for row deletes, which carry old values; for upstream tail voids the consumer must fetch the voided batches to find their keys (acceptable, scales with change).
3. **Content hash on retry.** It fails even for deterministic ops, because seq boundaries depend on time, bytes, packing and OOM (B2). A checkpoint inside a batch loses or duplicates rows. For nondeterministic ops, the replacement after a void is refused by the first-commit fence (B1), and a shorter retry leaves an obsolete tail (B3). Fix:
   - Deterministic seq boundaries: a checkpoint closes a batch and the cursor records the next seq.
   - An attempt number in the id.
   - Replacement allowed after a void.
   - Kept seqs above the last produced voided on return.
4. **Production order.** Several contract behaviours depend on the old order:
   - streaming.md "table order rather than worker completion order" for `by=`.
   - Literal sync "supplied order".
   - Parent order of 1→N inside loops (today `parent_pos`).
   - Writer drop by prefix (today rank-prefixed `_pos`).

   Block reservation also does not produce production order, and it makes out-of-order commits look like inserts before a cursor (B6).
5. **Estimate.** The §14 estimate is optimistic.
   - The 55–59k basis cannot be verified from the inventories I may read. REDUCTION.md gives ~63k for the previous call model.
   - §12 removes less than it claims:
     - REDUCTION marks `Inbox` (#24) and `ReorderBuffer` (#25) as kept by any ordered-input design. Readers still need `_pos`-ordered delivery while cell batches finish out of order and shards interleave. Fetch-by-id moves the buffering to the producer; it does not remove it.
     - Settle markers and `FollowedView` (#17, ~250 lines) disappear because of decision 10, not the batch model. They are counted twice if they are also in "minus decisions".
   - Additions are under-budgeted at 1.5k:
     - Holder discovery and the failure broadcast
     - The batch id → object/fragment index through compaction
     - Hash comparison and tail void on retry
     - Void handling for five consumer kinds plus copies and writers
     - `b` reservation
     - Retention until commit
     - Multi-hop commit rounds
     - Attempt fencing (B1)
     - `_id` uniqueness (B9)
   - My estimate is ~52–56k. Further removals the batch model could enable:
     - Fragment coverage could be keyed by committed batch id instead of fragment, which removes the "compaction carries coverage" rewrite.
     - `replay_kept` (an O(table) scan in stream.rs) disappears if downstream simply fetches kept batches by id.
     - `CommittedMeta`/`split_committed` in expand.rs collapse into batch-level hash comparison once B2 is fixed.
