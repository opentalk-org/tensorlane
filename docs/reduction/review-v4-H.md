# Review H of CORE-MODEL.md v4

**Verdict: REJECT.** There are 5 blockers. Each needs a bounded fix (about 0.3–0.8k lines in total), not a redesign. The size estimate is about 54k lines (range 52–57k), against the 49.9k budget.

I did not read the earlier reviews. Sources used: the CORE-MODEL.md text; docs/contract (model, streaming, execution, cache, storage, actors, workers, sql, conformance); design.md; architecture.md; next/tests (test_partitions, test_cluster_rules, test_streaming, test_cache, test_loops); the redesign-* proposals; and the inventories.

---

## Blockers

### B1. Live readers get completion order, not table order (§2 "Read order", §4 #12/#38, §5 `by=`)

v4 says: "A live in-job edge delivers each producer's rows in its own order. Rows from different producers merge in arrival order." Today, arrival order applies only to multi-writer tables filled in the same job (test_streaming.py:614). v4 extends it to every multi-producer edge: split-lease 1→1 cells, 1→N on split leases, and every `by=` bucket.

- **Scenario:** `split_job` in test_partitions.py:500.
  - 600 rows, `t["d"] = double(t.x)` on nodes a/b/c (`count=3`), `consume(t)` on node t, `FG_COMMIT_INTERVAL_MS=5000`.
  - Rows from a, b and c arrive interleaved by compute speed, so `consume` sees for example 0..9, 205..214, 410..419, …
  - Result: `[e["x"] for e in consumed] == list(range(600))` fails.
  - Tests broken the same way: test_partitions.py:563 and :817; test_cluster_rules.py:536 ("every row once, in table order"); test_streaming.py:1753 ("ordered readers get every row in table order").
- **`by=`:** streaming.md says "Output readers still observe table order rather than worker completion order."
  - Under O5, stored order is bucket-major, while an in-job reader gets the buckets interleaved.
  - So one stream reading the same `by=` output in the same job and in a later job sees two different orders and produces two different results.
  - model.md says "Python stream readers use table order."
- **Resume cost:** an arrival-order pass "cannot continue across runs" (§2). Every stream consumer of a column computed on split leases in the same run therefore becomes a `New` call on the next run instead of a `Continue`.
  - Example: a trainer over a 1B-row table whose embedding column is computed on 100 nodes.
  - Re-reading the whole input violates "work scales with change" and is a slowdown against today.
- **Why it is a blocker:** the change is user-visible and is neither an approved decision nor one of O1–O8 (O5 and O7 only touch its edges).
- **Fix:**
  - Use arrival order only for independent `[block, i]` producers: sources, writers, actors and loop members. That is today's rule.
  - Producers whose position space is known in advance get an ordered merge with a spilling reorder buffer. These are 1→1 cells and 1→N children over a fixed or ordered input, and `by=` with input-derived positions.
  - Each lease sends an `Advanced(input pos)` mark even when it emits nothing, so an idle lease cannot starve the reader. This is not the A-Q7 watermark: the input is fixed and every lease reads it.
  - This also removes O5 and most of O7.
  - Cost: about 250–350 node lines (today's `reorder.rs` plus `Queued`).
- **If v4 already means "wait per row in `_pos` order for live cells"** (§4 #16 hints at per-row readiness), it must say so for stream readers and size the buffer. Either way, the text as written fails criteria 1 and 5.

### B2. A dep cannot name an uncommitted cell, so producer loss is either unsafe or restarts consumers (§3.2 deps, §3.5 fence, §4 #7/#37)

- **Why deps miss cells:** a dep is "the fragment ids it read live that the last notice had not shown as committed."
  - A 1→1 cell is a column or patch file written onto a fragment that is usually already committed, for example an editable or literal input.
  - Edges carry only a "fragment stamp".
  - So a consumer that reads an uncommitted cell records no dep.
- **Scenario A (as written):**
  - Inputs: `nums` committed (1,500 rows); `d = double(x)` split over a/b/c; `e = g(d)` on c, or a stream `consume(t)` on node t, reading `d` live.
  - Event: node b is killed after sending 200 cells, before its round.
  - The consumer's parts have no dep on b, so they commit. b's cells never commit.
  - The relet b′ recomputes those 200 rows and sends them on the live edge again. Nothing in v4 deduplicates this: §1 "Per-stream seq replaces pipe dedupe" works per stream, and b′ is a new stream.
  - Wrong results:
    - The stream consumer reads 200 rows twice. test_partitions.py:817 asserts "read each row once".
    - With a nondeterministic `double`, the committed `e`/`out` were built from values that are not the stored `d`. That is exactly the A-B4b case §4 #7 claims to close.
    - The coverage row of `e` lists "data files read" that never existed.
- **Scenario B (if deps are extended to cell files):**
  - The §3.5 cascade fences the consumer, which "recomputes from committed input" (§4 #37).
  - The same test fails ("The consumer ran once … across the kill").
  - At 100 machines, any per-row node loss restarts every downstream trainer that read its cells. A trainer without `resume=` restarts from row 0. With enough nodes and a long enough job this can livelock.
  - Today a producer node loss does not restart the consumer, so this is a slowdown and a behaviour change, and §6 does not list it.
- **Fix:**
  - Give column and patch files ids from the same per-gen id block, so deps can name them (A-B4b safety).
  - Do **not** fence consumers of producers whose output is re-addressable: 1→1 cells at `(fragment, offset)` and 1→N children at `P++[i]`. The relet recomputes the same addresses. The ordered consumer from B1 drops positions at or below its cursor, which is today's `Inbox` in-order drop.
  - Keep the fence cascade only for `[block, i]` producers, whose restart can re-yield different rows at the same positions.
  - For nondeterministic ops, say explicitly that the committed downstream value can come from the lost attempt, as today. Otherwise the cell dep has to hold the consumer's part until b′ commits the same addresses.
  - Cost: about 100–150 lines.

### B3. Compaction loses cells, `_id` entries and cache entries (§2 Cells/Cache/Key map, §7 "compaction on stock Lance")

Cells and every key-map payload point at physical addresses: `(fragment, offset)` and `(file, row)`. v4 says only that "Compaction carries coverage over" and "folds patches in", and its budget assumes "compaction on stock Lance where in `_pos` order (−150)". That leaves three gaps.

- **(a) No rule protects fragments with cells in flight.**
  - Today's P18 and clean-slate §4.3 each had one.
  - §2 says a cell landing on a deleted address "is never visible". That is the update rule, but compaction also deletes addresses.
  - Scenario:
    - A `follow=True` job runs `t["e"] = embed(t.text)` over a table that receives many small appends, so it has many small fragments.
    - Background compaction merges fragments 10–40 while the node is computing their cells.
    - The cells publish onto deleted fragments and are silently dropped, and no coverage is recorded.
    - What follows is unspecified. Either the rows stay NULL in a follow job (nothing re-triggers them, because the Follower sees no row delta) or they recompute.
- **(b) Stock Lance compaction does not re-emit key-map runs.**
  - If compaction is stock where fragments are in `_pos` order, the `_id` runs for those rows point at files that GC then deletes.
  - §2 says "An entry whose file is gone counts as a miss". For `_id` a miss means "absent".
  - Wrong results after GC:
    - `t.update("r5", x=1)` fails with "missing id".
    - A cross-job upsert of `r5` misses the old row and commits a second `_id = r5`.
  - Also, every cache hit into a compacted file turns into a recompute after retention. Cache reuse then decays with time, not with change.
  - redesign-store.md:24 has compaction emit runs. v4's cut contradicts it.
- **(c) Lance compaction reassigns fragment ids.**
  - Coverage keyed by fragment, patches keyed by `(fragment, column, op_key)` and `(table, file, row)` entries all have to be remapped. That is custom code in every case.
- **Fix:**
  - State that compaction is always fieldgraph's own.
  - It skips fragments with uncovered in-flight cells for a running reader.
  - It folds patches.
  - It emits `_id`, cache and `index=` runs for the new files, and the catalog transaction records the coverage remap.
  - Drop the −150 cut.

### B4. A validation failure fences and relets forever (§3.4.2, §3.5)

- **The loop:** §3.4.2 says a same-job `DuplicateId` or a schema-widening error "fail[s] the part's gen". §3.5 lists "a failed part" as a fence trigger, and step 6 relets after the fence. The new holder "rebuilds from committed state", yields the same deterministic duplicate, and is fenced again.
- **Scenario:** a source yields `{"id": "a"}` twice.
  - The gen is fenced, the source relets, and it yields the same rows again, without end.
  - conformance.md says "Duplicate identity: … job fails with identity evidence".
- **Fix:** split the triggers.
  - Validation errors (duplicate id, type conflict) fail the op or job, with no relet.
  - Infrastructure losses (node, lease, PUT) fence and relet.
  - Also say whether a gen failed only by cascade is relet. It should be.
- **Cost:** about 20 lines. It blocks only because, as written, it hangs a conformance case.

### B5. A relet consumer can miss rows sent to its lost predecessor (§3.5 step 6, §5 "A feed reads committed rows up to the lease version, then the live tail")

- **Scenario:** test_cluster_rules.py:536, with `FG_COMMIT_INTERVAL_MS=2000`.
  - At T, producers a/b/c have sent cells for rows 200–600 to consumer node t1. Those rows commit in the round at T+2 s.
  - t1 is killed at T+0.5 s, and its gen is relet at T+1 s at lease version V, which is before that round.
  - The new consumer reads committed rows up to V, which excludes rows 200–600, then the live tail from now, which starts at row 601+.
  - Nothing in v4 delivers rows 200–600:
    - The producers keep only file refs, not batches ("Nothing is retained").
    - The Follower exists only for `follow=True`.
  - Wrong result: rows are silently missing from `out`.
- **Fix:** at relet, let the new lease's feed follow commit notices from V until each producer's committed high-water passes what it sent to the fenced gen. That is the Follower path applied to every relet. Or ask for a `now` round and lease at the version after it.
  - Cost: about 50 lines, plus one round of recovery latency.

---

## Non-blocking issues

1. **1→1 streaming writes patches on its normal path.**
   - Source and follow fragments are up to 2M rows. A cell writer on another node therefore either buffers a whole fragment's cells or writes one patch per flush or round.
   - 2M × 4 KB embeddings come to 8 GB, so in practice it writes patches.
   - So patches are the common case, not the exception list in §2. Read cost and compaction frequency (risk 3) then sit on the main path. The doc must state the flush rule and say whether "latest patch" means per offset (as #42 implies) or per fragment (as §2 reads).
2. **`_id` merge-join on the coordinator.**
   - The coordinator receives 16 B per user-keyed row, and `key="id"` is the default, so this covers most generator output. It also writes the round's `_id` run.
   - That puts row-level data on the coordinator, which contradicts the §1 "Never" column.
   - Comparing against "runs newer than the version the node probed" costs +1 RTT per round unless the last K rounds' runs stay in coordinator memory and nodes probe at the latest noticed head. Say both.
   - Memory: 100 nodes × a 128 MiB window of small rows comes to about 2 GB of pending hashes.
3. **Pinned Bloom filters.** At 1B keys a map is about 1.25 GB, so two or three active maps do not fit `FG_DISK_CACHE=3GB`. When unpinned, each probe batch fans out into many random Bloom-page GETs. Size the pin budget, or use partitioned or per-run filters.
4. **Lance keeping caller-assigned fragment ids is load-bearing** for deps, cells and coverage (risk 2), and there is no fallback. If Lance renumbers on Append, the whole model needs a fragment-id indirection table. Prototype this first and state the fallback.
5. **Set-based views over live edges spill the whole input to node disk.** That is an extra copy of data that is also being committed. Cheaper: at input end, read the committed fragments from the store and only the uncommitted tail from the spill; drop spilled batches on commit notices.
6. **Loops: "restarted members append" (§4 #15) versus "a restart voids first" (§3, #9).** Say which applies to an in-job restart of a loop member without a checkpoint. Today's `play` re-yields `0:0` with key `id`, so appending without a void hits `DuplicateId` (B4).
7. **`count=N` high-water vector** (§5) is undefined when a producer is a 1→1 cell writer, which has no block or prefix. It is moot if B1 is fixed.
8. **`keep=`.** "Maps the old key's map onto the new key" reads like a rewrite of O(entries). Say it is a catalog alias (new op_key → old op_key) probed on both keys, and that the recipe mask shows the old-key column file under the new recipe.
9. **`store=False` views with user `_id` expressions** never reach the commit-time merge-join. A duplicate id passes silently where sql.md says it "can fail execution".
10. **Layout.**
    - `tables/<stable id>` and dropping `blobs.lance` change architecture §5. Several tests open `tables/<name>.lance` directly (test_partitions.py:744, test_streaming.py:680).
    - Update architecture and the tests together, and list this in §6 even though it is internal.
11. **Update routing (risk 10)** is part of the core edit-during-run behaviour, but it is left as "write the failing test first". It needs at least one line: the coordinator maps the old row's fragment to the lease that holds it.
12. **The relet after a cascade-only fence** and the fence of `count=N` peers (§3.5) are fine. However, at 100 nodes with `by=` fan-in, one loss fences every shard that read the lost gen (risk 7). B2's fix limits this to `[block, i]` producers.

---

## O1–O8

| # | Unavoidable? | Cheap way to avoid or narrow it |
| --- | --- | --- |
| O1 | For crashes, yes: it follows from the approved "no replay", and raising is the only honest outcome. For `stop()` and idle stop, no. | Do not idle-stop an actor that has calls after its last checkpoint. With `resume=`, idle stop only right after a checkpoint reply. Without `resume=`, keep the process, or document that `idle=` frees state. For an explicit `stop()`, raise or warn at `stop()` (the user's own call) instead of on an unrelated later `Future`. About 30 lines. |
| O2 | No. | Use `pos ++ [k]` (pos-major, arm last) instead of `[k] ++ pos`. Positions stay collision-free, because the last element names the arm, and the order follows the inputs as today. The cost is that an arm-specific prefix void becomes "prefix P with last element k", which the node already resolves to addresses (§3.2 voids are resolved to `(fragment, offsets)`). About 40 lines. |
| O3 | No. | Never fail a query that works today. Spill the fixed side sorted to local disk and probe it as a temporary local key-map run (the same mechanism, local runs), or use sort-merge join as risk 6 already does. Also state which budget §4 #22 means. About 100–150 lines. |
| O4 | Mostly yes: `parent_pos ++ [i]` nests one level per turn without bound. | Narrow it by taking one block per (member, turn) instead of per call, with `i` counting in parent read order. Children then stay grouped by turn and in parent order within a turn. Low priority. |
| O5 | No. It exists because positions were made block-based. | With B1's fix, use input-derived positions for `by=` yields: `[input pos of the last row read] ++ [bucket, i]`, and use `[−∞]`-prefixed positions for yields before the first read. Bucket-local voids become a set of ranges per bucket since the checkpoint. That is bounded but not a single range. Alternatively, keep O5 and accept that in-job and stored order differ. That is not acceptable without B1's ordered merge. |
| O6 | Partly. | Detect duplicates at emit time within a node or lease, where the sorted hashes are already computed, and only across nodes at commit. Either way the job fails with evidence, which conformance accepts. Low impact; acceptable as is. |
| O7 | No. | Store the high-water vector in the call record or checkpoint, which restart already reads, and leave the `_cursor` system column unchanged (`table`/`offset`, as test_loops.py:122 reads). With B1's fix, only multi-writer and loop passes need it at all. |
| O8 | No. | Within one call, a later attempt's yield whose key matches a committed child of the same parent in `[0, c)` is an upsert-delete or a skip, not a `DuplicateId`. The node already probes the `_id` map for user-keyed tables, so this costs no RTT and about 30 lines. Fail only on duplicates inside one attempt. This keeps the contract's "reconcile previously published children" for nondeterministic generators, which are common (`os.listdir` and set orders, downloads in completion order). |

---

## Budget (§7)

Like-for-like comparison of the node scopes:

| Scope | v4 | Proposal | Inventory |
| --- | ---: | ---: | ---: |
| node engine + ops + publish + lease | 9,550 | exec 11,700 (10.5–13k), before v4's +500 LiveLog | `execution/` ≈14,300 |
| node host + workers | 4,700 | transport 4,850 (with FUSE) | ≈6,300 |
| coordinator | 7,600 | plan 2,250 + commit 2,060 + leases 1,000 + coordinator rest 4,800, less the moved graph rows: ≈9.5–10k | ≈11,300 |
| store + core | 13,050 | store 12,910 | ≈15,200 |
| apps | 1,800 | R5 2,560 − 310 − `rpc.rs` 200 = 2,050 | ≈3,000 |

**Node** is where the overrun is most likely. v4 cuts the exec scope by 2.15k below its own source proposal. It also adds mechanisms that the exec proposal did not count:

| Added mechanism | Lines |
| --- | ---: |
| Void resolution to `(fragment, offsets)` on the node | ≈150 |
| Dep stamps through unstored stages | ≈100 |
| Fragment- and file-id blocks with refills | ≈80 |
| `_id` hash emission and probe | ≈150 |
| Patch writer | ≈200 |
| DataFusion over spilled live edges (instead of committed reads) | ≈300–500 |
| High-water vectors | ≈100 |
| `count=N` all-rank restart | ≈100 |
| `End(P)` marks and `ParentIndex` eviction | ≈100 |

The blocker fixes add more:

| Blocker fix | Lines |
| --- | ---: |
| Ordered merge (B1) | ≈300 |
| Cell ids and dedupe (B2) | ≈150 |
| Relet follow (B5) | ≈50 |

The doc itself says node estimates ran 40–80% low. My figure for node is **≈17.5k (+3.2k)**.

Other areas:
- **Coordinator: ≈8.8k (+1.2k).** It packs closure, cascade, frontier, multi-table round with restore, `_id` merge-join, block grants, all-or-none placement for `count=N`, edit routing, maintenance scheduling, snapshots and store lease into 7.6k. The inventory puts the coordinator alone at 11.3k.
- **Store: ≈13.6k (+0.55k).** Patch overlay at 250 is light, and B3's compaction must stay custom (+150 for the dropped cut, plus remap).
- **Apps:** +0.25k, the unexplained gap above.
- **Graph:** +0.25k.

**Total: ≈53.7k before reserve, range 52–57k.**
- That is 4–7k over 47.3k, so the 2.6k reserve does not cover it.
- Node alone uses the whole reserve.
- The listed first cuts (FUSE 220, string range pushdown 100, generated CLI 250) total about 0.57k.

Reaching ≤50k needs one of the following:
1. A real mechanism cut. Candidates:
   - Set-based views read committed input, adding one round of latency (owner decision; −0.4k).
   - No patches: whole-fragment cell files, with smaller fragments for split leases (−0.4k, but more small files).
   - Drop `index=` range queries (−0.2k).
2. An honest budget of about 54k.

---

## Criterion summary

| Criterion | Status |
| --- | --- |
| 1. Behaviour | Fails: B1 order, B2 consumer restart or duplicates, B3 lost cells and ids, B4 hang, B5 lost rows. |
| 2. Performance | Fails where B1 (Continue lost) and B2 (consumer restarts) apply. Otherwise the RTT table is plausible; risks 1, 2 and 5 are real. |
| 3. Bounded state | Passes, with non-blocking 2 (coordinator hashes) and 3 (Bloom pins). |
| 4. Budget | Not realistic: about 54k. Node is the most likely overrun, by about 3k. |
| 5. Precision | Fails on B2 (what a dep names), B3 (compaction), B5 (relet gap), the fixed-side join budget, loop restart, and the per-row meaning of "latest patch". |
