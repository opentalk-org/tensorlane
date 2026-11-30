# Review G of CORE-MODEL v4

**Verdict: REJECT.** There are 5 blockers. Each is local and can be fixed in under about 1k lines in total, so the skeleton holds: one multi-table commit round, fragment-id deps with a fence cascade, `[block, i]` positions, and one engine. The budget is not realistic as stated. I estimate about **54k lines (range 51–57k)** for the mechanisms v4 keeps, against a 49.9k ceiling.

Sources read: CORE-MODEL.md; contract model, streaming, execution, cache, storage, actors and differences; design.md; architecture.md; the inventories and redesign-*.md; and current code at `node/src/execution/edge.rs` (Inbox merge), `runtime.rs` (`reads_in_order`), `store/src/tables/write.rs` (Edit::Update), `store/src/gc.rs` (gc_cache) and `store/src/sql/engine.rs` (keeps). I did not read the earlier reviews.

---

## Blockers

### B1. Live readers with several producers lose table order (§2 "Read order"; §1 conflict row 1; §5 `count=N`)

**Today.** `Inbox::merge` (edge.rs:1022) is a k-way merge by `_pos` across every producer stream. It is used for any reader that `reads_in_order` (runtime.rs:2210) flags: stream consumers, and the column chains in front of them. A live stream consumer therefore sees table order, which is the same order a rerun over stored data sees. model.md says "Python stream readers use table order", and streaming.md says "Output readers still observe table order rather than worker completion order".

**v4.** "Rows from different producers merge in arrival order", applied to every live in-job edge. This is not in §6, and O7 covers only the `_cursor` format.

**Failing scenario.**
1. `docs` has 2M rows, split across 2 node leases.
2. `docs["emb"] = embed(docs.text)` is listed. `stats = p.table("stats", fg.op(running_mean)(docs.emb))` is a stream generator that yields a running mean every 10k rows, with `resume=`.
3. Run 1 (live): `running_mean` sees lease B's rows interleaved with lease A's in timing order, so each yielded mean covers a timing-dependent row set.
4. Run 2, after an append to `docs`: the decision is Continue, but §2 says an arrival-order pass "cannot continue across runs". The run becomes New and recomputes from zero. Today it continues.
5. Run 3 (`refresh=[running_mean]`, stored input) produces different `stats` rows from run 1 for the same input.

**Results.** Order-dependent outputs are nondeterministic. Continuation is lost for every stream that reads a listed sharded producer, which is a slowdown on that path. `count=N` dealing (`j mod N` "in read order") is also timing-dependent on live input.

**Cheap fix.** Keep the k-way `_pos` merge (today ~250 lines) for producers whose position spaces are finite and disjoint: per-row leases over a fixed input, 1→N children, and copies. Use arrival order only where the starvation argument (A-Q7) actually applies: endless producers, loop members and `count=N`. Then O7 shrinks to those cases.

### B2. An update throws away the committed cells of unaffected ops, and voids unaffected 1→N children (§2 Cells, "An update is a delete plus a re-insert into a new fragment"; §4 cases 4, 6, 25)

**Today.** `Edit::Update` (write.rs:538–620, spec 5.21) copies every unchanged column, including computed columns with their `__fg_key_*`/`__fg_recipe_*` fields, into the re-inserted row. 1→N reconciliation (`CommittedMeta`) skips identical re-writes. `test_cache.py:1808` updates `p09` and expects the 10 untouched parents, including the 9,000-child `mega`, to stay `cached`.

**v4.** Cells live only at `(fragment, offset)`, and an update moves the row to a new fragment. The doc never says which cells, if any, move with it. F4 finds "deleted parents from the diff and sends prefix voids". A Lance update *is* a delete plus an insert, so the doc never says whether an updated parent whose expansion arguments did not change counts as deleted. Case 6 aborts a running expansion on *any* update of its parent.

**Failing scenarios.**
1. `docs["score"] = gpu_score(docs.text)` runs. Then `docs.update("a", note="x")`. `SELECT score FROM docs WHERE _id='a'` returns NULL until someone reruns `score`. Today it returns the value. If the score op is unlisted in a follow job, it stays NULL.
2. `archives` row `big` (40 GB, 1M children) gets `archives.update("big", label="reviewed")`. The next run voids `big++*`. It then either re-expands, or copies 1M children from the hit and loses every downstream 1→1 cell on those children, because their addresses changed. Today nothing happens. If this happens mid-run, case 6 aborts a 40 GB expansion over an unrelated column.

**Fix.** Define the update path:
- The re-insert carries each committed cell whose recipe's read columns did not change, as a patch or column file on the new fragment. The coordinator knows the recipe's argument columns.
- F4 and the in-job update routing compare the 1→N call key, not the row address, and void only when the key changed.

Cost: about 150 lines. Without it, criteria 1, 2 and 5 fail.

### B3. Key-map entries point at `(file, row)`, but compaction does not say it remaps them, and running writers are not protected (§2 Cache, Key map, Coverage; §3)

**v4.** "An entry whose file is gone counts as a miss." Compaction "carries coverage over" and folds patches. Nothing says compaction rewrites the `_id`, cache, blob or `index=` runs for the rows it moves. Nothing protects a fragment that a running lease is still writing cells for either. Today P18 (`open_fragments`) does that, and `gc_cache` keeps a cache entry alive as long as its key is live in *any* retained cell, whatever file holds it.

**Failing scenarios.**
1. **Cache.** `emb` is computed on `t` (1B rows). Background compaction merges the 65k-row fragments, and 7 days later GC deletes the old files. A run of `emb` over a new view or slice of the same rows ("per-row call bases avoid table identity to allow reuse through slices/views", cache.md) now misses on every row and recomputes 1B GPU calls. Today it hits.
2. **`_id`.** After the same compaction and GC, `t.update("r5", x=1)` looks up the `_id` run, gets a dead file, and treats it as a miss. Either "missing id" fails the update, or the cross-job upsert misses and a second `r5` row commits, which breaks `_id` uniqueness.
3. **Concurrent compaction.** A follow job is writing `emb` cells for fragment 17 while compaction replaces 17 with 900. The column file for 17 commits against a fragment that is no longer in the head. The cells vanish and the job reports success.

**Fix.**
- Compaction emits replacement runs for every key map that addresses the moved files, in the same catalog transaction. The `__fg_key` column per cell file gives the keys.
- Compaction skips fragments named in open leases' column writers, or the round rebases a column part onto the compacted fragment.

Cost: about 300–400 lines, unpriced in §7.

### B4. `keep=` cost and visibility are undefined; the natural reading is O(table) (§2 Cache "`keep=` maps the old key's map onto the new key, per row and per parent"; Cells "applies the recipe mask")

**Today.** `keep` is one `keeps` column on the recipe. The SQL engine accepts the kept op key as an extra recipe version (`sql/engine.rs:970–981`), so no cell is touched.

**v4.** Cell files are tagged `(column, op_key)`, and the overlay picks "the latest patch per (fragment, column, op_key)" and applies the recipe mask. Coverage is keyed by op_key, and the cell key includes op_key. "Per row" mapping onto the new key means writing a new key-map entry for every row. Coverage under the new key is empty, so every fragment is read and probed, and every hit copies its value into a new-key column file.

**Failing scenario.** `keep=[score]` after a comment-only edit on a 1B-row table rewrites 1B key-map entries and 1B cell values. Today it is O(1).

`test_cache.py:855` (`keep=[score], refresh={score: pl}`) also needs the overlay to merge a *kept old-key* column file with a *new-key* refresh patch, newest first. The overlay rule, which works per op_key, does not define that.

**Fix.** The recipe mask and coverage accept `{op_key} ∪ keeps(op_key)`. The overlay takes the latest across that set. Key-map probes try the kept key on a miss. Cost: about 100 lines.

### B5. Fixed-side joins over budget fail instead of running (O3 as written is a feature regression that can be avoided)

O3 is listed for approval, but it also breaks criterion 1: a supported row-local join (pyi `view`: "supported joins stream") that works today, at a memory cost, would fail.

**Failing scenario.** `p.view("v", "SELECT d._id, d.text, m.label FROM docs d JOIN meta m ON m.url = d.url")` with a 30 GB `meta` and a 16 GB node: today it runs, v4 fails.

The mechanism to avoid this already exists in v4. Write the fixed side's join key into a local key-map run on node disk, `(hash(key)) → (file, row)`, with the same sorted-run code, and probe it per streamed batch. That is bounded memory and one sequential pass. Cost: about 150 lines. Approving O3 is then unnecessary. If the owner approves O3 anyway, this item drops out.

---

## Non-blocking issues

1. **`store=False` row-local views that only streams read** lose duplicate-`_id` detection. Today `seen_ids` catches it, at O(rows) memory. v4 checks only "user-keyed tables" at commit. Say that SQL-defined `_id`s count as user-keyed, and that an unstored view read only by a stream is checked per in-flight window or not at all. Document whichever you pick.
2. **The round-trip table understates `update`.** Re-inserting at the same `_pos`, with `_parent` and the unchanged columns (plus carried cells, see B2), needs a take of the old row after the `_id` page. That makes it 3 warm / 4 cold, not 2 / 3. "Follow: edit → derived row durable" also omits the commit interval that the "first committed output" row includes.
3. **Catalog-as-truth after a fresh-host snapshot restore** rolls back up to 60 s of acknowledged commits. "A Lance version past a head … the next commit writes the head's content over it" deletes them actively, while today Lance is reconciled. design.md allows non-zero loss, but use the `{job, round}` manifest properties to re-adopt complete rounds newer than the snapshot. The mechanism is already there for the empty-catalog case.
4. **Bloom size.** About 1.25 GB per map at 1B keys, pinned per probing node, does not fit `FG_DISK_CACHE=3GB` with `_id` plus a few op caches. A fresh node downloads that much before its first 0-RTT probe. A blocked Bloom can be range-read one block per key (1 RTT, cacheable) instead of pinning the whole filter.
5. **GC liveness at 1B** (the inventory bug at gc.rs:293, ≥16 GB) is not addressed. State that live-key and live-blob sets are computed as a streaming merge of sorted runs, never as an in-memory set.
6. **Fenced zombie streams.** State that consumers drop Link streams from a gen once its fence broadcast arrives. Otherwise a partitioned zombie that can still reach consumers keeps fencing their replacements.
7. **Lance fragment ids.** `Append` may reassign ids, and ids can commit out of numeric order, so §8.2 and §8.12 must be prototyped before anything else. If either fails, deps, `(fragment, offset)` cells and the key maps all fail together.
8. **Literal sync and upsert** also delete and re-insert. Apply the B2 cell carry-over rule to them too.
9. **The `_pos` shape for appends changes** from `[n]` to `[block, i]`. Tests assert exact `_pos` (test_tables.py:162, 1490–1517). The contract does not pin values, but say so in §6.

---

## O1–O8

| # | Unavoidable? | Assessment |
| --- | --- | --- |
| O1 | Yes, given approved no-replay | Without replay, state after the last checkpoint is gone. Raising once is the only honest signal, and the alternative is silent loss. Narrow it: after a graceful `stop()` or idle stop with no calls since the last checkpoint, nothing is lost, so do not raise. |
| O2 | Yes, at reasonable cost | Timing-order positions for `UNION ALL` need a per-row map from source position to view position to route deletes. Arm-major costs nothing, and SQL gives no `UNION ALL` order anyway. Approve. |
| O3 | **Avoidable** | Spill the fixed side to a local key-map run on the join key and probe it per batch (~150 lines, B5). |
| O4 | Yes | Fixed-depth lexicographic positions cannot both keep parent order and stop nesting in a self-feeding loop. This is rare, and order is its only effect. Approve. |
| O5 | Yes, at reasonable cost | Interleaved positions would come from read timing (case 3) or need output-size foresight. Bucket-major is deterministic table order, so the contract's "table order, not completion order" still holds. Note that a later run's rewound bucket sorts after all others. Approve. |
| O6 | Mostly avoidable | Also dedupe each node's own outbox per part at emit (sort plus adjacent compare, ~30 lines). Most duplicates then fail at emit as today. Only cross-node ones surface at commit, still before any PUT, so no bad row is ever visible. |
| O7 | **Avoidable** | (a) With the B1 fix, only loop, endless and `count=N` passes are arrival-order. (b) Store the high-water vector in the checkpoint/call record (the catalog, bounded by producer count), not in the per-row `_cursor` column, which then keeps today's format. |
| O8 | **Avoidable** | On retry, read the parent's committed child `_id`s for `[0,c)` (c × 16 B, 1 RTT) and compare them with the re-yielded keys. At the first mismatch j, void `P++[j..)` and continue writing from j. That is the reconciled tail the contract requires, and children before j stay untouched (~60 lines). |

---

## Budget (§7)

**Reference points.**
- Inventories: ~63k (±25%) for today's features.
- Removed by approved decisions: actor replay, external tables, sharing, Docker/k3s worker runtimes, settle and set-view maintenance, restart replan, and diagram layout, about −4k. That gives ≈59k.
- Proposals: raw ≈55.2k, minus the named overlaps (4.2k), ≈51k.
- v4 then subtracts another 3.3k for "merging" and lands at 47.3k.

**Node is the weak point.**
- Inventory node is execution ~14.3k + rest ~6.3k = 20.6k. Minus approved removals (Docker/k3s adapters, replay, settle, about 1.5k) that is ≈19k. v4 gives 14.25k, 25% lower.
- The exec proposal (11.7k) was already ~18% under its own inventory, and the doc admits earlier node estimates were 40–80% low.
- v4's node also gains mechanisms that today's code does not have: arrival-order merge with high-water vectors, dep stamping through unstored stages, update routing and abort, patch writing, and void routing by old key for `by=`.
- **Node realistic: 17–19k (+3–5k).**

**Unpriced mechanisms from this review.**

| Mechanism | Lines |
| --- | ---: |
| Ordered k-way merge (B1) | 250 |
| Compaction key-map remap and open-fragment protection (B3) | 350 |
| Cell carry-over and key-based parent change (B2) | 150 |
| `keep` key sets (B4) | 100 |
| O3 spill index | 150 |
| O8 reconcile | 60 |
| O6 emit dedupe | 30 |
| **Total** | **≈1.1k** |

**Coordinator and graph.** v4 gives 10.24k, against 14.5k in the inventory and ~12.5k after approved removals. The multi-table closure, the fence cascade and the `_id` merge-join are new. Realistic: 11.5–12.5k (+1.3–2.3k).

**Store, protocol and Python.** These are close to the proposals: store 13.05k against store proposal 12.9k plus core. Python 4.6k against the inventory's 4.9k is a risk of about +0.3k.

**Estimate.** 47.3k + node 4k + coordinator/graph 1.8k + unpriced 1.1k + Python 0.3k ≈ **54.5k, range 51–57k**. Even the low end uses the whole 2.6k reserve and exceeds 49.9k.

**Where it overruns most:**
1. `node/engine` and `node/ops`, about +3k.
2. `coordinator` commit and leases, about +1.5k. Today's P1–P19 commit path keeps many edge cases the doc's 1,970 lines do not list: P7 edit isolation, P14 job end, P18 GC protection.
3. Key-map lifecycle in `store` (B3), about +0.4k.

The first cuts §7 lists (FUSE 220, string range pushdown 100, CLI generation 250) total 570 lines and cannot close a gap of 4k or more. Reaching <50k needs either a further owner-approved feature removal or acceptance of about 54k.

The 400-lines-per-file rule is fine (162 files, 292 lines on average). Expect about 15 more files once node grows.
