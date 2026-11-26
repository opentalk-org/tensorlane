VERDICT: REJECT

Review 10 of the Fieldgraph rewrite plan (plan/*.md, redesign-requests.md, redesign-step4.md,
redesign.md), 2026-11-25. Read-only; no code run. Three blocking issues remain: compaction and base-file lifecycle for
long-running writers, re-production of 1→N children, and the `FG_HANDOFF_MS` hand-off.

## Blocking issues

### B1. Fragments of running jobs are never compacted, and the base-file lifecycle is unspecified, so the manifest bound fails for long or continuous jobs

- **What is wrong.** Two rules combine badly.
  1. interfaces.md §4.2 "Fragments" (line 2047) sizes a job's fragments by clamp(rows / (4 x
     nodes), 65,536, target), and uses the full target (2^21) for sources and `follow=True`
     jobs.
     - "When an op file is written" (line 2065, `CellWriters::due`) gives a timing rule for op
       files only.
     - "Data files of a fragment" (line 2062) says who writes a base file, but not when a
       producer closes a growing fragment's base file.
     - `Trigger::Interval` (line 1726) says nothing about a base file that is not full yet.
  2. Compaction "Which fragments" (line 2050) treats every fragment whose `g<g>-n<n>` job is
     not final as open, and open fragments are never compacted. The stated reason is to keep
     every `FragmentRef::Job` resolvable from base-file names.
- **Which tables this covers.**
  - Every Append part names its fragment: `FileRef.fragment: FragmentRef` (line 609) is
    required, and a new fragment can only be `Job{g, n}`.
  - "Each inline part's rows become one data file … a base file named `g<g>-n<n>-<uuid>.lance`
    from the part's `FileRef.fragment`" (§5.3 step 6, line 2265).
  - Op-cache entries are Append parts published on every `Trigger::Interval` (§4.3 "Entries",
    line 2098).
  - So each node adds one Job-named cache fragment per interval, and the rule in (2) keeps
    all of them out of compaction until the job is final.
  - This does not apply to `blobs.lance`: its cycle writes one coordinator pack and one Append
    (§4.4, line 2110). I do not count it here.
- **Why this blocks.** Either reading of (1) breaks something.
  - **Base files close at every Interval publish** (needed for commit-interval visibility,
    docs/features/execution.md:115, FRI 46).
    - LJ020 runs 100 nodes for 9,150 s with a 10 s interval. Its cache tables alone gain
      about 100 x 915 = 91,500 fragments before the job is final.
    - At 348-427 B per entry that is a manifest of about 32-39 MB, against the bound of
      ≤ 448,880 B (§4.2 "Manifest bound", line 2048, and Q7).
    - `follow=True` jobs, actors and endless sources never become final, so their output
      tables and caches grow without bound.
    - Every gate priced on that bound assumes it holds: LJ005, LJ044, LJ052, and "≤ 4 extra
      CS round trips after idle".
  - **Base files close only when full.**
    - A source or `follow=True` fragment is 2^21 rows. At LJ020's rate (1B / 100 nodes /
      9,150 s ≈ 1,093 rows/s per node) one fills in ≈ 32 min.
    - Rows stay invisible that long, and a node loss loses up to 32 min of a source's rows.
    - Planned jobs too: an 8.4M-row job on 1 node gets 2^21-row fragments, filled at the
      producer's rate.
    - That contradicts commit-interval visibility and FRI 46.
- **Fix.**
  - Specify the base-file lifecycle: a base file is sealed at fragment close, at `Interval`
    (as a small fragment), at `ReaderWaits` and at job end, with the same T rule as op files.
  - Make sealed fragments of running jobs compactable. Either keep a coordinator map
    (generation, n) → current fragment id, updated by the cycle a rewrite rides and read at
    take (§5.3 step 5) in place of base-file names, or give each cycle's cache entries one
    coordinator-named fragment, as `blobs.lance` already does (no `Job` ref can name a cache
    entry).
  - Recompute the manifest bound for LJ020 and for a 24 h `follow=True` job.

### B2. No mechanism replaces or deduplicates a 1→N parent's committed children (refresh and re-lease)

- **What is wrong.**
  - Derived ids (`_parent:index`, `_call:index`, cells) "are unique by construction and are
    not checked" (line 2084; line 571). So the no-op rule for re-produced rows (§5.6 step 5,
    line 2362) never applies to children: a re-produced child is appended again.
  - The `DeleteRows` variants (line 980) are `Ids`, `CallAfter`, `Keys`, `Source` and `Job`.
    None selects rows by `_parent`.
  - Today's `InPlace` committed-children scan (`E/stages/expand.rs:713-1075`) is deleted
    (§7.3, line 2650) with the reason "children arrive on edges; hits come from the probe".
    That covers cache hits, not stale children already in the output table.
  - The orphan check that stays (O1, line 2832) runs only when the parent table has a Delete
    or Update version. A refresh or a re-run of the parent's call does not trigger it.
  - No rule says a 1→N call's children commit only together with the end of the parent call.
    Children are Append parts on the usual triggers, and `RowKind::ParentEnded` (line 919) is
    an edge marker for LEFT JOINs, not a commit barrier.
- **Consequences.**
  - **Refresh of a 1→N op** (invariant 13, UA004, UD023). The cache entries are deleted by
    `Keys` (line 2099), but the output table's old children stay next to the new ones. A
    parent whose new call yields fewer children keeps the extra old ones.
  - **In-job re-lease** (UC010, usecases-cluster.md:224-238: "The committed table holds
    exactly the new children of that parent, in one version").
    - Suppose an Interval publish commits 3 of a parent's children and then the node dies.
    - The parent's call is not finished, so the new lease runs it again.
    - All its children are appended, so children 1-3 appear twice, or the old set stays
      beside a different new set.
    - UC010's inbox comparison fixes the readers downstream on the edges, not the committed
      table.
- **Fix.** Pick one of these, and add tests for a refresh that yields fewer children and for a
  re-lease after a partial commit:
  - Hold a 1→N call's child parts until the call ends, and commit them in one version with
    the call's end, as invariant 13 wants.
  - Or add `DeleteRows::Parents(ids)`, resolved through the leased fragments' `_parent`
    column. Commit it in the same cycle as the new children whenever a parent's call is
    refreshed or re-run after a re-lease.

### B3. `FG_HANDOFF_MS` hand-off of a stalled lease is listed as kept, but no rule uses it

- **What is wrong.**
  - interfaces.md line 2539 maps the partitions feature to "C `leases.rs` (one partition
    range per node per job instead of `next_chunk` ranges; hand-off and the clock kept)".
    Line 2559 keeps `FG_HANDOFF_MS` in `Server`.
  - docs/features/partitions.md:64-70 defines the feature. When the queue is empty, an idle
    node takes the lease whose last commit is older than `FG_HANDOFF_MS` (30 s). The old
    holder's commits are refused, and each hand-off of a range doubles the time before it can
    move again.
  - The plan has only one way to move a lease: a node that sends no `Progress` for
    `DEAD_PEER` + grace is lost, and the whole job is re-leased (line 1920, §5.6, UC020,
    risks-fieldgraph K4).
  - A node that keeps sending `Progress` while its lease commits nothing (a hung call, a
    stuck worker, a very slow machine) is therefore never moved. No rule reads
    `FG_HANDOFF_MS`.
  - The doubling and "only when the queue is empty" do not appear anywhere. A grep of plan/
    and redesign*.md for hand-off, `FG_HANDOFF` and straggler finds only lines 184, 2539 and
    2559.
- **Why this blocks.** Criterion 2 (a documented feature and setting kept) and criterion 1 (the
  `leases.rs` coder has to invent the trigger, the signal and the generation rule).
- **Fix.**
  - Define the stall rule: a lease with no committed part for `FG_HANDOFF_MS` (it must exceed
    `commit_interval`), while some node is idle, is re-leased.
  - Say whether this fences only that lease or uses the whole re-lease of §5.6, and give the
    doubling per range.
  - Add its row to the §5.6 event table, its request count and a test.
  - Or remove the feature with the owner's recorded approval and update partitions.md.

## Non-blocking issues

1. **redesign-requests.md is stale against interfaces.md** in several body places (the 2026-11-25
   changelog entries say they were fixed, but bodies still carry old figures):
   - O9: 18 path connections, 263 KB, a 452 KB manifest (now m = 19, 256 KiB, 448,880 B).
   - O6: "the lease fits 14 KB" (now one message in path chunks, ≤ 256 KB).
   - §6d A says T_out + T_in + 2 store requests; §6c says + 1.
   - Widening is counted +2 (txn, manifest) and 956 at 1B rows. No txn file is written now,
     so it is 955.
   - §6b "bytes" still names 65,536-value fragments.
   "Which file wins" settles these, but they invite wrong code. Sweep them.
2. **gc compaction of fragments with deleted rows.** docs/features/cache.md ("Per table", rule 3)
   rewrites fragments whose rows are mostly deleted, so erased cache entries' bytes leave the
   store. interfaces.md §4.2 compaction rules 1-3 do not include it, so erased bytes stay until
   a fragment is merged for size. Either add it as rule 4 riding the same `Update` cycle, or
   record that only version retention frees the bytes.
3. **Unify failure at take.** §4.2 "Types" covers widening. It does not say what a part whose
   type cannot unify does at take (a string column meeting ints, a `TypeConflict` today,
   tables.md:174-190): which error, whether the part is acked, what happens to the rest of the
   cycle. One sentence plus a test.
4. **Compaction and table order.** Rule 1 merges 8 small fragments. It does not say whether the
   group must be adjacent in `_pos` order or may merge interleaved writers' fragments
   (tables.md "Table order"). Readers sort by `_pos` over a version, so this is probably safe,
   but state it, since zone maps and read-ahead assume ordered fragments.
5. **Cross-table wait cycles.** §5.3 step 5 handles waits for a `FragmentRef::Job` within one
   publish. FIFO per (generation, table), combined with a `Job`-ref wait and
   `DependsOn::Cells` across two tables from two nodes, could form a cycle. Each queue waits
   on the other's Append, and it is not obvious this cannot happen. Add the argument (the
   dependency is always on an Append that does not itself wait), or a test.
6. **`Backend.gc(target)` vs `ProjectHost::gc(target, now)`.** The Python-facing signature lacks
   the `now` flag that `fg gc --now` / `p.gc(now=...)` need. Align them.
7. **D gate rounding.** Boot first row is allowed 900 at D, while 1,000 rows first row is
   allowed 1,050. This follows req §6g's rule (150 ms rounding when no coordinator↔store step is
   on the path), so it is consistent. Name the rule next to each D cell so a later reviewer
   does not take it for a slip.
8. **Not re-checked:** `Committed` header-only fan-out bytes and coordinator egress at 100 nodes
   (§5.3 step 9). The figures look plausible but were not recomputed here.

## Verified (no issue)

- Lance sources:
  - lance-table-13.0.0 `transaction/validate.rs:170-260`: Merge keeps the fragments and
    `physical_rows`, as the plan says.
  - `manifest_build.rs:125-138`: ids are assigned only to fragments with id 0.
  - `:790-835`: Update uses `removed_fragment_ids`.
  - `:1183-1221`: Merge takes the fragments as given.
  - lance-13.0.0 `io/commit.rs:403`: `MAX_INLINE_TRANSACTION_BYTES` is 20 MiB, and the txn
    file is written unless disabled (`:462`, `:1687`). So BlockWrap answering the txn PUT
    is what removes the PUT.
  - `dataset.rs:1293-1310`: readers prefer the inline transaction.
  - `dataset/builder.rs:295-299`, `:875-885`: opening from manifest bytes.
  - lance-file `versions/mod.rs:215`: `data_file_columns` exists.
  - `dataset/fragment.rs:1457-1465`: the reader maps columns only through `fields` /
    `column_indices`.
  - lance-io `object_reader.rs:110-135`: 3 outer retries.
  - object_store-0.14.2 `client/mod.rs`: 30 s request timeout, 5 s connect timeout.
  - `crates/store/src/disk.rs:568-578`: `is_inline_transaction`.
- Recomputed:
  - Pipes: m = 19 path connections (19 x 14,480 B covers 256 KiB in ½ RTT after idle);
    k = 60 / 48 / 217; k_open = 810 / 2,936.
  - Manifest bound: 31 x 14,480 = 448,880 B → 4 extra RTT.
  - Path times: LJ022 2.28 s; LJ058 675 ms; LJ016 900 (C) / 660 (D); boot done at D 340-510;
    speech U + 600 / U + 340; rerun 300 / 170.
  - LJ052 at C after idle is 1,050, exactly at the allowance.
- Gate table: the gates in redesign.md §4 and redesign-step4.md §7 match the plan's table,
  and the tolerance rule is applied as req §6g states it.

## Files read

- **In full:**
  - plan/README.md
  - plan/interfaces.md §1-§9. The §10 changelog (lines 2934-3114) was searched for these
    issues (`_parent`, children, `follow=True`, not final, hand-off, stall), not read line by
    line.
  - redesign-requests.md
  - docs/features/*.md: batching, cache, secrets, transport, execution, tables, partitions,
    sql, graph, auth, ui, workers
- **In part:**
  - python/fieldgraph/__init__.pyi (lines 100-262)
  - redesign.md §4
  - redesign-step4.md §4.1-§4.2 and §7
  - plan/usecases-api.md (UA004), plan/usecases-storage.md (UD023),
    plan/usecases-cluster.md (UC010, UC020), plan/usecases-streaming.md (US033-US035)
  - plan/risks-fieldgraph.md (K4)
  - plan/latency-jobs.md (LJ020, LJ040)
  - plan/latency-throughput.md (grep hits)
  - invariants.md (head)
  - grep hits in coverage.md, risks-*.md and notes-digest.md
- **Not opened:** any other plan/review-*.md.
