VERDICT: REJECT

## Blocking issues

### B1. LJ029's per-hop gate is missed: blob A (320 KB) is above the 256 KB edge cut

- **What.** redesign-requests.md §6g row "Speech job on 3 nodes (LJ029)" claims "hop 225 →
  hop 75" with P12 and a pass of the per-hop gate (100 ms, allowed 150 at C and D). P12 itself
  says "The size cut is open (unverified), and must be ≥ 320 KB for blob A" (req §3b P12).
  interfaces.md §3.1 "Blobs on edges" fixes the cut at 256 KB: "Blobs ≤ 256 KB go before the
  rows …; larger blob bytes move by `Fetch`/`Blob`". interfaces.md wins (README "Which file
  wins"), so blob A's hop m1 → m2 is still push ½ + peer fetch 1 = 225 ms.
- **Evidence.** latency-jobs.md:910 (blob A 320 KB on the m1 → m2 hop), :913-914 (1.5 NN =
  225 ms), :923 ("blob A at 320 KB stays a peer fetch, cut size open in P12"). Allowed per hop
  is 150 ms at C and at D (node↔node 150 at D). 225 > 150 at both. The job total still passes
  (req §6g line 674 gives U + 750 / U + 490 with both hops at 75; blob A's hop adds 150, so
  C U + 900 against U + 1,500 and D U + 640 against U + 1,440), but the hop does not, and
  §6g's "hop 75" is wrong.
- **Fix.** Decide the cut so that blob A rides the push, e.g. every blob ≤ the 1 MiB push batch
  limit (§3.1 "Row batches", Q13), or ≤ the edge's current window, goes as a `Push{kind: Blobs}`
  before its rows; restate LJ029 (C U + 750, D U + 490, hop 75) and the `BlobFetch` row. Edges
  are already bulk and striped, so a 320 KB blob costs no extra round trip there.

### B2. LJ040 (cancel on 100 nodes) after idle misses at C by the plan's own after-idle rule

- **What.** interfaces.md §9.4 and req §6g give LJ040 "C 600, after idle 600" against the
  allowed 1,050: the only after-idle term fixed is the final publish on the NC link (chunked
  over 19 path connections, §8 Q18). The coordinator then writes each node's inline parts
  (up to 256 KB each, the case's own input, latency-jobs.md:1187) as data files over CS, and
  the table manifests, on CS connections idle since the last cycle (cycles run once per
  `commit_interval` = 10 s, far past the RTO).
- **Evidence.** §9.3 states the rule: one object of S bytes after idle costs
  ⌈log2(S / 14,480 + 1)⌉ − 1 extra round trips; for 256 KB that is 4. §9.5 row "3 1,000 new
  rows, done" applies exactly this ("+4 CS for the 256 KB cell file"), and §8 Q15 says the
  coordinator route "pays the same slow start". LJ040 does not. At C: 75 + 75 + 75 + data
  (1 + 4) × 150 + manifest 150 (+2 × 150 if the manifest carrying 100 nodes' new fragments
  and the inline transaction is ≈ 80 KB) + 75 = 1,200 to 1,500 against 1,050: a miss. D is
  340 + 80 + 40 = 460 against 560: pass.
- **Fix.** Price LJ040 after idle with the CS terms. Then either show why the CS connections
  are warm at cancel (they are not under the 10 s cycle rule), or change the mechanism (e.g.
  the cancel publish keeps inline parts ≤ 14,480 B per data file and the node PUTs larger cell
  files itself before its last publish, priced on NS; or the coordinator writes one file per
  ≤ 14,480 B slice, counted in req §6c). Re-check every other after-idle case whose done path
  has a coordinator-written inline file > 14,480 B or a manifest > 14,480 B (cancel, two
  writers, S2, S3), since §9.4/§9.5 apply the CS term to some rows and not to others.

### B3. No node rule for when a `blobs.lance` part is published

- **What.** req §3 P3 (a) says blob packs are published "as soon as they exist", req §6c
  counts "+ its P_blob" publishes, §6d E puts blob A/B/C publishes beside the path, and
  interfaces.md §9.5 row 6 relies on "Blob C's `blobs.lance` part starts a cycle on arrival".
  The coordinator side exists (§5.3 trigger (d)). The node side does not: `Trigger` is
  `FragmentClosed, Interval, Cancelled, ReaderWaits, Idle, SlowRow` (§2.6), and
  `NodePublisher::add` says "Inline parts wait for the next trigger". Nothing sends a
  `blobs.lance` part before `Interval` (10 s) or the end.
- **Evidence.** grep of interfaces.md for a blob trigger finds only §5.3 (d) and §9.5's
  reliance on it; §2.6 `Trigger` and §10's list of triggers (line 2945) have none.
  `Publish.now` (§2.2, line 538) is set only by `Idle`, `Cancelled`, `ReaderWaits` and
  `flush()`. §4.4 "Pack objects" says what a node-written pack's part holds, not when it is
  sent.
- **Effect.** Written as specified, the speech job's blob parts ride the last publish, so the
  rows' manifests wait one more CS step (the plan's own fallback: C U + 750, D U + 360; still
  a pass), and the publish count and §6d E's step list are wrong. The coder must invent the
  rule (criterion 1).
- **Fix.** Add the rule to §2.6: a `blobs.lance` part (inline blobs or a node-written pack) is
  sent at once in its own publish (e.g. `Trigger::BlobPack`), with its count in req §6c
  "publish" (P_blob) and its effect on the ≤ 4 MiB publish body.

### B4. A fixed known bug (dfcbad3, value kind across commits) has no rule in the rewrite

- **What.** Commit dfcbad3 ("Tables: a commit of another value kind than the column holds
  fails"): "UUID, Decimal and Enum columns are Utf8 and tuples and sets are lists, told apart
  by their fg.* field metadata. A commit whose values carry other metadata than the stored
  column (a str after UUIDs, members of another enum, lists after tuples) kept the first
  commit's metadata, and reading the column then failed or changed types (uuid.UUID("abc"),
  Color["Y"]). align_to_schema now refuses it naming both kinds; a column None in every row so
  far (fg.none) still takes the first values' kind". notes-digest.md:457 lists it ("wrong kind
  fails commit"). interfaces.md §4.2 "Types" rules 1-5 (lines 2067-2076) and `write_fragment`
  / `write_cells` (lines 970-975) cover only Arrow type unification (`unify`, `cast_unified`,
  `Part.schema` for "values that need more"). A UUID column and a str column are both Utf8, so
  the node's cast succeeds, no `Part.schema` is sent, and the take sees nothing to unify.
  `OutputHead` (line 851) carries the stored schema but no rule compares its `fg.*` metadata.
  `align_to_schema` and `TypeConflict{table, column}` are listed (§1.2 lines 85, 140), but no
  step calls them for a kind mismatch, and §9.7's known-bug table has no row for this fix.
  The current test is `tests/test_tables.py:650`
  `test_values_of_another_kind_than_the_column_holds_fail_the_commit`, which the plan does not
  name.
- **Fix.** State where the kind check runs: the node compares each column's `fg.*` kind
  metadata with `LeaseSpec.outputs[table]` and fails the rows (or the part) with
  `TypeConflict{table, column}` naming both kinds; a part that brings a first kind for a new or
  `fg.none` column carries it in `Part.schema`, and the coordinator refuses a cycle whose parts
  disagree. Two nodes giving a `fg.none` column different first kinds in one cycle need the
  same refusal. Add the row to §9.7 with the kept test above, plus one for the two-node case.
  Check the other notes-digest §4 "Part: codec" items the same way.

---

## Non-blocking issues

- **N1. Stale counts left in redesign-requests.md** (interfaces.md wins, but the caps are the
  implementation's limits, criterion 3):
  - §6d F says "Store requests 23 (§6c)"; §6c and §4 row 4 say 18.
  - §6d A says "Store requests T_out + T_in + 2 (§6c)"; §6c says T_out + T_in + 1 (speech 20),
    as interfaces.md §5.5 step 5.
  - Cancel: §4 says "X × 3 commit requests … 3 + 9 + 3 = 15", §6c says "X × 3 + T_out tags
    (… 12 store = 15)". With no txn file it is X × 2: 6 + 3 = 9 store, 12 total.
  - §6c widening "+ 2 (txn, manifest) … 956"; interfaces.md §9.6 says 955.
  - §3 speech "messages ~9"; §6c "≈ 10".
- **N2. Per-prefix GET cap.** interfaces.md §2.1 `StoreRead` caps at 3,500 req/s per prefix
  (S3's PUT rate); §4.4 and §9.4 use S3's 5,500 GET/s. Under the 3,500 cap, P18's 30,500 GETs
  take 8.7 s, not 6.4 s (total ≈ 9.2 s, still under 10.35 s), and P10's ≈ 998 page GETs take
  ≈ 0.29 s, about 2 more round trips at C than "one step" (first ≈ 735 ms, still under
  1,050). P18 also prices the window with 0.5 MB requests while 30,500 GETs over 8 GB implies
  256 KiB requests (window 1,430, not 750). Pick one request size and one cap and recompute.
- **N3. Boot first row in §9.5.** The path column gives A 0.2-0.4 / C 150-300; req §6d C and
  §6g give 2-3 RTT (C 300-450). With the network at 0.4-0.6 ms, the A total is 0.93-1.16 ms
  against 1.0: the upper end (page lookup not on the node, req §6d C's 8-step variant) misses.
  Either state that `IndexPages` at join and beside the lease make that variant impossible on
  a gate path, or price it. The lower end (7% margin) rests on the unmeasured 0.5 ms CPU budget.
- **N4. coverage.md is stale.** Its §1 statuses were taken against the first version of
  interfaces.md (its own note at the top of §1); the case table still names
  `PartKind::Merge`, `MemoryCommitHandler` and `Tables::tag_create`. There is no current
  case-by-case check of the final interfaces against the use cases.
- **N5. Edit throughput under latency.** Edits of one table commit one at a time, one version
  each (§2.5 `ProjectHost::edit`, §9.2), so concurrent editors of one table get ≤ 1 / (2 CS)
  edits per second: 3.3/s at C. `Table.append/update/delete` return None
  (`__init__.pyi:284-286`), so queued edits could share one cycle in receive order (order is
  what backlog 2(b) needs). Not a gate case, but criterion 4 asks for throughput under latency.
- **N6. Cross-node loop cycles.** §5.4 "Cycles" takes mutually waiting parts "of one publish"
  into the same round; in a loop across two nodes (S5) the mutual `DependsOn::Rows` are in two
  publishes on two queues, and FIFO per (generation, table) can hold each behind the other.
  Only detection after 3 × `commit_interval` is specified. State the rule for waits that span
  publishes.
- **N7. `Committed` after index commits.** A notice with `index_section_changed` makes the
  reader ask `head` (§2.2). Say whether the node does that on receipt (beside every path) or
  on its next query (one NC round trip on the LJ054 path after each `__fg_id_idx` delta).
- **N8. Small.** §10's table maps old §11.3 to "§4.2 'Op files of big fragments'", a heading
  that no longer exists (now "When an op file is written"). interfaces.md §9.3 rule 2 says
  "worst case ≈ 442 KB", §4.2 says "≈ 448 KB".
- **N9. B prices rest on an unmeasured store step.** The 20 ms verdicts count about 5 ms of
  moto time per store step; nothing cited measures it. Step 8.7 should measure it before the
  B verdicts count as passes.
- **N10. LJ025 rests on S3 prefix splitting**, which the plan marks unverified (§4.4, req
  §6g). It stays an open assumption and needs a measurement.
- **N11. R13 not read (criterion 5).** §10 (R8-N4) records that R13, a Lance scheduler
  behaviour, was left unread on purpose because every count is an upper bound. That argument
  is sound, but it lives only in the changelog. State it where R13 is listed (§9.6 or
  risks-lance), so the criterion-5 check can find it.

---

## What this review read and checked

Nothing was run. Read in full: `plan/README.md`, `plan/interfaces.md` (all of §1-§10),
`redesign-requests.md`, `invariants.md`. Read in part: `redesign.md` §4 (the gate table),
`redesign-step4.md` §7, `plan/latency-jobs.md` (LJ015, LJ016, LJ029, LJ040),
`plan/coverage.md` (header and the start of §1), `~/fieldgraph-handoff/correctness-backlog.md`
(head), and `plan/notes-digest.md` by grep only. Not read: `usecases-*.md`.

Not vouched for:
- Criterion 4: `plan/latency-throughput.md` was not read, so its throughput cases are not
  cleared by this review; only P10, P18 and the id check were recomputed.
- Criterion 5: the risks files were not read in body (grep only). The library claims below
  were checked directly, but this review does not clear every risk item.

Library and code claims checked against source, all of which held:
- Lance reads the inline transaction first, also on the conflict path (lance-13.0.0
  `src/dataset.rs:1293-1310`, `src/io/commit.rs:334-356`).
- `MAX_INLINE_TRANSACTION_BYTES` is 20 MiB (`io/commit.rs:403`), and the empty-`Append` test
  exists.
- `Merge` validation keeps every fragment and its `physical_rows`, and checks remaps only on
  existing paths (lance-table-13.0.0 `transaction/validate.rs:330-353`). Modern files need only
  one field per data file.
- `Update`: `removed_fragment_ids`; the first post-image per id wins; all-tombstoned files are
  dropped; ids are assigned only when 0 (`manifest_build.rs`).
- The version hint is read once into a `OnceLock` (lance-table `io/commit.rs:320-347`).
- `with_serialized_manifest` (`dataset/builder.rs:295`) still resolves the version location,
  which `HeadsHandler::named` with `know_size` answers (`crates/store/src/session.rs`).
- lance-io `do_with_retry` retries 3 times.
- object_store 0.14.2: `PutMultipartOptions` has no `mode`, and `pool_idle_timeout` defaults
  to None.
- Today's txn PUT is already off the path (`crates/store/src/disk.rs:573-578`).
- dfcbad3 and its test, as quoted in B4.

Arithmetic recomputed and correct:
- m = ⌈262,144 / 14,336⌉ = 19; k = 60 and k_open 810 / 2,936.
- The after-idle ramp, LJ022 (4 + 9.73 RTT) and LJ058 (4 RTT).
- Manifest bound 31 × 14,480 = 448,880 B, so +4 after idle; 477 fragments, ≈ 207 KB.
- Speech: 66 store requests, paths 0.60 / 0.34 s, 1.47 s of request time at D.
- LJ016 900 / 660; LJ044 825 / 305; P18 750 / 850 requests in flight; counter block 825 h;
  widen 955 / 578; 23 `PlanError` variants.
