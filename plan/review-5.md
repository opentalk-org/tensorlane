VERDICT: REJECT

# Review 5 of the rewrite plan (2026-11-25)

Scope. I read `plan/README.md`, all of `plan/interfaces.md`, the gate sections of `redesign.md` §4 and
`redesign-step4.md` §7, `latency-jobs.md` §0 and §5 (speech), parts of `risks-lance.md` (R3, R8, Version
model) and `risks-fieldgraph.md` (R13), and `~/fieldgraph-handoff/correctness-backlog.md`. I checked claims
against the Lance 13.0.0 and object_store 0.14.2 sources and the current code. I did not read
`redesign-requests.md`, `risks-network.md`, `coverage.md` or the `usecases-*.md` files in full. Nothing was run.

Most library cites I checked are correct, and the gate arithmetic of §9.5 recomputes. Five blocking
issues remain. Each one either breaks the "write all code in one pass" criterion (1) or loses data
without an error (6).

## Blocking issues

### B1. Widening a column produces a `Merge` that Lance rejects, and the column's index is dropped, not delta-rebuilt

- **What is wrong.** §4.2 "Types across commits" rule 2 says a widened column gets new field ids. The old
  ids are tombstoned, and "every committed file that holds them" gets a one-column cast file from
  `cast_file`. §2.3 `CommitBatch.widen` and §9.6 ("+2 per committed file of the column") use the same rule.
  Fragments that never held the column get no file. Those are:
  - fragments where an op column is not computed yet (coverage is partial by design);
  - fragments appended before a later `Merge` added the column.
- **Evidence.**
  - `lance-table-13.0.0/src/transaction/validate.rs:257-360` (`merge_schema_valid`) has two checks that apply.
    - A new id on an existing field path must be present in **every** proposed fragment:
      `fragments.iter().all(|fragment| fragment.files.iter().any(|file| file.fields.contains(&field.id)))`.
      Otherwise the error is "Merge operation remaps existing field ... without rewriting its data. Every
      proposed fragment must materialize the new field id" (`:345-356`).
    - The other route keeps the id and changes its type. That route needs `is_field_binding_fully_rewritten`
      over every prior fragment (`:296-305`, `:362-`), so it is also all-fragments.
  - The `Merge` is therefore refused, and the cycle, and with it the job, fails.
  - Today's `widen_column` (`crates/store/src/tables/handle/retype.rs:172-213`) goes through `add_columns`
    with a `BatchUDF`, which writes a file for every fragment. The rewrite drops that property.
  - Rule 4 says "a widened column's index loses coverage ... rebuilt as a delta". But
    `retain_relevant_indices` (`lance-table-13.0.0/src/transaction/index_maintenance.rs:517-534`) drops
    every index whose field ids are no longer in the schema. The old ids leave the schema, so the index is
    removed. It needs a full `CreateIndex` over the column, not a delta.
- **Fix.**
  - In the widening `Merge`, write a one-column file for every fragment of the table: the cast values
    where the column exists, nulls where it does not.
  - Correct §9.6 to "+2 per fragment that holds the column, +1 PUT per fragment that does not, + a full
    index build".
  - Correct §4.2 rule 4 to a full rebuild.
  - Add a test that widens a column computed on only some fragments.

### B2. Protocol items used by the edit-notice and voiding rules are not defined

- **What is wrong.** §5.3 step 6 ("Edits notify at commit start") and §5.3 step 1 rely on four things the
  plan never defines.
  1. **`DependsOn::Version`.** A follower's part "carries `DependsOn::Version` of that version". The
     `DependsOn` enum in §2.2 (`interfaces.md:619-631`) has only `BlobPack`, `Rows`, `Call` and `Cells`.
     §5.4's "met when" list has no rule for it either.
  2. **The "rewind notice".** Voided parts trigger "a rewind notice to their node" (§5.3 steps 1 and 6). No
     message in §3.2 carries one, and the node-control stream of §2.1 (`Lease`, `LeaseMore`, `Peers`,
     `Cancel`, `JobDone`, `Committed`, `SecretRevoked`) has none. The node side is also unstated: what
     `NodePublisher` and the stage do with a voided part.
  3. **A corrected notice for a failed commit.** The correction must carry "the version it took, or
     none", but `Committed.version` is a plain `u64` (`interfaces.md:653-670`) and cannot say "none".
  4. **A voided part in the ack.** `PublishAck` (`:636-644`) has only `seq`, `versions` (one per part) and
     `budget_full`. It cannot tell the node that a part was voided, not committed. The node keeps the
     publish until the ack and would wait forever, or count a voided part as committed.
- **Evidence.** `grep -n 'DependsOn::Version'` over `plan/*.md` gives a single hit (`interfaces.md:2088`).
  "rewind notice" appears only in prose (`:2071`, `:2088`).
- **Fix.** Add the following, with the node-side handling (drop the part's pending state, re-run the
  affected rows from the new head):
  - the variant `DependsOn::Version{table, version}` and its "met when" rule;
  - a node-control message such as `Voided{job, generation, seqs, parts, reason}`;
  - `Committed.version: Option<u64>`, or a separate `CommitFailed`;
  - a per-part outcome in `PublishAck`.

### B3. A coordinator restart cannot re-plan running jobs: the run request and the leased `_pos` ranges are not stored anywhere

- **What is wrong.** §5.6 "Coordinator restart" step 3 says it will "re-plan each running job from its
  catalog rows and `RunRequest` (`request_hash` checks it is the same)". The plan keeps neither of the two
  things that requires.
  - **The run request.** The new `JobEntry` holds only `{project, job, submit_order, generation,
    request_hash}` (§4.1, `interfaces.md:1830`). §4.7's catalog has no column for the request. The `jobs`
    row keeps `targets` and `inputs`, but not `refresh`/`slices`, `keep`, `limit`, `follow`, `index`,
    `stores` or the call-site pickles. Today `JobEntry` stores the whole `JobPlan`
    (`crates/coordinator/src/server.rs:126-150`). risks-fieldgraph R13 (`:481-495`) removes that and says
    "a plan is rebuilt from the catalog and Lance", but names no store for the request. `follow=True` jobs
    never end, so every coordinator restart during one hits this.
  - **The leased `_pos` ranges.** The committed prefix (§5.1, `:2025`) is "the highest p such that every
    leased position ≤ p is committed". `DependsOn::Rows`, cursor fill and `LeasedRange.committed` all
    depend on it. After a restart:
    - `fg.ranges` holds only the **committed** intervals (§4.6);
    - `Hello.leases` reports only `(job, generation, (lo, hi))`, the partition range (§3.2);
    - partition leases "are not persisted" (§4.1).

    Nothing gives back the leased but uncommitted `_pos` ranges. So the prefix cannot be computed, and a
    gap cannot be told apart from an unleased hole.
- **Fix.**
  - Store the `RunRequest` body (or its blob hash) at submit, in a catalog `jobs.request` column or in
    `job_graphs`. `request_hash` then verifies it.
  - Either put the leased ranges into `fg.ranges` (`lo`, `hi` and the committed sub-intervals), or add
    `positions` to `Hello.leases`.
  - State in §5.6 which of the two the restart uses for a lease that is not reported.

### B4. A two-transaction cycle (`Merge` then `Update`) is not atomic, and its restart rule can lose deletes silently

- **What is wrong.** §5.3 step 2.4 and §2.3 `Committer::transactions` commit a cycle that adds or widens
  fields **and** deletes or updates as two Lance versions. The same paragraph then claims "A crash leaves
  the whole cycle or none of it (FRI 6, FRI 14)". That is false for this case: a crash between the two
  manifests leaves the `Merge` version as the head.
  - §5.3 step 3 gives "each transaction" "the cumulative `fg.publishes`". If the `Merge` carries the
    post-cycle seqs, restart treats the cycle's parts as committed (§5.2 step 2). The resent publish is
    then dropped as a duplicate, and the deletes and upserts of the `Update` are lost without an error.
  - If the `Merge` carries the pre-cycle seqs, the resend commits the op files a second time. §4.2 "W"
    only settles duplicates across generations.
  - `cycle_end` lives only in the unsynced catalog (§4.7 "Sync mode"), so a restart cannot see from Lance
    that the head is a `Merge` without its `Update`.
- **Evidence.**
  - §9.6 justifies the second transaction with "Lance's `Merge` must not change deletion files", and cites
    no source.
  - Lance's `Merge` validation checks only that the original fragments are kept and that `physical_rows`
    is unchanged (`lance-table-13.0.0/src/transaction/validate.rs:51-56`, `:204-252`).
  - Its build takes the given fragments as they are (`manifest_build.rs:1183-1221`).
  - I found no rule against a new deletion file inside a `Merge`, but I have not proven that one is safe.
- **Fix.** Either:
  - settle by reading (validate, conflict resolver, index preparation) that one `Merge` may carry the
    cycle's deletion files, and make the cycle one transaction; or
  - specify the properties of each transaction (the `Merge` with the pre-cycle `fg.publishes` plus a
    marker property such as `fg.cycle = "open"`, the `Update` with the post-cycle state), and the restart
    rule that rolls an open cycle forward from the resent publishes. Then drop the atomicity sentence for
    this case.

  Add the test `test_a_crash_between_the_merge_and_update_of_one_cycle_loses_no_delete`.

### B5. The `Ack` rule for non-credit streams cannot be implemented as written

- **What is wrong.** §3.1 "Envelope" says the receiver acks node-control, publish, uplink, actor and upload
  streams "at most once per 100 ms ..., and at once when the sender's window would block (it sends `from`
  with each message)".
  - The receiver cannot know the sender's window. `from` is only the lowest unacked key.
  - These pipes start at `Window::Bytes{floor: 0}`, which means "≥ 1 request" (§2.1, `PublishLink` and
    `NodeControl` rows). So a second message on an idle stream waits up to RTT + 100 ms for its ack. That
    includes the `Committed` → `JobDone` pair, back-to-back publishes and a lease followed by `LeaseMore`.
  - The extra wait is on done paths, and the §9.5 path counts do not include it.
- **The publish window is also contradictory.**
  - §2.1 `Window` counts requests "pushed and not yet taken by `next`". For `PublishLink` the result
    `next` yields is `PublishAck`, which comes only after the commit (§5.2 step 9). Read that way, with
    `floor: 0` a node's second publish waits for the first one's commit, which can be `commit_interval`
    (10 s) away.
  - §3.1 instead says the stream `Ack` "frees the sender's window".
  - The implementer must know which one holds the window.
- **Fix.**
  - Add an envelope flag (e.g. `env.blocked: bool`) that the sender sets when its window is full, or ack
    every released message on these low-rate streams. Then state the resulting count in §9.6.
  - State that framed pipes free their window on the stream `Ack`, and that the reply (`Published`) only
    resolves the request's future.

## Non-blocking issues

- **N1. Bounded edges are not striped.** §2.1's links table gives `EdgePush` "stripe: no for `Bounded`".
  - Per §3.1, a batch of ≤ 263 KB then uses the m = 18 path connections, at the plan's 3 MiB usable per
    connection.
  - That caps a cross-node unstored edge at 18 × 3 MiB / 0.15 s ≈ 360 MiB/s, about 30% of 10 Gbit/s,
    against the 62.5% case 5 allows when the job is bandwidth-bound.
  - It also mixes bulk traffic onto path connections, which §2.1 says never happens ("Path and bulk links
    never share a connection").
  - No case in `latency-throughput.md` claims such an edge passes (LT017 is rate-bound), so this is a spec
    gap. Stripe `Bounded` edges on bulk connections once their window exceeds the path capacity.
- **N2. `_pos` block arithmetic** (§4.7 "Counters" rule 2). ¾ × 2^40 / 10^9 per hour ≈ 825 h ≈ 34 days,
  not 94 years; 94 years is the figure at 10^6 per hour. Blocks are reserved again in the background, so
  this is harmless, but the number is wrong.
- **N3. Tag timing is stated twice, differently.**
  - §4.5 and §5.5 step 4 PUT the output tag "in parallel with the manifest".
  - §5.3 step 4.1 starts it with the txn PUT.
  - §5.5 step 5 (hit-only) starts it with data ∥ txn.

  The step count is the same, but the cleanup rule ("if that manifest fails, delete the tag") differs when
  the tag is written before the manifest. Pick one rule.
- **N4. The `Merge` field `preserves_nullability`**
  (`lance-table-13.0.0/src/transaction/operation.rs:140-149`) is not set anywhere in `Committer`. With the
  coordinator as the only writer it does not matter for conflicts, but the code needs a value.
- **N5. `fields_modified` is one list per `Update`.** Lance applies it to **every** updated fragment
  (`index_maintenance.rs:110-119`). In a cycle that adds op files on fragment A and only deletes on
  fragment B, indexes on those op fields also lose coverage of B, which adds index delta work. Either
  state this or split such cycles.
- **N6. risks-lance R3 item 7 mis-cites a condition.** `build_config_for_attempt`
  (`lance-13.0.0/src/io/commit.rs:1440-1470`) reads lineage for any `Update` whose new fragments lack
  writer-placed lineage, not only "with stable row ids". `load_spilled_row_lineage`
  (`lance-13.0.0/src/dataset/rowids.rs:142-160`) does no I/O when no fragment has spilled lineage, so
  §8 Q6's two-request claim still holds; only the reason is wrong.
- **N7. The A-gate verdicts rest on unmeasured CPU budgets.** Examples are 190 µs for a rerun that writes
  a Lance file and builds a manifest, and 60 µs for `p.run` on a rerun. §9.5 marks them "pass on budget";
  they are assumptions until step 8.7. They should be listed as the open risk, not as passes.
- **N8. The speech path (§9.5 row 6, latency-jobs LJ026/LJ027) assumes blob C's `blobs.lance` cycle
  commits beside the path.** Under the §5.3 trigger rule an inline blob part waits for `Idle`, a dependent
  part or `commit_interval`. If it rides the last publish instead, the path is one CS step longer (C
  U + 750 / D U + 360), still inside U + 1,200. State which trigger publishes it.
- **N9. Two routes through the coordinator need owner sign-off:** cells ≤ 4 MiB (§8 Q15) and point
  lookups (§9.3 rule 3). The plan itself calls them an owner-visible exception to redesign.md §4 ("no user
  rows on the data path"), but they are not among the README's owner decisions.
- **N10. View `_id` uniqueness** (§9.7, "kept"). Today `check_unique` (`view.rs:2010-2030`) queries the
  view over its inputs at their committed versions. The rewrite removes committed reads for running views
  (s4 step 4), so the plan should say which input the check reads (the ended live log) for streaming and
  followed views.

## Checked and found correct (no action)

- **Lance reading and commits.**
  - The v2 reader maps columns through `DataFile.fields`/`column_indices` only (`fragment.rs:1457-1480`).
  - `data_file_columns` exists (`lance-file versions/mod.rs:215`).
  - The `Update` operation fields and the dedup of a duplicate fragment id are as stated (`manifest_build.rs:816-818`).
  - `list_manifest_locations_since` is answered by the handler (`lance-table io/commit.rs:970`) and
    called on every attempt (`lance io/commit.rs:1645-1647`).
  - The txn file is written before the manifest inside `commit_transaction`.
  - `MAX_INLINE_TRANSACTION_BYTES` is 20 MiB.
  - `with_transaction_file_disabled` is `#[cfg(test)]`.
- **Lance tags, I/O and index options.**
  - `TagContents` is serde and `tag_path` is `_refs/tags/<t>.json`.
  - The reader's hard-coded 3 retries are real.
  - `LANCE_INITIAL_UPLOAD_SIZE` and `LANCE_UPLOAD_CONCURRENCY` are real.
  - `OptimizeOptions::append()` sets `Some(0)`.
- **object_store 0.14.2.** `pool_idle_timeout` defaults to None, and `PutMultipartOptions` has no `mode`.
- **Current code.**
  - `check_generation` falls through with `_ => Ok(())` (`C/server/leases.rs:807`).
  - `reserve_positions` is one autocommit `UPDATE` (`S/catalog/db.rs:288-299`).
- **Arithmetic.** Gate and allowance numbers of §9.5 at A/B/C/D, m = 18, k_open 803 / 2,911, LJ022
  2.28 s, LJ058 675 ms, and the manifest bound of 448 KB at 5 RTT.
- **Feature map** (§6) against `__init__.pyi`, the clap commands in `apps/fg/src/lib.rs` and the 12
  `docs/features/*.md` files: no feature missing.
