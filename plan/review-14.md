VERDICT: REJECT

# Review 14

I checked the plan independently against the README's four blocking kinds. Three issues remain
that are blocking under that definition. Each has a short fix, and none needs a redesign.

## Blocking issues

### B1. A `lease_done` processed before its `Shrunk` ends the job with the given units never leased

- **What.** The plan has no rule that makes the coordinator wait for an outstanding `Shrunk`
  before it ends a job. A rebalance can therefore lose every unit the holder gives away, while
  the job reports `succeeded`.
- **Where.**
  - spec 6.31 (rebalance) and 6.21 (job end);
  - spec 3.17 table, line 493: the node uplink carries `Progress` and `Shrunk` with
    "order guarantee: none needed";
  - signatures-runtime.md `Server::lease_done` (≈ line 1174), `Server::shrunk` (≈ 1178),
    `LeaseRecord.shrink_sent` (≈ 1130), `NodeLink::up` (≈ 1640), host.rs `on_shrink` (≈ 1772).
- **Evidence.**
  - `Shrunk` goes fire-and-forget on the node uplink pipe.
  - The holder's `lease_done` goes on that lease's own `Pipe<PublishLink>`. That is a
    different pipe, and no order holds between the two pipes, including after a reconnect,
    when each pipe resends its unacked frames on its own.
  - `Server::lease_done` ends the job "once every lease is `Done` or `Fenced` and settle
    returns".
  - Nothing in `lease_done`, `end_job` or spec 6.21 reads `shrink_sent`. That field is used
    only by the 6.34 hand-off clock.
- **Failure sequence.**
  1. Idle node A sends `lease_done`, and the coordinator records A `Done`.
  2. The coordinator sends `Shrink{set, give}` to holder B.
  3. B gives [m, hi] in `Shrunk`. Its readers stop before those units (fragment mode), or
     stop reading [m, hi] after p (row mode).
  4. B finishes what it kept and sends `lease_done`. A small keep makes this immediate: in
     row mode with every unbegun row in [m, hi], or `units_left` = 2 so B keeps one unit.
  5. If B's `lease_done` is processed before its `Shrunk`, every lease is `Done`. The job
     ends `succeeded`, and [m, hi] was never leased to anyone.
  6. The late `Shrunk` arrives for an ended job.
- **Consequence.** No cell, no `fg.errors` row and no covered row exist for those units, while
  the status says `succeeded`. This is silent loss of the job's output rows. Spec 6.31
  promises "no unit runs twice" but has no rule that each given unit runs at least once.
- **Kind.** Kind 1 (broken invariant: a succeeded job has computed every listed row). Its root
  is kind 4: a missing rule.
- **Fix.** Either rule closes it:
  - add one rule to 6.31 and 6.21: a job does not end while any of its leases has
    `shrink_sent` set; `shrunk` clears it, and so do fence and release;
  - or send `Shrunk` on the holder's ordered publish pipe ahead of any later publish.

### B2. No rule says who runs withdrawn rows of units the holder keeps

- **What.** A `Shrink` withdraws every batch of the stage set that is not yet admitted, not
  only the batches of the units given away. The plan says what the stage does with withdrawn
  rows ("counts its rows as not begun: no row error, no cancel") but not who runs them later.
- **Where.**
  - spec 6.31 and 7.5;
  - signatures-runtime.md `JobPool::withdraw` (≈ 2157), `Batcher::withdraw` (≈ 2554),
    `NodeRuntime::shrink` (≈ 2814), part C `run_stage` step 3 (≈ 3340).
- **Evidence.**
  - `withdraw(job, node)` filters only on job and stage node (`Pipe::withdraw(|r| r.job == job
    && r.op_node == node)`). It withdraws batches whatever partition their rows belong to.
  - **Fragment mode.** `NodeRuntime::shrink` gives only partitions whose fragments are "all
    unread". Spec 6.31 says "all unbegun". Batches that are already cut but not admitted come
    from fragments that were read, so in fragment mode every withdrawn row belongs to a
    partition B keeps.
  - Nothing re-dispatches those rows: no rule in run_stage, in `with_retries` or in
    `Outlets`. A coder who follows the text drops them. The fragment's op file is then
    written at the lease's end with NULL for them (`CellWriters`, `Job`/`Id` fragments: rows
    not done are NULL), and no error row exists.
  - **Row mode.** Withdrawn rows with `_pos` ≤ p in [m, hi] belong to nobody. B stops reading
    [m, hi], and A's lease starts after p (`SetRange.after` = p).
- **Kind.** Kind 4: a coder must invent the re-dispatch rule and the owner of withdrawn rows.
  The text as written gives kind 1, silent NULL cells in a succeeded job.
- **Fix.**
  1. A unit that fails with `Withdrawn` resubmits its rows whose partition is still in the
     stage's route entry. Rows of given partitions are dropped.
  2. Align `NodeRuntime::shrink` with spec 6.31 ("unbegun", counting withdrawn rows as not
     begun).
  3. In row mode, set p to the last *admitted* `_pos` (so A owns every withdrawn row after it),
     or have B keep and resubmit withdrawn rows ≤ p.

### B3. Live system-table inputs of `follow=True` jobs: the plan contradicts the documented feature and gives no rule

- **What.** The plan's text contradicts how system tables behave as inputs of continuous jobs
  today, and no rule settles it.
- **Today (docs/features/sql.md, "System tables in continuous jobs").**
  - In a `follow=True` job, `fg.calls`, `fg.errors` and `fg.logs` are live inputs.
  - A table stage polls each one every commit interval (`system_since`).
  - A row-local view over them streams.
  - A set-based one is rejected at `p.run`.
  - `__init__.pyi` `p.view`: "System tables (fg.jobs, fg.errors, ...) are ordinary inputs."
- **Where.** signatures-runtime.md `ViewOp.set_based` (≈ 4390); spec 3.38, 5.48, §10 (sql →
  5.47, 6.38) and §12 row "capped inputs" (≈ 2743).
- **Evidence.**
  - `ViewOp.set_based` is documented as "Set-based or a capped/system-table input: recomputed
    at the end of its inputs, never diffed". So any view over `fg.errors` is set-based.
  - In a follow job its input never ends, so the view never emits. It is also not refused at
    `p.run`: no planner rule in spec 4.x or 6.x names this case.
  - Spec 3.38 re-reads only `fg.jobs`, `fg.ops` and `fg.workers` on `Committed`. Neither spec
    nor the signatures say how `fg.calls`, `fg.errors` or `fg.logs` rows reach a live reader:
    no poll, no `LiveLog` feed. Nor do they say whether a row-local view over them streams.
  - grep finds no `system_since`, and no rule for system tables in follow jobs, in spec.md or
    signatures-runtime.md.
- **Kind.** Kind 3 (the documented streaming behavior is changed, with no owner decision in the
  README dropping it) and kind 4 (the coder must decide between row-local streaming and
  set-based, and how system rows feed a live reader).
- **Fix.** Add one rule, for example to 3.38:
  - in a continuous job, `fg.calls`, `fg.errors` and `fg.logs` are live inputs fed from the
    coordinator's `Committed` of those tables (their rows are parts the coordinator commits);
  - a row-local view over them streams;
  - a set-based view over them is refused at planning with today's text;
  - `ViewOp.set_based` applies the "system-table" clause only outside continuous jobs.

## Non-blocking issues

- **N1. `BatchReq` has no `op_node`.** `JobPool::withdraw` filters on `r.op_node` (≈ 2157), but
  `BatchReq` (≈ 2101) has `{msg, body, job, op}`. Add `op_node: String` (the stage node), or
  filter on a field that exists. The op name alone would also withdraw batches of another
  stage set calling the same op.
- **N2. `node_ready` is missing from spec 3.33.** The node method `ready` (`Server::node_ready`)
  is in the dispatch table but not in the 3.33 method list. It is acceptable under "kept unless
  listed"; list it for completeness.
- **N3. Line budgets.** `_native` is +33% and the Python package +34%. Spec §8, §9 and §13
  (lines 2523–2527, 2555, 2825–2827) already carry 1,286 and 5,452, so spec and signatures
  agree. Several files are more than 20% over (node `host.rs` +73%, `processes.rs` +95%,
  `pool.rs` +96%, `worker.py` +122%), each with a reason given. This is not a blocking kind,
  but it works against the owner's "big LOC cut" wish.
- **N4. "unread" and "unbegun" use different words.** Spec 6.31 says "unbegun" and
  `NodeRuntime::shrink` says "unread". This is the word mismatch inside B2; once B2 is fixed,
  use one word in both.
- **N5. `Shrunk` sent after the job ended.** `Server::shrunk` should say what it does with a
  `Shrunk` for a job or generation that is no longer running (ignore it, as a fenced publish
  is). This becomes relevant if B1 is fixed by the ordered-pipe option.
- **N6. Outdated text in docs/features/workers.md.** It still describes client uploads that wait
  for `settle` and the node → node `Batch` relay, which spec 3.33 and 5.59 delete. The plan
  already says (§10 "Docs") that docs are rewritten at the swap. Make sure workers.md is on
  that list, not only partitions.md.

## Checks that passed

- **Gate arithmetic.** Spot-checked against tolerance (gate × 1.2, rounded up to the next whole
  round trip), not recomputed for every row:
  - LJ058 C after idle: 750 against 750;
  - LJ052 C after idle: 900 against 1,050;
  - LJ016 D: 660 against 1,220;
  - 1,000-row done at C after idle: ≤ 1,650 against 1,800.
- **CLI.** The `fg` `Command` enum in Part E matches today's `apps/fg/src/lib.rs:37-242`
  exactly, subcommand by subcommand and flag by flag.
- **Python API.** The public names of `__init__.pyi` map to defining files in Part F with the
  stub's signatures. The three exceptions come from `_native`.
- **Client relay.** The relay through the coordinator when the data node does not answer is
  kept (spec.md:268-269: `pass_through`, and `data.rs` "race direct and relay").
- **Upload file list.** It is named in both places: `UploadChunk.files: Vec<UploadFile{hash:
  Option<Key>, len}>` in signatures-base.md:1308-1312, matching spec 5.59.
- **Publish path.** `BlobGone` and `DuplicateId` are acked per part (`PublishAck.errors`).
  Fenced acks release parts and end the lease `Moved`. The 64-part / 4 MiB caps are consistent
  between spec 3.27 and publish.rs.

## What I read

- **In full:**
  - plan/README.md;
  - plan/spec.md (lines 1–2828);
  - plan/signatures-runtime.md (lines 1–8252, all parts A–F, open items, per-file counts,
    coverage checks, the Needs and Decisions lists);
  - python/fieldgraph/__init__.pyi (471 lines);
  - docs/features/*.md (auth, batching, cache, execution, graph, partitions, secrets, sql,
    tables, transport, ui, workers).
- **In part:**
  - apps/fg/src/lib.rs lines 37–242 (the clap enums), compared against Part E;
  - plan/signatures-base.md by grep and targeted lines: `UploadChunk`/`UploadFile`
    (1104, 1308–1317), `BlobGone`, `Withdrawn`, `Message` variants;
  - plan/signatures-store.md by grep: `BlobGone`, `copy_into`.
- **Not read**, per the brief: other plan/review-*.md files and plan/history.md.
