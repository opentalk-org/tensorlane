VERDICT: APPROVE

Reviewer 13, 2026-11-25. Read-only review. I ran no code, builds or tests. Every number below I recomputed myself, and every library claim I checked against the Lance 13.0.0 source in ~/.cargo/registry.

## Blocking issues

None.

I checked one possible blocker in depth and closed it. If spec 6.13a's claim that "a transient retry gives no second version" were false, that would be kind 1: a duplicate version, meaning duplicated rows. I traced the path through the Lance 13 source.

1. **Lance verifies a landed manifest before retrying.**
   - Where: `lance-13.0.0/src/io/commit.rs:1791-1823` (`CommitConflict`) and `:1867-1912` (`OtherError`).
   - In both cases Lance calls `verify_commit_outcome` (`:259-319`).
   - If the outcome is `Ours`, it returns Ok. A manifest that landed is therefore never committed a second time.

2. **Verification works without a transaction file.**
   - `read_manifest_transaction` (`:334-358`) reads `manifest.transaction_section` first, and only then `transaction_file`.
   - Lance sets `transaction_section` in `lance-table-13.0.0/src/io/manifest.rs:197-201` whenever the writer receives `Some(tx)`.
   - The writer receives `Some(tx)` when `inline_transaction` is true (`commit.rs:1681`, `:1773`). That flag is `encoded_len() <= MAX_INLINE_TRANSACTION_BYTES`, which is 20 MiB in non-test builds (`:402-403`).

3. **The plan's swallowed txn PUT matches that boundary exactly.**
   - The plan answers an inline-sized txn PUT itself (spec 5.33, `BlockWrap` / `Cached`, signatures-store.md:1696-1711).
   - It decides "inline-sized" with `is_inline_transaction` (`crates/store/src/disk.rs:573-578`, kept): `content_length() <= INLINE_TRANSACTION_BYTES`, also 20 MiB, also `<=`.
   - The txn file payload is at least as large as Lance's `encoded_len`. So any payload of 20 MiB or less that the plan swallows came from a transaction of 20 MiB or less, which Lance inlined into the manifest. A larger one goes to the store as a real file.

4. **`HeadsHandler` on the verify path.**
   - `try_read_manifest_at` calls `resolve_version_location`. Today's code (`crates/store/src/session.rs:242-254`) answers from the held head or `named` (block cache size map), and otherwise falls back to the inner handler, which is a store request.
   - A manifest that landed behind a transient error is not the held head. `named` reads `BlockCache::know_size`, which is called only with committed or leased heads (signatures-store.md:653, 676, 735, 1386), never for a manifest whose PUT returned an error. Verification therefore reaches the store.
   - `is_version_not_found_definitive` delegates to the inner handler (signatures-store.md:250, `session.rs:218-220`).
   - Result: `Ours` is detected and no duplicate version is written.

## Non-blocking issues

1. **Rule 3.8 and rule 6.25.5 / 6.20 say different things about Cancel.**
   - Rule 3.8 lists `Cancel` among the events that end a lease ("A lease ends only by ...: the ack of its `lease_done` publish; `Cancel`; ...").
   - Rule 6.25.5 and rule 6.20 say that after `Cancel` the node writes its cells and still sends its last publish with `lease_done` ("cancelled ones too").
   - Read literally, rule 3.8 would close the lease pipe at `Cancel` before the last publish is acked.
   - The runtime signatures settle the order: `on_cancel` "stops dispatch and sends its last publish (spec 6.20)" (signatures-runtime.md:1764), and `LeaseEnd::Cancelled` handles the end. Rule 6.25.6 fences the lease after 30 s anyway, so nothing is lost and the wait is bounded.
   - Fix (wording): in rule 3.8, replace "`Cancel`" with "after `Cancel`, the ack of its `lease_done` publish or the 6.25.6 fence".

2. **LJ058 after idle sits exactly at the allowance.**
   - Gate 507 × 1.2 = 608.4 ms, rounded up to the next 150 ms round trip, gives 750 ms. The plan's after-idle figure is 75 + 4 × 150 + 75 = 750 ms.
   - The rounded-up count of 4 RTT already contains the transfer: 3 ramp rounds send about 82 MB, and round 4 needs only about 18 MB more.
   - This rests on how connections ramp after idle, which the README says is judged after the rewrite. It is not a miss: warm is 380 ms and after idle 750 ms, against an allowance of 750 ms.
   - It has no margin. If the run shows more than 750 ms, the first thing to change is keeping a session's bulk connections warm.

3. **`Maintenance::Records` is an Append of zero fragments.**
   - Lance 13 accepts this. `validate.rs:44-46` passes vacuously for an empty fragment list. I found no empty-Append refusal in `dataset/transaction.rs`, `dataset/write*` or `io/commit.rs`. The empty-fragment check in `manifest_build.rs:330-339` is about index coverage, not a refusal.
   - Suggestion: spec 5.50 should say in one line that this is the case, so a coder does not add a guard.

4. **The LJ060 gc derivation in latency-jobs.md is superseded inline.**
   - The text "Misses at C by 2.6 s" is followed by "Superseded by ... pass" in the same paragraph.
   - For the current design (`table_versions.files`), the plan gives C 450 and D 190. I recomputed the allowances (400 × 1.2 = 480, rounded up to 600; 227 × 1.2 = 272.4, rounded up to 280); I did not recount the 450 and 190 step by step.
   - Suggestion: delete the stale miss text so a coder does not read it as open.

5. **The allowed column rounds some D rows at the wrong link.**
   - Some D rows are rounded at 150 ms where the README's rule (measure at 20 ms when a coordinator↔store step is on the path) gives a lower allowance:
     - 1,000 new rows, first: 853 × 1.2 = 1,023.6, so 1,040 rather than 1,050.
     - LJ054 / LJ055 / LJ057: 427 × 1.2 = 512.4, so 520 rather than 600.
     - Boot first row and LJ003 / LJ004: 627 × 1.2 = 752.4, so 760 rather than 900.
   - Every plan figure still fits the stricter value: 660, 490 and 320 are all under it.
   - The one exception is the LJ003 D condition. "W ≤ 750" becomes W ≤ 590 against 760.
   - Suggestion: state which link each D row is rounded at.

6. **C8 is only partly done.**
   - The backlog says the error comes at the batch or commit that holds the value, not at the first batch.
   - Spec 9.3 / line 2577 keeps today's behaviour: a row error naming the op in a worker, and an error at `p.table` for literal rows.
   - This keeps the fix but does not close the "not done" remainder.
   - It is not a broken invariant, but the owner may want it noted.

## Per-criterion checks

1. **Code in one pass from the plan.** Signatures for every file in base and store were read, and the runtime publish, cancel, gc and hit-only paths were checked. I found no missing type, message or rule. The only wording conflict is non-blocking item 1.
2. **Every public feature kept.** Every `def`/`class` in `python/fieldgraph/__init__.pyi` (project, op, graph, Batch, secret, Project.table/view/worker/run/diagram/job/drop/gc/sql/get/actor, Column, Table.of/append/update/delete/result, Value, Op, Job.wait/cancel/progress/logs/pin, Actor.stop, Future.result, Result.to_arrow/to_pandas/to_pylist, RecipeConflict, VersionGone, PermissionDenied) appears in spec §10. So do all 12 docs/features/*.md and every clap subcommand in `apps/fg/src/lib.rs`: server, node, worker start/stop, project rm, secret set/rm, sql, gc, graph, wait, ui, token create/revoke, share, store set/unset, update. Nothing is dropped.
3. **Speed gates.** I recomputed the allowance of every row of spec.md:103-158 as gate × 1.2, rounded up to the link's round trip. Every plan figure is within it. The tightest rows are LJ058 after idle (exactly at the allowance), the rerun at A (CPU unmeasured), and LJ015 D after idle (1,190 against 1,240).
4. **Throughput under latency.** The throughput rows (G, LJ025, LJ049) and the large-transfer rows (LJ021, LJ022, LJ056) carry no round trip per batch. Bulk connections are sized k = ⌈BW × rtt / 3 MiB⌉.
5. **Library and current-code risks.** The Lance commit, verify, inline-transaction, validate, refs and builder code was checked above.
6. **Invariants and known bugs.** Spec §12 maps C1–C8 and W1–W2. Commit logs are deleted (spec.md:1061, 1162), so open backlog items 24–26 go with them.
7. **No compatibility code for old stores.** A grep for `migrat|legacy|old store|compat|backward` finds only the "never read old stores" rule (spec.md:23), deleted legacy key fields, and "no migration steps". The `Hello` `serde(default)` fields concern older peers, not old stores.

## Confirmed by reading source (no issue)

- `DatasetBuilder::with_serialized_manifest` exists (`lance-13.0.0/src/dataset/builder.rs:295`).
- `TagContents` has `branch: Option<String>`, `version` and `manifest_size` (`dataset/refs.rs:756-768`). The tag path is `_refs/tags/<name>.json` (`:928`). This matches spec 5.44.
- The `ManifestWriter` signature (`lance-table-13.0.0/src/io/commit.rs:202-208`) matches the `HeadsHandler::commit` parameter list in signatures-store.md:262-264.
- Publish targets are consistent. `PublishTo { Pipe(Arc<Pipe<PublishLink>>), Control(Arc<dyn ControlPlane>) }` (signatures-runtime.md:4672) is used as `Pipe` in cluster mode (`:1760`, `:2826`) and `Control` in test mode (`:5745`). `fail_lease` uses `ControlPlane::publish` only for a lease-level failure (`:1762`).
- Hit-only jobs follow one path: `finish_hit_only` → `submit_records` → `Maintenance::Records` (signatures-runtime.md:568, 800; spec 6.22).
- `p.gc(target)` and `p.drop` are kept with the `__init__.pyi:217,230` signatures. gc commits ride the table queues through `submit_batch` (signatures-runtime.md:245-250, 5366).
- Open correctness backlog items 24–26 (`~/fieldgraph-handoff/correctness-backlog.md:338-346`) are against today's commit-log code, which the rewrite deletes (spec.md:1061 deletes `S/partitions/log.rs`; spec.md:1162 says there are no commit logs).
- Gate recomputations that pass, among them: rerun at A, B, C and D; 1,000 new rows at C and D; LJ052 (manifest-bound, e = 3, 900 ms).

## What I read

- **Read in full:** plan/README.md, plan/spec.md, plan/signatures-base.md, plan/signatures-store.md, invariants.md.
- **Read in part (targeted greps and reads):**
  - plan/signatures-runtime.md: publish, `PublishTo`, cancel, hit-only, gc, drop, `submit_*`, `DeleteRows`, refresh, plan.rs header.
  - plan/latency-jobs.md: LJ060.
  - plan/coverage.md: LJ060 rows.
  - `python/fieldgraph/__init__.pyi`: the def and class list.
  - `apps/fg/src/lib.rs`: the clap subcommands.
  - `docs/features/`: the file listing.
  - `crates/store/src/disk.rs:565-580` and `crates/store/src/session.rs:218-254`.
  - `~/fieldgraph-handoff/correctness-backlog.md`: the index and the open items.
  - Lance 13.0.0:
    - `src/io/commit.rs`: 259-410, 1670-1700, 1791-1912.
    - `lance-table src/transaction/validate.rs`: 30-70, 120-170, 205-320, 391-416.
    - `lance-table src/transaction/manifest_build.rs`: 320-345.
    - `lance-table src/io/manifest.rs`: 185-205.
    - `lance-table src/io/commit.rs`: 202-213.
    - `src/dataset/refs.rs`: 756-781, 928.
    - `src/dataset/builder.rs`: 295.
- **Not read** (per the brief): other plan/review-*.md files, plan/history.md.
