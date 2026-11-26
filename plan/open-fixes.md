# Open items of the last fix round: decisions (2026-11-25)

To be folded into `plan/spec.md`. Each section gives the decision, the spec text to insert and
where (spec order: overview / protocol / store / coordinator / node / python), and its numbers.
Prices as interfaces.md §9.5: A 0.2 ms, B 20, C 150 everywhere; D = client↔coordinator 150,
NC 150, NS 170, CS 20. Allowed = gate × 1.2 rounded up to a whole round trip (README).

## 1. Cancel (LJ040): correct and bounded, no gate

**Decision.** The owner ruled (README "Rare operations", 2026-11-25) that cancel has no
latency gate; it must be correct and bounded (no hang, no lost or extra rows). So the cancel
design of interfaces.md §5.7 is kept as it is: nodes stop dispatch and send their last publish
(`lease_done`, `now`), the coordinator commits it and the job ends `cancelled`. The "recorded
miss" of §8 Q18, §9.4 row LJ040, req §6g row LJ040 and coverage.md row LJ040 is no longer a
miss: those rows become "no gate (README Rare operations); bounded as below". No request
changes.

A read of §5.6-§5.7 for correctness found three holes, closed by the rules below:

1. **A wait on a fenced node can hang settle.** §5.7 step 5 fences only the nodes that miss
   the 30 s deadline. A part of a live node that waits on a part of a fenced generation
   (`FragmentRef::Job` Append, `DependsOn::{Rows, Cells, Call, BlobPack}`) is never met:
   §5.2 step 5 says no part waits forever only because a fence re-leases the whole job, and a
   cancelled job is not re-leased. `settle` would wait forever.
2. **Node loss during a cancel** would run §5.6's whole re-lease of a cancelled job.
   `docs/features/workers.md:442-443` says such a job "ends `cancelled` at once" and "a job
   leased again after a node or coordinator restart ends `cancelled` instead of running".
3. **Rebalance and hand-off** (§5.8) can send a new `Lease` (or `Shrink`) to a cancelled job.

**Spec text (coordinator, replaces interfaces.md §5.7):**

> ### Cancel
>
> 1. `cancel` appends `Cancelled{job}` to `jobs.json` and fsyncs it before it replies
>    (R4-N11), so a cancel survives any crash and wins over a later `succeeded`. A `cancel`
>    of a job that already ended changes nothing and replies at once; its status stays.
>    No catalog status is added: `wait`, `status`, `fg.jobs` and `fg wait` show `running`
>    until the job ends `cancelled` (K-K6, UC073).
> 2. From the `Cancelled` line on, the job is never leased again: no re-lease (§5.6), no
>    rebalance `Shrink` or new `Lease` (§5.8 "Rebalance"), no hand-off (§5.8 "Hand-off"), no
>    adoption of a rejoining node's report (§5.6 "Node rejoin" step 2 sends `Cancel`).
> 3. A job that no node holds (queued, or all its nodes lost) ends `cancelled` at once
>    (UC025, UC033, UC039). A `cancel` of a job with no `JobEntry` (the `jobs.json` line was
>    lost, §5.6 restart step 2) whose catalog status is not final writes the job `cancelled`
>    in the catalog, fences its nodes, and replies; a later `wait` answers `cancelled`, not
>    "unknown job" (correctness-backlog.md row 23, `test_cancel_ends_a_job_the_coordinator_state_lost`;
>    this narrows §5.6 restart step 2, which answers "unknown job" only for a job nobody
>    cancelled).
> 4. `Cancel` goes on each node's control stream, header only, after the job's `Lease`
>    (ordered stream, §2.1).
> 5. Each node stops dispatch, kills the job's processes (`docs/features/workers.md:430-440`),
>    writes the cells it has and sends its last publish with `lease_done` and `now` set. Its
>    parts are taken like any others (§5.2, §5.3 trigger (b)).
> 6. **Fence of a node that does not end.** A lease whose `lease_done` has not arrived 30 s
>    after the `Cancel` was sent (RF-K3), or whose node is lost (§5.6 table; the lease is not
>    re-leased, rule 2), is fenced: its generation is refused at receipt and at take, and its
>    queued parts are dropped with a None ack (§5.3 step 1).
> 7. **No wait on a fenced lease.** When a lease of a cancelled job is fenced, and again after
>    every commit of the job while any lease is fenced, the coordinator drops every waiting
>    part of the job whose unmet wait names a part of a fenced generation: a FIFO predecessor
>    of that generation, a `FragmentRef::Job{g, ..}` or `DependsOn::Cells` with a fenced g, a
>    `DependsOn::Rows{producer, pos}` above the committed prefix of a fenced producer, a
>    `DependsOn::Call` of a call of a fenced lease, a `DependsOn::BlobPack` whose pack part
>    belongs to a fenced generation and is not committed. Then, repeated until nothing
>    changes, every part that waits on a dropped part, and every later seq of the same
>    (generation, table) queue. Each is acked None. A publish's `calls`, `covered` and
>    `ranges` apply only when all its parts commit; a publish with a dropped part applies
>    none of them. Its rows are not committed; the next run computes them (s4 §4.5).
>    The coordinator records, per (generation, table), the first dropped seq. Parts that
>    arrive later are checked at receipt (§5.2 step 2 and step 5), not only at the next scan:
>    a part whose seq is at or above its queue's first dropped seq, or whose wait names a
>    part of a fenced generation or a dropped part (the tests above), is acked None at once.
>    So no part can wait behind a seq that will never be taken, and no late part waits for a
>    commit that would re-run the scan.
>    The inline data files the coordinator already PUT for dropped parts leave
>    `Publisher::live_files` and are deleted by gc's "named by no version" rule (§9.7 row
>    "files PUT and never published"). `fg.errors`, `fg.calls` and `fg.logs` rows of dropped
>    parts are lost with their rows; this keeps invariant 39 (records in Lance before the
>    end), because their rows are not in Lance either, and the next run computes them.
> 8. The coordinator runs §5.5 with status `cancelled` once every lease has sent `lease_done`
>    or is fenced, and `settle(job)` holds no part. The next run computes only the rest.
>
> **Bound.** The job ends within 30 s (rule 6) plus the cycles of its last parts: at most one
> cycle in flight per table and one more for the parts taken after it, each 2 CS steps plus
> slow start after idle (≤ +4 for a 256 KiB data file, ≤ +4 for a manifest ≤ 448,880 B,
> §9.3). Path when every node answers (§8 Q18, unchanged): warm A 0.8 ms / B 80 / C 600 /
> D 340; after idle A 2.0-2.4 ms / B 200-240 / C 1,500-1,800 / D 460-500. No gate (README
> "Rare operations").
>
> Tests: kept `test_cancel`, `test_cancel_takes_effect_while_failed_rows_wait_for_their_retries`
> (`tests/test_jobs.py:654`, < 3 s), `test_cancel_stops_a_jobs_processes_for_good`,
> `test_a_cancelled_job_never_runs_again_when_its_node_comes_back`,
> `test_cancel_ends_a_job_the_coordinator_state_lost`; new
> `test_cancel_with_a_silent_node_ends_after_the_deadline_and_drops_parts_waiting_on_it`
> (node 2's Append is never published; node 1's op file on it is dropped, the job ends
> `cancelled` within 30 s + 2 cycles, no row of node 2 is committed),
> `test_a_node_lost_during_cancel_does_not_re_lease_the_job`.

**Requests.** Unchanged against req §6c row "Cancel": 1 cancel, n `Cancel`, n last
publishes, X × 2 store requests (data, manifest), T_out tags. Rule 7 adds no request.

**Where else.** Overview: the gate list drops LJ040 ("no gate, bounded"). §8 Q18: keep the
pricing, drop "recorded miss" and "limit with no fix". §9.4: the LJ040 row's verdict becomes
"no gate (README Rare operations)". Invariants: 38 (cancel durable, rule 1), 39 (records in
Lance before the end: rule 8 waits for `settle`), 34 (exactly once: a fenced part never
commits, rule 6), 35 (nothing hangs: rules 6-7).

## 2. External snapshots: `FragKey::Path` is deleted (UD072, LJ009)

**Decision.** No lease field carries external file paths because none is needed. An external
table (Iceberg, Delta, Parquet) is named only in SQL: in a view or `p.sql`
(`docs/features/sql.md:154-174`). No op reads one directly; an op reads the view's output.
So coverage never keys an external file:

- A **stored view** over an external table must name its snapshot (`FOR VERSION AS OF <n>`,
  sql.md:173-174; else `PlanError::ExternalUnversioned`). The snapshot is in the view's SQL,
  so in its key, and in `Inputs.versions` and `fg.jobs.inputs` (today
  `crates/coordinator/src/coordinator.rs:913-917`). A changed snapshot is a changed key: the
  view runs again in full, as every set-based view does (design.md §10 "set-based SQL
  recomputes in full"; today `crates/node/src/execution/stages/view.rs:362` keeps external
  reads out of the row-local reference shape). Its output is a Lance table, and the ops
  below it get coverage per Lance fragment of that table, as for any input.
- An **unpinned** external read is allowed only in a `store=False` view or `p.sql`
  (design.md:694-697). A `store=False` view is computed in every job that runs it; the
  per-row cells below it still hit by key (design.md:1002-1009 rule 1). Nothing is recorded
  in `fg.jobs.inputs` for it (today `coordinator.rs:921`, `None => {}`).

**Why no lease field.** Checked: the only entry for external tables is SQL
(`__init__.pyi:151-152` under `p.view`; `docs/features/graph.md:70` "an external snapshot a
view reads"; sql.md:154-174); no `p.table`, source or op form exists. Today's code keys no
external file either: the coordinator only reads the snapshot from the SQL
(`coordinator.rs:98-117`, `:913-930`), and an unpinned external view gets a fresh identity
each run (`C/streaming.rs:68-69`). A new snapshot is a new view key, so the view recomputes in
full, as today. This overrides UD072's "Expected" line ("coverage keys data file paths as
fragments", rd rule 9) under "Which file wins": per-file incremental reads of external
tables are no docs promise, and no gate case needs them, so dropping that line is
non-blocking (README review rules).

So redesign-requests P9 ("tags ∥ snapshot check" on a rerun with an unpinned external input)
has no case: a pinned view needs no check (its key holds the snapshot), and an unpinned one is
not stored, so its rerun is a run that reads the external table, not a "nothing new" rerun.
LJ009 is restated below.

**Spec text.**

*Store, `coverage.rs` (replaces interfaces.md §2.3 `FragKey` and `Coverage::uncovered`):*

> `Coverage` keys fragments by Lance fragment id only. `uncovered(&self, table, consumer,
> base, version) -> Vec<u64>`, matching `LeaseSpec.coverage: BTreeMap<String, Vec<u64>>` and
> `Uncovered.fragments`. There is no external file key: external tables are read only by SQL
> views and `p.sql` (sql.md "External tables"), whose outputs are Lance tables.

*Coordinator, planning (extends interfaces.md §2.5 `ProjectHost::plan` and §2.4 `checks.rs`):*

> For each view SQL, `external_reads(sql)` (kept, `C/coordinator.rs:98`) lists the external
> tables with their `FOR VERSION AS OF` snapshot. A pinned one goes into `Inputs.versions`
> under its SQL name (`iceberg.db.events`, `parquet."/d"`) and into `jobs.inputs` as
> `{node, table, version}`. An unpinned one in a stored view fails planning with
> `ExternalUnversioned{table, snapshot}`, whose text names the current snapshot when the
> coordinator can resolve it ("its current snapshot is <s>; add FOR VERSION AS OF <s> or make
> the view store=False", kept from `coordinator.rs:918-930`) and "add FOR VERSION AS OF
> <snapshot>" when it cannot (the coordinator may not reach the external store: that one
> resolve is 1 metadata request, on the refusal path only). The coordinator makes no external
> request on any other path.

*Node, `ViewOp` (extends interfaces.md §2.6):*

> The view's `SqlEngine` registers each external table with `sql/external.rs::register(ctx,
> name, table, snapshot)` (kept, `S/sql/external/mod.rs:149-160`) at the snapshot its SQL
> names, else at the current one. The node reads the metadata and the data files itself
> through the external module's own object store client (`store_for`, kept,
> `S/sql/external/mod.rs:96-117`) with the usual credentials (`AWS_*`, `GOOGLE_*`, from
> `LeaseSpec.credentials` on a cluster node). Delete files, deletion vectors, partitioned
> Delta tables and Delta column mapping fail while the snapshot's metadata is resolved, so
> before any row is read or published, with today's texts ("iceberg.<name>: tables with
> delete files are not supported", `iceberg.rs:146`, `:162`; "delta: deletion vectors are not
> supported", `delta.rs:37`, `:90`; "delta: partitioned tables are not supported", `:56`);
> the stage fails and the job ends `failed` with that text. `PlanError::ExternalDeletes`
> is deleted: the coordinator never reads external metadata, so it cannot raise it at
> planning. A Parquet id that no longer matches fails naming the current id (sql.md:169-170).

*Delete:* `FragKey` (interfaces.md §2.3), `PlanError::ExternalDeletes` (§2.4), redesign-requests P9 and the P9 rows of req §3b,
§4 row 2b, §6c and §6d B. The coverage.md "§2.4 `coverage.rs`" item "Fragment key = Lance id
or external file path" goes.

**Numbers.**

| Case | Steps | A / B / C / D |
|---|---|---|
| Rerun of a pinned external view, nothing new (UD072 rerun) | submit ½, tags 1 CS, `JobDone` ½ (rerun path, §5.5 step 5; no external request) | 0.4 ms / 40 / 300 / 170; allowed 0.8 / 80 / 600 / 280 (rerun gate 0.53 / 53 / 400 / 227): pass |
| First run of a pinned view (UD072) | boot path (§9.5 case 1) with the input read replaced by the external metadata read: Iceberg 3 NS steps (metadata JSON, manifest list, manifest), Delta 2 (`_delta_log` LIST, JSON), Parquet 1 (LIST), then the data GETs | Iceberg adds 2 NS steps over the boot path's one input read: C +300, D +340; it is a first read of external data, not a gate case (no gate in s4 §7 or redesign §4 for it) |
| Unpinned `store=False` view, rerun (LJ009 restated) | a run: submit ½, lease ½, metadata 1-3 NS, data GETs, view, probes of the cells below (hits), records cycle ∥ tags 1 CS, `JobDone` ½ | not a "rerun, nothing new" case: the view is not stored, so it reads its input each run (design.md:694-697). No gate; a 100k-file Parquet directory lists 100 pages (≈ 15 s at C), which is the cost the user chose by not pinning |
| Stored view, unpinned | submit ½, (1 metadata request when resolvable), error ½ | C 150-300: a refusal (UD073) |

Requests: the rerun of a pinned view goes from 6 (req §6c row "Rerun, external input": 2 +
1 snapshot check + 3 tags) to 5 (no snapshot check); down.

Tests (kept): `tests/test_sql.py::test_parquet_snapshots`, `::test_delta_versions`,
`::test_iceberg_snapshots`, `::test_external_tables_in_an_object_store`,
`::test_lookup_against_an_external_snapshot_streams`,
`::test_unversioned_external_reads_need_store_false`. New:
`test_rerun_of_a_pinned_external_view_makes_no_external_request` (a store log shows no
request to the external location on the rerun).


## 3. Known bugs and invariants left partly or missing (coverage.md §1.8, §1.9)

Each row closes one row of coverage.md §1.8 or §1.9. Columns: the bug and its source; today's
code (verified by grep/sed; "none" = no fix found); the decision: a rule with the spec text to
insert and where, or "non-blocking" with the README reason (blocking = data loss or broken
invariant, gate miss, dropped feature, or a decision a coder would have to invent). Spec places
use the spec order (overview / protocol / store / coordinator / node / python) and name the
interfaces.md section each one extends. Sources: ND = plan/notes-digest.md, CB =
~/fieldgraph-handoff/correctness-backlog.md, RF = plan/risks-fieldgraph.md, FRI =
~/fieldgraph-handoff/fast-rewrite-invariants.md, RD = redesign.md. Cancel-related rows cite
open-fixes §1 rules 6-7 (fence at 30 s or node loss; parts waiting on fenced generations
dropped), not only §5.7 step 5.

No rule below adds a request on any gate path. Two add requests off the path, named in 3.1
rows 4i.7 and FRI 25.

### 3.1 Bugs (coverage.md §1.8): 16 missing and 17 partly

**C8: int overflow found late** (ND:445, CB:15; RF:950). Today: `unfit` per batch
(`python/fieldgraph/tables/codec.py:109-123`, `:150`, `:427`); literal rows already fail at
`p.table` (CB:15). Rule (python, extends §9.7 row C8 and §9.1 "Python"):
> `declare` (and the first `Lease`'s `OutputHead`) types an op column from its return annotation before any row (4c.6 rule): `-> int` is Int64, `-> float` is Float64. Edits (`p.table(rows)`, `append`, `update`) run `unfit` over all their rows in the client before the request leaves, so no row is written. A computed value is checked when it is computed: the codec raises `ValueError("<table>.<column>: <op> returned <value> for row <_id>, which <beyond int64 | is beyond 2^53 next to floats>")` for that row only; the row fails as a failed row (`fg.errors`, job `partial`), its batch's other rows commit. An unannotated column takes its type from the first batch and the same check applies from then on.
This is "at the first batch" for everything knowable before compute; a later computed value cannot be known earlier, so no rule can do more. Test: kept `tests/test_tables.py::test_ints_that_do_not_fit_their_column_are_clear_errors`; new `test_an_int_op_returning_a_huge_int_fails_that_row_only`.

**4a by= docs** (ND:448, CB:18). Today: fixed in `docs/design.md:199-201` ("per-key state is keyed by `k`"), c61391e. Non-blocking: docs already say it; "Phase A: open" in CB:18 is the old plan phase. Close: no spec text.

**4a deferred: diffs past 262,144 rows** (ND:449, CB:20; DES:1264-1271). Today: `DIFF_ROWS = 1 << 18` (`crates/store/src/tables/diff.rs:45`), used at `crates/node/src/execution/stages/view.rs:996`, `:1262`, `:1443`. Rule (store, extends §2.3 `changed_ids`):
> `changed_ids(old, new)` reads only fragments whose entry differs between the two manifests, holds at most `DIFF_ROWS` = 262,144 (`_id`, row hash) pairs per version at once, in at most 4 passes; past that it returns `Changes::TooMany`, and the caller recomputes the view or re-reads the followed table, as DES:1264-1271 states. Memory ≤ 2 × 262,144 × 40 B ≈ 21 MB per diff.
The bound is the documented behaviour; correctness never depends on it. Non-blocking beyond the stated bound.

**4b docs: `fg worker --connect`** (ND:459, CB:30). Today: fixed: grep finds no `worker --connect` in `AGENTS.md`, `CLAUDE.md` or `docs/`; `docs/features/auth.md:19` says `fg worker start --connect fg://`. Close.

**4c.7: flaky WorkerDied** (ND:469, CB:68-70). Today: test `tests/test_streaming.py:1909` passed twice 2026-11-08. Non-blocking: no rule or decision is missing; a flake shows only in runs. Step 8.7 runs `test_a_slow_first_row_holds_back_delivery_but_not_memory` 20 times under `-n 4`; a failure is a bug to fix then (README review rules).

**4c.9: dedup resume `VersionGone`** (ND:471, CB:97; RF:945). Today: `Tables::at` maps every load failure except `DatasetNotFound` to `VersionGone` (`crates/store/src/tables/handle/versions.rs:265-285`); gc tags cursor versions only of calls not `running` (`crates/store/src/cache/gc.rs:243-252`). Rules (store §2.3 `collect`; coordinator §5.6 step 3):
> 1. A resumed call reads its inputs at the versions its `CallPlan.resume` cursor names; `gc::collect` spares every version named by the cursor of any call whose record is `running` or whose job is running, besides tagged and pinned versions.
> 2. `Tables::at` returns `VersionGone` only for a version absent from the table's version list; any other load error keeps its own error (`Error::Storage` with Lance's text).
Rule 1 closes the "continuous job past retention" half (RF:945). The test's own cause needs a run: kept `tests/test_workers.py:1562` `test_continuous_dedup_resumes_from_its_last_yield_after_a_node_kill` runs at step 8.7; with rule 2 a failure names the real error. Non-blocking for the rest.

**4c.13: `p.diagram` step status** (ND:476, CB:152-154). Today: none (`crates/graph/src/diagram.rs:754` `describe` has `current` only). Rule (coordinator §2.4 `describe`; python §6.2 `p.diagram`):
> Each step box of `Described` gets `status: "current" | "data behind" | "code behind"`. `code behind`: `checks::check` would report it in `PlanError::Stale` (its definition, or an incomplete job's other code, differs). `data behind`: its code is current and `Coverage::uncovered` for it is non-empty on any input. `current`: neither. The coordinator computes it from memory (coverage, recorded codes) in the `describe` call; 0 store requests. The UI and `p.diagram` show the word.
Test: new `test_diagram_marks_steps_current_data_behind_and_code_behind`.

**4d.a: compaction test passed once** (ND:486, CB:311). Today: `tests/test_tables.py:986`. Non-blocking: §4.2 "Compaction" states the rule; only runs show stability. Step 8.7 runs `test_a_job_committing_often_keeps_its_table_compacted` 20 times; the test is named in §9.7 (add row: "kept, run 20× at 8.7").

**4d.b: edit lock held by a node that stops reading** (ND:486, CB:311-322; RF:964). Today: `commit_edit` holds `edit_order` through `announce`, which awaits `send_message` with no timeout (`crates/coordinator/src/host.rs:1083-1106`, `crates/coordinator/src/server/calls.rs:671-673`). Rules (protocol §2.1 links table `NodeControl`; coordinator §5.3 step 6, §5.6):
> 1. A commit (edit or cycle) never waits for a notice: `Committed` is queued on each node's node-control `Pipe` after the commit and the next edit or cycle starts at once.
> 2. The node-control window is `Bytes{floor: CONTROL_FLOOR, cap: 64 MiB}` per node (not `MAX`). When a node's unacked node-control bytes reach 64 MiB, the coordinator stops queueing full notices to it and queues one header-only `Committed` per table instead (the newest version only, replacing older queued ones); a reader that sees a gap asks `head` (§3.3), as for any notice it missed.
> 3. A node whose node-control stream has not acked for `DEAD_PEER` + `FG_REJOIN_GRACE_MS` while it holds a lease is lost (§5.6 table "node lost"), even if it still sends `Progress`.
Memory per node ≤ 64 MiB + one header per table. Test: new `test_a_node_that_stops_reading_holds_no_edit_and_is_declared_lost`.

**4f-A: blocklist `_parent NOT IN` recomputes O(table); no query counter** (ND:495; redesign-step2.md:198-201, :277-278). Today: `Arm::keyed` covers `_id` joins and `_id [NOT] IN (SELECT _id FROM r)` (`crates/store/src/sql/classify.rs:470-510`); not `_parent`. Rules (store §2.3 `sql/classify.rs`; node §2.6 `execution/view.rs`; python §2.7):
> 1. `keyed_relations` also keys an arm on `r` when the driving table `d` is filtered by `d._parent [NOT] IN (SELECT _id FROM r)`; the arm records the key column (`_id` or `_parent`). An edit of `r` with changed ids X re-runs the arm only over `d`'s rows with `<key column> IN X` (Lance scan with that filter: reads the `_parent` column with page pruning, never the arm's other columns), then deletes and appends the view rows of those rows.
> 2. `SqlEngine` counts the queries it runs per process (`queries: AtomicU64`); `_native.Runtime._sql_queries() -> int` returns it, for tests only (not in `__init__.pyi`).
Test (redesign-step2.md:198-201): new `test_blocking_two_parents_deletes_only_their_segments_and_runs_two_view_queries`. Rule 1 still reads one column over the table; a `_parent` index is not added (no gate case; memory `simple-code-is-fast`). Non-blocking beyond that: results are correct either way.

**4f-B: ops reading `__file__` or module-named strings re-key** (ND:496; RS0 B). Today: none; op keys hash the code and default-arg labels. Rule (python §2.7 `cache/keys.py` `op_key`):
> Before hashing, `op_key` replaces in the op's code constants and default values every string equal to the op module's `__file__`, its directory, or the project root (`project_root`, `workers/bundle.py`) by the placeholders `<file>`, `<dir>`, `<root>`, and a module's `__name__` by `<module>`. Nothing else is rewritten.
So a moved checkout keeps its keys; a changed literal path elsewhere still re-keys (design validity rule 1). Test: new `test_an_op_reading_its_own_file_path_keeps_its_key_after_the_project_moves`.

**4f-E: envs at lease; GPU fractions per node; GPU kept to job end; reservations block planning** (ND:499; RF:910-914; RD rule 7, rule 11). Today: `lease` → `ensure_workers` → `resolve_env` for every placed worker (`crates/node/src/node/coordinator.rs:349-369`, `crates/node/src/node/processes.rs:103-111`); per-node sum (`crates/coordinator/src/server/placement.rs:40`, `:94-105`); release only at job end (`crates/node/src/node/processes.rs:479-500`). Rules (protocol §2.2 `LeaseSpec`, `Hello`; coordinator §2.5 `plan_placement`; node §2.6 `processes.rs`):
> 1. **Envs and workers start on misses.** `Placement` gets `start: bool`: true when the worker serves an op whose consumer has a non-empty `LeaseSpec.coverage` entry on this lease (uncovered fragments) or whose input comes by edge. The node starts (env build, process spawn) only `start` workers at lease arrival, ∥ the input read (LJ003 unchanged); a worker with `start = false` is started at the first probe miss of its op. A fully covered op starts nothing.
> 2. **GPU per device.** `Hello.resources` reports each GPU as `{index, memory_total, memory_free}`. `plan_placement` packs per device: `gpu = k ≥ 1` takes k whole free devices; a fraction f takes a device whose unreserved memory ≥ f × memory_total, first fit; `Placement.devices: Vec<u32>` names them and the node sets `CUDA_VISIBLE_DEVICES` from it. No fit: the job waits queued with `fg.jobs` reason "gpu: needs <f> of a device, every GPU of the fleet is held" (today's text, `processes.rs:393`).
> 3. **Release at end of input.** A worker process is released when every op it serves, in every job, has sent `FragmentEnd`/end on its input and has no open call (RD rule 7); its GPU reservation ends then, not at job end. Actors, follow jobs, loops and hand-started workers keep their processes.
> 4. **Reservations never block planning.** Planning checks only that some node could ever fit each worker (`WorkerTooBig`); placement against current reservations happens at lease time, and a job that does not fit waits in the queue (UC072 order).
Tests: kept `tests/test_workers.py` GPU placement tests; new `test_a_fully_cached_op_builds_no_env`, `test_three_point_six_gpu_workers_on_two_gpus_place_two_and_queue_one`, `test_a_worker_is_released_when_its_input_ends`.

**4f-F: poisoned lock, orphaned processes** (ND:500; RF:916-918). Today: `std::sync::Mutex` `.lock().unwrap()` throughout `crates/node`; `kill_on_drop` only (`crates/node/src/node/processes.rs:548`); a worker exits at socket EOF (`python/fieldgraph/workers/process.py:350-355`). ENOSPC and link drop are already covered. Rules (node §2.6; overview "Locks"):
> 1. All Rust locks are `parking_lot::Mutex`/`RwLock` (already in `Cargo.lock`), which do not poison; no lock is held across `.await` (tokio locks where a guard must cross one). A panic in a task is caught at the task boundary (`caught()`) and fails that lease with the panic text.
> 2. Every worker process starts in its own process group with `PR_SET_PDEATHSIG = SIGKILL` (set in `pre_exec`); the node writes `<run_dir>/pids` (pid, start time) and, at start, kills every recorded group whose pid still has that start time, then truncates the file.
Tests: new `test_a_killed_node_leaves_no_worker_process`, `test_a_panicking_stage_fails_its_job_and_the_next_job_runs`.

**4f-H: labels and cert from the token** (ND:502; RF:919). Today: fixed: a node token needs `--hosts` (`apps/fg/src/lib.rs:956-957`, "a node token needs --hosts H"); the cert is bound at join (`crates/coordinator/src/server/nodes.rs:106-108`); `docs/features/auth.md:19-20`. Old tokens are reimported data (README "Old data"). Rule (coordinator §7.2 `S/auth/registry.rs`): "a node's labels always come from its token's hosts; the join message's labels are ignored." Close.

**4f-I: error needs a second query; `information_schema`; "batching queue stopped"; `fg.calls` lags** (ND:503; RF:920-922; redesign-step0.md:74). Today: `with_information_schema(false)` (`crates/store/src/sql/engine.rs:338`); bare "batching queue stopped" (`crates/node/src/batching.rs:111-113`); `fg.calls` lag is closed by `calls_recent` and records in every publish (§4.6). Rules:
> 1. (protocol §2.2 `Publish`) `Publish.first_errors: Vec<FirstError{op: String, error_type: String, message: String /* ≤ 1 KB */}>`: the first `RowError` per op this lease has not yet reported. The coordinator keeps the first per (job, op) in memory and puts them in `JobOutcome::Partial(String)` / `Failed(String)`: `"<op>: <n> rows failed; first: <error_type>: <message>"`, one line per op. `wait()` prints it to stderr beside the counts. 0 requests.
> 2. (store §2.3 `SqlEngine`) `with_information_schema(true)`, with the project's tables registered under their names, so `SELECT table_name FROM information_schema.tables` lists them.
> 3. (node §7.1 `batching.rs`) the queue task's exit error is stored in a `OnceLock<Error>` and returned by every later submit as `Error::Worker("batching queue stopped: <its error>")`.
Tests: `tests/test_redesign_repro.py:96` `test_a_failed_row_shows_its_message_without_a_second_query`, `:120` `test_information_schema_lists_tables` (xfail removed); new `test_a_stopped_batching_queue_says_why`.

**O8: trace predates two commits** (ND:509; RR §5). Non-blocking: a measurement, not a design. Step 8.7 retakes the speech trace on the rewrite (`benches/redesign_baseline.py speech 1 150`) before the gate runs.

**C-EXEC-006: Postgres catalog races** (ND:513; acc/B.md:162). Today: rewrite rules exist (one `CatalogTx` per commit, reads wait for transactions in flight, §4.7; nodes open no catalog). Non-blocking: the race needs a run. Step 8.7: new `test_postgres_catalog_keeps_every_row_of_5000_concurrent_appends` (`FG_CATALOG=postgres://…`, 5,000 rows from 4 nodes, count = 5,000, connections ≤ 4 × nodes).

**C-SCALE-014/015, C-PERF-006: coordinator memory, 50-machine projection, CPU per commit** (ND:514-517). Rule exists (§5.1 "Bounded by": no per-row state). Non-blocking (needs runs). Add to step 8.7: coordinator RSS at 1M rows ≤ 200 MB; CPU per commit flat over 16,000 commits (no growth per earlier commit: `Head.dataset` reused, no list or map that grows per version except `table_versions` in the catalog); the sim at 50 nodes.

**C-QUAL-031: whole-result `_id` sets** (ND:518; RF:923). Today: `crates/store/src/tables/diff.rs:112-113` (HashMap of every `_id`); `view.rs:99` `Fresh.ids`; `drop_unwritten` `view.rs:2033-2056`. Rules (store §2.3 `changed_ids`; node §2.6 `execution/view.rs`):
> 1. Diffs are bounded by `DIFF_ROWS` (row 4a deferred above).
> 2. A recomputed set-based view replaces its rows per fragment: the view stage writes the new result as new fragments and its last part deletes the old fragments by `DeleteRows::Job` (the view's earlier job) or by fragment, never by an in-memory `_id` set. Orphan and gone-row deletes stream (row 4i.2).
> 3. No stage holds a set of `_id`s that grows with table size; the in-job `_id` index of a running view holds rows of the job only (s4 §3.3).
Test: new `test_recomputing_a_1m_row_view_keeps_memory_flat` (step 8.7, RSS bound 2 × batch).

**C-DOC-002, C-CLI-005** (ND:519-520; RF §8b). C-DOC-002: "GPU-pinned" is gone from `docs/architecture.md` (RF §8b); the QUAL-031 limit no longer exists after the rule above, so nothing to document. C-CLI-005 (sim tests skipped by default): owner choice; non-blocking (no feature, no invariant). Rule: the swap keeps them skipped unless `FG_SIM=1`, as today.

**C-SYS-013: `gpu_seconds` = 0** (ND:521; RF:924). Today: `gpu_seconds: 0.0` at `crates/node/src/execution/stages/actor.rs:624`, `source.rs:314`, `expand.rs:456`, `table/compute.rs:267`, `loop_rows.rs:397`, `stream/call.rs:161`, `:227`. Rule (node §2.6 `RowsResponse`; python `workers/worker.py`):
> A worker with `gpu=` measures each call's GPU time as `torch.cuda.Event` elapsed time when torch is loaded and CUDA initialised, else wall time × (device utilisation from NVML `nvmlDeviceGetUtilizationRates` sampled at call start and end, mean), else wall time; it returns it as `RowsResponse.gpu_seconds` (and per stream chunk). A worker without `gpu=` returns 0. The node writes it to `fg.calls.gpu_seconds`.
Test: new `test_a_gpu_call_reports_gpu_seconds` (GPU host, step 8.7; skipped without CUDA).

**C-ACT-057/063: hardware evidence** (ND:521). Non-blocking: hardware runs, no design gap. Step 8.7 on a rented 5090 (memory `gpu-rental-criteria`): GPU memory freed after `t.stop()`; LAN RTT measured.

**4g.N1–N17: never-rechecked list** (ND:523-539). Each is "unverified: settle by the named test". N5 covered. Rule per item (part named in ND; new test each, written at step 8 against the rewrite):
| ND line | Rule in the rewrite | New test |
|---|---|---|
| `p.run(t)` for `t` from `run.of(dict)` runs nothing | a yields table of `run.of` as a target lists its producing call (run rule 1: a table target runs what writes it) | `test_running_a_yields_table_runs_its_call` |
| DDP `count=8` over 3 rows: rank 0 no rows | DDP dealing gives rows round-robin by `_pos` from rank 0; ranks with no row still start and get the end marker; rank 0 always writes checkpoints | `test_ddp_with_more_ranks_than_rows_gives_rank_zero_a_row` |
| recompute of 200k int64 adds 33-51 MB cache index; gc keeps old cache data | op-cache index deltas merge by `merge(k)` (§2.3 `OpCache::index_delta`); gc deletes cache files no cache version names past `FG_RETENTION` (§9.7 "files PUT and never published" rule applies to `cache/`) | `test_recomputing_an_op_twice_keeps_its_cache_size` |
| `p.run(metrics)` with a `store=False` trainer reruns the trainer | an unstored producer is keyed by its inputs (design validity rule 1); a hit on every stored output of `metrics` plans no work, so the trainer does not run | `test_a_cached_reader_of_an_unstored_trainer_runs_nothing` |
| `fg diagram` spun 28 CPU-minutes | text layout gone (GIT 2f25942d); `describe` is O(nodes + edges) | `test_diagram_of_a_500_node_graph_takes_under_a_second` |
| retries=0 N→1 gate left 65 `fg.errors` rows | one `fg.errors` row per failed row with `attempts` (CB:58); an N→1 call that fails writes one row for the call (`_id` = call id), not one per input row | `test_a_failing_n_to_1_call_writes_one_error_row` |
| committed Value read by an unlisted call missing from `fg.jobs.inputs` | `jobs.inputs` records every `LeaseSpec.values` entry as `{"value": <call>, "blob": <hash>}` | `test_a_value_read_by_an_unlisted_call_is_in_job_inputs` |
| untracked-only git change gives `git_dirty_hash` NULL | the bundle's dirty hash covers untracked files that the bundle includes | `test_an_untracked_file_sets_git_dirty_hash` |
| LC run gave y=NULL for a secret-using op | secrets reach workers only through `LeaseSpec.secrets` (sealed to the node); a missing secret fails the row with "secret <name> not granted" | `test_a_cluster_op_reads_its_secret` |
| spurious `{type: dict}` in every `extra` map | `codec.py` writes `extra` only for keys the value has | `test_extra_map_holds_only_given_keys` |
| DDP trainer `rows_in=0` with 3 rows | `fg.calls.rows_in` counts rows dealt to all ranks of the group, summed at the group's end record | `test_ddp_call_counts_its_rows_in` |
| `fg.calls.op_key` omits count | one function `op_key` gives the key for `fg.ops` and `fg.calls` (RF:956: per-row rows used the plain key) | `test_fg_calls_op_key_equals_fg_ops_key` |
| test-mode DDP all_reduce hangs | test mode starts DDP ranks as separate processes (as on a node), never threads | `test_ddp_all_reduce_in_test_mode_ends` |
| LC first_row from another cwd: "unknown node n5" | node ids come from the graph spec, never from paths relative to cwd; the client sends `project_root`-relative code refs | `test_a_run_from_another_directory_finds_its_nodes` |
| a failing column emptied a sibling 1→N table | a failed row of one op writes NULL in its cell only; other ops' outputs of the row commit (failed-row rule, RF row "Failed-row representation") | `test_a_failing_column_keeps_a_sibling_one_to_n_table` |
| `__fg_table` NULL next to a graph using the op | `_named_twin` (W1) gives the twin the table of its column | `test_an_op_beside_its_graph_records_its_table` |
| literal and appended rows `_job` NULL | by design (DES:336-337, RF:958): `_job` NULL = written outside a job; documented | – (kept) |
Non-blocking: each is a rule above; the tests settle whether each was a bug.

**4h `->>`: JSON operators** (ND:546; RF:930). Today: none (no JSON function in `crates/store/src/sql/*.rs`). Rule (store §2.3 `SqlEngine`): register the `datafusion-functions-json` crate's functions and operator rewrite (`json_get_str`, `json_get`, `->`, `->>`) in every `SessionContext` the engine builds. Test: new `test_json_operators_read_a_string_column` (`SELECT '{"a":1}'->>'a'` = `'1'`). Adds one crate (unverified: the crate version that matches DataFusion in `Cargo.toml:40`; settle at step 8).

**4h F3, F5: run order on a fresh store; CTE names drawn as tables** (ND:549). Rules: F3 (coordinator §2.4 `checks`): a view's SQL is checked against the schemas the job will produce (`ViewSql`, §9.7 "view checks at planning"), so a fresh store runs every listed step in graph order whatever the script order. F5 (§2.4 `describe`): CTE names and subquery aliases are not table nodes; `describe` takes table reads from `classify`'s relation list, which excludes CTE names. Tests: new `test_ultradata_steps_run_on_a_fresh_store_in_any_order`, `test_diagram_does_not_draw_cte_names`.

**4h exp1: view and N→1 after an append** (ND:550). Rule exists: `PlanError::Stale` for "a stored column of a table with rows that no job computed" (§2.4). Close by naming the test: new `test_an_append_then_view_and_n_to_1_never_read_a_null_cell` (expects the planning error or a full compute, never a total over NULL).

**4i.2: unbounded deletes; hash join does not spill** (ND:557; DES:1272-1276). Today: `drop_unwritten` collects every `_id` (RF:923). Rules (node §2.6 `execution/expand.rs`, `of.rs`; store §2.3 `SqlEngine`):
> 1. Gone and orphan rows are found per fragment: for each fragment of the child table touched by the parent's change (`DeleteRows`, upserts), the stage reads `_parent` of that fragment and probes the parent's `__fg_id_idx` (coordinator id check code); orphans go out as `DeleteRows::Pos` in batches of 1,000. Memory: one fragment's `_parent` column.
> 2. `SqlEngine` builds every `SessionContext` with a `FairSpillPool` of the node's SQL budget (`Budget`) and a spill directory under the node's disk budget, so DataFusion's sorts and aggregates spill; a hash join past the budget fails with "query needs more than <budget> of memory for a join; FG_SQL_MEMORY raises it", never an OOM kill (DataFusion's hash join does not spill).
Rule 2 is a named, bounded failure; non-blocking past it (no gate, no data loss).

**4i.3: soft disk bound** (ND:558; DES:1277-1281; FRD:592-612). Today: `evict` after writes (`crates/store/src/disk.rs:164-169`). Rule (store §2.3 `BlockCache`):
> `BlockCache` reserves space before every write (`reserve(bytes)`): it evicts unpinned blocks, least recently used first, until `used + bytes ≤ FG_DISK_CACHE`; pinned bytes (blobs waiting for their commit, the file handed to a reader, class-1 pins) count in `used`. When pins alone fill the budget, the writer waits with reason "disk cache full of pinned data" (`fg.workers.reason`), and the publish buffer pause rule applies (§2.6 `NodePublisher`). So the bound is hard.
Test: new `test_disk_cache_never_exceeds_its_budget_while_blobs_wait`.

**4i.4–6: test-mode RNG; moving a table while written** (ND:559-561; RF §8c). Coverage per consumer is covered. Rules:
> 1. (python `workers/worker.py`, test mode) every call (per-row batch, streaming call) gets its own `random.Random` and `numpy.random.Generator` seeded from its call seed, installed as the thread's module RNG through a `contextvars` context, so two concurrent streaming calls never share a stream.
> 2. (store §2.3 `copy_to`; coordinator §2.5) `copy_to` for a `store=` move runs through the table's commit queue as a `Maintenance` batch; it refuses with `Error::Planning("table <t> is being written by job <j>; cancel it or wait")` while any running lease writes the table, and after the copy every node gets the new root in a `Committed` notice (header with `store`).
Tests: new `test_two_streaming_calls_in_test_mode_draw_independent_numbers`, `test_moving_a_table_while_a_job_writes_it_is_refused`.

**4i.7: cross-project reads not tagged** (ND:562; DES:1784-1785; RF:940). Today: gc keeps versions only from this project's cursors (`crates/store/src/cache/gc.rs:242-252`, `:314-320`). Rule (coordinator §5.5 step 8; store §2.3 `collect`):
> Input tags (after the reply, req §3 N11) are PUT on every input table at its read version, other projects' tables included (`a.clips` read from `b`). `collect` keeps tagged versions as today. A job's input tags go with the job (job drop, retention of `fg.jobs`).
Requests: +1 tag PUT per cross-project input table per job, after the reply (off the path; forced by FRI 40). Test: new `test_gc_of_project_a_keeps_the_version_project_b_read`.

**4i.8: other design §10 limits** (ND:563; RF §8c). Each is either covered elsewhere or kept by design and documented in `docs/design.md` §10, which the swap keeps: loops on one node, one hot `by=` key one process, set-based SQL recomputes, `now()` views not stored, `store=False` columns not stored, actors replay by position, outside readers see compacted versions, `t.of(T)` exact, dynamic code invisible to keys, epoch trainers retrain, local root only on a shared mount (RF §8c "by design"). Rules for the rest: UNION ALL order (§9.7 "4c.18-19"); catalog-backed system tables in continuous jobs: `fg.jobs`, `fg.ops`, `fg.workers` read in a continuous job are re-read on each `Committed` of a catalog commit the coordinator notifies (`Committed{table: "fg.<name>"}` header only) instead of once; rebuilt catalog knows only project-store tables: `recover` (5.6 step 4) walks every store root named in the catalog `stores` table and in `_fieldgraph.json` of each root, not only the project store. Non-blocking for the "by design" items: documented behaviour of the fixed API (README: features fixed).

**4i.11: `definitions()` leaves out writer tables** (ND:566; RF:939, SR:61-62). Today: `crates/store/src/system/definitions.rs:232-238` keeps only the last writer and skips `WriterRows::Table`. Rule (coordinator §2.3 `CatalogView`; store `sql/current.rs`):
> `fg.tables` and `fg.ops WHERE current` come from the coordinator's in-memory definitions (recipes, views, writers, held per project, updated by its own writes); a writers table lists every writer (op and table writers) with its rank. A query over k tables makes no catalog query per table.
Test: new `test_fg_tables_lists_every_writer_of_a_writers_table`.

**4i.12–14: bench problems, never measured, partition tests** (ND:567-569; FDN:197-201). Non-blocking: runs. Step 8.7 names them: the BEN problems of ND §4i (3 vs 1 node, 2 vs 4 machines, split vs one node, all-hit rerun growth, memory growth, manifest growth, fragment conflicts, pack count, blob lookup, read-ahead, `inflight_batches`, `by=` rate, `/etc/hosts` reads) each rerun on the sim; real S3 and 3 real machines once; `tests/test_partitions.py` under `-n 4` ×10 with logs kept. Code causes named by RF §8b are designed out (commit log, stop-and-wait). `inflight_batches` (RF:936; `crates/core/src/config.rs:23`): rule (node §1.2 `config.rs`, §2.6): `Config.inflight_batches` is deleted; the `Pipe<WorkerBatch>` window is `Bytes` sized 2 × the stage's measured rate × dispatch latency, at least 2 batches, so 4 slow batches never stall a stage while others are free (test: new `test_four_slow_batches_do_not_stall_the_other_workers`).

### 3.2 Invariants (coverage.md §1.9): 11 partly

**I18 / Rule 11: envs and workers start only on misses** (ND:71, :113; RD rule 7, 11). Closed by 3.1 row 4f-E rule 1 (`Placement.start`). The `Assign` rule (node §2.6): `Assign` encoding and worker replies are handled on a task of their own, never on the node-control receive loop. Test: `test_a_fully_cached_op_builds_no_env`.

**Rule 6: planning errors** (ND:108; RD:172-175). Today: texts at `crates/coordinator/src/coordinator.rs:574` ("p.worker(..) names unknown op"), `:1559` ("holds the sample of job .. (limit=)"), `crates/graph/src/index.rs:180`. Rule (coordinator §2.4 `PlanError`, add variants):
> `UnknownOp { worker: String, op: String }` → "p.worker(<worker>) names unknown op <op>"; the `limit=` sample and "rows no job computed" stay `Stale` with `StaleStep.what` = "holds the sample of job <j> (limit=)" / "has rows no job computed"; `Diamond { node: String, through: String }` → "<node> reads <through> twice through unlisted per-row steps; list <through>" (today `ReadTwice` is a table read twice by one node, kept).
Test: kept planning tests in `tests/test_jobs.py`; new `test_a_diamond_through_an_unlisted_step_is_a_planning_error`.

**Rule 7: per-device placement; release at end of input** (ND:109). Closed by 3.1 row 4f-E rules 2-3.

**FRI 4: `'<call>'` gives exactly the rows the call read** (FRI 4; F5d.1). Today: `crates/store/src/sql/engine.rs:794-820` with `cursor_position` (`:845-860`): the call's final cursor names per table a version and, within the first pass, a row count. Rule (protocol §2.2 `VersionRef::Call`; coordinator §5.4 "Job refs", add rule 4):
> 4. `FOR VERSION AS OF '<call>'` and `head{at: Call}`: the coordinator reads the call's record (`calls` row: status, cursor); a running call → "call <id> is still running"; else per table the cursor's `{version, rows}`: the reader opens that version and reads its first `rows` rows in `_pos` order (`Order::Pos`), or all rows when `rows` is None; a table the cursor does not name → "call <id> did not read <table>"; a version gc removed → `VersionGone` naming the job. Kept from `engine.rs:794-820`.
Exactness: the cursor's positions are committed with the yield that carries them (`DependsOn::Rows`, §5.4), and versions named by cursors are kept by gc (3.1 row 4c.9 rule 1). Test: kept `FOR VERSION AS OF '<call>'` tests in `tests/test_streaming.py`.

**FRI 10: `_pos` never depends on timing or placement, and is unique** (FRI 10). Today: positions from reserved blocks (`crates/store/src/catalog/db.rs:288-299`). Rule (store §4.7 "Counters"; node §2.6):
> A row with a parent takes its `_pos` from its parent: a 1→1 row is its root row; a 1→N child is placed by (parent `_pos`, yield index) within the parent's child range (§4.2 "1→N children"). Only root rows (source yields, writer rows, edits) take `_pos` from a leased range, in the producer's own order, and keep it across re-leases (5.6 step 5). Uniqueness: ranges come from durable blocks (4.7). The order of rows of two concurrent producers is by range, which is the documented "by writer, then each writer's own order" (RD:155-160).
The leased range of a root producer depends on placement by nature (which source call runs first); that is the documented order rule, not a timing dependence of a row's place among its producer's rows. Close.

**FRI 25: params switching back reuses that run's rows** (FRI 25; RF-U5, UA054). Today: design §3.7 "Switching back to an earlier value is a hit while that run's version is kept" (`docs/design.md:691-693`). Rule (store §4.7 `table_versions`; coordinator §5.5 step 5):
> `table_versions` gets a nullable column `key` (the view's key, written on each view commit). At planning, a stored view whose key equals the `key` of a kept version v (not collected) of its table, with every input unchanged since, is a hit: the coordinator commits `Maintenance::Restore(v)` (a version whose manifest lists v's fragments) ∥ the output tag, and runs no query. Its records go as a hit-only job's (5.5 step 5).
Requests: 1 manifest PUT + 1 tag (2 RTT path, as a rerun). Fix §9.7 row "FRI 25, 32": rename it "FRI 2, 32" (compaction carrying op files is FRI 2). Test: new `test_switching_params_back_commits_the_earlier_rows_without_a_query`.

**FRI 26: a failed cell has no cache entry** (FRI 26; UD021). Today: `crates/node/src/execution/stages/table/compute.rs:229-233`, `:271-274`. Rule (node §2.6 `execution/cells.rs`): "`OpCache::entries` rows are built only from rows of a `Produced` with no `RowError`; a failed row's cell is NULL, gets an `fg.errors` row, and no cache entry; its fragment gets no `covered` row." Test: kept `tests/test_jobs.py:567-570`.

**FRI 32: upserted rows** (FRI 32). Today: `carry_cells` keeps cells only for a retry (same job, same `_pos`) (`crates/store/src/tables/handle/cells.rs:405-409`). Rule (store §4.2 "Ids and upserts"): "an upsert by another job, or with other values, replaces the row: its downstream cells are not carried; the new row is in a new fragment, uncovered, and the next run computes its cells (a cache hit when its arguments are unchanged)." This is `docs/features/tables.md:44-53`. Close.

**FRI 40: gc spares what running and pinned jobs use** (FRI 40). Rules: cross-project (3.1 row 4i.7); resumed calls' cursor versions (3.1 row 4c.9 rule 1). Add (store §2.3 `collect`): "`collect` spares every version named by `jobs.inputs` of a running job and by the `InputHead.version` of every live lease (from the coordinator's memory, passed as `Collect.live_versions`), tagged or not." Test: new `test_gc_during_a_long_job_keeps_its_input_versions`.

**FRI 44: `fg.calls.partition` keeps its meaning** (FRI 44). The invariant's "first fragment" text was the S1 design's change (FRI table column 4); the API docs (`docs/features/partitions.md:16-20`, `docs/features/tables.md:96-97` per §6.4) give the row's root `_id` partition, which §5.8 keeps. Docs win (README: features fixed). Close: no rule changes.

**G16: blob dedup** (coverage.md §1.9 G16; risk O2). Rule (coordinator §5.3 step 2, `blobs.lance` cycle; store §4.4):
> At take, a `blobs.lance` cycle drops rows whose hash is already among the cycle's earlier rows (a set in memory per cycle). Two rows with one hash in different versions are allowed: both name equal bytes, `locate` uses the first it finds, and gc deletes a hash by deleting all its rows. Pack bytes of a dropped duplicate row stay unreferenced and gc reclaims a pack only when none of its rows is live.
Correctness does not depend on dedup; it bounds waste to one cycle. Test: new `test_two_nodes_writing_one_new_blob_in_one_cycle_commit_one_row`.

## 4. Partly rows of coverage.md §1.1-§1.7

Each row: decision, spec text (with the spec part and the interfaces.md section it extends),
numbers when a path changes. Rows not listed: UD072 and LJ009 (§2), LJ040 (§1). "Kept" means
today's code is copied with its behaviour; the cite is that code.

### 4.0 Whole re-lease rows: US033, US044, US082, US083, US086, US089, UC010, UC013

**Decision: §5.6's whole re-lease stands; the eight cases change their expectation, not the
design.** Reasons:

- Results are equal: every lease restarts from committed state, re-produced rows keep `_id`
  and `_pos`, a committed row is a no-op (§5.6 steps 3-5). The partial re-lease these cases
  assume needs `MovedProducer`, the inbox rewind and voided dependent parts, which R7-B3
  removed (memory `simple-code-is-fast`, `no-patch-stacking`).
- A surviving consumer cannot just keep going: it may have read producer rows that never
  committed, and a re-produced row at the same `_pos` can hold another value (a scraper, a
  sampler), so its `_cursor` would name rows other than those it read (FRI 4).
- docs promise per call only what `resume=` gives: "With `resume=`, the call continues from
  its last yield. Without it, the call restarts and its yields are replaced"
  (`docs/design.md:583-584`); "Each streaming call resumes by its own `resume=` … calls
  without `resume=` restart" (`docs/design.md:776-778`); "A streaming call the lost node was
  running resumes from its last committed yield of the `resume=` type"
  (`docs/features/workers.md:402-405`). Nothing promises that a call on a surviving machine
  keeps its process.
- One doc line describes the old mechanism: `docs/features/partitions.md:311-315` ("places the
  job's workers again … and sends the new placement under the same generation. A bucket's next
  attempt resumes from its last yield"). That line is edited at the swap (§9.8 docs list):
  "a new generation; every bucket and DDP group resumes from its last committed yield
  (`resume=`), or restarts without it". This changes how, not what: no API, no result, no
  status changes, so it is not a dropped feature under README blocking rule 3.
- Node loss is rare; the redo is bounded (below).

**Spec text (coordinator, appended to interfaces.md §5.6 "The one recovery path"):**

> **What a re-lease redoes.** Every lease of the job stops with `LeaseEnd::Moved` and starts
> again from committed state, on every node, not only on the lost one. A streaming call
> (`by=` bucket, DDP group, N→1, trainer, loop call, actor) with `resume=` continues from its
> last committed yield (`CallPlan.resume`); one without `resume=` restarts and its committed
> yields are withdrawn (`LeaseSpec.rerun`, US015). Per-row work redone: the rows in flight
> and the cells finished since the last publish, ≤ `commit_interval` per node. A cancelled
> job is never re-leased (§1 rule 2 of this file): node loss there fences the lost lease only.
> A user who wants a long call on a surviving machine to lose ≤ `commit_interval` gives it
> `resume=` (design.md:583).

**Case expectations (usecases files, at the fold):**

| Case | Old expectation | New expectation |
|---|---|---|
| US033 | other buckets not recomputed | every bucket resumes from its last committed yield (`resume=`); ≤ `commit_interval` of each bucket's work redone; result equal |
| US044 | `rl_update` on m2 keeps running | `rl_update` stops (`Moved`) and resumes from its last committed yield; result equal |
| US082 | trainer on m2 never restarts | a `resume=` trainer resumes from its last checkpoint yield; a trainer without `resume=` restarts and its yields are replaced (design.md:583) |
| US083 | only readers of the old child set restart | every reader of the job restarts from committed state; the committed child set is the new one (§4.2 "1→N children") |
| US086 | N→1 call keeps running | the N→1 call restarts (or continues with `resume=`); its value is equal |
| US089 | ordered reader goes on from its last position | it restarts from its last committed yield and reads its producers' new streams from the committed prefix (§5.6 step 4); result equal |
| UC010 | only consumers of the old set restart | every lease of the job restarts; committed result unchanged (§4.2 "1→N children") |
| UC013 | trainer on m2 does not restart | as US082 |

Counts per event: n `Lease` messages (½ CN, one step), 0 store requests beyond the new leases'
reads of committed state (§5.8 "Count"). Tests: kept
`test_a_node_process_restart_re_leases_its_job_and_loses_no_row`; the eight cases' tests assert
equal committed results and, for `resume=` calls, the resume point, never "process kept".

### 4.1 `usecases-api.md`

**UA044, `declare` reply.** Kept from `C/host.rs:904-922` (returns `(Option<String>, bool)`).
Protocol, §3.3 `declare` row: "`TableSpec` → `Declared{kind: Option<String> /* None: editable;
else 'op' or 'view', the table's kind when it is not editable */, disk_cache: bool}`". Python:
`p.table(None)` raises the existing kind's error from `kind` as today (`py/project.py`). 1
request, ½ + ½ (C 150, D 150), unchanged.

**UA050, `doc=`.** No catalog column. Kept as today: `fg.tables.doc` comes from the
`TableSpec.doc` of the stored job graphs (`job_graphs.graph`), the newest job that set a doc
wins, `doc=None` leaves the earlier one (`S/system/definitions.rs:260-263`, `:498` op doc
default). Spec text (store, `system.rs`): "`fg.tables.doc`: the last non-None `TableSpec.doc`
among the jobs that defined the table, else its op's doc (`definitions.rs:260-263`, `:498`).
`declare` does not store `doc`; a table is shown once a job defined it." 0 requests.

**UA054, `params=` switch back.** Today the node rereads the earlier version's rows and writes
them again (`N/execution/stages/view.rs:904-965` `earlier`). Rule (coordinator, §5.5 new step
5a, beside the hit-only job):

> A stored view whose call key has a `Succeeded` `calls` row naming its written version
> (`calls.cursor` → `written`, as `view.rs:908-921`), that version still kept (not
> collected, after the view's last drop, `after_drop`), and not a reference view
> (`RefTarget`), is a hit: no lease. The coordinator commits one `Maintenance::Restore(v)`
> on the view's table restricted to the view's own fields: a Lance `Overwrite` whose
> fragments are version v's fragments with only their base files (op files of computed
> columns left out), under new fragment ids from `max_fragment_id` + 1. No data file is
> written (the base files are reused; `table_versions.files` lists them as added, so gc keeps
> them while any kept version names them). Coverage of the view table is empty for the new
> fragment ids, so ops on the view probe their caches (hits) on the next run. `_job` of the
> rows stays the job that computed them. Its `fg.calls` record (`rows_cached` = the rows)
> goes in the next `calls_recent` cycle as for a hit-only job.

unverified: that Lance 13 `Operation::Overwrite` accepts fragments naming files of an earlier
version without copying; settle by reading lance-13.0.0 `src/dataset/transaction.rs`
`Operation::Overwrite` build before coding; if it does not, the fallback is today's copy
(`earlier`) on a node, +1 NS read and +1 data PUT. Path: submit ½, manifest ∥ tag 1 CS, reply
½ = 2 RTT: A 0.4 ms, B 40, C 300, D 170 against the rerun allowance 0.8 / 80 / 600 / 280
(§9.5 row 2): pass. Requests 1 manifest + T_out tags + the shared `calls_recent` manifest
(down from today's GETs and rewrite). Test kept: `tests/test_sql.py::test_params_enter_the_key_and_are_values`
(`done 0, cached 6`).

**UA091, bundle record after a refused run.** Rule (python, `py/project.py` uploaded-bundle
record, §2.7): "The client writes its on-disk record (store, bundle hash) only when `submit`
returns a job id; a refused `submit` writes none. `submit` of a bundle hash the store lacks
fails with `Error{kind: "BundleMissing", hash}`; the client then sends `upload_bundle` and
`submit` once more." Normal path unchanged (0 extra); only a stale record costs +1 CC round
trip (C 150, D 150). Test kept: `tests/test_cache.py:1183`.

### 4.2 `usecases-streaming.md`

**US002, N→1 value.** Rule (node, §2.6 `NodePublisher`): "The call's return value is encoded
as Arrow IPC (as `.result` reads it), hashed, and written as a blob: ≤ 256 KB inline in a
`blobs.lance` part (`Trigger::BlobPack`, its own publish), else `Blobs::put_pack` by the node.
The call's `CallRecord.result_blob` is that hash (hex). The publish carrying the call's end
record gives its `fg.calls` part `DependsOn::BlobPack{pack}` (FRI 47)." Path from the value:
pack cycle (data 1 + manifest 1 CS), then the calls cycle (1 CS) = 3 CS, against 2 for a call
without a value: C +150, D +20, A +0.2 ms, B +20. No gate case (§9.5 has none for N→1).
Requests: +1 publish (the pack's own) and its 2 store requests, both forced by FRI 47.

**US008, a new call replaces a previous job's yields.** `PosRange` (§2.2) gains the field the
`DeleteRows::Pos` doc already uses: `pub call: Option<String>` (None in `Publish.ranges`).
Rule (coordinator planning, §2.5 `CallPlan`): "When `resume_rule` gives `Resume::New` and the
previous call of the same call site (`PrevCall`, by `calls_by_base`) has committed yields in
the table, `CallPlan.replaces = Some((call id, lo, hi))`, lo/hi the `_pos` bounds of that
call's yields from the fragment `_pos` bounds of the fragments its job added to the table
(§5.1, `table_versions.files`; no request). The node's first yields part of the new call
carries `deletes: [PosRange{table, producer, lo, hi, call: Some(old id)}]`; the coordinator
resolves it at take (§5.3 step 2.3), so the old yields and the first new ones land in one
version." +1 CS on that cycle only when those fragments' `_pos`/`_call` pages are not in the
block cache (C +150, D +20); else 0. Test: new
`test_a_new_call_without_resume_replaces_the_previous_jobs_yields_in_one_version`.

**US010, US073, reading evicted segments back.** Rule (coordinator, §5.3 step 6 notice list):
the full `Committed` (with `fragments`) also goes to every node holding a lease with a
`LiveLog` reader of the table (an ordered reader, a later pass, a loop's live reader). That
node opens evicted segments from the delta it holds, with no `head`. Requests down: −1 NC per
pass (C −150, D −150). Egress: f in §2.2's bound counts these nodes; ≤ 256 KiB each.

**US019, 2 GB checkpoints.** Rule (store, §2.3 `Blobs`): `put_file(&self, path: &Path) ->
Result<(Key, PackFile, RecordBatch)>`: one read of the file both hashes it and streams the
multipart upload (16 MiB parts through `Pipe<StorePut>`); at the end, if `known(hash)` says
the blob is committed, the upload is aborted (`AbortMultipart`) and no row is added (G16).
The last checkpoint's upload stays on the job-end path: the worker yields a finished file
(design: values are whole when yielded), so no design can upload it earlier. Path term = one
pass at link rate: 2 GB on 10 Gbit ≈ 1.7 s + complete 1 NS; the earlier hash pass is gone.
Non-blocking: no §9.5 gate for 2 GB checkpoints; throughput is LT059.

### 4.3 `usecases-storage.md`

**UD002, `rows_cached` of covered rows.** `CallRecord` gains `pub rows_cached: u64` (fg.calls
already has the column, `__init__.pyi:374`). Rule (coordinator, §5.5 step 2): "At planning,
`Planned` sums per op the rows of the covered fragments it skips (`Head` fragment rows minus
deletions, in memory). At job end the coordinator adds one `CallRecord` per such op (status
`Succeeded`, `rows_in` 0, `rows_cached` = that sum) to the job's `calls_recent` part, which
rides the job's own last `fg.calls` cycle." 0 requests, 0 steps. Test: new
`test_a_rerun_after_an_append_counts_covered_rows_as_cached`.

**UD015, a refreshed key misses in another table.** The tombstone counter stays
`p.drop("cache:<op>")` only: raising it on a refresh would change every key of the op and
recompute everything. Rule (store, §4.7 counters; coordinator `Coverage`): "A
`refresh={op: slice}` run raises a counter row (project, `refresh:<op>`) in one synced
catalog transaction before the cache's `Delete` part is queued (off the path, like rule 4 of
the tombstone). The counter enters `Coverage` `digest` for consumer op (not the cache key),
so every table's coverage rows of op are stale once: each fragment is read and probed one
time; the deleted keys miss and recompute, the rest hit." UD015's path is G as the case says.

**UD021, no cache entry for failed rows.** Rule (node, §2.3 `OpCache::entries`): "Entries are
made only for rows whose cell succeeded; a failed row gets a NULL cell, an `fg.errors` row and
no entry (`redesign-step4.md` §4.5 "Failed rows")." 0 requests.

**UD062, blobs follow a moved table.** Kept from `S/tables/handle/stores.rs:166-215`
(`relocate`): `Tables::copy_to` scans the blob columns of the latest and tagged versions and
calls `Blobs::copy_into(&self, to: &Blobs, hashes: &[Key])` (today `settle_into`), which
GETs each pack range and PUTs packs into the target root, then copies the table tree. Off
every gate path (a move is a definition change).

**UD063, why a node does not see a root.** `PlanError::StoreUnseen{uri, store_id, nodes:
Vec<(String, String)>}` (node, reason). Reason from the node's `probe_stores` reply: "cannot
reach it: <store error>" or "it holds store_id <other>". Text: "store <uri> (store_id <id>) is
not seen by <node>: <reason>; …; place the step on a node that sees it or mount the root
there". 0 extra requests (the probe exists).

**UD076, catalog rebuild from the store.** Rule (coordinator, §5.6 restart step 4, empty
catalog): "A table with no `table_versions` row is read from version 1 by the same step
(LIST, then one ranged GET per manifest, through `Pipe<StoreRead>`). From each version's
`fg.codes` the rebuild writes `codes` rows and, where the fifth element is true, `limited`
rows. Per table one LIST of `_refs/tags/`; for each job whose last version on the table has
no tag, the tag is PUT (§4.5)." Cost only on an empty catalog: per table 1 + V GETs (V
versions, parallel, ≤ 5,500/s per prefix), 1 LIST, 1 PUT per missing tag; 10,000 versions ≈
2 s at the cap. Not a gate path.

### 4.4 `usecases-cluster.md`

**UC002, another process reads test-mode progress.** Rule (store, test mode): "`Job.progress()`
in a process that does not own the job reads `job_graphs.progress` from the catalog (the owner
writes it in each commit's catalog transaction, §5.3 step 6). An `fg.calls` read in a process
that got no `Committed` for `calls_recent` adds the pending records from the head's
`fg.pending_from` manifests (≤ 32 GETs, the restart path of §4.6), cached by version." 1
catalog query per `progress()`; ≤ 32 GETs once per `calls_recent` version.

**UC010, UC013.** §4.0.

**UC055, bundle upload on change.** Rule (python, §2.7 `Backend`): "`upload_bundle` and
`submit` go back to back on the ordered `Control` stream; the client does not wait for
`upload_bundle`'s reply. The coordinator handles them in order; a failed upload fails the
`submit` with its error." 0 extra round trips; the bytes' own transfer is the only cost
(a 2 MiB message: 1 RTT instead of ½, by the ramp rule of §2.2 "Lease size").

**UC072, queue in submit order.** Rule (coordinator, `jobs.rs`, §5.8): "Queued jobs are held
by `JobEntry.submit_order`. When nodes free up, the lowest `submit_order` is placed first; a
later job is not leased while an earlier queued job of the server waits (planning already
refused every job that can never fit: `WorkerTooBig`)." Test kept/named:
`test_queued_jobs_are_leased_in_submit_order`.

### 4.5 `latency-jobs.md`

**LJ003, cold worker.** Non-blocking. The rule exists (workers start at lease receipt ∥ the
input read, §9.1). W (Python import, model load) is user and machine time that only a run can
show; README "Review rules": judged after the rewrite. The gate formula already adds op time
(`+ op/0.75`).

**LJ004, new script, cold node.** Rule (protocol §2.2 `LeaseSpec`; python §2.7): "With UC055's
pipelined upload, the coordinator holds the new bundle's bytes. `LeaseSpec` gains `bundle:
Option<BodyIdx>`: the bundle bytes, set when this node has not been sent `graph_hash` since it
joined and its `Hello.graphs` lacks it; the node stores them under `graphs/<hash>`. A lease with
a bundle passes 256 KiB and goes whole over the bulk connections (§2.2 'Lease size')." No store
GET for the bundle on the node. 2 MB bundle after idle at C: submit + upload 1 RTT 150, lease
with bundle 1 RTT 150, input read 1 NS 150, then W: 450 + W against 750 (boot first row): pass
for W ≤ 300 ms. D: 150 + 150 + 170 = 470 + W against 900. A: 3 × 0.2 + 2 × 1.7 ms (2 MB on 10
Gbit twice, the bandwidth floor of any design that moves the bundle) + 0.5 CPU ≈ 4.5 ms: the
boot gate row assumes a cached bundle, so LJ004's gate is its own floor including the two
transfers (latency-jobs LJ004), not 1.0 ms. Requests: −1 node GET of the bundle.

**LJ023, 100k-file upload.** Rule (protocol §3.3 "Client → data node"; python
`cache/keys.py`): "`has_blobs(hashes: [Key]) → bitmap` replaces per-file `has_blob` calls
(≤ 65,536 hashes per request). `path_hash` keeps a record per (absolute path, size,
mtime_ns) → hash in the client's on-disk record directory, so an unchanged file is not read
again." Requests: 100k `has_blob` → 2. Path time against 4.8 s stays unverified (hashing
100k new files is disk-bound): non-blocking, a run measures it.

### 4.6 `latency-throughput.md`

**LT005, warm probes.** Non-blocking. The bloom filter was dropped by decision (risks-lance
R15): a cache-wide filter at 1B keys is ≈ 1.25 GB per node. Random probes of new keys are
page reads on the node's disk; that is the hardware floor of the case, judged by a run.

**LT051, Lance's inner retries.** Non-blocking. Lance's reader retries 3 times inside one
`StoreRead` attempt (`do_with_retry`, not configurable); fieldgraph's one retry layer is
around it (§2.1 "`Retry` rules"). It bounds time (≤ 3 inner tries per attempt), loses no data
and changes no API.

**LT052, LT059, bytes waiting for a pack PUT.** Rule (node, §2.6 `NodePublisher`; store
`Blobs`): "Blob bytes waiting for their pack PUT live in the publish spill and count against
the same disk budget. When it is full, the worker's `put_blob` reply waits; `fg.workers.reason`
shows 'publish buffer full' (§2.1 'Publish link')." So the producer is held back at ≤ the node
disk budget. 0 requests.

### 4.7 notes-digest §5 features (F5)

| Row | Decision and spec text (where) |
|---|---|
| F5a.1 | Kept: default store `~/.fieldgraph/<name>` (`py/project.py:40`, `FG/lib.rs:252-262`); credentials `FG_TOKEN`, else `~/.fieldgraph/credentials` JSON `{token, ca}`, else `~/.fieldgraph/ca.pem` (`py/project.py:816-817`, `FG/lib.rs:299-306`). Python §2.7 and §6.7 name both paths. |
| F5a.15 | Kept in python at definition, not `PlanError`: `py/graph/ops.py:169` (`by= needs a stream parameter`), `:179-188` (`resume=` unknown, unannotated, not a generator), batch with yield or stream params and the dynamic-code warning in the same file (unverified line: settle by grep `warn` in `py/graph/ops.py` before copying). §2.7 `graph/ops.py` row lists them. |
| F5a.16 | Kept: op docstrings by `inspect.getdoc` (`py/graph/ops.py:229`, `:617`) into `OpSpec.doc` → catalog `ops.doc`; table docs from `TableSpec.doc` (`py/graph/spec.py:109-138`). Field docs and SQL comments: unverified where today's code reads them; settle by grep in `py/graph/spec.py` and `S/system/definitions.rs` before coding; the rewrite copies that code (no new rule). |
| F5b.18 | `PlanError` gains `UnknownOp{name}` (from `G/index.rs:180`, "node {} calls unknown op {op}"), `LimitedUpstream{step, job}` (a `limit=` sample upstream, run rule 6), `NeverComputed{table, column}` (a stored column with rows no job computed; message kept from `C/coordinator.rs:1549`); a diamond through an unlisted per-row node is `ReadTwice{node, table}` (comment added). Coordinator §2.4 `checks.rs`. |
| F5b.25 | Kept from today's `ActorOp` and `ActorLink`: ≤ 64 unanswered calls per handle, one driver (a second `p.actor` handle of a live actor is refused), rank 0 replies in a DDP actor, the rejection list as `__init__.pyi:249-260`; `idle="10m"` is parsed in python `p.actor` into `idle_s` (`py/project.py`, `"90s"/"10m"/"2h"/None`). Node §2.6 `execution/actor.rs`, python §2.7. |
| F5d.1 | Rule (coordinator §5.4 "Job refs", new item 4): "`'<call>'`: the rows the call read: for each input table, the version in the call's final `cursor` (`calls.cursor`, positions per table) and its rows up to those positions; for its output, the version that committed its end record." Kept from `sql/refs.rs`. |
| F5d.7 | Kept: `<table>:sources` writer view built in `sql/writers.rs:20` (`format!("{table}:sources")`) and drawn by `py/graph/spec.py:279`; store §2.3 `sql/writers.rs` row names it. |
| F5f.3 | `gpu_seconds`: the worker reports it per call in `RowsResponse` (CUDA events over the call, 0 for CPU ops); `CallRecord` gains `pub gpu_seconds: f64`. Node §2.6 `worker.rs`, python `workers/worker.py`. 0 requests. |
| F5f.14 | Kept: `fg.tracebacks` rows are parts of the job like `fg.errors`, in the same publish (`S/system/writer.rs:235`; read by `S/sql/engine.rs:688`). Store §4.1 lists its table. |
| F5g.1 | Non-blocking: `blobs.lance` without `bytes` (packs, §4.4), `logs/` gone, `_gc` and `fg.ref.*` view metadata kept (`tables/refs.rs`) are internal layout (README "Internals may be replaced"); `docs/design.md` storage contract and `docs/features/workers.md:504-522` are edited at the swap (§9.8). `_fieldgraph.json` stays contract 4 with the new layout (no old stores, README "Old data"). |
| F5g.2 | Kept: `gs://` (object_store GCS, as `S/sql/external/mod.rs:104-110`) and `<root>/<org>/<project>` paths (`Store::open`, GIT 27a8e864). Store §2.3 `Store::open` names both. |
| F5h.3 | Kept: `FG_NODE_ADDRESS` (`FG/lib.rs:665`, `py/workers/process.py:289`), `FG_UPDATED_TO` (`core/update.rs:16`). §6.7 lists them. |
| F5h.4 | Rule (node `processes.rs`): memory settings `LANCE_MEM_POOL_SIZE`, `MIMALLOC_*`, `MALLOC_*` are stripped from the worker environment with `FG_*` and cloud credentials (feature: `docs/features/workers.md:343-346`); §6.7's "passed through to workers" is wrong and is replaced. DDP: `RANK`, `WORLD_SIZE`, `LOCAL_RANK`, `MASTER_ADDR`, `MASTER_PORT` in 20000-39999, kept from `processes.rs`. |
| F5h.5 | Kept: `identity.json` (`docs/features/workers.md:406`), `~/.fieldgraph/credentials` (F5a.1), host policy JSON (`FG_HOST_POLICY`), `deploy/systemd/fg-server.service`, `fg-node.service`, `deploy/k3s/` (§7.1 reused as is). |
| F5i.6 | Non-blocking: ~100 ms compute chunks, 256-yield / 50 ms source chunks and ~256 MB read-ahead are today's tuning inside the stage loop and source stage; the rewrite keeps them as `Config` defaults (`K/config.rs`); the dispatch-batch rule of §5.8 overrides chunk size only on rebalanced stage sets. |
| F5i.7 | Non-blocking: "≤ 4 chains", "≤ 65,536-row fragments" and "compaction every 64 commits" are internal layout replaced by §4.2 (`FRAGMENT_ROWS` 2^21, classes of 8); `docs/features/tables.md` is edited at the swap (§9.8). |
| F5i.9 | Kept: UI caps from `fg-ui` `http.rs` (20,000 calls per job read, 200-row sample popup, `/sizes` sampling 256 rows, `/sql` ≤ 1000 rows; `docs/features/ui.md`); §1.2 `http.rs` row names them. |
| F5i.10, F5i.11 | Non-blocking: `skills/fieldgraph/` and `examples/speech/library/` are outside the swap and use only the unchanged API (`__init__.pyi` kept); the skill's SQL text is checked at the swap against `fg.tables` and `fg.ops WHERE current`, which stay. |

Totals: 52 rows. 44 are closed with a rule, 8 of them by the one §4.0 decision. 8 are
non-blocking: LJ003, LT005, LT051, F5g.1, F5i.6, F5i.7, F5i.10, F5i.11. Two closed rows also
carry an open check that only a run or a read before coding can settle. LJ023's path time
needs a run. UA054's Lance `Overwrite` check has a fallback stated.
