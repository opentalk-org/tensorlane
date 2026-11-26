VERDICT: APPROVE

## Re-check (2026-11-25, after the "Review round 15" edits)

I read every changed passage named in `plan/history.md` "Review round 15":
- spec 3.33 (:862), 5.50 (:1715-1740), 5.55 (:1800-1812), 8.0/8.2 (:2735, :2749), 9.4
  (:2794-2803), §10 item 7 (:2899);
- signatures-runtime.md: `ProjectHost::gc` and `retain` (:249-251), the `call` arm `gc` (:226),
  `cmd_gc` (:5402), `Backend.gc` (:5701), part F table (:6143), codec `encode_records`
  (:7185-7196), `Hits::record` (:3559), `report_call` and `call_partition` (:3563-3567),
  `Produced.call` (:3406-3408), `YieldChunk` (:3277), `RowOp::run`/`call_event`/`call`
  (:3639-3663), `ExpandOp::call_events`/`call` (:3748-3757);
- signatures-store.md: `CallTimes`, `CallEvent`, `calls_rows` (:2538-2556, :2590) and `collect`,
  `retention` (:2611-2625, :2655-2676).

Results:
- **B1: closed.**
  - `gc` carries `retention: Option<String>` from the client's `FG_RETENTION` (spec 3.33,
    5.55; `cmd_gc`, `Backend.gc`).
  - It is parsed once by `fg_store::gc::retention` (None → 7 days, a bad value → `Definition`).
  - It is passed as `keep: Duration` through `ProjectHost::gc(target, retention)` into
    `collect(.., target, keep, now, live)`.
  - `retain()` parses its own environment. Local `fg gc` and test mode read the client
    process's value.
  - This matches `docs/features/cache.md` and today's code.
- **B2: closed.**
  - `_merge` is kept as today: a union struct for unannotated str-key dicts.
  - Spec 9.4 now limits "only given keys" to the annotated `dict[K, V]` path. That path keeps
    today's code.
  - spec.md:2924 ("kept rules") and signatures-runtime.md:7186-7196 now agree.
  - The `{type: dict}` entry is traced to the `type` column of the `.of(dict)` input row and is
    fixed in the example (`hf_recording`), not in a public API.
- **B3: closed.**
  - `report_call` is the one node writer of `fg.calls` rows, through
    `NodePublisher::record("fg.calls")`.
  - Typed `CallEvent`/`CallTimes`/`calls_rows` in fg-store give every frozen column.
  - `RowOp::run` measures the six figures as `compute.rs` does today. `RowOp::call_event`
    writes one row per computed unit with `worker`, `partition`, `attempt` and `args`.
  - `ExpandOp::call_events` writes one row per parent with the time split NULL ("NULL for
    other calls", `__init__.pyi:375-377`).
  - Spec 5.50 names both `calls_recent` feeds.
  - Requests and steps are unchanged: the rows ride the existing `calls_recent` Append part.
- **Non-blocking items N1, N2, N4 and N8 are fixed as well:** `UploadIn` takes
  `UploadFile{hash: Option<Key>}`, `Pace` uses `Vec<i64>`, spec §10 lists the docs to update,
  and spec 5.50 names both feeds.

New blocking issues: none.

Two small non-blocking notes:
- The per-parent `fg.calls` rows of a cheap 1→N op have an unverified byte rate. It is marked
  "unverified" in the plan; under the README it is judged after the rewrite.
- The actor, stream, source and loop call records are said to go through `report_call` by
  reference to today's `CallEvent` sites (signatures-runtime.md:3563). Their own items do not
  repeat it. That pointer is enough for a coder.

The original review follows unchanged. Its blocking issues below are the ones now closed.

---

Review 15 of the rewrite plan: `plan/spec.md` and `plan/signatures-{base,store,runtime}.md`,
judged against the README rules. I found three blocking issues. Each one is a small, local fix.
The gates I recomputed all pass within the 20% tolerance (section "Gates recomputed").

## Blocking issues

### B1. `fg gc` and `p.gc` on a cluster no longer use the client's `FG_RETENTION`, and no window reaches `collect`

- **What.**
  - On a cluster, retention now comes from the coordinator's environment, not from the
    environment of the client that runs `fg gc` or `p.gc`.
  - The store's `collect` takes no retention window at all.
- **Where.**
  - spec.md:862 (3.33 table: `gc` takes `target: Option<String>` only).
  - signatures-runtime.md:5388 (`cmd_gc`: "retention is the coordinator's `FG_RETENTION` …
    today's client-sent `retention`, `FG/lib.rs:776`, goes").
  - signatures-runtime.md:5687-5689 (`Backend.gc(target)`).
  - signatures-runtime.md:250 (`ProjectHost::gc(&self, target)`).
  - signatures-store.md:2594-2595 (`collect(tables, catalog, project, target, now, live)`).
- **Evidence.**
  - `docs/features/cache.md`, first paragraph: "`fg gc` runs it now … with `FG_CLUSTER`, on the
    coordinator, which uses the `FG_RETENTION` of `fg gc`'s environment. `p.gc(target)` is the
    same in code: the coordinator's `gc` call on a cluster … with the `FG_RETENTION` of the
    client's environment."
  - Today's code does exactly this:
    - `apps/fg/src/lib.rs:769-777` sends `{"retention": FG_RETENTION, "target": …}`;
    - `apps/py/src/client.rs:672-673` does the same for `p.gc`;
    - `crates/coordinator/src/host.rs:314-330` takes `retention: Duration`.
  - In the plan, neither `collect` nor `Collect` (signatures-store.md:2594-2600) nor
    `ProjectHost::gc` carries a window. `collected_jobs(.., keep: Duration)`
    (signatures-store.md:2629) needs one, but no signature says where `collect` gets it.
- **Kind.**
  - 3: a changed public feature (`docs/features/cache.md`).
  - Also 4: a coder must invent where the window comes from, in test mode as well.
- **Fix.**
  - Add `retention: Option<String>` to the `gc` request in spec 3.33.
  - `cmd_gc` and `Backend.gc` read `FG_RETENTION` from the client's environment and send it.
  - The window is parsed once (`fg_store::gc::retention`) and passed as a `Duration` through
    `ProjectHost::gc(target, retention)` into `collect(.., keep: Duration, ..)`.
  - The hourly `retain()` passes the coordinator's own `FG_RETENTION`.

### B2. The codec stores unannotated dicts whose keys differ as a map instead of a struct, against `docs/features/tables.md` and spec "kept rules"

- **What.** `encode_records` / `_merge` in part F store two dict values with different key
  sets as the `MAP` kind (`list<struct<key, value>>`, `fg.map`). The documented rule, and
  today's code, store them as a struct over the union of the keys.
- **Where.** signatures-runtime.md:7172-7175: "`_merge` of two dict kinds whose key sets
  differ gives the `MAP` kind, never a struct with null fields for absent keys".
- **Evidence.**
  - `docs/features/tables.md`, "Python values": "`dict` with str keys | Struct over the union
    of the keys". Under "Types across commits": "Struct fields are the union of both sides, and
    a field one side lacks is NULL there".
  - Only "other `dict` (int, UUID, enum keys; `{}`), a field annotated `dict[K, V]`" is
    `fg.map`.
  - Today's `python/fieldgraph/tables/codec.py:335-339` merges struct fields as a union.
  - spec.md:2924 maps "codec common types, pickle fallback" to "kept rules of
    `py/tables/codec.py`". So spec and signatures contradict each other.
  - The case that motivated the change (open-fixes.md:318, spec 9.4 "`extra` holds only given
    keys") is a field annotated `extra: dict[str, str]`
    (`examples/speech/library/types.py:63`). That field is a map by the annotation rule
    already. Changing `_merge` for every unannotated dict is wider than spec 9.4 asks.
  - It changes what users see:
    - column types in `fg.tables.columns`;
    - SQL access (`col.k` on a struct versus map lookup);
    - the Lance reading contract (design §8).
- **Kind.**
  - 3: a changed public feature (`docs/features/tables.md`).
  - Also 4: two rules contradict (spec.md:2924 against signatures-runtime.md:7172).
- **Fix.**
  - Keep today's `_merge`: a union struct for dicts with str keys.
  - Meet spec 9.4 on the annotated-map path only: a field hinted `dict[K, V]` encodes each
    value with only its own keys.
  - unverified: where the reported spurious `{type: dict}` entry comes from. Settle it by
    reading the hinted-map encode path of today's `codec.py` (`_hint`, `_hinted`,
    `_to_arrow_value`) before the write.
  - Keep `test_extra_map_holds_only_given_keys` on that annotated field.
  - Change the one sentence at signatures-runtime.md:7172-7175.

### B3. No item writes the `fg.calls` row of a per-row batch, and nothing carries its time split

- **What.** For computed (missed) per-row batches, no signature builds the `fg.calls` row. No
  type carries the frozen columns `wait_s`, `blob_s`, `worker_s`, `transfer_s`, `bytes_in`,
  `bytes_out`, nor `worker`, `attempt` and `partition` for such a batch.
- **Where.**
  - signatures-runtime.md:3607-3644: `RowOp` has `run`, `attempt`, `merge`, `cells`,
    `entries`, and no call-row item.
  - signatures-runtime.md:3406-3407: `Produced` is `{cells, rows, errors, seconds, entries}`.
  - signatures-runtime.md:3271-3273: `RowsResponse` holds `compute` and `in_worker` only, with
    no wait, blob or byte figures.
  - signatures-base.md:684-687: `CallRecord` has none of these columns.
  - The only `fg.calls` row builders are `Hits::record` (hits only, signatures-runtime.md:3557)
    and the actor and stream records.
  - The schema exists (signatures-store.md:2533 `calls_schema`, :2566 "with the `fg.calls` time
    split"), but nothing fills it for a miss.
  - spec.md:2836 says only "`fg.calls` time split (measured around `Pipe<WorkerBatch>`)".
- **Evidence.**
  - `__init__.pyi:373-378` freezes these columns ("a per-row batch: seconds waiting for a
    worker, fetching blobs, in the worker, in transfer; Arrow bytes in and out").
  - Today `crates/node/src/execution/stages/table/compute.rs:190-217` measures `blob` (fetch
    before the call), `wait` (call time minus `resp.compute`), `worker` (`resp.in_worker`),
    `transfer` (`compute − in_worker`) and the bytes of the request and reply. It writes them
    as `CallTimes` on the batch's call row (`crates/store/src/system/writer.rs:54-66`, :252-280).
  - The plan deletes `SystemWriter` (signatures-runtime.md:3538 and :4850-4852) but moves this
    measurement into no item.
  - `RowOp::cells` (signatures-runtime.md:3639-3640) cites `compute.rs:200-280`, the range where
    `CallTimes` is built, but its text covers only cells, cell keys and recipe columns. No item
    takes the timing and no item writes the row. `ExpandOp` (signatures-runtime.md:3743) puts
    `gpu_seconds` "into the call rows", but nothing builds those rows either.
  - `docs/features/ui.md` reads these rows for:
    - the op-to-machine tags ("the worker process its job's calls ran on (`name@host:pid` in
      `fg.calls`)");
    - the popup's "calls: time per row (p50, p95, max) … calls per worker process".
- **Kind.**
  - 4: a missing rule and missing fields. A coder must invent who writes the row and where the
    six figures come from.
  - Left as it is, the frozen columns would be NULL or absent for every computed batch, which
    is kind 3.
- **Fix.**
  - Add to `RowOp` (row.rs) one item, e.g.
    `fn call_row(&self, ctx, unit, resp: &RowsResponse, times: CallTimes, attempt: u32) -> RecordBatch`.
    It writes one `calls_schema()` row per unit attempt through `NodePublisher::record("fg.calls", ..)`.
    The row has:
    - call id, op, `op_key` (`ctx.plan.coded`);
    - `partition` (first computed row's root `_id` partition, partitions.md);
    - `worker` (`RowsResponse.worker`), `attempt`, `started`, `finished`, `rows_in`/`rows_out`;
    - `gpu_seconds`, `args` (`args_text`).
  - Name a `CallTimes {wait, blob, worker: Option, transfer: Option, bytes_in, bytes_out}`
    measured as today: blob fetch before `call_rows`, wait = call elapsed − `compute`,
    worker = `in_worker`, transfer = `compute − in_worker`, bytes = the Arrow sizes of the
    input and `values`.
  - Do the same for `ExpandOp` (`call_expand`), whose row signature-runtime.md:3743 mentions
    only for `gpu_seconds`.

## Non-blocking issues

1. **`UploadIn.files` type and a stale doc.**
   - signatures-runtime.md:1901-1902 has `UploadIn { files: VecDeque<(Key, u64)> }`. Its doc
     says the wire field "is not named in spec 3.33 or SB `UploadChunk`".
   - It is named: spec.md:1818-1819 and signatures-base.md:1335-1339 have
     `UploadChunk.files: Vec<UploadFile{hash: Option<Key>, len}>`. Spec wins.
   - Make it `Option<Key>`. With `None`, the node takes the hash `put_file`/`put_pack` computes
     and skips the "file changed while it was sent" comparison (the client hashed the tar
     itself, signatures-runtime.md:5583).
2. **`Pace` uses `u64` positions.**
   - `PaceState.last: Option<Vec<u64>>` and `Pace::give -> Option<((u32,u32), Option<Vec<u64>>)>`
     (signatures-runtime.md:2799, :2806) do not match `SetRange.after` / `ShrunkUnits.after:
     Option<Vec<i64>>` (spec.md:768, :776).
   - Part C's own decision says `_pos` paths are `Vec<i64>` (signatures-runtime.md:8093).
     Use `i64`.
3. **`collect` docs say `FG_RETENTION` but not how it is read.** signatures-store.md:2580-2592
   says "deletes files older than `FG_RETENTION`" with no parameter. B1's fix settles this.
4. **Docs describe mechanisms the rewrite replaces.** No user-visible feature changes here,
   but `docs/features` needs a pass after the write:
   - `workers.md:46-47`: "Uploads wait … until the client asks it to `settle`". `settle` is
     deleted (spec 3.33).
   - `transport.md`: "Test mode … opens no FGP connection, so it logs nothing". Test mode now
     runs the worker protocol over `TransportKind::Direct`, so `fgp=trace` will log there.
   - `execution.md` "Workers": test mode is a direct call into `inprocess.py`.
   - `partitions.md`: commit logs, `next_chunk`, rebuilding the catalog from logs.
   - `workers.md` "Failures": logs built at open.
5. **Gates at their allowance (not misses).**
   - LJ058 C after idle: 750 against 750.
   - LJ052 C on the 5.27 bound: 1,050 against 1,050.
   - Both are inside the tolerance. Any added step on these paths is a miss.
6. **Unmeasured verdicts at A and B.** Boot, rerun, 1,000 new rows and per-hop rows rest on
   CPU and moto figures. Under the README these are judged after the rewrite.
7. **Budgets.** Many files are over budget by more than 20%:
   - part A: `host.rs` +61%, `server.rs` +33%, `nodes.rs` +59%;
   - part B: `host.rs` +73%, `processes.rs` +95%, `pool.rs` +93%;
   - `_native` +33%;
   - `worker.py` +122%;
   - Python total +34%.
   Each carries a reason, and spec §13 accepts the totals. Owner-visible only.
8. **`record("fg.calls", …)` is not named as part of the 5.50 flow.**
   - Nodes append `fg.calls` rows as Append parts through `NodePublisher::record`
     (signatures-runtime.md:4795), and those land in `calls_recent` (signatures-runtime.md:848).
   - Spec 5.50 describes `calls_recent` as fed from `CommitBatch.records.calls` (the
     `CallRecord`s).
   - One sentence in 5.50 should say that both feed it: node rows as Append parts, and
     hit-only `CallRecord` rows as pending records. Today the reader has to infer it.

### 9. Gates recomputed (non-blocking: no miss beyond tolerance)

Allowed = gate × 1.2, rounded up to the next RTT of the case's link (D rows: 20 ms when a CS
step is on the path, else 150 ms).

| Case | Gate × 1.2 | Allowed | Plan | Result |
|---|---|---|---|---|
| Boot first row A | 0.96 | 1.0 | 0.70–0.93 | pass |
| Rerun A | 0.636 | 0.8 | 0.59 | pass |
| Rerun B | 63.6 | 80 | 61 | pass |
| Rerun C | 480 | 600 | 300 | pass |
| Rerun D | 272.4 | 280 | 170 | pass |
| LJ052 C | 960 | 1,050 | 900 | pass |
| LJ058 C | 608.4 | 750 | 750 after idle | pass, at the allowance |
| LJ055 D | 512.4 | 600 | 490 | pass |
| LJ016 D | 1,208.4 | 1,220 | 660 | pass |
| Per hop D | 120 | 150 | 75 | pass |
| LJ022 C | 2,679.6 | 2,700 | 2,280 | pass |
| LJ056 | 10.236 s | 10.35 s | 6.89 s | pass |
| LJ021 D | 9.18 s | 9.18 s | 5.67 s | pass |
| LJ044 D | 488.4 | 500 | 305 | pass |
| LJ045 D | 519.6 | 520 | 325 | pass |
| Append D | 303.6 | 320 | 190–210 | pass |
| LJ048 C | 600 | 600 | 450 | pass |
| LJ060 C | 480 | 600 | 450 | pass |
| LJ060 D | 272.4 | 280 | 190 | pass |

How the two tightest plan figures are built:
- **LJ052 C, 900.**
  - Manifest: 485 × 427 = 207,095 B, + 427 + 100 + 6,000 + 1,000 = 214,622 B ≤ 15 × 14,480.
  - e = ⌈log2(214,622 / 14,480 + 1)⌉ − 1 = ⌈log2 15.82⌉ − 1 = 3.
  - Total: 75 + 150 + 4 × 150 + 75 = 900.
- **LJ058 C, 750.** ⌈log2(16 × 100 / 187.5 + 1)⌉ = ⌈log2 9.53⌉ = 4 RTT = 600, + 75 + 75 = 750.

LJ016 C is 9 steps = 6 RTT = 900, against 1,800. LJ003 D is 150 + max(170, W) ≤ 900, so it
passes while W ≤ 750.

No gate misses beyond the tolerance.

## What I read

In full:
- `plan/README.md`.
- `plan/spec.md` (all 3,022 lines).
- `plan/signatures-runtime.md` (all 8,274 lines, in parts): parts A to F, the open items, the
  per-file counts, coverage checks, needs, decisions and per-file sums.
- `python/fieldgraph/__init__.pyi` (471 lines).
- `docs/features/*.md`, all 12: auth, batching, cache, execution, graph, partitions, secrets,
  sql, tables, transport, ui, workers.
- The owner memory index (MEMORY.md).

In part (grep and targeted reads):
- `plan/signatures-base.md`: `Error` (`BlobGone`), `CallRecord`, `Progress`, `Placement`,
  `WireError`, `SetRange`, `ShrunkUnits`, `UploadChunk`/`UploadFile`, the transport/data.rs
  rows.
- `plan/signatures-store.md`: system tables and `calls_schema`, `calls_provider`,
  `pending_records`, `gc.rs` (`collect`, `Collect`, `retention`, `collected_jobs`), the
  `BlobGone` rows.
- `plan/open-fixes.md:300-325` (4g list).
- Today's code:
  - `apps/fg/src/lib.rs:765-800`;
  - `apps/py/src/client.rs:672-673`;
  - `crates/coordinator/src/host.rs` (grep for retention);
  - `crates/protocol/src/control.rs:52-67`;
  - `crates/store/src/system/writer.rs:54-66` and `:230-300`;
  - `crates/node/src/execution/stages/table/compute.rs:186-240`;
  - `python/fieldgraph/tables/codec.py:323-356`;
  - `crates/node/src/launch.rs` (grep for `oom_score`);
  - `examples/speech/library/types.py:63`;
  - `~/fieldgraph-handoff/acceptance/C/uc/uc_046.py`.
- I did not read the other `plan/review-*.md` files, `plan/history.md` or `next/`, as
  instructed.
