# Use cases: the authoring and run API (UA001–UA091)

Scope: everything a user writes to define and run work. That is `fg.op` in every shape and
option, `fg.graph`, `fg.secret`, `p.table`, `p.view`, `p.worker`, `p.run`, `p.diagram`,
`t[col] = …`, `del t[col]`, `t.of(T)`, `.result`, stored recipes run from another script,
op versions, and errors raised at definition and at planning. Each case derives its requests
from the target design in `redesign-requests.md` §6c (caps) and §6d (named steps A–R). Nothing
here was run; every test name comes from `grep -n 'def test_' tests/*.py`.

Sources used for the claims: `python/fieldgraph/__init__.pyi` (the stub, "stub" below),
`docs/design.md` ("design"), `docs/features/*.md`, `redesign.md`, `redesign-step4.md`
("step4"), `redesign-requests.md` ("requests"), `~/fieldgraph-handoff/fast-rewrite-invariants.md`
("invariant #n": its numbered invariants), `invariants.md:<line>` (the owner's requirement list),
`~/fieldgraph-handoff/user-stories.md`, `~/fieldgraph-handoff/correctness-backlog.md`, and
the owner's memory notes (named by file).

Line numbers marked "per step4" or "step4 §n" are as step4 cites them at commit dcd2dfa9.
The code has moved since: for example step4 puts `TAIL_POLL` at `table.rs:1426`, and today
it is at `:1762`. Lines cited without "step4" were grepped in the current tree.

## 0. How the counts are made

### 0.1 Links and unit times

Links: **cc** client↔coordinator, **cn** coordinator↔node, **ns** node↔store, **cs**
coordinator↔store, **nn** node↔node, **shm** node↔worker (not network, 0 requests). A step is
½ (one-way message) or 1 (request with reply); transfers in parallel are one step
(requests §6d).

| Unit | T1: 0.2 ms all | T2: 20 ms all | T3: 150 ms all | T4: 150/170/20 |
|---|---|---|---|---|
| cc ½ | 0.1 ms | 10 ms | 75 ms | 75 ms (requests §3 N1 uses 0.075 at both) |
| cn ½ | 0.1 ms | 10 ms | 75 ms | 75 ms (node↔coordinator 150) |
| ns 1 | 0.2 ms | 20 ms | 150 ms | 170 ms |
| cs 1 | 0.2 ms | 20 ms | 150 ms | 20 ms |
| nn ½ | 0.1 ms | 10 ms | 75 ms | unverified: T4 gives no node↔node time (step4 §7.6 names three links); 75 ms is used and marked |

"Request time" sums every request: a store request is 1 RTT of its link, a message with a
reply 1 RTT, a one-way message ½ (requests §4 counts submit and lease at 0.075 each at T3).

### 0.2 Step templates (requests §6d), with path times derived from 0.1

| Template | Steps (link, size) | T1 | T2 | T3 | T4 |
|---|---|---|---|---|---|
| A rerun, nothing new | 1 submit cc ½; 2 tag PUTs cs 1; 3 job_done cc ½ | 0.4 ms | 40 ms | 0.30 s | 0.17 s |
| B rerun, external input | A with the snapshot check (LIST or metadata GET) ∥ tag PUTs in step 2, cs 1 (requests §3b P9, §6d B) | 0.4 ms | 40 ms | 0.30 s | 0.17 s |
| C boot, 1 op, warm node | 1 submit cc ½; 2 lease cn ½; 3 input GET ∥ cache tail GET ns 1; 4 publish cn ½; 5 wave 1 (data ∥ txn) cs 1; 6 wave 2 (manifests ∥ tags) cs 1; 7 job_done cc ½ | 1.0 ms | 100 ms | 0.75 s | 0.51 s |
| C+i | C with an index page not on disk nor in the lease: + ns 1 | 1.2 ms | 120 ms | 0.90 s | 0.68 s |
| G throughput, R rows | C + pages GET ns 1 + last file PUT ns 1 (+ ns 1 over 16 MiB; − ns 1 under 256 KB, inline) | 1.4 ms | 140 ms | 1.05 s | 0.85 s |
| +L dependent part | + wave 3 (data ∥ txn) cs 1 + wave 4 (manifest ∥ tags) cs 1 | +0.4 ms | +40 ms | +0.30 s | +0.04 s |
| O editable edit | 1 request cc ½; 2 data or deletion file ∥ txn cs 1; 3 manifest cs 1; 4 reply cc ½ | 0.6 ms | 60 ms | 0.45 s | 0.19 s |
| P follow, per edit (to the job's first read) | O's steps 1–3, then notice cn ½ in parallel with O's reply (requests §6d P); to the durable output + publish cn ½ (idle flush, P13) + data ∥ txn cs 1 + manifest cs 1: 0.825 s (T3), 0.305 s (T4) | 0.6 ms | 60 ms | 0.45 s | 0.19 s |
| Q cancel | 1 cancel cc ½; 2 Cancel cn ½; 3 final publish cn ½; 4 wave 1 cs 1; 5 wave 2 cs 1; 6 reply cc ½ | 0.8 ms | 80 ms | 0.60 s | 0.34 s |
| planning error | submit cc ½; error reply cc ½ (plan from memory: 0 store requests) | 0.2 ms | 20 ms | 0.15 s | 0.15 s |
| definition error | none: raised in the client | 0 | 0 | 0 | 0 |

Self-check of C at T4: 4 × 0.075 + 0.17 + 2 × 0.02 = 0.51 s.

### 0.3 Request counts per template (requests §6c)

| Template | Messages | Store requests | Request time T3 | Request time T4 |
|---|---|---|---|---|
| A (1 output, 1 input) | submit, job_done | 1 tag on the path + T_in = 1 tag after the reply: 2 | 2 × 0.15 + 0.15 = 0.45 s | 2 × 0.02 + 0.15 = 0.19 s |
| C | submit, job_done, lease, publish + ack, ⌈D⌉ progress (D ≤ 1 s: 1) | node 1–3 (input, 0–2 cache pages); coordinator 3 tables × 3 = 9 commits + 1 output tag + 2 input tags = 12; total 13–15 | 13–15 × 0.15 + 0.45 = 2.40–2.70 s | 1–3 × 0.17 + 12 × 0.02 + 0.45 = 0.86–1.20 s |
| +1 table in a cycle | — | +3 (data, txn, manifest), 0 steps | +0.45 s | +0.06 s |
| +L | — | +3 for the dependent table (+1 tag if it is an output) | +0.45–0.60 s | +0.06–0.08 s |
| O | request + reply | 3 | 0.45 + 0.15 = 0.60 s | 0.06 + 0.15 = 0.21 s |
| planning error | submit + reply | 0 | 0.15 s | 0.15 s |

"The three tables" of C are the output table (or, for a column, the table whose fragment the
cell file is committed on as a `DataReplacement`), the op's cache `cache:<op>`, and `fg.calls`
(requests §6c "Boot"). Two or more op field sets committed on existing fragments of one table
in one cycle are one `DataReplacement` each, in sequence: + 2 cs steps per extra field set
(interfaces.md §5.3 step 2, requests §6d F).

### 0.4 Three kinds of error, never mixed

- **Definition time** (definition error): `fg.op`, `fg.Batch`, `fg.secret`, `@fg.graph`, op calls,
  `p.table`/`p.view`/`p.worker` argument checks. Raised in the client, 0 requests
  (`python/fieldgraph/graph/ops.py:120–227`, `:384–453`; `project.py:241–250`, `:374–391`, `:423–442`).
- **Planning** (planning error): the `p.run` docstring list. One submit and its reply; no job row, no
  recipe, no lease, no store request in the target (the coordinator plans from memory,
  step4 §6 "Coordinator"). Today these come from `crates/coordinator/src/coordinator.rs:169`,
  `:336`, `:566`, `:1180`, `:1559`, `:1632`, `crates/coordinator/src/streaming.rs:581`,
  `:610`, `crates/graph/src/index.rs:103`, `project.py:575`.
- **Mid-job**: errors that depend on rows (a `cost=` column of a live table at its first
  batch, design §3.1; an unplaceable worker once its op has rows, `docs/features/workers.md`
  "Placement"; a row failing all attempts). These are `fg.errors` rows and a job status, not
  planning errors.

### 0.5 Definition-time requests today, and in the target

Today, on a cluster, several definitions call the coordinator at once, one round trip each
(`apps/py/src/client.rs:316` `declare`, `:330` `set_index`, `:341` `define_view`, `:337`
`open_store`, `:356` `sync_literal` over the data node), and `p.table`/`p.view` call
`set_index` on every call (`project.py:257`, `:401`). Target: a definition that only names
a writer or a stored view sends nothing; its `index=`, `doc=`, `store=` and `disk_cache=`
ride in the run request (design §3.9 "Defining nodes and workers runs nothing";
`docs/features/graph.md` "Defining nodes sends nothing"). Definitions that must reach the
catalog on their own keep one request: an editable table (literal rows or `None`, template
O or one cc round trip), a `store=False` view (graph.md: it "reach[es] the catalog when
defined"), and a new `store=` root (its probe, design §8 "Other store roots").

---

## 1. `fg.op` shapes

### UA001. 1→1 column, first run on a warm node
- User does: `t = p.table("t", [{"id": "a", "x": 1}])`; `t["y"] = fg.op(double)(t.x)`;
  `p.run(t.y).wait()` with `def double(x: int) -> int`.
- Expected: job `succeeded`; `SELECT y FROM t` → `[2]`; one `fg.calls` row (`rows_in` 1,
  `rows_out` 1, `rows_cached` 0); `fg.recipes` has (`t`, `y`, op key, current); `fg.ops`
  has `double` current; `cache:double` has one entry.
- Data moves: input fragment store → node (ns GET); row → worker over shm (Batch/Result/
  Release); cell, cache entry and call row inline in the publish (each under 256 KB) node →
  coordinator; coordinator → store (cell file of the fragment as a `DataReplacement`, cache
  `Append`, `fg.calls` `Append`; interfaces.md §4.2, §5.3 step 2: no per-cycle `Merge`, the only
  `Merge` is `add_columns` once per op definition).
- Requests, step by step: template C. 1 submit cc ½. 2 lease cn ½. 3 input fragment GET ∥
  `cache:double` unindexed tail GET ns 1 (worker warm, step4 §6). Op over shm. 4 publish cn ½.
  5 wave 1: `t` cell file ∥ txn, cache data ∥ txn, `fg.calls` data ∥ txn, cs 1. 6 wave 2: 3
  manifests ∥ tag of `t`, cs 1. 7 job_done cc ½. Beside: tags of the 2 inputs after the reply,
  1 progress.
- Counts: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4), 100 ms (T2), 1.0 ms (T1); plus op time. With an index page miss: 8 steps, +0.15 s (T3), +0.17 s (T4).
- Invariants / owner rules: invariant #6, #9, #39; invariants.md:18 (fast boot), :20 (per column);
  performance-target-80pct (≥75% of floor at 0.2/20/150 ms).
- Today's code: table stage `crates/node/src/execution/stages/table.rs`, misses to the worker
  `stages/misses.rs`; commit log with one log in flight (`crates/node/src/commit_log.rs`,
  step4 §2); planning opens tables and tags inputs on the path (`coordinator.rs:476–481`,
  `:799–806`, `:908–914` per step4 §2). About 39 round trips to the first row today (step4 §7.1).
- Target module: Stage driver (node); Publish and group commit (coordinator); Coordinator:
  planning (requests §7).
- Covered by test: `tests/test_graph.py::test_unnamed_columns_compute_when_consumed` (partial);
  `tests/test_jobs.py::test_a_per_row_call_counts_its_rows_and_hits`. Request counts: none: new
  test needed: `test_boot_one_row_makes_at_most_15_store_requests_and_7_steps` (StoreProxy,
  `tests/conftest.py:118` per step4 §8.2).

### UA002. 1→1 rerun with nothing new
- User does: UA001's script again, unchanged.
- Expected: `succeeded`; no worker started, no Lance commit; one `fg.calls` row for the op
  with `rows_cached` 1 (design §3.4 "Calls": hits are one row per op); a new `fg.jobs` row
  whose outputs are tagged.
- Data moves: none. Coverage in coordinator memory says every (column, fragment) is covered
  (redesign.md rule 9).
- Requests, step by step: template A. 1 submit cc ½. 2 tag PUT of `t` cs 1 (`create`, not
  update-then-create, step4 §4.4). Catalog commit (local). 3 job_done cc ½. Beside: input tags.
- Counts: requests 4 (2 messages, 2 store, 1 of them on the path); request time 0.45 s (T3), 0.19 s (T4); sequential steps 3; path 0.30 s (T3), 0.17 s (T4), 40 ms (T2), 0.4 ms (T1).
- Invariants / owner rules: invariant #28 (no copies on rerun); performance-target-80pct ("work
  scales with change, not table size").
- Today's code: `coordinator.rs:1297` `check_noop` and `:1339` `end_noop`; still about 41
  round trips (step4 §7.3) from opens, `set_index`, cache snapshots (`coordinator.rs:799–806`).
- Target module: Coordinator: planning (coverage in memory); Catalog.
- Covered by test: `tests/test_cache.py::test_rerun_recomputes_nothing`;
  `tests/test_jobs.py::test_an_unchanged_rerun_adds_one_call_per_op_of_every_shape`. Request
  count: none: new test needed: `test_a_rerun_with_nothing_new_makes_one_tag_put_per_output`.

### UA003. 1→1 after 1,000 rows were appended
- User does: after UA001, `t.append([{"id": str(i), "x": i} for i in range(1000)])`, then
  `p.run(t.y)`.
- Expected: only the 1,000 new rows compute; `fg.calls.rows_in` 1,000 summed over its batches;
  `fg.edges.read` counts only the new rows (design §8 "fg.edges"); old rows untouched.
- Data moves: the append is template O (UA044). In the job: only the new fragment is read
  (coverage per (column, fragment)), batches over shm, no network between batches.
- Requests, step by step: template D = C exactly while the new fragment ≤ 64 KB and the
  cells ≤ 256 KB (requests §6d D); above that, template G.
- Counts: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4), 100 ms (T2), 1.0 ms (T1); plus 1,000 × op time / processes; ⌈D⌉ progress messages beside the path.
- Invariants / owner rules: redesign.md rule 9; performance-target-80pct; invariants.md:10.
- Today's code: `current_cells` handles only a leaf table on one machine
  (`stages/table.rs:688` per redesign.md rule 9); elsewhere a rerun reads whole inputs.
- Target module: Coordinator: planning (coverage); Stage driver.
- Covered by test: `tests/test_cache.py::test_a_rerun_after_an_append_reads_only_the_new_rows`,
  `::test_new_rows_compute_alone`, `::test_a_rerun_reads_only_the_rows_appended_since`.

### UA004. 1→N op: a Table whose rows get `_parent`
- User does: `def split(text: str) -> Iterator[dict]: yield {"w": …}` (no `id` field);
  `words = p.table("words", fg.op(split, key=None)(t.text))`; `p.run(words)`.
- Expected: one row per yield; `_parent` = the parent's `_id`; `_id` = `<parent>:<index>`
  (design §3.3 "IDs"); `_pos` = parent position then index; one `fg.calls` row per computing
  parent (design §3.4 "Calls"); a recomputed parent leaves exactly its new children in one
  version (invariant #13).
- Data moves: parent rows store → node; worker yields over shm; children inline in the
  publish (or a node-PUT file over 256 KB); `Append` to `words`, `cache:split` entry per parent
  holding its children (`docs/features/execution.md` "Expand").
- Requests, step by step: template C with `words` as the output table (Append instead of
  DataReplacement). Same 7 steps.
- Counts: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4).
- Invariants / owner rules: invariant #10, #13; invariants.md:16 (one to many).
- Today's code: `crates/node/src/execution/stages/expand.rs` (old children deleted before new
  ones are written).
- Target module: Stage driver (1→N variant).
- Covered by test: `tests/test_tables.py::test_one_to_many_ids_parents_and_order`,
  `::test_deleting_a_parent_removes_its_children`;
  `tests/test_cache.py::test_a_refreshed_1_to_n_parent_keeps_only_its_new_children`.

### UA005. `key=` names the id field of yields
- User does: `fg.op(fetch_items, key="sku")(t.url)` whose records carry `sku`; also the default
  `key="id"` with records that carry `id`.
- Expected: `_id` = the record's `sku` (or `id`); a record missing the field, or with it None,
  gets `<parent>:<index>` (stub `op` "key"); `key=` is in the op key (design §4 "Options").
- Data moves: as UA004.
- Requests, step by step: as UA004 (template C).
- Counts: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4).
- Invariants / owner rules: invariant #7 (duplicate `_id` checks), #27.
- Today's code: `ops.py:190` rejects `key=` other than `"id"` on an op that does not yield
  (a definition error); the id derivation is in the node runtime (unverified: exact file; settle by grepping
  `key` in `stages/expand.rs`).
- Target module: Stage driver; Python package (`fg.op`).
- Covered by test: `tests/test_tables.py::test_key_field_gives_the_id`;
  `tests/test_graph.py::test_key_is_for_ops_that_yield`.

### UA006. Duplicate `_id` from yields fails the job, `key=None` fixes it
- User does: a 1→N op whose records carry the same `id` under two parents; `p.run(out)`;
  then the same op with `key=None`.
- Expected: first run `failed` with a `DuplicateId` row in `fg.errors` naming the id and the
  op (design §3.3; `docs/features/tables.md` "Upserts by `_id`"); with `key=None` (a new op
  key) ids are `<parent>:<index>` and the job `succeeded` (redesign.md §6 "`key=None` is the
  fix for duplicate ids").
- Data moves: as UA004; the duplicate is found where the rows are written.
- Requests, step by step: template C; the failing publish part carries the error rows; the
  coordinator's commit check refuses the duplicate (invariant #7: "every write that can insert an
  `_id` … carries an id filter the coordinator checks"). unverified: whether the target checks
  on the node (within its fragments) or at the coordinator's commit; settle in the Publish and
  group commit design before coding. Superseded by interfaces.md §5.2 step 2b: the coordinator
  checks each part against a per-(job, table) hash set and `__fg_id_idx` and fails it with
  `DuplicateId`; the node checks within its batch first.
- Counts: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4).
- Invariants / owner rules: invariant #7.
- Today's code: `_id` index probe per commit (`docs/features/tables.md` "Upserts by `_id`").
- Target module: Publish and group commit; File writer.
- Covered by test: `tests/test_tables.py::test_a_duplicate_id_across_parents_fails_the_job_with_a_reason`,
  `::test_a_new_parent_yielding_an_existing_id_fails_the_job`,
  `::test_a_duplicate_id_across_commits_of_one_job_fails_it_with_a_reason`.

### UA007. N→M streaming op: a Table from one call over a stream
- User does: `def dedup(rows: Iterator[dict]) -> Iterator[dict]`; `out = p.table("out",
  fg.op(dedup)(t))`; `p.run(out)`; rerun unchanged.
- Expected: one call; yields in yield order; `_id` `<call>:<index>` without the key field;
  rerun: same call key and finished → hit, nothing runs, `fg.calls` row with `rows_cached` 1
  (design §3.5 table).
- Data moves: `t` rows store → node → worker by `Read`/`Rows` over shm; yields carry
  `_cursor` (input read positions).
- Requests, step by step: first run: template C + L. Yields carry a cursor, so their part is
  a dependent part committed after the input rows it covers (step4 §4.3); `t` here is
  unlisted and already committed, so its covering version is known at lease time and the part
  can go in wave 1. unverified: whether a cursor over an already-committed input still needs
  the dependent wave; step4 §4.3 says a part names what it depends on, and an input committed
  before the job depends on nothing new. Settle: if the dependency is already satisfied, the
  part commits in wave 1 (template C); else C + L. Rerun: template A.
  Superseded by interfaces.md §5.2 step 5 / §5.4: a part whose `depends_on` is already met
  goes to the ready queue at receipt, so here it is template C (U1 settled).
- Counts: first run, if the cursor part needs no dependent wave (open item U1): requests 18–20, request time 2.40–2.70 s (T3), 0.86–1.20 s (T4), sequential steps 7, path 0.75 s (T3), 0.51 s (T4); else (C + L) requests 21–24 (5 messages, 16–19 store), request time 2.85–3.30 s (T3), 0.92–1.28 s (T4), sequential steps 9, path 1.05 s (T3), 0.55 s (T4). Rerun (A): requests 4, request time 0.45 s (T3), 0.19 s (T4), sequential steps 3, path 0.30 s (T3), 0.17 s (T4).
- Invariants / owner rules: invariant #4, #5, #12; invariants.md:13 (stream first).
- Today's code: `stages/stream.rs`, `stages/feed.rs` (first-pass cursors 0 at `feed.rs:354–355`,
  call cursor from `latest_version` at `feed.rs:216–227`, per step4 §4.3).
- Target module: Stage driver (N→M variant); `resume=`, `_cursor`, rewinds.
- Covered by test: `tests/test_streaming.py::test_n_to_m_gives_a_table`,
  `::test_rerun_is_a_hit_and_a_new_row_is_a_new_call`,
  `::test_version_as_of_a_call_is_what_it_read`.

### UA008. N→1 op: a Value
- User does: `def mean(xs: Iterable[float]) -> float`; `m = fg.op(mean)(t.x)`; `p.run(m)`;
  `p.get(m)`.
- Expected: one call reading the whole stream; `p.get(m)` returns the float; the Value is kept
  with its call record whether named or not, so an unchanged rerun hits (design §4 "An N→1
  Value is kept with its call record either way").
- Data moves: column `x` store → node → worker over shm; the return value goes inline in the
  publish as the call's result; `p.get` reads it back (cc request, or a data-node read for a
  blob value, design §3.9).
- Requests, step by step: template C + L (requests §6c "Set-based view or N→1 in the job":
  +2): the call-end record commits after the input parts it covers. With an input committed
  before the job (unlisted), the same open question as UA007 applies. `p.get`: 1 cc request
  (½ + ½), not part of the job.
- Counts: C + L: requests 21–24 (5 messages, 16–19 store); request time 2.85–3.30 s (T3), 0.92–1.28 s (T4); sequential steps 9; path 1.05 s (T3), 0.55 s (T4) (template C if U1 settles the other way). `p.get` adds 1 request, 0.15 s (T3, T4).
- Invariants / owner rules: invariant #17 (a `Succeeded` record never before its rows).
- Today's code: `project.py:777–811` `p.get`; value calls through `stages/stream.rs`
  (unverified: the reduce stage file; settle by grepping `reduce` in `crates/node/src/execution`).
- Target module: Stage driver (N→1 variant); Publish (call end ordering).
- Covered by test: `tests/test_streaming.py::test_n_to_1_gives_a_value`,
  `::test_column_to_a_stream_parameter`; `tests/test_cache.py::test_an_n_to_1_call_that_hits_reads_no_rows`.

### UA009. 1→1 with a stream parameter: each row reads a stream in full
- User does: `def plus_count(x: int, xs: Iterable[dict]) -> int`; `t["y"] =
  fg.op(plus_count)(t.x, xs=s)`; `p.run(t.y)`.
- Expected: each row of `t` gets `x + len(s)`; the stream's identity is in each cell key
  (design §4 "Per-row nodes"); a new row of `s` changes every cell's key, so every row
  recomputes. With `s` computed in the same job, the op waits for `s` to end (design §3.4
  "waits for complete input"); in a follow job downstream of a followed node it is a planning
  error (UA061).
- Data moves: `t` rows and `s` rows store → node; each per-row call's `Read`s of `xs` are
  answered from the node's stream feed over shm; per-row calls with a stream parameter run on
  the home node (`docs/features/workers.md` "Generator calls and stream parameters").
- Requests, step by step: template C; step 3 reads `t`'s and `s`'s fragments in parallel
  (one ns step).
- Counts: requests 19–21 (5 messages, 14–16 store: one more input GET and one more input tag than C); request time 2.70–3.00 s (T3), 1.05–1.39 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4).
- Invariants / owner rules: invariant #12 (rows in table order, same on every reread).
- Today's code: shape `row_stream` chosen at `ops.py:446`; stream feed `stages/feed.rs`.
- Target module: Stage driver (1→1 with stream variant).
- Covered by test: `tests/test_streaming.py::test_row_plus_stream_reads_the_stream_in_full_per_row`.

### UA010. 1→N with a stream parameter
- User does: `def pairs(x: int, xs: Iterable[dict]) -> Iterator[dict]`; `out =
  p.table("pairs", fg.op(pairs)(t.x, xs=s))`; `p.run(out)`.
- Expected: for 3 rows of `t` and 7 of `s`, 21 rows; children get `_parent` of their `t` row.
- Data moves: as UA009, children appended as in UA004.
- Requests, step by step: template C (output `pairs`, Append), step 3 reads both inputs.
- Counts: requests 19–21 (5 messages, 14–16 store); request time 2.70–3.00 s (T3), 1.05–1.39 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4).
- Invariants / owner rules: invariant #13.
- Today's code: shape `expand_stream` at `ops.py:440`.
- Target module: Stage driver (1→N with stream variant).
- Covered by test: `tests/test_streaming.py::test_row_plus_stream_reads_the_stream_in_full_per_row`
  (the `pairs` half).

### UA011. `stream=` marks a parameter of an unannotated function
- User does: `def count_rows(examples): return len(list(examples))`;
  `n = fg.op(count_rows, stream=["examples"])(t)`; `p.run(n)`; also `stream="examples"` (a
  str) and `stream=["nope"]`.
- Expected: the named parameter is a stream; `p.get(n) == 7`; `stream=` is in the op key
  (design §4 "Options"). `stream="examples"` → `TypeError` "stream= is a sequence of
  parameter names" (`ops.py:135`); an unknown name → `ValueError` (`ops.py:147`); both definition error.
- Data moves: as UA008.
- Requests, step by step: as UA008; errors: definition error.
- Counts: run: as UA008. The errors: requests 0; request time 0 s; sequential steps 0; path 0 s.
- Invariants / owner rules: redesign.md §6 "Unchanged on purpose: `stream=` (lambdas,
  `functools.partial` and library functions have no annotations to read)".
- Today's code: `ops.py:144–151`.
- Target module: Python package (`fg.op`).
- Covered by test: `tests/test_streaming.py::test_stream_marked_by_name_or_per_row`. Error
  strings: none: new test needed: `test_stream_option_takes_a_sequence_of_known_parameter_names`.

### UA012. Source: a generator with no table input
- User does: `def crawl(day: str) -> Iterator[Page]`; `pages = p.table("pages",
  fg.op(crawl)("2026-11-25"))`; `p.run(pages)`; rerun; then a code edit of `crawl` and
  `p.run(downstream)` that does not list `pages`.
- Expected: one call; rerun with the same call key replays nothing new (hit); a source runs
  only when listed, so after the code edit an unlisted `pages` is read as stored, with no
  planning error (sources are roots, design §3.4 "Exempt").
- Data moves: worker yields chunks of 256 yields or 50 ms (`docs/features/execution.md`
  "Source"); rows inline or node-PUT, Append to `pages`.
- Requests, step by step: template C without the input GET (no input; step 3 is only the
  cache tail GET if `cache:crawl` is not on disk, else no ns step): C minus 0–1 ns. Rerun: A.
- Counts: requests 16–18 (5 messages, 11–13 store: no input GET, one input tag); request time 2.10–2.40 s (T3), 0.67–1.01 s (T4); sequential steps 6–7; path 0.60–0.75 s (T3), 0.34–0.51 s (T4). Rerun (A): requests 4, request time 0.45 s (T3), 0.19 s (T4), sequential steps 3, path 0.30 s (T3), 0.17 s (T4).
- Invariants / owner rules: rework-proposal-v2 "sources" (api-rework-approved note).
- Today's code: `stages/source.rs`; `python/fieldgraph/workers/inprocess.py:753` `_SourceRun`.
- Target module: Stage driver (source variant).
- Covered by test: `tests/test_tables.py::test_source_yields_of_and_result`;
  `tests/test_jobs.py::test_a_source_is_one_call`, `::test_a_source_whose_code_changed_is_read_as_stored`.

### UA013. Never-ending source in a follow job (a schedule)
- User does: `ticks = p.table("ticks", fg.op(clock)(period=60))` where `clock` yields forever;
  `p.run(report_table, follow=True)`; later `job.cancel()`.
- Expected: downstream runs once per tick; the job survives client exit and restarts (design
  §3.4 "Continuous jobs"); cancel ends it `cancelled`.
- Data moves: each tick's row in process to the downstream stage; publishes per fragment or
  per `commit_interval` (10 s), beside the path (step4 §4.1).
- Requests, step by step: start: template C up to the lease and first input. Per tick: 0
  network steps to the first downstream row (in process); durability beside the path, one
  commit cycle per `commit_interval`: 1 publish + X × 2 store requests (data, manifest; no txn file, interfaces.md §5.3) per 10 s (requests §6c
  "c ≤ 1 + ⌈D / interval⌉"). End: template Q.
- Counts: start as C. Per 10 s of running: requests 1 publish + 10 progress + 3X store (X = tables touched); request time 0.15 + 0.75 + 0.45X s (T3), 0.15 + 0.75 + 0.06X s (T4); 0 sequential steps per tick. Cancel (template Q, 1 node, X = 3): requests 13 (cancel, Cancel, final publish, 9 commits, 1 tag); request time 1.875 s (T3), 0.575 s (T4); sequential steps 6; path 0.60 s (T3), 0.34 s (T4).
- Invariants / owner rules: invariant #18, #20, #35; redesign.md rule 12 (outside input waits
  have no deadline).
- Today's code: cancel flag polled every 200 ms (`runtime.rs:236–242`, step4 §2).
- Target module: Stage driver; `follow=True`; Publish.
- Covered by test: `tests/test_jobs.py::test_a_never_ending_source_runs_downstream_once_per_tick`;
  `tests/test_workers.py::test_continuous_job_survives_a_node_restart`.

## 2. Classes, async, batching

### UA014. Class op with plain `init`, loaded once per process, reused by the next job
- User does: `class Asr: def __init__(self, model: str) …; def __call__(self, audio: Path) -> str`;
  `t["text"] = fg.op(Asr, init={"model": "large-v3"})(t.audio)`; `p.run(t.text)`; append rows;
  `p.run(t.text)` again.
- Expected: `__init__` runs once per worker process (design §3.1 "Classes"); `init` values
  are in the op key (`test_init_enters_the_key`); the second job reuses the same process
  (same pid in `fg.workers`, one `started`, step4 §8.6); `close()` runs before the process
  exits, 5 minutes after the project's last job on the node (stub `op`).
- Data moves: as UA003; the model stays loaded in the worker.
- Requests, step by step: both jobs template C/D; no cold start on the path in job 2.
  A cold start in job 1 overlaps the input read (step4 §6 "Warm workers").
- Counts: each job: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4); plus op time; job 2 has no model load time.
- Invariants / owner rules: invariants.md:5 (stateful classes), :18 (fast boot).
- Today's code: step4 §6 names `Reap::Plain` (`node/leases.rs:304–308`) stopping
  plain-function processes at job end; `grep -rn Reap crates/` finds nothing today.
  unverified: whether plain-function workers are still reaped at job end; settle by reading
  the job-end path in `crates/node/src/node/leases.rs`. Env check by `python -c` per lease
  (`crates/node/src/env.rs:70`).
- Target module: Node host: workers (warm reuse); Workers: pool, admission, warm reuse.
- Covered by test: `tests/test_graph.py::test_class_loads_once_per_process`,
  `::test_init_enters_the_key`; `tests/test_workers.py::test_class_loads_once_per_process`,
  `::test_the_next_job_reuses_the_processes_and_idle_ones_close`,
  `::test_a_process_holding_a_class_instance_outlives_a_later_job_of_plain_ops`.

### UA015. Class op whose `init` holds a Value (a trained model)
- User does: `model = fg.op(fit)(train)` (a generator returning a model: `.result`) or an N→1
  call; `t["pred"] = fg.op(Model, init={"model": fit_call.result})(t.x)`; `p.run(t.pred)`.
- Expected: the Value is resolved before the class loads; its call identity is in the op key
  (design §3.1 "Classes"; redesign.md rule 1 "`init=` Values by call identity"). If the call
  is listed in the same job, the per-row op waits for it (a node waiting for complete input);
  else its committed value is read. An `init` value that is not a call result → `TypeError`
  "init … must be the result of a call" (`ops.py:199`, definition error); `init=` on a function → definition error
  (`ops.py:129`). A stored recipe whose op takes `init` Values cannot run from another script
  (design §3.1 "Running a stored recipe").
- Data moves: the value travels as the key of the call that produced it; the worker reads it
  through its node (`docs/features/workers.md` "Value arguments"), from the node's memory if
  produced on the same node in this job, else from the store.
- Requests, step by step: unlisted producer: template C, plus the value read on the node in
  step 3 (parallel, ns 1). Listed producer: its call first; its value is handed in process to
  the per-row stage (no store read); the per-row cells' parts depend on the call-end part
  (+L).
- Counts: unlisted producer: requests 18–20, request time 2.40–2.70 s (T3), 0.86–1.20 s (T4), sequential steps 7, path 0.75 s (T3), 0.51 s (T4). Listed producer (C + L): requests 21–24, request time 2.85–3.30 s (T3), 0.92–1.28 s (T4), sequential steps 9, path 1.05 s (T3), 0.55 s (T4), plus the producer's compute.
- Invariants / owner rules: invariant #17.
- Today's code: `ops.py:195–200`; `tests/test_graph.py:643`.
- Target module: Stage driver; Op version (Python).
- Covered by test: `tests/test_graph.py::test_init_values_are_resolved_before_the_class_loads`,
  `::test_a_column_waiting_for_a_value_computed_from_its_own_table_is_a_planning_error`.

### UA016. `async def` with `concurrency=N`
- User does: `async def fetch(x: int) -> int`; `t["y"] = fg.op(fetch, concurrency=8)(t.x)`.
- Expected: at most 8 calls in flight per worker process (design §3.1 "async def");
  `concurrency` is placement only, not in the key (design §4 "Options"). `concurrency=2` on a
  plain `def` → `ValueError` "concurrency= is for async def functions" (`ops.py:194`, definition error).
- Data moves: as UA003; the process holds up to two batches (one computing, one queued) and
  runs N calls of the computing batch concurrently (step4 §3.2: "`concurrency=` keeps its
  meaning (threads per process); 2 is queue depth, not parallelism").
- Requests, step by step: template C/D.
- Counts: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4); throughput min(op rate × 8, d × B / L) per requests §6e.
- Invariants / owner rules: invariants.md:9 (batching), invariant #27.
- Today's code: one request per process at a time (`crates/node/src/pool.rs:134`, `:151`
  `busy`; step4 cites `pool.rs:109–117`); threads per process `misses.rs:400–404` (step4 §3.2).
- Target module: Stage driver; Node host (two batches per process).
- Covered by test: `tests/test_graph.py::test_async_with_concurrency`,
  `::test_async_concurrency_is_the_limit`.

### UA017. Async generator as a 1→N op
- User does: `async def async_split(text: str) -> Iterator[dict]` with `await` between yields;
  `p.table("words", fg.op(async_split, key=None)(t.text))`.
- Expected: same as UA004 (async works for any shape, design §3.1).
- Data moves: as UA004.
- Requests, step by step: as UA004 (template C).
- Counts: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4).
- Invariants / owner rules: as UA004.
- Today's code: `ops.py:150–153` (`isasyncgenfunction` makes it a generator and async).
- Target module: Stage driver; worker process (Python package).
- Covered by test: `tests/test_graph.py::test_async_generators_are_1_to_n`.

### UA018. `batch=fg.Batch(max_items, max_wait_ms)`: lists in, list out
- User does: `fg.op(embed, batch=fg.Batch(max_items=32, max_wait_ms=50))(t.text)` where
  `embed(texts: list[str]) -> list[list[float]]`; tables `a` and `b` both call it with the same
  plain arguments in one job.
- Expected: the function gets lists of ≤ 32 and returns equal-length lists; rows of `a` and
  `b` share one queue (`docs/features/batching.md` "One queue per op and arguments"); keys and
  values do not depend on packing (rule 5; `test_batch_options_do_not_change_keys`); 1,000 rows
  give at most 1,000/50 + 4 calls at `max_items=50` (`test_batched_rows_never_go_one_by_one`).
  `batch=` on a generator or with a stream parameter → definition error (`ops.py:159`).
- Data moves: rows to the node's queue, batches over shm.
- Requests, step by step: template C/D. Non-network wait on the path: the queue waits until
  4 × `max_items` rows or `max_wait_ms` since its oldest row (`batching.md` "Window"), so the
  last partial window adds up to `max_wait_ms` (50 ms default) to the path. Name it as a
  step-free wait.
- Counts: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4); plus up to `max_wait_ms` (50 ms default) at the tail, not a request.
- Invariants / owner rules: invariants.md:9; batch-where-possible note (owner wants batched
  generation).
- Today's code: `crates/node/src/batching.rs:85` `spawn`, `:92` `submit`, `:224` `pack`.
- Target module: Stage driver (`batch` with cost).
- Covered by test: `tests/test_graph.py::test_batch_receives_lists`,
  `::test_rows_of_several_tables_share_one_queue`, `::test_batched_rows_never_go_one_by_one`,
  `::test_batch_options_do_not_change_keys`.

### UA019. `Batch(max_cost=, cost="column")`
- User does: `fg.op(tts, batch=fg.Batch(max_items=16, max_cost=600, cost="chars"))(t.text)`,
  `chars` a numeric column of `t`; also `cost="lang"` (a string column) and a cost column of a
  table written in the same job.
- Expected: windows sorted by cost and cut at 16 rows and 600 total; a row alone above 600 is
  a batch of one (`batching.md` "Window"). `cost=` naming a missing or non-numeric column of
  a committed table → planning error before any op runs (design §3.1); of a table live or written in the
  job → error at its first batch (mid-job). `max_cost` without `cost` → definition error (`ops.py:46`).
  A column None so far runs (counts 0).
- Data moves: as UA018; the cost column travels with the batch.
- Requests, step by step: run: template C/D; bad column on a committed table: planning error (the
  coordinator knows the table's schema from its heads, 0 store requests); live table: C up
  to the first batch, then the job ends `failed` (Q-like end: final publish, waves, reply).
- Counts: run: requests 18–20, request time 2.40–2.70 s (T3), 0.86–1.20 s (T4), sequential steps 7, path 0.75 s (T3), 0.51 s (T4). Bad column of a committed table: requests 1, request time 0.15 s (T3, T4), sequential steps 1, path 0.15 s (T3, T4).
- Invariants / owner rules: correctness-backlog "Planning checks (c)".
- Today's code: `crates/node/src/execution/stages/misses.rs:246` `check_cost` (on the node,
  at plan time of the stage).
- Target module: Cache keys, recipes, planning errors (Rust); Stage driver.
- Covered by test: `tests/test_graph.py::test_batch_cost_packs_by_max_cost`,
  `::test_batch_cost_naming_no_numeric_column_fails_before_any_op_runs`,
  `::test_batch_cost_naming_a_column_none_so_far_runs`.

### UA020. `Batch(cost=fn)`
- User does: `fg.Batch(max_items=8, max_cost=100, cost=lambda text, **_: len(text))`.
- Expected: the worker calls `fn(**row)` once per request over all its rows
  (`batching.md` "Cost"); packing as UA019. `cost=` of another type → `TypeError` (`ops.py:48`).
- Data moves: the costs are computed in the worker, returned with the request
  (unverified: whether the cost call is its own shm round trip before packing; settle by
  reading `misses.rs` around the `cost` call).
- Requests, step by step: template C/D; 0 network.
- Counts: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4).
- Invariants / owner rules: rule 5.
- Today's code: `batching.rs:92` (`submit(input, costs)`).
- Target module: Stage driver.
- Covered by test: `tests/test_graph.py::test_batch_cost_function_is_called_with_the_row`;
  `tests/test_workers.py::test_batch_costs_are_computed_by_the_worker`.

### UA021. Out of memory in a batch: split in half, retries untouched
- User does: a batched op that raises `torch.cuda.OutOfMemoryError` above 2 rows, or a worker
  OOM-killed by its cgroup (`memory=`).
- Expected: the queue splits the batch in half and sends both; splits do not use `retries`;
  in-flight batches halve, then grow back 1 per 8 fitting batches; one row that does not fit
  alone fails after `retries` attempts as one `fg.errors` row, `error_type` its exception
  type (`batching.md` "Out of memory"); job `partial`.
- Data moves: as UA018; a killed process restarts (0.1 s doubling to 5 s,
  `workers.md` "Starting and restarting").
- Requests, step by step: template C/D; 0 network per split.
- Counts: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4); plus split compute; 0 requests per split.
- Invariants / owner rules: invariant #26 (a failed cell has no cache entry), #38 (`partial`).
- Today's code: `batching.rs` (`fit`, `:53`).
- Target module: Stage driver (batch queue).
- Covered by test: `tests/test_graph.py::test_out_of_memory_splits_the_batch_in_half`,
  `::test_a_row_that_does_not_fit_alone_is_an_error`;
  `tests/test_workers.py::test_an_oom_killed_batch_is_split_until_it_fits`;
  `tests/test_redesign_repro.py::test_an_onnx_out_of_memory_batch_is_split`.

## 3. Streaming options

### UA022. `by=` routes all rows of one key to one call
- User does: `def quota(rows: Iterator[dict]) -> Iterator[dict]` keeping a per-key counter;
  `fg.op(quota, by="speaker")(t)` on a worker with `count=4`.
- Expected: rows with equal `speaker` go to the same call, in table order; one call per bucket
  of keys, so state is keyed by `k` (design §3.1 "by"; correctness-backlog "Docs: by="); keys
  do not depend on `count` (`by` and `count` with `by` are placement, design §4); `by=` without
  a stream parameter → definition error (`ops.py:169`).
- Data moves: stream rows hashed by key to bucket `b` on process `b mod count` across nodes
  (`workers.md` "Generator calls"); in the target a cross-node bucket is fed by a push stream
  with credit (step4 §3.1).
- Requests, step by step: one node: C + L (yields carry cursors). Buckets on 2 nodes: as
  template I: both nodes publish, the coordinator waits for both: still 7 (+2) steps.
- Counts: one node (C + L): requests 21–24; request time 2.85–3.30 s (T3), 0.92–1.28 s (T4); sequential steps 9; path 1.05 s (T3), 0.55 s (T4). Buckets on two nodes: + 1 lease, 1 publish, 1 progress and per edge (push batches + ⌈bytes / 1 MiB⌉ acks + 1 end); same 9 steps and path.
- Invariants / owner rules: invariant #10, #12; rule 5.
- Today's code: lease → home push stop-and-wait `split.rs:342–347` (step4 §2).
- Target module: Stage driver (`by`); Node host (edges between nodes).
- Covered by test: `tests/test_streaming.py::test_by_routes_each_key_to_one_call`,
  `::test_by_quota_continues_and_matches_a_fresh_run`;
  `tests/test_workers.py::test_by_keys_do_not_depend_on_count`,
  `::test_by_partitions_and_ddp_ranks_run_on_their_own_processes`.

### UA023. `count=k` on a streaming op without `by`: one DDP group
- User does: `p.worker("train", ops=[trainer], gpu=1, count=4)`; `run = fg.op(trainer)(ds)`;
  `p.table("metrics", run.of(Metric))`; `p.run(run)`.
- Expected: one call with 4 ranks; rows dealt r, r+4, …; the last `rows mod 4` of a pass go
  to no rank; rank 0's yields are the call's; `count` is in the op key (stub module rule 5;
  design §3.5); the group is stored (design §4 "Which ops store"); a DDP op cannot be kept
  (UA059).
- Data moves: rows → ranks on their nodes by push streams; ranks talk to each other by
  `torch.distributed` (outside Fieldgraph).
- Requests, step by step: template J when the ranks are on another node than the input (12
  steps); on one node, C + L.
- Counts: template J: requests per requests §6c: C's 18–20 + 1 lease + 1 progress + per edge (batches + ⌈bytes / 1 MiB⌉ acks + 1 end) + per checkpoint (1 publish + its file PUTs + 6 store: `blobs.lance` 3, yields 3); request time follows from those counts; sequential steps 12: 1 cc ½, 2 cn ½, 3 ns 1, 4 nn ½, 5 ns 1 (last checkpoint part), 6 ns 1 (complete), 7 cn ½, 8–11 cs 1 × 4, 12 cc ½; path T3 5 × 0.075 + 7 × 0.15 = 1.425 s, T4 4 × 0.075 + nn 0.075 (unverified, §0.1) + 3 × 0.17 + 4 × 0.02 = 0.965 s; plus training.
- Invariants / owner rules: invariants.md:11 (training without special features).
- Today's code: DDP ranks placed by `crates/coordinator/src/server/placement.rs:28` `deal`.
- Target module: DDP groups (`count` on stream ops).
- Covered by test: `tests/test_streaming.py::test_count_without_by_is_one_ddp_call`,
  `::test_group_size_is_part_of_the_op_key`;
  `tests/test_workers.py::test_ddp_group_runs_gloo_and_restarts_whole_when_a_rank_dies`.

### UA024. `retries=`: a failing row is retried, others pass it
- User does: `fg.op(flaky, retries=3)(t.x)` where `flaky` fails twice on one row then succeeds;
  and `retries=1` with a row that always fails.
- Expected: first case `succeeded`, `fg.calls.attempt` 1 for the batch (failed rows retry
  within the call), no `fg.errors` row; second case one `fg.errors` row with `attempts` 1, the
  cell NULL, no cache entry, job `partial`, `wait()` prints per-op counts (design §3.3).
  `retries=0` → definition error (`ops.py:133`). Retries are placement, not in the key.
- Data moves: the row is resent over shm after a backoff (100 ms doubling, at least half the
  failed attempt) that holds no process (design §3.3).
- Requests, step by step: template C. Non-network wait: per-row readers wait at most one
  attempt; ordered readers wait up to `retries × (timeout + backoff)` (design §3.3). Name it as
  a step-free wait on the path when the failing row is the last.
- Counts: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4); plus the backoff when the failing row is last (100 + 200 ms for 3 attempts), not a request.
- Invariants / owner rules: invariant #26, #38; invariants.md:8 (resilient).
- Today's code: retry loop in the table stage (unverified: file; settle by grepping `backoff`
  in `crates/node/src/execution`).
- Target module: Stage driver.
- Covered by test: `tests/test_jobs.py::test_retries_then_success`,
  `::test_failed_rows_are_recorded_once_and_absent_downstream`,
  `::test_a_job_with_failed_rows_is_partial_and_says_where`.

### UA025. `timeout=`: a hanging row fails alone
- User does: `fg.op(slow, timeout=0.5, retries=1)(t.x)` where one row sleeps 60 s; worker
  `count` 1 and 2.
- Expected: the row fails as `TimeoutError` in `fg.errors`; other rows complete; with a
  `timeout=` column, chunks are of the smallest size (1 row unless `batch=` or `concurrency`)
  so a hang holds up no other row while another process is free
  (`docs/features/execution.md` "Chunks"); job `partial`.
- Data moves: as UA024; the hanging process is killed and restarted.
- Requests, step by step: template C; non-network wait ≤ `timeout` per attempt on the path.
- Counts: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4); plus `timeout` × attempts of the last row, not a request.
- Invariants / owner rules: invariant #35 (nothing hangs).
- Today's code: chunk sizing in `stages/table.rs` (`ChunkRows`, execution.md).
- Target module: Stage driver.
- Covered by test: `tests/test_jobs.py::test_timeout_counts_as_a_failure`,
  `::test_a_hanging_row_holds_up_no_other_row`.

### UA026. `resume=`: a streaming call continues over new rows
- User does: `def dedup(rows: Iterator[dict], state: Seen = Seen()) -> Iterator[Seen | dict]`,
  `fg.op(dedup, resume="state")(src)`; run; append 10 rows to `src`; run again.
- Expected: run 2 continues from the last `Seen` yield and reads only the 10 new rows (design
  §3.5 "Continue"); readers in the job get the kept yields then the new ones; the call's
  `fg.calls.cursor` grows; `resume=` makes the op stored (design §4).
- Data moves: only the new fragment is read; yields carry cursors.
- Requests, step by step: C + L (the `resume=` yield and cursor commit after the input rows
  they cover, step4 §4.3); `last_resume` reads committed yields (`call.rs:292–328`, step4 §4.3).
- Counts: requests 21–24 (5 messages, 16–19 store); request time 2.85–3.30 s (T3), 0.92–1.28 s (T4); sequential steps 9; path 1.05 s (T3), 0.55 s (T4).
- Invariants / owner rules: invariant #4, #14, #21; invariants.md:10.
- Today's code: `stream.rs:746–755` (resume from committed cursors), `feed.rs:216–227`.
- Target module: `resume=`, `_cursor`, rewinds.
- Covered by test: `tests/test_streaming.py::test_continue_reads_only_new_rows`,
  `::test_readers_of_a_call_that_continues_get_the_yields_it_keeps`,
  `::test_without_resume_new_rows_make_a_new_call`.

### UA027. `resume=` after a failed attempt
- User does: a trainer `fg.op(train, resume="ckpt")` that raises after its 3rd checkpoint on
  the first attempt.
- Expected: attempt 2 is called with `ckpt` = the last yielded `Checkpoint` and continues from
  that yield's read positions; without `resume=`, the call restarts and its yields are
  replaced (design §3.5 "Failure"); each attempt is an `fg.calls` row.
- Data moves: committed yields read back (inline values from the coordinator's commit, or
  the node's spill if still uncommitted: step4 §4.3 says `last_resume` reads committed yields,
  so the restart waits for the last checkpoint part to commit).
- Requests, step by step: restart inside the job: wait for the checkpoint part's commit
  (publish cn ½ + wave cs 1 + wave cs 1 + ack cn ½ = 3 r at T3 0.45 s, T4 0.19 s), then the
  call continues; job end C + L.
- Counts: per failed attempt: requests +4 (1 publish with ack, 3 store); request time +0.60 s (T3), +0.21 s (T4); sequential steps +4 (½ + 1 + 1 + ½); path +0.45 s (T3), +0.19 s (T4). The job: requests 21–24, request time 2.85–3.30 s (T3), 0.92–1.28 s (T4), sequential steps 9, path 1.05 s (T3), 0.55 s (T4).
- Invariants / owner rules: invariant #14, #16, #46.
- Today's code: rewind and restart `call.rs:332–394` (step4 §4.5).
- Target module: `resume=`, `_cursor`, rewinds.
- Covered by test: `tests/test_streaming.py::test_failure_with_resume_continues_from_the_last_checkpoint`,
  `::test_failure_without_resume_restarts_and_replaces_yields`,
  `::test_a_failed_source_with_resume_continues_from_its_last_page`.

### UA028. `resume=` rewind after an edit of a read row
- User does: run UA026, then `src.update("k3", x=9)` on a row the call already read; run again.
- Expected: the call rewinds to its last yield whose cursor is before that row, then continues;
  its later yields are deleted before anyone reads them (design §3.5; invariant #14); result equals a
  fresh run (`test_rewind_after_an_edit_matches_a_fresh_run`).
- Data moves: the edit is template O; the run reads the edited fragment and the rows after the
  rewind point.
- Requests, step by step: edit: O (4 steps). Run: C + L; the delete of dropped yields is part
  of the same dependent commit (`Delete` kind, step4 §4.1).
- Counts: edit (O): requests 4, request time 0.60 s (T3), 0.21 s (T4), sequential steps 4, path 0.45 s (T3), 0.19 s (T4). Run (C + L): requests 21–24, request time 2.85–3.30 s (T3), 0.92–1.28 s (T4), sequential steps 9, path 1.05 s (T3), 0.55 s (T4).
- Invariants / owner rules: invariant #14, #24.
- Today's code: `live.rs:9–12`, `call.rs:494–521` (step4 §3.3).
- Target module: `resume=`, `_cursor`, rewinds.
- Covered by test: `tests/test_streaming.py::test_rewind_after_an_edit_matches_a_fresh_run`,
  `::test_a_delete_rewinds_only_its_bucket_and_the_others_read_nothing_again`.

### UA029. Several passes: each `iter()` is a new pass from the start
- User does: an epoch trainer `for epoch in range(3): for r in examples: …` over a stream
  produced by a listed op in the same job.
- Expected: every pass reads the same rows in table order (invariant #12, #19); pass 2 starts when
  the producer has ended; a multi-pass trainer over grown input is a new call, not a
  continue (design §3.5 "Who continues").
- Data moves: later passes read the job's ended live log (spilled on the node), never the
  store (step4 §3.3; redesign.md rule 3).
- Requests, step by step: C + L; 0 network for passes 2..n.
- Counts: requests 21–24 (5 messages, 16–19 store); request time 2.85–3.30 s (T3), 0.92–1.28 s (T4); sequential steps 9; path 1.05 s (T3), 0.55 s (T4); 0 requests for passes 2..n.
- Invariants / owner rules: invariant #19.
- Today's code: later passes read `latest_version` without waiting for the producer's flush,
  a live bug (`feed.rs:357–359`, step4 §2).
- Target module: Set-based views, `_parent` join, later passes.
- Covered by test: `tests/test_streaming.py::test_each_iter_is_a_new_pass_in_table_order`,
  `::test_multi_pass_functions_make_a_new_call`. Same rows in a pass under a producer in the
  same job: none: new test needed: `test_every_pass_over_a_stream_produced_in_the_job_sees_the_same_rows`
  (step4 §8.4).

## 4. Errors at definition and at the call

### UA030. `fg.op` option conflicts are definition errors
- User does: each of `fg.op(gen, batch=fg.Batch())` (gen yields), `fg.op(mean_of_stream,
  batch=fg.Batch())`, `fg.op(double, by="k")`, `fg.op(double, concurrency=2)` (plain def),
  `fg.op(double, key="sku")` (does not yield), `fg.op(double, init={"a": 1})` (a function),
  `fg.op(double, retries=0)`, `fg.op(double, timeout=0)`, `fg.op(double, batch=32)`,
  `fg.op(double, bogus=1)`.
- Expected: `ValueError`/`TypeError` at the `fg.op` call, naming the op and the option:
  "batch= is for 1→1 ops only (no yield, no stream parameters)" (`ops.py:159`), "by= needs a
  stream parameter" (`:169`), "concurrency= is for async def functions" (`:194`), "key= names
  the id field of yielded records; this op does not yield" (`:190`), "init= is only for
  classes" (`:129`), "concurrency >= 1, retries >= 1 (attempts) and timeout > 0 are required"
  (`:133`), "batch= takes an fg.Batch" (`:131`); an unknown keyword is a `TypeError` (stub
  "unknown keywords are errors").
- Data moves: none.
- Requests, step by step: definition error: none.
- Counts: requests 0; request time 0 s; sequential steps 0; path 0 s at every topology.
- Invariants / owner rules: stub stability rule (keyword-only options, unknown keywords are
  errors); design §3.1 "Errors at definition time".
- Today's code: `python/fieldgraph/graph/ops.py:120–200`. Correct today; kept as is.
- Target module: Python package (`fg.op`).
- Covered by test: `tests/test_jobs.py::test_definition_time_errors` (batch, by, resume,
  duplicate name); `tests/test_api.py::test_unknown_keywords_are_errors`;
  `tests/test_graph.py::test_key_is_for_ops_that_yield`. Not covered: concurrency on a plain
  def, init on a function, retries/timeout bounds: none: new test needed:
  `test_every_option_conflict_of_fg_op_fails_at_definition`.

### UA031. `resume=` errors at definition
- User does: `fg.op(f, resume="state")` where `state` has no annotation; `resume="nope"`;
  `resume=` on a plain (non-generator) function; on a class, `resume=` naming an `__init__`
  parameter without annotation.
- Expected: `ValueError` naming the op and the parameter: "resume= names 'state', which has no
  type annotation", "resume= names unknown parameter 'nope'", "resume= is for generators"
  (`ops.py:179–188`); for a class, the name is checked against `__init__`'s parameters (the
  actor state, `ops.py:171–181`).
- Data moves: none.
- Requests, step by step: none (definition error).
- Counts: requests 0; request time 0 s; sequential steps 0; path 0 s.
- Invariants / owner rules: design §3.1; design §3.11 "Recovery".
- Today's code: `ops.py:171–188`.
- Target module: Python package.
- Covered by test: `tests/test_jobs.py::test_definition_time_errors` (unannotated only).
  Others: none: new test needed: `test_resume_names_an_annotated_parameter_of_a_generator_or_init`.

### UA032. `fg.Batch` argument errors, including a cost parameter of non-numbers
- User does: `fg.Batch(max_items=0)`, `fg.Batch(max_cost=-1, cost="n")`,
  `fg.Batch(max_cost=10)` (no cost), `fg.Batch(cost=3)`, `fg.Batch(max_wait_ms=-5)`, and
  `fg.op(f, batch=fg.Batch(cost="tags"))` where `f(tags: list[list[str]]) -> list[int]`.
- Expected: `ValueError`/`TypeError` at the call (`ops.py:42–50`); the last one
  `TypeError` "Batch(cost='tags') names a parameter whose values are list, not numbers"
  (`ops.py:164`, design §3.1 fourth definition error).
- Data moves: none.
- Requests, step by step: none (definition error).
- Counts: requests 0; request time 0 s; sequential steps 0; path 0 s.
- Invariants / owner rules: correctness-backlog "Planning checks (c)".
- Today's code: `ops.py:32–56`, `:160–167`.
- Target module: Python package.
- Covered by test: `tests/test_graph.py::test_batch_cost_naming_a_parameter_of_other_values_fails_at_definition`.
  The `Batch(...)` value checks: none: new test needed: `test_batch_arguments_are_checked_when_made`.

### UA033. Two different ops under one name
- User does: (a) `fg.op(gen, name="dup")` then `fg.op(gen, name="dup", key=None)` in one
  process; (b) `t["y"] = fg.op(double, name="same")(t.x)`, `t["z"] = fg.op(plus_one,
  name="same")(t.x)`, `p.run(t.y, t.z)`.
- Expected: (a) `ValueError` "two different ops are named 'dup'; give one a distinct name="
  at the second `fg.op` (same function, other definition: `ops.py:227`). (b) the same
  message when the job is planned (design §3.1 "Two different ops with the same name are
  rejected when a job is planned"; `crates/graph/src/index.rs:103`): planning error, no job row.
  The same definition in two projects is not a clash.
- Data moves: none.
- Requests, step by step: (a) definition error. (b) planning error: submit cc ½, error cc ½. In the target the client
  can see both call sites in the graph it builds and raise before submit (0 requests); the
  coordinator keeps the check for ops a stored recipe brings in. Proposed here; the stub only
  says "rejected when a job is planned".
- Counts: (a) requests 0, request time 0 s, sequential steps 0, path 0 s. (b) requests 1, request time 0.15 s (T3, T4), sequential steps 1, path 0.15 s (T3, T4); 0 everywhere if the client raises it (proposed).
- Invariants / owner rules: design §4 "Op caches are per op name".
- Today's code: `ops.py:224–228` (registry), `index.rs:103`.
- Target module: Graph: plan, keys, placement.
- Covered by test: `tests/test_jobs.py::test_definition_time_errors`,
  `::test_two_ops_with_one_name_in_a_run`;
  `tests/test_graph.py::test_one_definition_in_two_projects_is_not_a_name_clash`.

### UA034. Call-site errors: two tables, unhashable argument, wrong stream argument
- User does: `fg.op(add)(a.x, b.y)` (columns of two tables); `fg.op(f)(t.x, cfg=object())`
  with an object that cannot be hashed; `fg.op(count_rows, stream=["xs"])(xs=5)`;
  an op with `*args`; `**kw` given a Column.
- Expected: at the call: "all columns of one call come from one table (got ['a', 'b'])"
  (`ops.py:436`); "argument 'cfg': …" (`:453`); "stream parameter 'xs' takes a Table or a
  Column, not int" (`:428`); "*args parameters are not supported" (`:396`); "**kw takes plain
  values, not Column" (`:400`).
- Data moves: none.
- Requests, step by step: none (definition error).
- Counts: requests 0; request time 0 s; sequential steps 0; path 0 s.
- Invariants / owner rules: design §3.2 "all columns of one call come from one table".
- Today's code: `ops.py:384–453`.
- Target module: Python package.
- Covered by test: `tests/test_graph.py::test_columns_from_two_tables_are_an_error`,
  `::test_an_unhashable_argument_fails_at_the_call`. Stream and `*args` cases: none: new test
  needed: `test_call_site_shapes_are_checked_at_the_call`.

### UA035. Code reached only dynamically gives a warning
- User does: an op whose body calls `getattr(mod, name)()`, `importlib.import_module(x)` or
  `eval(s)`.
- Expected: a warning at `fg.op` naming the op and the construct; the op still works; its key
  cannot follow that code (design §3.1 "Warnings at definition time"); a method named `eval`
  does not warn.
- Data moves: none.
- Requests, step by step: none (a warning in the client).
- Counts: requests 0; request time 0 s; sequential steps 0; path 0 s.
- Invariants / owner rules: design §4 "Code the op reaches".
- Today's code: `python/fieldgraph/cache/keys.py:276` (`warn`), walk at `:387`.
- Target module: Op version from code and packages (Python).
- Covered by test: `tests/test_cache.py::test_dynamic_access_warns`,
  `::test_a_method_named_eval_does_not_warn`.

## 5. `@fg.graph` and `fg.secret`

### UA036. `@fg.graph`, not fused: an output runs only the inner steps it reads
- User does: `@fg.graph def prepare(docs): parts = p.table("parts", split(docs.text));
  parts["n"] = words(parts.text); side = p.table("side", letters(docs.text)); return parts`;
  `p.run(prepare(docs))`.
- Expected: `split` and `words` run, `letters` does not (`side` stays empty); the graph is one
  node in `fg.ops` with a key = hash of its inner keys (design §3.6 "Identity"); `fg graph`
  shows a `groups` entry.
- Data moves: as the steps it runs: split's children in process to the `words` stage (listed
  nodes stream into each other).
- Requests, step by step: template C with 2 ops: output tables `parts` (rows + `n` cells),
  `cache:split`, `cache:words`, `fg.calls`: X = 4 tables in one cycle; still 7 steps.
- Counts: requests 21–23 (5 messages, 16–18 store); request time 2.85–3.15 s (T3), 0.92–1.26 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4).
- Invariants / owner rules: rework-proposal-v2 rule 6 ("An `@fg.graph` output runs the steps
  inside the graph that it reads", redesign.md rule 6).
- Today's code: `ops.py:589–621` (graph tracing); listing rule in the coordinator
  (`GraphIndex::listed`, `crates/graph/src/index.rs:470`).
- Target module: Graph: plan, keys, placement; Python API (graph tracing).
- Covered by test: `tests/test_graph.py::test_a_graph_output_runs_the_inner_steps_it_reads`,
  `::test_a_graph_output_runs_its_chain_and_not_the_side_tables`,
  `::test_listing_one_branch_of_a_graph_runs_only_that_branch`,
  `::test_a_graph_returns_dicts_and_tuples_and_is_one_node_in_fg_ops`.

### UA037. `@fg.graph` fused on one worker
- User does: UA036 plus `p.worker("fused", ops=[prepare])`.
- Expected: each process of `fused` lists every inner op in `fg.workers.ops`; results, cache
  and storage equal the unfused run (design §3.6 "Fused": placement only); all inner ops need
  their packages in that worker's env (`test_a_fused_op_needs_its_packages_in_the_env`).
- Data moves: inner steps hand rows over in the worker's memory; the node gets the stored
  outputs (named tables, cells, cache entries) over shm, as today's fused router does
  (`workers.md` "Transports": "a fused graph's router still gets them").
- Requests, step by step: as UA036 (same tables written): 7 steps.
- Counts: requests 21–23 (5 messages, 16–18 store); request time 2.85–3.15 s (T3), 0.92–1.26 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4); fewer shm frames (one Batch/Result per batch for the whole graph), which are not requests.
- Invariants / owner rules: rule 5 (fusion never changes results).
- Today's code: fused router in `python/fieldgraph/workers/inprocess.py` (unverified: exact
  function; settle by grepping `fused` there).
- Target module: Node host: workers; Python package (worker process).
- Covered by test: `tests/test_graph.py::test_fusion_is_placement_only`,
  `::test_fusing_a_stage_into_a_ddp_worker_keeps_the_results`, `::test_a_fused_op_needs_its_packages_in_the_env`;
  `tests/test_workers.py::test_fused_graph_runs_every_step_of_a_row_in_one_process`.

### UA038. Nested graphs; an inner graph on its own worker is not fused into the outer
- User does: `@fg.graph def outer(d): return inner_a(d), inner_b(d)`; `p.worker("w1",
  ops=[outer])`, `p.worker("w2", ops=[inner_b])`; `p.run(*outer(docs))`.
- Expected: `inner_b` runs on `w2` (the narrowest listing wins), the rest fused on `w1`;
  boxes show `@graph outer › inner_b`; listing one inner output runs only that inner graph
  and the steps of other inner graphs it reads (design §3.6 "Nested").
- Data moves: `w1` → `w2` rows: shm on one node; a push stream with credit across nodes
  (step4 §3.1).
- Requests, step by step: one node: template C (X grows by the tables written). Two nodes:
  template F shape with one nn ½ hop: 8 steps.
- Counts: one node: requests 18–20 (+3 store per extra table), request time 2.40–2.70 s (T3), 0.86–1.20 s (T4), sequential steps 7, path 0.75 s (T3), 0.51 s (T4). Two nodes: requests 23–25 (C + 1 lease, 1 publish, 1 progress, 2 pushes); request time 2.85–3.15 s (T3), 1.31–1.65 s (T4); sequential steps 8; path 0.825 s (T3), 0.585 s (T4, nn unverified).
- Invariants / owner rules: rule 5.
- Today's code: a home node calls remote workers, a reply per batch (step4 §3.1).
- Target module: Graph: plan, keys, placement; Node host: edges between nodes.
- Covered by test: `tests/test_graph.py::test_nested_graphs_compose_and_fuse`,
  `::test_an_inner_graph_on_its_own_worker_is_not_fused_into_the_outer`,
  `::test_listing_one_nested_graph_output_runs_only_that_inner_graph`.

### UA039. A graph that adds a column to a table passed in
- User does: `@fg.graph def bad(t): t["n"] = words(t.text); return t`; `bad(docs)`.
- Expected: `ValueError` at the graph call: "@fg.graph bad added columns ['n'] to table
  'docs', which was passed in: a graph never adds columns to its inputs; …" and the column is
  removed again (`ops.py:599–611`).
- Data moves: none.
- Requests, step by step: none (definition error).
- Counts: requests 0; request time 0 s; sequential steps 0; path 0 s.
- Invariants / owner rules: design §3.6 "No hidden columns"; design-from-user-stories note.
- Today's code: `ops.py:595–611`.
- Target module: Python API (graph tracing).
- Covered by test: `tests/test_graph.py::test_a_graph_never_adds_columns_to_its_inputs`.

### UA040. `fg.secret` from the worker's environment
- User does: `t["y"] = fg.op(call_api)(t.x, token=fg.secret("API_KEY"))` with `API_KEY` in the
  node's environment (process mode, no host policy).
- Expected: the worker gets the value; only the name enters the op key, cell keys,
  `fg.calls.args` (`secret('API_KEY')`), `fg.ops` and `fg.jobs`; changing the value keeps every
  cache entry (`docs/features/secrets.md` "Keys and history"); a function that prints it puts it
  in `fg.logs` as printed.
- Data moves: none for the secret: read from the worker's environment
  (`inprocess.py:412–414`).
- Requests, step by step: template C; 0 extra.
- Counts: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4).
- Invariants / owner rules: stub `secret` ("Never stored, logged or hashed").
- Today's code: `python/fieldgraph/workers/inprocess.py:412` `_secret`.
- Target module: Auth: tokens, …, `fg.secret`.
- Covered by test: `tests/test_graph.py::test_secrets_resolve_on_the_worker_and_are_never_stored`,
  `::test_secret_placeholders_show_only_their_name`, `::test_printed_secrets_reach_the_logs_as_printed`;
  `tests/test_workers.py::test_a_secret_resolves_from_the_node_environment`.

### UA041. `fg.secret` from `fg secret set`, and unset
- User does: `echo v | fg secret set API_KEY`; run UA040 without the env var; then
  `fg secret rm API_KEY` and run on new rows.
- Expected: run 1 resolves the stored value; after `rm`, every row of that call fails with
  `SecretNotSet` naming the secret, recorded in `fg.errors` (`secrets.md` "Resolution"); job
  `failed` (every row of the op failed, design §3.3 "Status").
- Data moves: the value is sealed in the catalog (`crates/coordinator/src/secrets.rs:29`
  `set`, `:47` `get`); the worker asks for it (`inprocess.py:415` `self.project._runtime.secret`);
  on a cluster the request reaches the coordinator's `secret` call (`server/calls.rs:325`,
  `:581`).
- Requests, step by step: `fg secret set`: 1 cc request. In the job: template C plus one
  worker → node → coordinator round trip (cn 1) per process and secret before its first
  call, on the path when it is the first batch. unverified: whether the worker caches the value
  per process (one request) or asks per call; settle by reading the node's handling of the
  worker's `secret` request. Target: the coordinator puts the sealed values the job's ops
  name in the lease (`Lease` already carries per-job data, step4 §6), so 0 extra steps.
  Proposed here.
- Counts: target: requests 18–20, request time 2.40–2.70 s (T3), 0.86–1.20 s (T4), sequential steps 7, path 0.75 s (T3), 0.51 s (T4). Today: requests 19–21; request time 2.55–2.85 s (T3), 1.01–1.35 s (T4); sequential steps 8; path 0.90 s (T3), 0.66 s (T4), for each process's first call.
- Invariants / owner rules: secrets.md "Storage" (key file outside store and catalog).
- Today's code: `secrets.rs:16–58`; `inprocess.py:260` `SecretNotSet`.
- Target module: Auth (`fg.secret`); Coordinator (lease contents).
- Covered by test: `tests/test_graph.py::test_an_unset_secret_fails_naming_it`,
  `::test_stored_secrets_are_sealed_everywhere`. Lease delivery: none: new test needed:
  `test_a_stored_secret_reaches_the_worker_with_the_lease_without_a_request`.

## 6. `p.table`

### UA042. Literal rows: an editable table; unchanged redefinition writes nothing
- User does: `t = p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])`; the same call
  in a second script; then `[{"id": "a", "x": 1}]`, then the first rows again (A → B → A).
- Expected: `_id` from `id`; `_pos` in list order; `_job` NULL; first call commits one version;
  an identical redefinition writes nothing (content hash, `project.py:294`); A → B → A leaves
  the table at A (C6, `correctness-backlog.md`); a row without `id` → `ValueError` "row 0 has
  no 'id' …" (`project.py:944`, definition error).
- Data moves: rows client → coordinator (inline up to 16 MiB; larger: the client uploads the
  rows as a file through `Upload` and names it; the coordinator takes `_pos` from memory, no
  `reserve` request; interfaces.md §3.1 "Edits", §3.3, §9.2).
- Requests, step by step: template O: 1 rows cc ½; 2 data file ∥ txn cs 1; 3 manifest cs 1;
  4 reply cc ½. Unchanged: 1 cc request (hash compare), 0 store. Today: `declare` (cc 1) then
  `sync_literal` over a data node (ticket cc 1, data node, node ↔ store PUT, coordinator
  `edit_reserve`, `edit_commit`) and `set_index` (cc 1) (`project.py:257`, `:293–294`;
  `client.rs:316`, `:330`, `:356`).
- Counts: target (O): requests 4 (1 request with reply, 3 store); request time 0.60 s (T3), 0.21 s (T4); sequential steps 4; path 0.45 s (T3), 0.19 s (T4), 60 ms (T2), 0.6 ms (T1). Unchanged redefinition: requests 1; request time 0.15 s (T3, T4); sequential steps 1; path 0.15 s.
- Invariants / owner rules: invariant #7, #33; design §3.3 "Editing".
- Today's code: `project.py:286–299`; editable path `crates/coordinator` `commit_edit`
  (`workers.md`).
- Target module: Coordinator (edits); File writer; Python API.
- Covered by test: `tests/test_tables.py::test_literal_rows_and_edits`,
  `::test_redefining_unchanged_literal_rows_writes_nothing`,
  `::test_literal_rows_switched_back_are_the_table`,
  `::test_literal_rows_in_another_order_are_reordered`. Request count: none: new test needed:
  `test_literal_rows_commit_in_three_store_requests`.

### UA043. Duplicate ids in literal rows
- User does: `p.table("t", [{"id": "a"}, {"id": "a"}])`.
- Expected: an error at `p.table` naming the id; nothing written (design §3.3 "A duplicate
  `_id` is an error: in literal rows at `p.table`").
- Data moves: none.
- Requests, step by step: none if checked in the client before sending (definition error). Today the check site is unverified; settle by grepping `duplicate` in `python/fieldgraph/project.py` and the edit path.
- Counts: requests 0; request time 0 s; sequential steps 0; path 0 s.
- Invariants / owner rules: invariant #7.
- Today's code: unverified (see above).
- Target module: Python API (`p.table`).
- Covered by test: `tests/test_tables.py::test_duplicate_ids_are_errors`.

### UA044. `p.table(name, None)` then `append`, `update`, `delete`
- User does: `fixes = p.table("fixes", None)`; `fixes.append([{"id": "k1", "text": "hi"}])`;
  `fixes.update("k1", text="hello")`; `fixes.delete("k1")`; `fixes.update("nope", text="x")`.
- Expected: an empty editable table; each edit is a new version with `_job` NULL; `update`
  of a missing row fails and writes nothing; `update()` with no values → `ValueError`
  (`project.py:348`); editing a non-editable table → `TypeError` (`refs.py:298`); a table
  declared `None` that later gets a writer under the same name forms a feedback loop for its
  earlier readers (stub `table`); `p.table(name)` of a table or view the project has reopens
  it as defined (`project.py:273–280`).
- Data moves: as UA042; `delete` writes a deletion file.
- Requests, step by step: `p.table(name, None)`: 1 cc request (`declare`, which returns the
  kind of an existing name). Each edit: template O.
- Counts: `p.table(name, None)`: requests 1; request time 0.15 s (T3, T4); sequential steps 1; path 0.15 s. Each edit (O): requests 4; request time 0.60 s (T3), 0.21 s (T4); sequential steps 4; path 0.45 s (T3), 0.19 s (T4).
- Invariants / owner rules: invariant #32, #33; user story 8 (`user-stories.md` "Human in the loop").
- Today's code: `project.py:341–353`; `refs.py:296–308`.
- Target module: Coordinator (edits); Python API.
- Covered by test: `tests/test_tables.py::test_literal_rows_and_edits`,
  `::test_editing_a_missing_row_fails_and_writes_nothing`,
  `::test_none_columns_and_datetimes_of_editable_tables`.

### UA045. A table with one op writer
- User does: `clips = p.table("clips", synth(v.text))` (a column writer over a view `v`), or
  `p.table("parts", split(docs.text))` (an op's output).
- Expected: rows have `_id` `"<writer>:<id>"` and `_source` = writer, even with one writer
  (design §3.3 "Writers"); a column writer gives `_id` plus the op's result as `value` and
  `_parent` = the copied row's `_id`; `p.table(name, value)` with a Value → `TypeError`
  (`project.py:287`); a writer that reads its own table → `ValueError` (`project.py:320`).
- Data moves: as UA001 / UA004 (an op writer commits into the table itself, no copy).
- Requests, step by step: definition: 0 requests in the target (§0.5); run: template C.
- Counts: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4); 0 requests at definition.
- Invariants / owner rules: invariant #30; api-rework-approved (`_source`); design-from-user-stories
  (ids automatic).
- Today's code: `project.py:300–340` `_add_writer`; `crates/store/src/sql/writers.rs:14`
  `resolve_writers`, run twice per job (`calls.rs:683`/`host.rs:1044`, step4 §6).
- Target module: Several writers per table, `_id`/`_source`/`_pos`.
- Covered by test: `tests/test_tables.py::test_a_copied_writer_row_joins_back_to_its_source_by_parent`,
  `::test_per_row_writers_over_unstored_views_store_only_the_table_they_fill`.

### UA046. Several writers from two scripts; redefining one replaces only its rows
- User does: script 1: `samples = p.table("samples", to_common(hf_x))`; script 2:
  `p.table("samples", to_common(hf_y))`; `p.run(samples)` from each; later script 1 redefines
  its writer with new code.
- Expected: `samples` holds both writers' rows; order = writer rank (first added) then each
  writer's own order; neither script drops the other's rows; redefining `hf_x`'s writer
  replaces only `hf_x:` rows; `p.run(t)` runs every writer the script defines and every column
  (stub `table`); `WHERE _source = 'hf_x'` selects one writer (design §3.3).
- Data moves: each writer runs where its input is; two writers on two nodes publish their own
  fragments; one Append per cycle takes both (requests §4 S2).
- Requests, step by step: template I on 2 nodes: 1 submit cc ½; 2 leases cn ½; 3 input reads
  on both nodes ns 1; 4 publishes from both cn ½; 5 wave 1 cs 1; 6 wave 2 ∥ tags cs 1;
  7 job_done cc ½.
- Counts: template I: requests 22–24 (8 messages: submit, wait, 2 leases, 2 publishes, 2 progress; 14–16 store: 2 input reads, 0–2 cache pages, 9 commits, 3 tags); request time 2.85–3.15 s (T3), 1.33–1.67 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4); per cycle `samples` takes 3 store requests for both writers.
- Invariants / owner rules: invariant #10, #30; user story 1.
- Today's code: `writers.rs:14`; ranks reserved in the catalog (`catalog/db.rs:286–295`,
  step4 §3.3).
- Target module: Several writers per table; Publish and group commit.
- Covered by test: `tests/test_tables.py::test_writers_added_by_two_scripts_keep_each_other`,
  `::test_writers_from_two_scripts_keep_each_other_and_their_order`,
  `::test_a_writer_defined_again_replaces_only_its_rows`,
  `::test_a_table_takes_rows_from_every_table_its_writers_read`.

### UA047. Writers whose column types do not unify
- User does: writer A yields `score: int`, writer B yields `score: str`, same table.
- Expected: failure before any op runs, naming both writers and the column: from declared
  row types at definition, else from the stored types at planning (design §3.3 "Writers").
- Data moves: none.
- Requests, step by step: declared types: definition error (0). Stored types: planning error (types from the
  coordinator's in-memory heads: 0 store requests in the target).
- Counts: declared types: requests 0, request time 0 s, sequential steps 0, path 0 s. Stored types: requests 1, request time 0.15 s (T3, T4), sequential steps 1, path 0.15 s.
- Invariants / owner rules: design §3.3.
- Today's code: pairwise check on the node before any op runs,
  `crates/node/src/execution/stages/view.rs:396` `check_sources`, and against the stored table
  at each commit, `view.rs:1335` `check_types` (`docs/features/sql.md` "Writers that copy
  tables"). Target: the declared-type half moves to the client, the stored-type half to
  planning from heads.
- Target module: Several writers per table; Coordinator: planning.
- Covered by test: `tests/test_tables.py::test_writers_whose_columns_have_other_types_fail_naming_both`.

### UA048. `store=` a URI: a table, its blobs and its op's cache in another root
- User does: `p.table("clips", synth(v.text), store="s3://client-bucket/fg")`; run; later
  change to `store="s3://other/fg"`; also `store=False`; a URI the coordinator cannot write.
- Expected: `<root>/tables/clips.lance`, `<root>/blobs.lance`, `<root>/cache/synth.lance` in
  that root; system tables and the catalog stay in the project store; the URI is in no key, so
  moving keeps results, versions, `FOR VERSION AS OF` and cache hits (design §8 "Other store
  roots"); steps touching that root run only on nodes that see it, else a planning error
  naming the table, the root and each node's reason (`workers.md` "Placement");
  `store=False` → `ValueError` "a named table is stored" (`project.py:243`, definition error); a root that
  cannot hold the table fails at definition.
- Data moves: node PUTs and commits go to the other root; the coordinator commits there too.
- Requests, step by step: definition: `open_store` 1 cc request; the coordinator probes the
  root once (a write and a read, cs 2) when it is new (`client.rs:337`). Run: template C with
  the cs/ns links of that root. Move: the next run copies the dataset first: bytes /
  bandwidth on the path, then C.
- Counts: definition of a new root: requests 3 (`open_store`, probe write, probe read); request time 0.45 s (T3), 0.19 s (T4); sequential steps 3; path 0.45 s (T3), 0.19 s (T4). Run: requests 18–20, request time 2.40–2.70 s (T3), 0.86–1.20 s (T4), sequential steps 7, path 0.75 s (T3), 0.51 s (T4).
- Invariants / owner rules: design §8; invariant #27.
- Today's code: `project.py:208–220` `_location`; `host.rs:978` `plan_stores` (run twice,
  `calls.rs:706`/`host.rs:1050`, step4 §6).
- Target module: `store=` URI, `disk_cache`, `index` and zone maps.
- Covered by test: `tests/test_tables.py::test_a_table_in_another_store_keeps_its_rows_cache_and_files_there`,
  `::test_moving_a_table_to_another_store_keeps_its_results_versions_and_cache`,
  `::test_a_store_that_cannot_hold_a_table_fails_at_definition`,
  `::test_a_view_and_an_op_output_keep_their_rows_in_the_store_their_names_give`;
  `tests/test_workers.py::test_steps_over_a_store_run_only_on_nodes_that_see_it`.

### UA049. `index=`: BTREE for exact lookups, speed only
- User does: `p.table("samples", src, index=["speaker"])`; run; then `index=[]`; also
  `index=["missing"]` and `index=["blob_col"]`.
- Expected: `__fg_btree_speaker` built; other scalar columns get zone maps; changing `index=`
  builds or drops indexes and never changes a key or a result; a bad column fails before work
  (design §8; `docs/features/tables.md` "Indexes"); `index="speaker"` (a str) → `TypeError`
  (`project.py:920`).
- Data moves: index builds run on the coordinator after the reply (step4 §4.4 "Index builds
  run after the reply").
- Requests, step by step: run: template C; the index build is off the path (4 store requests
  per delta, requests §6c "cache index delta" for the same mechanism). Today `set_index` is a
  cc request at every `p.table` call (`project.py:257`) and planning runs `set_index`
  (`coordinator.rs:476–481`, step4 §2).
- Counts: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4); index builds: 0 requests on the path.
- Invariants / owner rules: rule 5; redesign.md rule 11 ("index builds (`set_index`) … leave
  planning").
- Today's code: `project.py:244`, `:257`, `:916–924`; `crates/store/src/tables/indexes.rs`.
- Target module: `store=` URI, `disk_cache`, `index` and zone maps.
- Covered by test: `tests/test_tables.py::test_index_builds_a_btree_and_bad_columns_fail_before_work`,
  `::test_changing_index_keeps_the_cache_and_the_results`, `::test_every_scalar_column_gets_a_zone_map`.

### UA050. `doc=`: description in no key
- User does: `p.table("samples", src, doc="speech clips, 16 kHz")`; later `doc=None`; an op
  with a docstring and no `doc=`.
- Expected: `fg.tables.doc` shows it; `doc=None` keeps the earlier doc; an op's output table
  defaults to the op's docstring; a non-str doc → `TypeError` (`project.py:914`); changing doc
  changes no key and recomputes nothing (stub `table`).
- Data moves: the doc rides in the run request (catalog write in the job's one catalog
  transaction).
- Requests, step by step: 0 at definition; in a rerun with only the doc changed: template A
  (the doc is a catalog write, local).
- Counts: requests 4 (2 messages, 2 store); request time 0.45 s (T3), 0.19 s (T4); sequential steps 3; path 0.30 s (T3), 0.17 s (T4).
- Invariants / owner rules: design §3.1 "Descriptions".
- Today's code: `project.py:910–915` `_check_doc`.
- Target module: Catalog; Python API.
- Covered by test: `tests/test_sql.py::test_doc_enters_no_key`,
  `::test_fg_tables_lists_the_current_tables_with_their_docs_columns_and_ops`.

### UA051. `disk_cache=True`: a table's files stay on the machines that read it
- User does: `p.table("feats", featurize(t.audio), disk_cache=True)`; run; a second job reading
  `feats` on the same node; a later script `p.table("feats")` without the option.
- Expected: data files and blobs of `feats` stay in the node disk cache; the second job reads
  no data from the store; the setting is kept in the catalog, so `p.table("feats")` keeps it;
  placement only, never in a key; `disk_cache=True` on a `store=False` view → `ValueError`
  (`project.py:376`).
- Data moves: node writes files to its disk first, then PUTs them (invariant #29); reads hit local
  disk.
- Requests, step by step: second job: template C without the input GET (step 3 drops to the
  cache tail only, or to nothing): 6–7 steps.
- Counts: requests 17–19 (5 messages, 12–14 store: no input GET); request time 2.25–2.55 s (T3), 0.69–1.03 s (T4); sequential steps 6–7; path 0.60–0.75 s (T3), 0.34–0.51 s (T4).
- Invariants / owner rules: invariant #29; local-node-disk-cache note (`FG_DISK_CACHE`).
- Today's code: `project.py:273`, `:293` (`declare` returns `kept`).
- Target module: Blobs and disk cache; `store=` URI, `disk_cache`, `index`.
- Covered by test: `tests/test_tables.py::test_a_table_keeps_its_disk_cache_setting_when_reopened`;
  `tests/test_cache.py::test_disk_cache_stays_out_of_the_keys_and_needs_stored_rows`;
  `tests/test_workers.py::test_a_second_job_over_disk_cached_outputs_reads_no_data_from_the_store`,
  `::test_outputs_without_disk_cache_leave_the_node_once_uploaded`.

## 7. `p.view`

### UA052. Row-local view streams and inherits positions
- User does: `good = p.view("good", "SELECT _id, url, rate FROM videos WHERE rate > 3")`
  over `videos` produced by a listed op in the same job; `p.run(good, downloads)` where
  `downloads` reads `good`.
- Expected: rows flow per input batch; `_pos` of each row = its input row's; a view of
  filters, projections, `UNION ALL`, lookup joins against fixed versions streams (design §3.7
  "Streams"); a later run sends only changed `_id`s (`test_row_local_views_flow_only_changed_rows`);
  `UNION ALL` of independent live inputs is in writer order in the target (redesign.md rule 4).
- Data moves: in process on the node, per batch, the batch as an in-memory table.
- Requests, step by step: no step of its own. Its rows are one more table in the end waves:
  +3 store requests, 0 steps (it commits beside its inputs: a row-local view part is not a
  dependent part, step4 §1 item 3).
- Counts: with template C around it: requests 21–23 (5 messages, 16–18 store); request time 2.85–3.15 s (T3), 0.92–1.26 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4).
- Invariants / owner rules: invariant #10, #22; invariants.md:13.
- Today's code: `crates/node/src/execution/stages/view.rs:243` `streams`;
  `crates/store/src/sql/classify.rs:584` `classify`.
- Target module: Set-based views, `_parent` join (view part of the stage driver); SQL.
- Covered by test: `tests/test_sql.py::test_row_local_views_stream`,
  `::test_row_local_views_inherit_positions`, `::test_row_local_views_flow_only_changed_rows`,
  `::test_union_all_of_live_inputs_takes_their_commit_order`.

### UA053. Set-based view waits for complete inputs
- User does: `stats = p.view("stats", "SELECT speaker AS _id, avg(mos) AS mos FROM common
  GROUP BY speaker")`, listed with the ops that produce `common`.
- Expected: runs once, after every input ended, over the ended live log, not the store
  (step4 §3.3); reads empty until its first commit, never half (invariant #22); recomputes in full,
  diffed by `_id` so readers get deletes and updates (redesign.md rule 5); early cutoff: rows
  whose values did not change keep `_job`/`_pos` (sql.md "Writes"); a duplicate `_id` in the
  result fails the view before anything commits.
- Data moves: the node runs DataFusion over the spilled live log; result written to local
  disk, then one file PUT (or inline) and a publish part that depends on its inputs' parts.
- Requests, step by step: template C + L: waves 3 and 4 after the inputs' waves (requests §6d L).
- Counts: with template C around it (C + L): requests 21–24 (5 messages, 16–19 store); request time 2.85–3.30 s (T3), 0.92–1.28 s (T4); sequential steps 9; path 1.05 s (T3), 0.55 s (T4).
- Invariants / owner rules: invariant #22, #23.
- Today's code: set-based readers wait for `done`, then read the latest committed version
  (`view.rs:639`, `:654`, `:1394`, `:1580–1581`, `stream.rs:126–127`, step4 §2).
- Target module: Set-based views (DataFusion over the ended live stream).
- Covered by test: `tests/test_sql.py::test_set_based_views_wait_for_complete_inputs`,
  `::test_a_set_based_view_sees_columns_computed_in_the_same_job`,
  `::test_set_based_views_recompute_with_early_cutoff`, `::test_a_stored_view_before_its_first_commit_reads_empty`,
  `::test_duplicate_ids_in_a_view_fail_and_are_recorded`.

### UA054. `params=`: bound values in the key; switching back is a hit
- User does: `p.view("train", "SELECT * FROM samples WHERE mos > :m", params={"m": 3.5})`;
  run; `m = 4.0`; run; `m = 3.5` again; run. Also a `date` param.
- Expected: the SQL text stays fixed; values enter the cache key; switching back to 3.5 is a
  hit while that run's version is kept: its rows are committed again and the query does not
  run (design §3.7 "params"; invariant #25); dates bind through one encoder (backlog "datetime view
  params").
- Data moves: switch back: no rows read; the coordinator commits the earlier version's
  fragments as the new latest.
- Requests, step by step: switch back: 1 submit cc ½; 2 commit of the view as a copy of the
  earlier version's manifest (txn ∥ data-free) cs 1; 3 manifest ∥ tag cs 1; 4 job_done cc ½.
  unverified: whether today's "committed again" is a Lance `Restore` (one commit) or a rewrite
  of rows; settle by reading `view.rs:904` `earlier` and `:968` `commit`. If `Restore`, these 4
  steps hold.
- Counts: requests 6 (2 messages, 4 store: txn, manifest, tag, input tag); request time 0.75 s (T3), 0.23 s (T4); sequential steps 4; path 0.45 s (T3), 0.19 s (T4).
- Invariants / owner rules: invariant #25.
- Today's code: `view.rs:904` `earlier`; params bound by `project.py:393` `_sql_params`.
- Target module: Set-based views; SQL.
- Covered by test: `tests/test_sql.py::test_params_enter_the_key_and_are_values`,
  `::test_params_take_dates_in_views_and_queries`.

### UA055. `store=False` view: computed inside its readers
- User does: `a = p.view("a_rows", "SELECT _id, text FROM requests WHERE model = 'a'",
  store=False)`; `p.table("clips", synth(a.text))`; `p.run(clips)`; `p.sql("SELECT * FROM
  a_rows")`.
- Expected: no version of `a_rows`, no cache entry for it; only `clips` and `cache:synth` are
  stored; `p.sql` computes the view's SQL when read; its columns are not stored (design §3.7
  "Columns of a store=False view"); `index=` or `disk_cache=True` on it → `ValueError`
  (`project.py:376`, `:385`); a view using `now()` must be `store=False` (`project.py:389`).
- Data moves: the view runs in the reader's stage, per batch.
- Requests, step by step: definition: 1 cc request (`define_view`, `project.py:395`; it reaches
  the catalog when defined, graph.md). Run: the reader's template; the view adds no table to
  the waves.
- Counts: definition: requests 1; request time 0.15 s (T3, T4); sequential steps 1; path 0.15 s. Run: requests 18–20, request time 2.40–2.70 s (T3), 0.86–1.20 s (T4), sequential steps 7, path 0.75 s (T3), 0.51 s (T4).
- Invariants / owner rules: correctness-backlog W2 (no double evaluation).
- Today's code: `project.py:394–395`; `client.rs:341` `define_view`.
- Target module: Set-based views; SQL and system tables.
- Covered by test: `tests/test_sql.py::test_store_false_views_are_computed_when_read`,
  `::test_a_store_false_view_read_through_sql_is_computed_once`;
  `tests/test_graph.py::test_store_false_runs_inside_its_readers`;
  `tests/test_tables.py::test_per_row_writers_over_unstored_views_store_only_the_table_they_fill`.

### UA056. Join of two live inputs on `_parent` / `_id`: streaming with an in-job index
- User does: `p.view("seg", "SELECT c._id, c.text, v.channel FROM clips c JOIN videos v ON
  c._parent = v._id")` with `videos` and its 1→N output `clips` both produced in the job.
- Expected: streams; a child whose parent columns are not there yet waits in the stage
  (spilled if needed); same rows as a batch run (redesign.md rule 3).
- Data moves: the join keeps an index by `_id` of the parent columns it reads, fed by the
  parent's live stream (step4 §3.3); 0 store reads.
- Requests, step by step: no step of its own; +3 store requests in the end waves.
- Counts: with template C around it: requests 21–23 (5 messages, 16–18 store); request time 2.85–3.15 s (T3), 0.92–1.26 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4).
- Invariants / owner rules: invariant #2, #6.
- Today's code: the `_parent` join flushes the parent sink and rereads its latest commit for
  every batch (`view.rs:1658–1669`), plus the `against_committed` scan (`view.rs:1743`)
  (step4 §2). That is one commit round per child batch on the path.
- Target module: Set-based views, `_parent` join, later passes.
- Covered by test: `tests/test_sql.py::test_parent_joins_between_live_inputs_stream`,
  `::test_id_joins_with_an_upstream_live_input_stream`. Request count (no store read per
  batch): none: new test needed: `test_a_parent_join_of_two_live_inputs_reads_nothing_from_the_store`.

### UA057. Outer join on `_parent` of two live inputs is set-based
- User does: `SELECT v._id, count(c._id) … FROM videos v LEFT JOIN clips c ON c._parent =
  v._id GROUP BY v._id`, and a plain `LEFT JOIN` without aggregate.
- Expected: parents without children are kept with NULLs (C3); the view waits for both
  inputs (design §3.7 "Waits for complete inputs": a live input on the inner side of an outer
  join). redesign.md rule 5 lists outer joins on `_id`/`_parent` as row-local by key; step4 §3.3
  says "a left join emits childless parents" when the parent's 1→N call has ended. So in the
  target the plain LEFT JOIN streams and emits a childless parent once its call ended; the
  GROUP BY one is set-based. redesign.md:169 also says "No diff algebra for … outer joins of
  two live inputs". That clause is about keeping a view current between runs (recompute, then
  diff by `_id`); it does not forbid streaming inside one job through the in-job `_id` index
  (step4 §3.3). This is a timing change from design §3.7, which today makes such a join wait
  for both inputs; the owner should confirm it.
- Data moves: as UA056 / UA053.
- Requests, step by step: plain LEFT JOIN: no step of its own; with GROUP BY: +L.
- Counts: plain LEFT JOIN: as UA052 (requests 21–23, request time 2.85–3.15 s T3, 0.92–1.26 s T4, sequential steps 7, path 0.75 s T3, 0.51 s T4). With GROUP BY (C + L): requests 21–24, request time 2.85–3.30 s (T3), 0.92–1.28 s (T4), sequential steps 9, path 1.05 s (T3), 0.55 s (T4).
- Invariants / owner rules: correctness-backlog C3.
- Today's code: an outer `_parent` join of live inputs is set-based (fix 713c688, backlog C3);
  `classify.rs:584`.
- Target module: Set-based views, `_parent` join.
- Covered by test: `tests/test_sql.py::test_a_left_join_on_parent_keeps_parents_without_children`,
  `::test_joins_of_two_live_inputs_wait_for_both`. Streaming LEFT JOIN: none: new test needed:
  `test_a_left_join_on_parent_streams_and_emits_childless_parents_when_their_call_ends`.

### UA058. View definition and planning errors
- User does: `p.view("v", "SELECT x FROM t")` (no `_id`); `p.view("v", "SELECT _id, now() AS
  t FROM t")` (stored); `p.view("v", "")`; `p.view("v", "SELECT _id, missing FROM t")` over a
  committed `t`, listed with an op upstream.
- Expected: "view 'v' must select a unique _id (`*` includes it)" (`project.py:391`, definition error);
  "view 'v' uses now(), which is not reproducible: make it store=False" (`:389`, definition error); "p.view
  needs a SQL query" (`:387`, definition error); the missing column fails before any op runs (backlog
  "Validate view SQL at planning").
- Data moves: none.
- Requests, step by step: definition error: 0. Missing column: target planning error (the coordinator plans the view
  against the schemas in its heads, 0 store requests). Today the check runs on the node at
  stage start (`view.rs:277` `check`), after submit and lease: C's first 2 steps, then the
  job ends `failed`.
- Counts: text errors: requests 0, request time 0 s, sequential steps 0, path 0 s. Missing column, target: requests 1, request time 0.15 s (T3, T4), sequential steps 1, path 0.15 s. Today: submit, lease, then the job's end (unverified count).
- Invariants / owner rules: correctness-backlog clear-error items.
- Today's code: `project.py:380–391`; `view.rs:277`.
- Target module: Python API; Coordinator: planning (view check).
- Covered by test: `tests/test_sql.py::test_view_needs_an_id`, `::test_now_needs_store_false`,
  `::test_a_view_naming_an_unknown_column_fails_before_any_op_runs`.

## 8. `p.worker`

### UA059. `env=` a uv project directory
- User does: `p.worker("asr", ops=[transcribe], env="envs/asr", gpu=1)` with
  `envs/asr/pyproject.toml` and `uv.lock`.
- Expected: the env builds once per machine into `<root>/envs/<hash of uv.lock and Python
  version>` from the machine's uv cache (`workers.md` "Environments"); third-party packages
  only, project code from the bundle; the op key takes package versions from this lock, not
  the client's (`test_the_op_key_follows_the_worker_env_not_the_client`); an env that does not
  build fails the job with the reason.
- Data moves: lock file in the bundle; packages from the package index to the node (a link
  outside the notation: bytes / bandwidth, cold only).
- Requests, step by step: warm: template C, env check remembered per lock hash (step4 §6:
  "no `python -c` per lease"). Cold: C + build time, overlapping the input read.
- Counts: warm: requests 18–20, request time 2.40–2.70 s (T3), 0.86–1.20 s (T4), sequential steps 7, path 0.75 s (T3), 0.51 s (T4). Cold: the same plus the env build (bytes / bandwidth from the package index; not a request count).
- Invariants / owner rules: invariants.md:18; redesign.md rule 11.
- Today's code: `crates/node/src/env.rs:70` (`python -c` per lease); key from
  `python/fieldgraph/cache/keys.py:115` `env_packages`.
- Target module: Envs: uv lock, docker://, k3s, env check.
- Covered by test: `tests/test_workers.py::test_env_dir_builds_a_uv_env_once_per_machine`,
  `::test_a_worker_env_that_does_not_build_fails_the_job_with_a_reason`;
  `tests/test_redesign_repro.py::test_the_op_key_follows_the_worker_env_not_the_client`.

### UA060. `env="docker://<image>@sha256:…"`
- User does: `p.worker("g2p", ops=[phonemize], env="docker://ghcr.io/x/espeak@sha256:abc…")`;
  then the same image by tag without digest.
- Expected: with a digest, the image is pulled by digest once per machine and run as a process,
  a container or a pod with the same keys; the digest stands for every package the op reaches
  (an op reaching none keeps its key, `test_a_new_image_digest_rekeys_only_the_ops_reaching_packages`);
  without `@sha256:` → rejected by `p.worker` (`workers.md` "Environments"), definition error.
- Data moves: image layers registry → node (outside the notation; cold only).
- Requests, step by step: warm: C. Without digest: definition error.
- Counts: warm: requests 18–20, request time 2.40–2.70 s (T3), 0.86–1.20 s (T4), sequential steps 7, path 0.75 s (T3), 0.51 s (T4). Without digest: requests 0, path 0 s.
- Invariants / owner rules: design §3.8; invariant #45.
- Today's code: `crates/node/src/image.rs`; the digest check `project.py:424–431` ("a docker
  env names its image by digest, docker://<image>@sha256:<64 hex>").
- Target module: Envs.
- Covered by test: `tests/test_workers.py::test_a_docker_env_runs_unpacked_in_process_mode`;
  `tests/test_cache.py::test_a_new_image_digest_rekeys_only_the_ops_reaching_packages`. Without
  digest: none: new test needed: `test_a_docker_env_without_a_digest_is_rejected_by_p_worker`.

### UA061. `cpu=` and `memory=`: cgroup limits, admission with a reason
- User does: `p.worker("big", ops=[f], cpu=2, memory="24GB")` on a node with 10 GB free;
  `memory="999GB"` (more than any node).
- Expected: the process runs in a cgroup with `CPUQuota` and `MemoryMax`; it waits for room,
  with `fg.workers.status` `waiting` and `reason` "memory: needs 24.0 GB, 10.0 GB free on …"
  (`workers.md` "Memory"); released processes are stopped first; a worker larger than every
  node's limit is a planning error naming it (planning error); `count=0`, `cpu=-1` → definition error (`project.py:423`).
- Data moves: none for the limits.
- Requests, step by step: fit: C; wait: C + the wait (named in `fg.workers.reason`, redesign.md
  rule 12; a deadline of 10 min for a process that never starts, `workers.md` "Starting");
  too big: planning error.
- Counts: fits: requests 18–20, request time 2.40–2.70 s (T3), 0.86–1.20 s (T4), sequential steps 7, path 0.75 s (T3), 0.51 s (T4). Too big: requests 1, request time 0.15 s (T3, T4), sequential steps 1, path 0.15 s.
- Invariants / owner rules: redesign.md rules 7, 12.
- Today's code: `crates/coordinator/src/server/placement.rs:28` `deal`; node admission
  (`crates/node/src/budget.rs`).
- Target module: Workers: pool, cpu/gpu/memory/hosts, admission, warm reuse.
- Covered by test: `tests/test_workers.py::test_process_workers_get_cgroup_limits`,
  `::test_a_node_runs_workers_within_its_memory_limit_and_says_why_one_waits`,
  `::test_a_released_process_of_the_same_project_makes_room`. Memory above every node: none:
  new test needed: `test_a_worker_larger_than_every_node_is_a_planning_error`.

### UA062. `gpu=`: whole devices and fractions
- User does: `p.worker("a", ops=[f], gpu=1, count=2)` on a 2-GPU node; `p.worker("b",
  ops=[g], gpu=0.5, count=3)`.
- Expected: `gpu=1` takes whole free devices, pinned with `CUDA_VISIBLE_DEVICES`; a fraction
  packs inside one device by its memory (`gpu=0.5` is half a GPU's memory), admission counts
  every job on the node; the third 0.5 waits with reason "gpu: needs …" (redesign.md rule 7,
  §6 change 5; `workers.md` "Memory" "GPUs").
- Data moves: none.
- Requests, step by step: C (+ wait with reason).
- Counts: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4); plus any admission wait (named, not a request).
- Invariants / owner rules: gpu-rental-criteria note (not a code rule); redesign.md rule 7.
- Today's code: GPU admission in the node (`workers.md` "GPUs"); placement counts a node's
  GPUs as one sum (same section).
- Target module: Workers: admission.
- Covered by test: `tests/test_workers.py::test_a_worker_no_host_can_hold_fails_only_when_its_op_has_rows_to_compute`
  (gpu=1 with no GPU host). Fraction packing: none: new test needed:
  `test_fractional_gpus_pack_by_device_memory_and_wait_with_a_reason` (fake device layer).

### UA063. `count=` and `hosts=`: placement next to producers; no host needed when cached
- User does: `p.worker("w", ops=[double, split], count=3, hosts="cpu")` on nodes labelled
  `cpu` and `gpu`; then `hosts="nowhere"` with all cells cached; then with one new row.
- Expected: 3 processes on `cpu` nodes, dealt next to their producers first, then most free
  room, home node on ties (`workers.md` "Placement"); with every cell cached the rerun needs no
  matching host and `succeeded`; with a new row the job `failed` naming the worker and "no host
  labelled …" once the op has a row to compute (mid-job, not a planning error); in the target
  a worker starts only when coverage shows uncovered rows for its op (redesign.md rule 7).
- Data moves: rows to the processes' nodes by push streams (step4 §3.1).
- Requests, step by step: cached: A. New row on a placed worker: C. Unplaceable: C's first
  steps, then the job ends `failed` (Q-like end, no final publish of rows).
- Counts: cached (A): requests 4, request time 0.45 s (T3), 0.19 s (T4), sequential steps 3, path 0.30 s (T3), 0.17 s (T4). New row on a placed worker (C): requests 18–20, request time 2.40–2.70 s (T3), 0.86–1.20 s (T4), sequential steps 7, path 0.75 s (T3), 0.51 s (T4).
- Invariants / owner rules: redesign.md rules 7, 11.
- Today's code: `placement.rs:28` `deal`.
- Target module: Graph: placement; Workers.
- Covered by test: `tests/test_workers.py::test_count_starts_processes_and_hosts_place_them`,
  `::test_a_worker_no_host_can_hold_fails_only_when_its_op_has_rows_to_compute`,
  `::test_a_step_runs_next_to_its_producer`.

### UA064. `p.worker(ops=)` naming an unknown op, or a graph's inner op by name
- User does: `p.worker("w", ops=["typo"])`; `p.worker("w", ops=["words"])` where `words` is an
  op created inside a graph; `p.worker("w", ops=[42])`; `p.run(...)`.
- Expected: inner op names are accepted (design §3.8); an unknown name fails at `p.run`:
  "p.worker('w') names unknown op 'typo'" (`project.py:575`); a non-op entry → `TypeError`
  "p.worker(ops=) takes Ops, graphs or op names" at `p.worker` (`project.py:442`).
- Data moves: none.
- Requests, step by step: both are raised in the client: 0 requests (the client builds the
  run request and checks names before submit; the coordinator check at `coordinator.rs:574`
  is the second line for stored recipes).
- Counts: requests 0; request time 0 s; sequential steps 0; path 0 s.
- Invariants / owner rules: design §3.8.
- Today's code: `project.py:442`, `:575`; `coordinator.rs:574`.
- Target module: Python API.
- Covered by test: `tests/test_graph.py::test_workers_name_known_ops`.

## 9. `p.run`: targets and options

### UA065. Table target: the whole dataset, stored recipes included
- User does: script 1 defines `samples` with columns `transcript` and `mos`; script 2:
  `samples = p.table("samples")`; `samples["speakers"] = diarize(samples.audio)`;
  `p.run(samples)`.
- Expected: runs the node producing the rows (if this script defines it), every column this
  script defines, and each other current recipe as the job that defined it stored it (stub
  `run`; design §3.4 "The rule"); cached cells hit, new rows compute; two stored columns
  defined by different jobs run in one job (R1, backlog).
- Data moves: as C, one stage per table computing all its listed columns.
- Requests, step by step: before submit, today the client asks for the current recipes
  (`p.sql` on `fg.recipes`, a cc request answered from the catalog), then per defining job
  `job_graph` and `job_code` (cc 1 each) and reads the call-site pickle blob
  (`project.py:625–652`, `:653–692`, `:721–736`): 1 + 2 × jobs cc requests plus a blob read,
  sequential. Target: one cc request returning, per stored column, its recipe, graph node and
  call-site blob hash; the pickle comes from the client's disk cache by hash (step4 §6
  "Client" caches by content) or one data read. Then template C (X = tables touched).
- Counts: target: requests 19–21 (C + 1 lookup request); request time 2.55–2.85 s (T3), 1.01–1.35 s (T4); sequential steps 8; path 0.90 s (T3), 0.66 s (T4). Today: 1 + 2 × (defining jobs) requests and a blob read before submit, all sequential.
  Superseded in part by interfaces.md §5.3 step 2 / redesign-requests.md §6d F: the counts hold
  for one op field set on existing fragments; each further op column computed on existing
  fragments of `samples` in the same cycle is its own `DataReplacement`, + 2 cs steps (T3
  +0.30 s, T4 +0.04 s) and + 3 store requests (cell file, txn, manifest) each. New rows take all their
  op files in the one `Append`.
- Invariants / owner rules: api-rework-approved (table target = whole dataset);
  user stories 1–3.
- Today's code: `project.py:625–692`; `coordinator.rs:178` `defined_recipes`, `:237`
  `recipe_op_key`.
- Target module: Python API (run); Cache keys, recipes (Rust); Catalog.
- Covered by test: `tests/test_jobs.py::test_a_listed_table_runs_its_columns`,
  `::test_a_new_script_runs_the_stored_columns_of_a_listed_table`,
  `::test_a_new_script_runs_two_stored_columns_of_one_table`,
  `::test_reopening_an_op_output_and_a_view_by_name_keeps_their_definitions`. Request count: none:
  new test needed: `test_a_table_target_with_stored_recipes_costs_one_lookup_before_submit`.

### UA066. Column target and Value target; refs only
- User does: `p.run(t.y)` where `t` also has `z`; `p.run(m)` where `m` is an N→1 Value;
  `p.run(double)` (an Op).
- Expected: listing a column runs only the node computing it, not the table's other columns
  (design §3.4); listing a Value runs its call; everything they read from unlisted nodes is read
  at the version committed when the job starts and recorded in `fg.jobs.inputs`; passing an Op
  → `TypeError` (`test_run_takes_refs_not_ops`); `p.run()` → `ValueError` "p.run needs at least
  one target" (`project.py:510`).
- Data moves: as UA001 / UA008.
- Requests, step by step: C or C + L; errors definition error.
- Counts: column (C): requests 18–20, request time 2.40–2.70 s (T3), 0.86–1.20 s (T4), sequential steps 7, path 0.75 s (T3), 0.51 s (T4). Value (C + L): requests 21–24, request time 2.85–3.30 s (T3), 0.92–1.28 s (T4), sequential steps 9, path 1.05 s (T3), 0.55 s (T4). Errors: 0.
- Invariants / owner rules: invariant #1, #3.
- Today's code: `project.py:498–529`; `GraphIndex::listed` (`crates/graph/src/index.rs:470`).
- Target module: Graph: plan.
- Covered by test: `tests/test_graph.py::test_run_takes_refs_not_ops`;
  `tests/test_jobs.py::test_unlisted_inputs_read_at_job_start_and_recorded`,
  `::test_listed_nodes_stream_into_each_other`.

### UA067. `follow=True`: a continuous job over a live editable table
- User does: `fixes = p.table("fixes", None)`; `train = p.view("train", "SELECT s._id,
  coalesce(f.text, s.text) AS text FROM samples s LEFT JOIN fixes f ON f._id = s._id")`;
  `job = p.run(train, follow=True)`; another client `fixes.update(...)`; `job.cancel()`.
- Expected: the job runs on the cluster, survives client exit and restarts; the view runs at
  each settled version of `fixes` and re-runs only the `_id`s the edits changed; a new row
  never shows without its cells (design §3.7; invariant #18, #23); every editable table a listed
  node reads is live in a continuous job (rework rule 3); cancel ends it `cancelled`.
- Data moves: the edit commits through the coordinator (template O); the coordinator pushes
  "T is at W" to the nodes reading `fixes`; settled markers on the edges (step4 §3.3).
- Requests, step by step: per edit, template P: O's steps 1–3, then notice cn ½ in parallel
  with O's reply. The view's re-run publishes when its input queue empties (idle flush,
  requests §3b P13) and commits as a dependent part. Cancel: template Q.
- Counts: per edit (template P): requests 5 (edit request, 3 store, 1 notice); request time 0.675 s (T3), 0.285 s (T4); sequential steps 4 to the first read; path 0.45 s (T3), 0.19 s (T4), 60 ms (T2); edit → durable view output 0.975 s (T3), 0.325 s (T4) (requests §3b P13, §6g LJ045). Cancel (template Q): requests 13; request time 1.875 s (T3), 0.575 s (T4); sequential steps 6; path 0.60 s (T3), 0.34 s (T4).
- Invariants / owner rules: invariant #18, #23, #24; user story 8.
- Today's code: follow settle = flush, then `latest_version`, plus a 200 ms poll (step4 §2);
  `follow_edits` at `crates/node/src/execution/stages/table.rs:1389`, `TAIL_POLL` (200 ms) at
  `:1762`.
- Target module: `follow=True`, live editable tables.
- Covered by test: `tests/test_streaming.py::test_follow_job_reads_a_listed_editable_table_live`,
  `::test_follow_job_reads_an_unlisted_editable_table_live`,
  `::test_follow_job_keeps_a_join_with_live_fixes_up_to_date`,
  `::test_follow_job_never_shows_a_row_appended_while_it_settles_without_its_cells`. Edit-to-read
  steps: none: new test needed: `test_a_follow_job_reads_an_edit_after_one_notice`.

### UA068. `refresh=[op]`: ignore the cache for an op
- User does: `p.run(t.y, refresh=[double])`; also `refresh=[other]` where `other` does not run
  in this job; `refresh=["double"]` (a str).
- Expected: every cell of `double` in the run recomputes, and the cells computed from it (no
  early cutoff through it when it is unstored, design §4); the replaced cache entries go, so
  another table holding them misses when it runs (stub `run`); `refresh=` naming an op the job
  does not run → planning error "refresh= names op 'other', which this job does not run"
  (`coordinator.rs:566`); a str → `TypeError` "refresh= takes Ops" (`project.py:524`, definition error).
- Data moves: as G for all rows of `t`.
- Requests, step by step: template C (small) or G; the tombstones of replaced keys go to
  `cache:double` in the same wave (redesign.md rule 8).
- Counts: small table (C): requests 18–20, request time 2.40–2.70 s (T3), 0.86–1.20 s (T4), sequential steps 7, path 0.75 s (T3), 0.51 s (T4). Large (G): requests per requests §6c G, sequential steps 9–11, path 1.05 s (T3), 0.85 s (T4). A refresh= error: requests 1, 0.15 s, 1 step.
- Invariants / owner rules: invariant #26; design §4 validity rule 1 (unversioned external inputs).
- Today's code: `coordinator.rs:566`.
- Target module: Cache keys, recipes, `keep=`, `refresh=` slices, planning errors (Rust).
- Covered by test: `tests/test_cache.py::test_refresh_ignores_the_cache`,
  `::test_refresh_replaces_the_cache_entries_of_the_cells_it_computes`;
  `tests/test_jobs.py::test_refreshing_an_op_the_job_does_not_run_is_an_error`,
  `::test_refreshing_an_unstored_op_the_job_does_not_reach_is_an_error`.

### UA069. `refresh={op: slice}`: recompute one op on some rows
- User does: `bad = p.view("bad", "SELECT _id FROM t WHERE y < 0")`;
  `p.run(t.y, refresh={double: bad})`; also `refresh={split: bad}` for a 1→N op; with
  `keep=[double]` too.
- Expected: only the slice's rows recompute for `double`, plus the cells that read them;
  other rows hit; the slice is evaluated when the job starts; a 1→N, streaming or N→1 op
  refreshes whole; with `keep=[double]`, the other rows keep their cells under the new code
  (redesign.md rule 8, §6 change 1); a slice that is not a `p.view` → `TypeError`
  (`project.py:518`); an op not in the job → planning error (`coordinator.rs:1180`).
- Data moves: the slice's `_id`s, then only those rows' fragments.
- Requests, step by step: today the coordinator runs the slice SQL during planning
  (`coordinator.rs:1224` `slice_ids`), reading the slice's input tables from the store on the
  path before the lease (≥ 1 cs step, plus opens). Target (proposed here): the slice is a
  view node of the job; the leased node evaluates it from the same fragments it reads in step 3
  (in parallel with the input GET), so C keeps 7 steps. Its version is the job-start version
  either way (rule 8 "evaluated at job start").
- Counts: target (C): requests 18–20, request time 2.40–2.70 s (T3), 0.86–1.20 s (T4), sequential steps 7, path 0.75 s (T3), 0.51 s (T4). Today: at least 1 more cs request and Lance opens on the path: requests ≥ 19–21, sequential steps ≥ 8, path ≥ 0.90 s (T3), ≥ 0.53 s (T4).
- Invariants / owner rules: redesign.md rule 8; keep-approved note.
- Today's code: `coordinator.rs:1175–1186`, `:1224–1250`.
- Target module: Cache keys, recipes, `keep=`, `refresh=` slices.
- Covered by test: `tests/test_cache.py::test_refresh_a_slice_recomputes_only_its_rows_and_what_reads_them`.
  1→N refreshes whole and slice with keep: none: new test needed:
  `test_a_slice_of_a_1_to_n_op_refreshes_it_whole_and_keep_keeps_the_rest`.

### UA070. `keep=[op]`: change code without recomputing
- User does: edit `mos` to be faster (same results); `p.run(samples, keep=[mos])`; next day a
  plain `p.run(samples)`; later edit `mos` again.
- Expected: the op runs under the op key of the code that computed its stored cells (from the
  column's current recipe, not the latest `fg.ops` row); its rows hit, and so do the cells
  computed from them; later runs keep it (`fg.ops.keeps`) until the code changes again (stub
  `run`; keep-approved note; design §4 "Controlling what is stored").
- Data moves: none for hit rows; coverage moves to the new base (redesign.md rule 9).
- Requests, step by step: nothing new: template A (+ catalog record of the keep); new rows: C.
- Counts: requests 4 (2 messages, 2 store); request time 0.45 s (T3), 0.19 s (T4); sequential steps 3; path 0.30 s (T3), 0.17 s (T4).
- Invariants / owner rules: keep-approved ("one place computes the kept key_base").
- Today's code: `coordinator.rs:327–416` `kept_keys`, `:417` `kept_calls`.
- Target module: Cache keys, recipes, `keep=`.
- Covered by test: `tests/test_cache.py::test_keep_carries_the_cache_over_a_code_change_into_later_runs`,
  `::test_keep_survives_a_second_code_change`,
  `::test_keep_takes_the_code_that_computed_the_cells_not_the_last_defined`,
  `::test_keep_names_an_op_with_earlier_code`,
  `::test_cells_kept_with_keep_by_an_earlier_release_stay_kept`.

### UA071. `keep=` errors
- User does: `p.run(t.y, keep=[double], refresh=[double])`; `keep=[other]` (not run);
  `keep=[trainer]` where `trainer` is a DDP group op.
- Expected: planning error "keep= and refresh= both name op 'double'" (`coordinator.rs:336`); "keep=
  names op 'other', which this job does not run" (`:341`); a DDP group op cannot be kept
  (stub `run`): today any op that is not per-row is refused, "keep= names op …, which is not a
  per-row (1→1) op" (`:350`), which covers DDP groups; also "which never ran with other code"
  (`:358`). `refresh={double: slice}` with `keep=[double]` is allowed (UA069).
- Data moves: none.
- Requests, step by step: planning error.
- Counts: requests 1; request time 0.15 s (T3, T4); sequential steps 1; path 0.15 s (T3, T4).
- Invariants / owner rules: keep-approved.
- Today's code: `coordinator.rs:333–360` (`kept_keys`).
- Target module: Cache keys, recipes, `keep=`.
- Covered by test: `tests/test_cache.py::test_keep_names_an_op_with_earlier_code` (the
  keep-and-refresh message, `test_cache.py:945`). Not run, not per-row, DDP: none: new test
  needed: `test_keep_of_an_op_not_run_or_not_per_row_is_a_planning_error`.

### UA072. `limit=N`: dev runs on a sample of each root
- User does: `p.run(train, limit=50)`; then `p.run(train)`; then a third script that reads
  `train` without listing it.
- Expected: the first 50 rows (in `_pos` order) of each root read: each listed source call
  and each editable table a listed node reads; every stream, pass and view over it reads the
  same 50 rows; the full run reuses the limited run's per-row cells as hits; calls reading a
  whole input (N→1, N→M), per-row cells with a stream parameter and views over a capped table
  have another key per limit (design §3.9); a run without `limit` that reads a step holding the
  sample fails when planned (UA075); `limit=0` → `ValueError` (`project.py:512`).
- Data moves: only the first 50 rows' fragments of each root.
- Requests, step by step: template C (small inputs).
- Counts: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4).
- Invariants / owner rules: invariant #15; api-rework-approved ("limit= per root").
- Today's code: `coordinator.rs:1559` (sample check); limit counts covered rows toward the
  limit in `_pos` order in the target (redesign.md rule 9 "Input kinds").
- Target module: `limit=` samples.
- Covered by test: `tests/test_jobs.py::test_limit_caps_sources_and_full_run_reuses`,
  `::test_limit_caps_the_editable_tables_a_run_reads`, `::test_limit_caps_the_streams_a_run_reads`,
  `::test_a_cell_over_a_capped_stream_is_keyed_by_the_limit`,
  `::test_limit_takes_the_same_rows_in_a_stage_a_stream_and_sql`;
  `tests/test_cache.py::test_limit_reads_as_before`.

### UA073. `name=`: a job's readable name
- User does: `p.run(parts, name="release-1")`; `p.sql("SELECT id, name FROM fg.jobs")`.
- Expected: the job row has `name` = "release-1" (stub `fg.jobs` columns); name is in no key.
- Data moves: in the submit, written in the job's catalog transaction.
- Requests, step by step: as the job's template; 0 extra.
- Counts: as the job's template; `name=` adds no request.
- Invariants / owner rules: stub system tables.
- Today's code: `coordinator.rs:640` (`name: req.name.clone()`).
- Target module: Coordinator: jobs; Catalog.
- Covered by test: only used, not asserted, in
  `tests/test_use_cases.py::test_the_runnable_snippets_of_the_docs_run_as_written`: new test
  needed: `test_run_name_is_the_jobs_name_in_fg_jobs`.

## 10. Planning errors of `p.run`

All are planning error: submit cc ½, error reply cc ½; 0 store requests in the target; 1 step; 0.15 s at
T3 and T4, 20 ms at T2, 0.2 ms at T1. Nothing is written: no job row, no recipe, no tag, no
lease (`test_a_bundle_uploaded_for_a_refused_run_is_uploaded_again` shows a refused run leaves
no job naming its bundle).

### UA074. A step upstream whose code is behind
- User does: script defines `parts = p.table("parts", split(docs.text))` and
  `parts["n"] = words(parts.text)`; edits `split`'s code; `p.run(parts.n)` (lists only `n`).
- Expected: `PlanningError` before anything runs, naming each step behind (`parts` for its
  rows) and what changed ("op 'split' changed since job J computed it"), an upper bound of the
  rows to redo ("up to N rows": the rows of the tables the step reads), and the run that fixes
  it (`p.run(parts, parts.n)`); also when a job that did not complete computed part of it with
  other code, or no code was recorded (design §3.4 "Nothing stale is read silently").
- Data moves: none.
- Requests, step by step: planning error. Today the bound opens each read table's latest version and
  counts rows (`coordinator.rs:1622–1632`: `self.tables.latest(t)` then `count_rows`), cs
  requests on the error's path. Target: the bound comes from the row counts of the heads the
  coordinator holds (step4 §6 "plans from memory").
- Counts: target: requests 1; request time 0.15 s (T3, T4); sequential steps 1; path 0.15 s. Today: + per read table one open and one count (≥ 2 cs requests each, sequential).
- Invariants / owner rules: api-rework-approved ("code-stale steps upstream = planning
  error"); owner-wants-features-not-internals.
- Today's code: `coordinator.rs:1420` `check_upstream`, message at `:1595–1636`.
- Target module: Cache keys, recipes, planning errors (Rust).
- Covered by test: `tests/test_jobs.py::test_a_run_reading_a_step_whose_code_changed_fails_before_it_starts`,
  `::test_a_step_a_cancelled_job_with_new_code_partly_rewrote_is_code_behind`,
  `::test_a_step_the_script_does_not_define_is_checked_against_its_current_recipe`,
  `::test_a_step_whose_job_recorded_no_code_counts_as_behind`.

### UA075. A step holding a `limit=` sample, read by a run without `limit`
- User does: `p.run(train, limit=50)`; then `p.run(model)` where `model` reads `train`
  unlisted.
- Expected: planning error naming `train`, "holds the sample of job J (limit=)", and the run that
  completes it; with `limit=` on this run too, no error; cells of the limited run are hits of
  the full one (design §3.9).
- Data moves: none.
- Requests, step by step: planning error (§0.4).
- Counts: requests 1; request time 0.15 s (T3, T4); sequential steps 1; path 0.15 s (T3, T4).
- Invariants / owner rules: invariant #15.
- Today's code: `coordinator.rs:1559`.
- Target module: `limit=` samples; planning errors.
- Covered by test: `tests/test_jobs.py::test_a_run_without_limit_never_reads_what_a_limited_run_left`,
  `::test_reading_a_sample_a_script_does_not_define_is_an_error`,
  `::test_a_view_over_a_capped_root_holds_the_sample_until_a_full_run`.

### UA076. A stored column with rows no job computed; a named table no writer computed
- User does: `t = p.table("t", rows)`; `t["y"] = double(t.x)` defined in a job that failed
  before computing; another script reads `t.y` unlisted. Also a named table whose writer
  never ran.
- Expected: planning error naming `t.y` (or `t`), with the fix run (design §3.4: "a stored column of a
  table with rows that no job computed, and the rows of a named table that no writer has
  computed").
- Data moves: none.
- Requests, step by step: planning error (§0.4).
- Counts: requests 1; request time 0.15 s (T3, T4); sequential steps 1; path 0.15 s (T3, T4).
- Invariants / owner rules: invariant #8 (rows not computed under the current recipe read NULL).
- Today's code: `coordinator.rs:1420` `check_upstream`.
- Target module: planning errors.
- Covered by test: `tests/test_jobs.py::test_a_run_reading_a_stored_column_no_job_computed_fails_before_it_starts`,
  `::test_a_run_reading_rows_no_writer_computed_fails_before_it_starts`.

### UA077. A listed editable table read only by unlisted nodes
- User does: `recs = p.table("recs", None)`; `q["s"] = score(recs.x)` unlisted;
  `p.run(recs, q)` where nothing listed reads `recs`.
- Expected: planning error "recs is listed, but no step of this run reads it: list its readers (…)"
  (`coordinator.rs:169`); listed alone (`p.run(recs)`) it only records its version under the
  job (design §3.4): template A.
- Data moves: none.
- Requests, step by step: planning error (§0.4); listed alone: template A.
- Counts: requests 1; request time 0.15 s (T3, T4); sequential steps 1; path 0.15 s. Listed alone (A): requests 4, request time 0.45 s (T3), 0.19 s (T4), sequential steps 3, path 0.30 s (T3), 0.17 s (T4).
- Invariants / owner rules: backlog F1.
- Today's code: `coordinator.rs:148–176` `check_editable_targets`.
- Target module: planning errors.
- Covered by test: `tests/test_jobs.py::test_a_listed_editable_table_no_listed_step_reads_is_an_error`.

### UA078. In a follow job, a node waiting for complete input downstream of a followed node
- User does: `p.run(stats, follow=True)` where `stats` is a GROUP BY view over the output of a
  listed op (live); also an N→1 call, a `.result`, a per-row op with a stream parameter, a
  set-based `store=False` view; and a stored set-based view whose live inputs are all editable
  tables (allowed).
- Expected: planning error "stats waits for complete input downstream of a followed node in a continuous
  job: …; run it in a batch run (without follow=True)" (`streaming.rs:581`); the editable-only
  case runs at each settled set (UA067); set-based views over fixed inputs run.
- Data moves: none.
- Requests, step by step: planning error (§0.4).
- Counts: requests 1; request time 0.15 s (T3, T4); sequential steps 1; path 0.15 s (T3, T4).
- Invariants / owner rules: invariant #35 (nothing hangs); backlog "Planning checks (a)".
- Today's code: `crates/coordinator/src/streaming.rs:509` `check`, message `:581`.
- Target module: planning errors; `follow=True`.
- Covered by test: `tests/test_streaming.py::test_continuous_job_rejects_waits_downstream`,
  `::test_continuous_jobs_reject_each_kind_of_wait`,
  `::test_continuous_jobs_reject_an_unstored_set_based_view_over_live_inputs`,
  `::test_continuous_jobs_reject_a_set_based_view_over_an_op_output`,
  `::test_continuous_jobs_take_a_set_based_view_over_fixed_inputs`.

### UA079. A listed node reading a listed table directly and through an unlisted per-row node
- User does: `t` listed editable; `t["a"] = f(t.x)` unlisted; `g(t.x, t.a)` listed.
- Expected: planning error "g reads 't' both directly and through f, which is not listed: list it too"
  (`streaming.rs:610`).
- Data moves: none.
- Requests, step by step: planning error (§0.4).
- Counts: requests 1; request time 0.15 s (T3, T4); sequential steps 1; path 0.15 s (T3, T4).
- Invariants / owner rules: stub `run` planning errors (last item).
- Today's code: `streaming.rs:600–615`.
- Target module: planning errors.
- Covered by test: `tests/test_streaming.py::test_a_listed_table_read_directly_and_through_an_unlisted_per_row_op_is_rejected`.

### UA080. What is exempt: pinned reads, roots, data behind
- User does: a view `SELECT … FROM t FOR VERSION AS OF 'J'` after `t`'s op changed; a source
  whose code changed, unlisted; an unlisted step whose input has new rows it has not processed.
- Expected: no error: pinned reads and roots are read as stored; a step whose data is behind is
  read as it is (design §3.4 "Exempt"); `fg.jobs.inputs` records what was read.
- Data moves: as the job's template; a pinned read opens that version by tag (a manifest the
  coordinator does not hold as a head: +1 ns GET in step 3, in parallel).
- Requests, step by step: C.
- Counts: requests 18–20 (5 messages, 13–15 store); request time 2.40–2.70 s (T3), 0.86–1.20 s (T4); sequential steps 7; path 0.75 s (T3), 0.51 s (T4). A pinned version adds 1 ns GET in step 3, in parallel: 1 more request, +0.15 s request time (T3), +0.17 s (T4).
- Invariants / owner rules: invariant #1, #3.
- Today's code: `coordinator.rs:1420`.
- Target module: planning.
- Covered by test: `tests/test_jobs.py::test_a_view_pinning_a_version_reads_it_whatever_changed_since`,
  `::test_a_source_whose_code_changed_is_read_as_stored`,
  `::test_a_step_whose_rows_are_behind_is_read_as_stored`.

## 11. Diagram, recipes, yields, results

### UA081. `p.diagram(*targets)`: the plan without running
- User does: `p.diagram(samples.n)` with a class op whose `__init__` loads a model, before any
  job; then after a run, `p.diagram` of the same targets and `fg graph <job>`.
- Expected: a dict with `boxes`, `edges`, `groups`, as `fg graph` gives them; no job, worker or
  model load; `fg.jobs` stays empty; no `run`, `status`, `error` or `ops`; committed tables
  show their first 2 rows; after a run, boxes, edges and groups equal `fg graph <job>`'s
  (`docs/features/graph.md`); `p.diagram()` → `ValueError` (`project.py:537`).
- Data moves: the client sends its `GraphSpec`; the coordinator describes it and samples the
  first rows of committed tables through its `SqlEngine` (`crates/coordinator/src/diagram.rs:63`
  `draw`, `host.rs:1382`), so the coordinator reads table bytes from the store here. That
  conflicts with `tests/test_workers.py::test_the_coordinator_reads_no_table_or_blob_bytes` only
  if that test covers `draw`; unverified: settle by reading that test. Target: sample rows come
  from a data node, as `p.sql` does (`workers.md` "Processes").
- Requests, step by step: today 1 cc request, then one SQL query per box with sample rows,
  awaited one after another (`diagram.rs:336–360` `sample`: a `for` loop over boxes, each
  `sql.query(...).await`), each opening its table (≥ 1–2 cs requests): sequential steps grow
  with the number of tables. Target: draw ∥ the sample reads on a data node, all boxes in
  parallel: cc ½ + ns 1 + cc ½ (+ ticket cc 1 for the data node).
- Counts: target: requests 2 + k (draw, data-node ticket, k sample reads); request time 0.30 + 0.15k s (T3), 0.30 + 0.17k s (T4); sequential steps 2–3; path 0.30–0.45 s (T3), 0.32–0.47 s (T4). Today: 0.15 s + k × (≥ 1–2 cs RTT), sequential.
- Invariants / owner rules: correctness-backlog "Diagram panic" (fixed, 0163a9d).
- Today's code: `project.py:531–540`; `diagram.rs:63`; `host.rs:1382–1387`.
- Target module: `p.diagram`, `fg graph`.
- Covered by test: `tests/test_graph.py::test_p_diagram_gives_the_definitions_without_running_them`,
  `::test_p_diagram_is_the_plan_as_fg_graph_gives_it`.

### UA082. `t[col] = …`: a recipe; a new recipe hides stale cells; two jobs conflict
- User does: `t["mos"] = mos_v1(t.audio)`; run; `t["mos"] = mos_v2(t.audio)`; `p.sql("SELECT
  mos FROM t")` before running; two running jobs with different recipes for `t.mos`.
- Expected: the recipe is versioned; rows not computed under the current recipe read NULL,
  never the old value (invariant #8); `p.sql` sees the client's recipes (a column no job computed reads
  NULL); the catalog learns a recipe when a job holding it is planned; two running jobs with
  different recipes → `RecipeConflict` (design §3.3 "Recipes"). Errors at `__setitem__`: a value
  that is not a 1→1 Column (`refs.py:261`), a column of another table (`:263`), a name starting
  with `_` (`:265`), a column already named (`:269`) — all definition error.
- Data moves: as UA001 per run.
- Requests, step by step: assignment: 0; run: C; conflict: planning error (the coordinator holds the
  running jobs' recipes in memory).
- Counts: run (C): requests 18–20, request time 2.40–2.70 s (T3), 0.86–1.20 s (T4), sequential steps 7, path 0.75 s (T3), 0.51 s (T4). Conflict: requests 1, request time 0.15 s, sequential steps 1, path 0.15 s.
- Invariants / owner rules: invariant #8, #31.
- Today's code: `python/fieldgraph/graph/refs.py:255–271`.
- Target module: Cache keys, recipes; Python API.
- Covered by test: `tests/test_jobs.py::test_changing_a_recipe_hides_stale_cells`,
  `::test_recipe_conflict_between_running_jobs`, `::test_ops_and_recipes_are_recorded`;
  `tests/test_sql.py::test_a_column_no_job_computed_yet_reads_as_null`.

### UA083. `del t[col]`
- User does: `del t["mos"]`; `p.run(t)`; `p.gc()`; `del t["nope"]`.
- Expected: the recipe is removed (a removal recipe in `fg.recipes`, `current` false for the
  old one); cached values stay until gc; gc drops the column, its `__fg_key_mos` and
  `__fg_recipe_mos` (`docs/features/cache.md` "Per table" 1); `fg graph` leaves the column out;
  a missing column → `KeyError` (`refs.py:276`).
- Data moves: none at `del`; the next run records the removal in its catalog transaction.
- Requests, step by step: 0 at `del`; run: as its template (A if nothing else changed).
- Counts: requests 4 (2 messages, 2 store); request time 0.45 s (T3), 0.19 s (T4); sequential steps 3; path 0.30 s (T3), 0.17 s (T4).
- Invariants / owner rules: invariants.md:20 (column based).
- Today's code: `refs.py:273–279`.
- Target module: Cache keys, recipes; Catalog.
- Covered by test: `tests/test_jobs.py::test_deleting_a_recipe`;
  `tests/test_cache.py::test_gc_drops_removed_columns_and_their_cache`,
  `::test_a_dropped_column_loses_its_coverage`.

### UA084. `t.of(T)`: the yields of exactly one type
- User does: `run = trainer(ds)` yielding `Metric` and `Checkpoint`;
  `p.table("metrics", run.of(Metric))`; `p.sql("SELECT step FROM metrics")` before any job;
  `run.of("Metric")`; `of(T)` of an op whose `T` is a `dict` and that yielded nothing.
- Expected: rows are yields whose type is exactly `T`, not subclasses, with `T`'s fields as
  columns; the table has `T`'s declared columns before its first job (E1, backlog); naming
  `run.of(T)` stores the call, so a rerun reading `.result` or other yield types hits;
  `of("x")` → `TypeError` "of() takes a type" (`refs.py:288`); an undeclared type with no rows:
  "table X has no columns: op Y yielded no rows and its row type is not declared"; listing only
  the projection runs its call.
- Data moves: the call's yields filtered by type in process (`stages/of.rs:20` `OfStage`).
- Requests, step by step: as the call's template (C + L for a trainer with cursors).
- Counts: requests 21–24 (5 messages, 16–19 store); request time 2.85–3.30 s (T3), 0.92–1.28 s (T4); sequential steps 9; path 1.05 s (T3), 0.55 s (T4).
- Invariants / owner rules: invariants.md:1–2, :11 (metrics and checkpoints by the general
  framework), invariant #20.
- Today's code: `refs.py:281–295`; `crates/node/src/execution/stages/of.rs:20`.
- Target module: Stage driver (`.of()`).
- Covered by test: `tests/test_tables.py::test_source_yields_of_and_result`,
  `::test_an_of_table_without_rows_has_the_columns_its_type_declares`,
  `::test_a_table_without_columns_says_why`;
  `tests/test_streaming.py::test_listing_only_the_projection_runs_its_call`.

### UA085. `.result`: a generator's return value
- User does: `def fit(ds: Iterator[dict]) -> Generator[Metric, None, Model]`; `run = fg.op(fit)(train)`;
  `p.table("metrics", run.of(Metric))`; `t["pred"] = predict(t.x, model=run.result)`;
  `p.run(t.pred, run)`; `.result` of a table made by many calls (a 1→N op's output).
- Expected: `.result` is the return value of the one call; consumers in the same job wait for
  it; otherwise its committed value is read (stub `Table.result`); on a table made by many
  calls → `TypeError` ".result exists only on a table produced by one generator call"
  (`refs.py:318`, definition error); the `.result` of an unnamed generator is not kept, so listing it runs the
  call again (design §4).
- Data moves: the value is handed in process to the waiting per-row stage; committed with the
  call's end record.
- Requests, step by step: C + L (the per-row cells depend on the call-end part); `p.get(run.result)`:
  1 cc request.
- Counts: requests 21–24 (5 messages, 16–19 store); request time 2.85–3.30 s (T3), 0.92–1.28 s (T4); sequential steps 9; path 1.05 s (T3), 0.55 s (T4); plus training; `p.get` adds 1 request, 0.15 s.
- Invariants / owner rules: invariant #17.
- Today's code: `refs.py:310–323`.
- Target module: Stage driver (`.result`).
- Covered by test: `tests/test_streaming.py::test_value_call_from_a_result`,
  `::test_trainer_yields_metrics_and_returns`, `::test_value_arguments_live_and_committed`.

### UA086. A column recipe defined in another script
- User does: script A (another process, another directory) defines `clips["text"] =
  asr(clips.audio)` and runs; script B: `p.run(p.table("clips").text)` without importing A.
- Expected: B runs the column's current recipe: the op loaded from the call sites of the job
  that defined it, called on the same arguments; the stored op key, so computed rows hit and
  only new rows run (design §3.1 "Running a stored recipe"); it fails at definition, naming the
  job, when the op takes `init` Values, reads a Value, or the job stored no call sites
  (`project.py:664–670`, `:716`, `:729`).
- Data moves: the call-site pickle blob from the store (via a data node) or the client's disk
  cache; then as C.
- Requests, step by step: as UA065: today 1 + 2 cc RTTs and a blob read before submit
  (`fg.recipes` query, `job_graph`, `job_code`, blob); target 1 cc RTT (+ a data read on a cold
  client disk cache), then C.
- Counts: as UA065: target requests 19–21; request time 2.55–2.85 s (T3), 1.01–1.35 s (T4); sequential steps 8; path 0.90 s (T3), 0.66 s (T4), with the call-site blob in the client's disk cache.
- Invariants / owner rules: user story 1 (sources in their own files).
- Today's code: `project.py:641–736`.
- Target module: Python API (run); Catalog.
- Covered by test: `tests/test_jobs.py::test_a_new_script_runs_a_stored_column_without_declaring_it`,
  `::test_a_script_in_another_process_and_directory_runs_a_stored_column`.

### UA087. A stored recipe whose op code changed since
- User does: after UA086, edit `asr`'s code in its module; script B again.
- Expected: `PlanningError` at `p.run` in the client, before submit: "clips.text: op 'asr'
  changed since job J computed it (up to N rows); define the column in the script to run the
  code as it is now" (`project.py:683–687`); also when its packages changed.
- Data moves: none for the run.
- Requests, step by step: the recipe lookup (UA086, 1 cc RTT target), then the error in the
  client. Today the bound "up to N rows" costs one more `p.sql` on `fg.tables` (`project.py:680`),
  a cc request: target takes the row count from the lookup reply.
- Counts: target: requests 1 (the recipe lookup), then the error in the client; request time 0.15 s (T3, T4); sequential steps 1; path 0.15 s. Today: 4 requests (`fg.recipes`, `job_graph`, `job_code`, `fg.tables`) plus the blob read, sequential: ≥ 0.60 s (T3).
- Invariants / owner rules: rework-proposal-v2 rule 2.
- Today's code: `project.py:671–687`.
- Target module: Op version from code and packages (Python); planning errors.
- Covered by test: `tests/test_jobs.py::test_a_step_the_script_does_not_define_is_checked_against_its_current_recipe`.
  The stored-recipe message itself: none: new test needed:
  `test_a_stored_recipe_whose_op_changed_fails_before_submit_naming_the_job`.

## 12. Op edits and versions

### UA088. An edit to code the op reaches recomputes only that op and its readers
- User does: edit a helper `normalize()` that `mos` calls; `p.run(samples)`.
- Expected: `mos`'s op key changes, every `mos` cell recomputes; columns reading `mos` recompute
  only where its values changed (early cutoff); other columns hit; `fg.ops.reaches` shows the
  `normalize=hash` entry that differs (design §4 "Keys"; user story 3).
- Data moves: as G over `samples`.
- Requests, step by step: template G (or C for small tables).
- Counts: template G: requests per requests §6c G (R = 1M ints: ≤ 179 store); sequential steps 9–11; path 1.05 s (T3), 0.85 s (T4), plus compute. Small tables (C): requests 18–20, request time 2.40–2.70 s (T3), 0.86–1.20 s (T4), sequential steps 7, path 0.75 s (T3), 0.51 s (T4).
- Invariants / owner rules: invariants.md:17, :20.
- Today's code: `python/fieldgraph/cache/keys.py:758` `reached`, walk `:387`.
- Target module: Op version from code and packages (Python).
- Covered by test: `tests/test_cache.py::test_code_change_recomputes_only_dependents`,
  `::test_reaches_names_each_followed_function_with_its_hash`.

### UA089. Formatting, comments, local names, unreached code, module state keep the key
- User does: reformat `mos`, add comments and a docstring, rename a local variable, edit a
  function no op reaches, set `_CACHE = {}` at module level; then rename a parameter.
- Expected: the first five keep the key (rerun = template A); renaming a parameter changes it
  (design §4 "Code the op reaches", "State is not code").
- Data moves: none for the kept key.
- Requests, step by step: A.
- Counts: requests 4 (2 messages, 2 store); request time 0.45 s (T3), 0.19 s (T4); sequential steps 3; path 0.30 s (T3), 0.17 s (T4).
- Invariants / owner rules: invariants.md:17 ("silent update of code").
- Today's code: `keys.py:599–640` (local names numbered, project imports unnamed).
- Target module: Op version (Python).
- Covered by test: `tests/test_cache.py::test_formatting_and_comments_keep_the_key`,
  `::test_renaming_a_local_keeps_the_key_and_renaming_a_parameter_does_not`,
  `::test_unreached_code_keeps_the_key`, `::test_module_and_class_state_stay_out_of_the_key`.

### UA090. A package bump in a worker's env re-keys only the ops importing it
- User does: bump `torch` in `envs/asr/uv.lock`; `p.run(samples)` where `asr` imports torch and
  `clean_text` does not; also a package from git with a new commit; a package moved to another
  module path.
- Expected: only `asr` (and its readers) recompute; a git package's commit is part of its
  version; a moved package keeps its keys (qualified names, not module paths); a package the
  env's lock lacks is a planning error (design §4 "Packages").
- Data moves: as G for the re-keyed op.
- Requests, step by step: G; missing package: planning error (the lock is in the bundle; the coordinator
  or client checks it from the parsed lock, 0 store requests).
- Counts: as UA088; a missing package: requests 1, request time 0.15 s, sequential steps 1, path 0.15 s.
- Invariants / owner rules: design §4 validity rule 2.
- Today's code: `keys.py:100–165` (lock versions, git commits), `:115` `env_packages`.
- Target module: Op version from code and packages.
- Covered by test: `tests/test_cache.py::test_a_package_bump_in_a_worker_env_recomputes_only_the_ops_importing_it`,
  `::test_packages_enter_the_key`, `::test_a_locked_package_from_git_enters_the_key_with_its_commit`;
  `tests/test_redesign_repro.py::test_the_same_code_under_a_moved_package_keeps_its_key`.

### UA091. The code bundle: uploaded only when the project changed
- User does: `p.run(...)` twice without edits; edit one file; `p.run` again; a run refused at
  planning, then a valid run.
- Expected: the first run uploads the bundle (a deterministic tar, `fg.jobs.bundle`); the
  second sends only its hash; after the edit, the new bundle is uploaded; a bundle uploaded for
  a refused run is uploaded again (no job names it, gc may erase it); every job records its
  code, uncommitted edits included; `tarfile.open(p.get(<fg.jobs.bundle>))` returns it (invariant #53).
- Data moves: bundle bytes client → store via a data node, or inline in `submit` when small.
- Requests, step by step: today `has_blob` × 2 and `settle` before submit (`client.rs:161–187`,
  `:129–137`; `bundle.py:140`, step4 §6). Target: `submit` carries the bundle hash and the
  call-site pickle inline, and the bundle bytes only when the client's on-disk record for that
  store lacks the hash (step4 §6 "Client"): 0 extra round trips when unchanged; when changed,
  the bytes ride in the submit (bytes / bandwidth on cc) or, over 256 KB, one PUT through a data
  node before submit (+ ticket cc 1 + ns 1).
  Superseded by interfaces.md §2.7/§3.3 (`upload_bundle`) / redesign-requests.md §3b P8: the
  bundle never rides in `submit`; the client uploads it to the coordinator (`upload_bundle`) in
  the background before submit, and `submit` and the lease name it by hash only.
- Counts: unchanged: no extra request. Changed and small: no extra request, + bytes / bandwidth on cc. Changed and large: requests +2 (ticket, PUT); request time +0.30 s (T3), +0.32 s (T4); sequential steps +2; path +0.30 s (T3), +0.32 s (T4).
- Invariants / owner rules: invariant #28, #53; redesign.md rule 11.
- Today's code: `python/fieldgraph/workers/bundle.py:91–92` (file walk), `apps/py/src/client.rs:129–187`.
- Target module: Python package (bundle); Apps: Python bindings.
- Covered by test: `tests/test_cache.py::test_a_bundle_uploaded_for_a_refused_run_is_uploaded_again`,
  `::test_gc_keeps_the_code_bundle_of_every_job`, `::test_a_run_from_a_directory_too_big_for_a_project_fails_naming_it`;
  `tests/test_jobs.py::test_every_job_records_its_code_uncommitted_edits_included`. Upload only
  on change: none: new test needed: `test_an_unchanged_project_sends_only_the_bundle_hash` (step4 §8.6).

## 13. Summary of counts by case

| Case | Template | Steps | Path T3 | Path T4 |
|---|---|---|---|---|
| UA001, UA004–UA006, UA009–UA010, UA014, UA016–UA021, UA036–UA037, UA040, UA041 (target, proposed here), UA045, UA063 (placed), UA066 (column), UA068, UA069 (target, slice on the node: proposed here), UA072, UA080 | C | 7 | 0.75 s | 0.51 s |
| UA002, UA050, UA063 (cached), UA070, UA077 (alone), UA083, UA089 | A | 3 | 0.30 s | 0.17 s |
| UA003 | D = C | 7 | 0.75 s | 0.51 s |
| UA007, UA008, UA015 (listed), UA022, UA026, UA028 (run), UA029, UA053, UA084, UA085 | C + L | 9 | 1.05 s | 0.55 s |
| UA012 (source) | C − input GET | 6–7 | 0.60–0.75 s | 0.34–0.51 s |
| UA023 (DDP on another node) | J | 12 | 1.425 s | 0.965 s |
| UA038 (two nodes) | C + nn ½ | 8 | 0.825 s | 0.585 s |
| UA042, UA044 (each edit) | O | 4 | 0.45 s | 0.19 s |
| UA046 (two writers, two nodes) | I | 7 | 0.75 s | 0.51 s |
| UA051 (second job, disk cache) | C − ns | 6–7 | 0.60–0.75 s | 0.34–0.51 s |
| UA054 (params switch back) | A + cs | 4 | 0.45 s | 0.19 s |
| UA065, UA086 (stored recipes; one lookup: proposed here) | C + cc RTT | 8 | 0.90 s | 0.66 s |
| UA067 (follow, per edit, to the first read) | P | 4 | 0.45 s | 0.19 s |
| UA013, UA067 (cancel) | Q | 6 | 0.60 s | 0.34 s |
| UA033b (0 if the client raises it: proposed here), UA047 (stored), UA058 (column), UA061 (too big), UA071, UA074–UA079, UA082 (conflict), UA087 (one lookup: proposed here), UA090 (missing package) | planning error | 1 | 0.15 s | 0.15 s |
| UA030–UA032, UA033a, UA034, UA035, UA039, UA043, UA058 (text), UA060 (no digest), UA064 | definition error | 0 | 0 | 0 |

## 14. New tests this file asks for

From the "Covered by test" lines: `test_boot_one_row_makes_at_most_15_store_requests_and_7_steps`,
`test_a_rerun_with_nothing_new_makes_one_tag_put_per_output`,
`test_stream_option_takes_a_sequence_of_known_parameter_names`,
`test_every_pass_over_a_stream_produced_in_the_job_sees_the_same_rows`,
`test_every_option_conflict_of_fg_op_fails_at_definition`,
`test_resume_names_an_annotated_parameter_of_a_generator_or_init`,
`test_batch_arguments_are_checked_when_made`, `test_call_site_shapes_are_checked_at_the_call`,
`test_a_stored_secret_reaches_the_worker_with_the_lease_without_a_request`,
`test_literal_rows_commit_in_three_store_requests`,
`test_a_parent_join_of_two_live_inputs_reads_nothing_from_the_store`,
`test_a_left_join_on_parent_streams_and_emits_childless_parents_when_their_call_ends`,
`test_a_docker_env_without_a_digest_is_rejected_by_p_worker`,
`test_a_worker_larger_than_every_node_is_a_planning_error`,
`test_fractional_gpus_pack_by_device_memory_and_wait_with_a_reason`,
`test_a_table_target_with_stored_recipes_costs_one_lookup_before_submit`,
`test_a_follow_job_reads_an_edit_after_one_notice`,
`test_a_slice_of_a_1_to_n_op_refreshes_it_whole_and_keep_keeps_the_rest`,
`test_keep_of_an_op_not_run_or_not_per_row_is_a_planning_error`,
`test_run_name_is_the_jobs_name_in_fg_jobs`,
`test_a_stored_recipe_whose_op_changed_fails_before_submit_naming_the_job`,
`test_an_unchanged_project_sends_only_the_bundle_hash`.

## 15. Open items found while writing (each settles a number above)

| # | Item | Cases | How it is settled |
|---|---|---|---|
| U1 | Whether a cursor-bearing part over an input committed before the job still needs the dependent wave (C vs C + L) | UA007, UA008 | step4 §4.3 says a part names what it depends on; decide in the ordered-part tracker design that an already-committed dependency puts the part in wave 1. Superseded by interfaces.md §5.2 step 5 / §5.4: a part whose `depends_on` is already met goes straight to its table's ready queue, so it commits in wave 1 (template C) |
| U2 | Duplicate `_id` check: node or coordinator | UA006 | Publish and group commit design (invariant #7). Superseded by interfaces.md §5.2 step 2b: the coordinator checks, against a per-(job, table) hash set and `__fg_id_idx`; client and node check within what they hold first |
| U3 | Secret delivery: per request today, in the lease proposed | UA041 | read the node's handling of the worker `secret` request. Superseded by interfaces.md §2.2 (`LeaseSpec.secrets`) / redesign-requests.md §6c "secrets": 0 requests, sealed secrets ride the lease |
| U4 | `p.diagram` samples rows on the coordinator, one table after another | UA081 | read `test_the_coordinator_reads_no_table_or_blob_bytes` for whether it covers `draw` |
| U5 | Params switch back: `Restore` or rewrite | UA054 | read `view.rs:904`, `:968` |
| U6 | `Reap::Plain` no longer in the code | UA014 | read `crates/node/src/node/leases.rs` job end |
| U7 | node↔node time at T4 | UA023, UA038 | the topology needs a fourth number; 75 ms used |

## Consistency pass 2026-11-25

Aligned with interfaces.md and redesign-requests.md (README "Which file wins"):

- UA001, UA004, §0.3: op cells on existing fragments are a `DataReplacement`, not a per-cycle
  `Merge` (interfaces §4.2, §5.3); §0.3 notes that each further op field set on existing
  fragments of one table adds 2 cs steps (requests §6d F); same note on UA065.
- §0.2 template B: snapshot check ∥ tag PUTs, 3 steps, 0.30 s / 0.17 s (requests §3b P9).
- §0.2 template P, UA067 and the §13 row: notice in parallel with O's reply, 4 steps,
  0.45 s / 0.19 s to the first read; durable output with the idle flush (requests §3b P13, §6g).
- UA042: edits inline up to 16 MiB to the coordinator, else `Upload`; no `reserve`
  (interfaces §3.1, §3.3, §9.2).
- UA091: bundle uploaded by `upload_bundle` before submit, never in `submit` (requests P8).
- UA006, UA007, open items U1–U3: marked decided by interfaces §5.2 step 2b, §5.4, §2.2.
- Left alone: UA002 hit-only `fg.calls` row and UA083 `del t[col]` (still open in interfaces
  §8 Q16, §9.1).
