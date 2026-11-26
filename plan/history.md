# Rewrite plan: history and rationale (2026-11-25)

This file holds what `plan/spec.md` leaves out: how the plan was decided. Reviewers skip it
(`plan/README.md` "Review rules"). The full per-round changelog stays in `plan/interfaces.md`
§10, which is not edited; this file condenses it and adds the rationale and rejected options
that `spec.md` no longer carries.

## Rounds (condensed; full entries in `plan/interfaces.md` §10)

| Round | What it settled (spec rule) |
|---|---|
| R1–R2 | Recorded misses given fixes: path messages in `Chunk` frames over m = 19 path connections (3.9), k_open for the ramp (3.11), LJ052's gate re-derived from its 4-RTT floor, O1 designed out (7.2). |
| R3 | Cycle triggers (6.10); duplicate `_id` across nodes checked on the coordinator (6.7). |
| R4 | Durable counter blocks (5.53, R4-B1); `Cancelled` fsynced (6.25.1, R4-N11); catalog reads wait for transactions in flight (5.52, R4-B5). |
| R5 | Every cross-node edge striped on bulk connections (3.12); blob C commits on arrival (6.10 d). |
| R6 | One dependency rule for every `DependsOn` (6.15). |
| R7 | Whole re-lease as the one recovery path (6.27); FIFO part seqs per (generation, table) (6.6); no transaction file (5.33); no atomic commit across tables (6.18). |
| R8 | Compaction groups checked at take (5.24); catalog rebuilt from Lance for every table (6.33); one `Update` per table per cycle. |
| R9 | `Trigger::BlobPack` (7.13); mutual waits taken in one round (6.16); edits share a cycle (6.17); boot 8-step variant cannot occur. |
| R10 | Rebalance and hand-off (6.31, 6.34); committed egress recomputed (≤ 107 MB/s worst shape); `gc` has no `now` flag. |
| 2026-11-25 | Owner: cancel has no gate (6.25); `FragKey::Path` and `PlanError::ExternalDeletes` deleted (`plan/open-fixes.md` §2); open-fixes §3–§4 folded. |
| 2026-11-25 (consolidation) | Leases as one mechanism (6.26–6.34); spec + three signature files made the plan; gaps closed (below). |
| R11–R12 (2026-11-25) | Store PUTs (3.8a); commit errors other than conflicts (6.13a); LJ052 after idle recounted; declared code versions of other-language workers restored (7.27); small fixes (below, "Review rounds 11–12"). |
| R15 (2026-11-25) | gc window from the client (3.33, 5.55); codec union struct kept (9.4); `fg.calls` rows of computed units with the time split (5.50); below, "Review round 15". |

## Rationale moved out of spec.md

- **Pipe examples.** LJ022 (2 GB from one peer at C, BDP 187.5 MB): 4 + 9.7 = 13.7 RTT =
  2.06 s + 0.225 s = 2.28 s. LJ058 (100 MB): ⌈log2(16 × 100 / 187.5 + 1)⌉ = 4 RTT, 75 + 600 =
  675 ms of transfer (+ reply 75 = 750, spec LJ058 row). LJ021 (3 × 2 GB): k = 60 parts in flight, 1.2 + 4.8 = 6.0 s warm, + 0.6 s ramp.
- **Manifest bound (5.27).** At rest a 1B-row table holds 477 + 8 fragments, (477 + 8) ×
  427 B = 207 KB of entries; with the inline transaction and properties ≈ 443 KB. At 100
  producers, 22 small fragments each ≈ 1.26 MB; a `follow=True` job on 100 nodes fed by 1-row
  edits, 50 each ≈ 2.46 MB. About 79 B per data file. Properties: schema and index ≈ 6 KB,
  `fg.publishes` + `fg.ranges` ≈ 7 KB at 100 nodes, `fg.calls`/`fg.covered` ≤ 16 KB.
- **LJ040 after idle (6.25).** C 75 + 75 + 75 + 750 + 450–750 + 75 = 1,500–1,800. D 75 + 75 +
  75 + 5 × 20 + (3–5) × 20 + 75 = 460–500. Warm A 0.8 ms, B 80, C 600, D 340.
- **Id check throughput (6.7).** 1B-row source with random 32-character ids (LJ020 shape): ids add
  ≈ 44 GB on node → coordinator links (≈ 4.8 MB/s over 9,150 s); the tail holds ≤ 2 cycles
  (≈ 180 MB at 15 s cycles); the pinned index ≈ 45 GB, its filters 1.25 GB; a new id costs
  ≈ 0.2 µs per segment and ≈ 1% of ids read a page (1.1k page reads/s at 109k ids/s).
- **Committed egress (6.14).** Header-only 100 × 1 KB × 2 cycles/s = 200 KB/s; full notices to
  nodes serving SQL ≤ 4.3 MB per cycle; back-to-back cycles of a table 100 producers append to
  while 100 nodes serve SQL on it ≤ 25 × 4.3 MB = 107 MB/s (9% of 10 Gbit), no gate case.
- **Rebalance timing (6.31).** Kept test `tests/test_partitions.py:270-299`: 1,200 rows on 3
  nodes, 50 ms per row on the slow one. Revised 2026-11-25 (paced reading, spec 7.5): the slow
  node has handed on only its 2 asked units (1 row, then ≤ 1 s = 20 rows at its rate), so each
  `Shrink` gives about half of all it still has unread; after the fast nodes' rounds it runs
  only the rows it handed on, ≈ 40–50 rows in ≈ 2–3 s, under the test's 20 s, with no hand-off.
  (The earlier estimate, ≈ 80–100 rows in ≈ 5 s, counted withdrawn batches as unbegun.)
- **Why FIFO per (generation, table).** An independent part waits behind an earlier dependent
  part of the same lease and table for at most that dependency's one CS step; on gate paths the
  dependent parts are a table's last parts, so no gate case pays it.
- **Why no `wait` trigger.** Almost every job has a client `wait`; as a trigger it would make
  every cycle immediate (D: 50 cycles per second per table, each rewriting the manifest).
- **Why nothing else deadlocks (6.16).** FIFO predecessors were added earlier; a `Job` ref names
  an Append whose base file closed before its op file could exist; `Cells` and `Rows` name
  things read before; `BlobPack` parts wait on nothing. By induction on production order every
  chain ends at a part that waits on nothing or at a mutual set.
- **Hit-only job path (6.22).** A 0.4 ms, B 40, C 300, D 75 + 20 + 75 = 170 against 0.8 / 80 /
  600 / 280; with the wait behind a cycle 3 RTT, C 450 / D 190, still a pass.

## Review rounds 11–12 (2026-11-25)

Sources: `plan/review-11.md`, `plan/review-12.md`; object_store 0.14.2 and lance 13.0.0 source
in `~/.cargo/registry`.

| Item | Change |
|---|---|
| R11-B1 | spec 3.8a, links table `StorePut`: `PutReq::{Whole{path, bytes, mode: PutMode}, Part{path, upload, idx, bytes}}` → `PutDone::{Whole{created}, Part(PartId)}`. `idx` is 0-based as `MultipartStore::put_part` takes it (`multipart.rs:84`; S3 sends idx + 1, `aws/client.rs:749`); a resend reuses its idx. Multipart is never conditional (`complete_multipart` overwrites, `aws/mod.rs:710`), so every `Create` (tags, `_fieldgraph.json`) is a Whole `put_opts`; multipart only for unique names > 16 MiB on stores that have it (`Store.multipart`). `MultipartPut` (signatures-store disk.rs) and `put_object` are the two callers; `PartId` is object_store's. Output tags (R11-N9, 5.44): Whole `Create` ∥ the manifest; `created: false` is success; after a conflict rebuild `tag_move` (Overwrite); no tag PUT on a transient retry; deleted on a failed cycle. |
| R11-B2 | spec 6.13a: `fail_kind` sorts a commit error into conflict (`CommitConflict`, `RetryableCommitConflict`, `IncompatibleTransaction`, `TooMuchWriteContention`, lance-core `error.rs:211-243` → 5.35), transient (IO/Wrapped with a transient object_store source, `Timeout`, `CommitStatusUnknownError` → same `Transaction` again under `Retry::run(STORE)`; a manifest that had landed is found by `verify_commit_outcome`, `commit.rs:1791-1823`) and fatal. Fatal or past the deadline: tags deleted, `Tables::forget_head`, `fail_cycle` acks every taken part None with `Storage("commit of <table> failed: …")` and fails the job (5.17); other jobs' parts stay queued. |
| R11-B3 | LJ052 one path: ½ + deletion PUT 150 + manifest (1 + e) + ½. `Ids` deletes take the row address from the id tail or pinned pages (5.20), so no take and no store read. Manifest S ≈ 214.6 KB ≤ 217,200 B (its inline transaction is the delete's own, lance-table `io/manifest.rs:196-207`; the 5.27 bound counts an earlier writer's) → e = 3 → C 900 / D 250 warm-after-idle, 1 RTT under the 1,050 allowance; on the 5.27 bound (448,880 B, e = 4) it is 1,050, at the allowance (flagged: entry bytes unverified). Rejected: streaming the manifest body (a hack around Lance's writer) and larger fragments (cost to throughput). The row and note now say one thing. |
| R12-B1 | spec 7.27, 3.33, 3.37: the node sends `code` with `worker` (`processes.rs:633-663` today), the coordinator calls `declare_code` before `register_worker` in one txn (`calls.rs:316-323`), `JobPlan.declared` carries op → version in the lease and `JobPlan::coded` mixes it into `key_base` and the fg.calls op key (`table.rs:351-359`), `check_declared` is kept (`pool.rs:426-439`) with today's error. The "Deleted: declared" line is gone. Keeps tests/test_workers.py:1640, :1701, :1849, :1884. |
| R12-N1 | codec.py: `COMPLEX`, `RANGE`, `ATIME` native kinds deleted (they still pickle, spec §12); 719 → 698 lines. |
| R12-N2, N10 | Stale Needs lines: `ipc_bytes` is present (fg-protocol, `Vec<u8>`); `JobPool::in_process` present in part B. |
| R12-N3 | `NodeHost::on_shrink` gains `set`. |
| R12-N4 | `join` reply: no `adopted`/`cancelled` lists, as Part B `Joined`. |
| R12-N5 | spec 6.5: seq dedup (6.6) runs before the fence, so a resend gets its original ack. |
| R12-N6 | `trace_assign` in conn.rs for the Assign trace fields. |
| R12-N7 | `TransportKind::Direct` keeps its name (shown `direct`); only `direct_pair` goes. |
| R12-N8, N9 | No change: allowances rechecked, budgets reported (row "Budget"). |
| R11-N1 | `Message::Request` gains optional `env`: actor-call and upload streams carry it there (3.18); `ActorCallLink{peer, pipe}`. |
| R11-N2 | LJ058 recounted as a later query with its store read (column GETs, 1 NS): 380 warm, 750 after idle. |
| R11-N3 | Lance's own writes (manifest, indexes, upkeep, compaction, multipart create/complete/abort) run under `Retry::run(STORE)`: one retry layer (3.7). |
| R11-N4, N5, N6 | Signatures follow spec: `PipeSend::Req: Clone` (and `#[derive(Clone)]` on the batch and control request types); `PrevCall.yields: Vec<RewindPoint>`; `PipeRecv::accept(key, from, msg, bytes)`, `from()` removed. |
| R11-N7 | Gate rounding wording per README: × 1.2, up to the next whole RTT (20 ms with a CS step, else 150). |
| R11-N8 | spec §2 file table: `config.rs` and `seal.rs` estimates shown beside the first budgets. |
| R11-N9 | Output tags made consistent with B1 (row R11-B1). |
| Budget | store 9,659 → 9,709; protocol 4,716 → 4,732; coordinator 4,543 → 4,564; node 11,506 → 11,527; Python 5,473 → 5,452; total 42,884 → 42,971 (spec §13). |

## Review round 15 (2026-11-25)

Source: `plan/review-15.md`. Every claim was checked against the plan and today's code before
the change.

| Item | Change |
|---|---|
| R15-B1 | gc retention is the client's again, as `docs/features/cache.md` says and today's code does (`apps/fg/src/lib.rs:769-777`, `apps/py/src/client.rs:672-673`, `crates/coordinator/src/host.rs:314-336`). Spec 3.33 `gc` gains `retention: Option<String>`. Spec 5.55 now names the one window. It is parsed once by `fg_store::gc::retention`: None → 7 days, a bad value → `Definition`. It is passed as `keep: Duration` through `ProjectHost::gc(target, retention)` into `collect(.., target, keep, now, live)`. Private `cache_entries` gains `older_than`. `retain()` parses its own `FG_RETENTION` at start. `cmd_gc`, `Backend.gc`, the `call` arm `gc`, the 8.0/8.2 text and the part E table row now send or read it. The part E decision row that said "coordinator's retention" was corrected. |
| R15-B2 | The codec keeps today's `_merge`: unannotated str-key dicts with different keys become a union struct (`docs/features/tables.md`, `py/tables/codec.py:335-339`). Spec 9.4 "`extra` holds only given keys" is the annotated `dict[K, V]` path, which already writes only each value's items (`codec.py:447-451`). The spurious `{type: dict}` entry is settled: it is the `type` column of the `.of(dict)` input row (`~/fieldgraph-handoff/acceptance/C.md:109`), a key the value had, not a codec fault (`type` is a documented yield-table column, `docs/design.md:381-383`). No codec change. The fix is in the example: `hf_recording` skips `type` (spec §10 item 7). The test covers the annotated field and the example. |
| R15-B3 | `fg.calls` rows of computed units. fg-store `system.rs` keeps today's `CallTimes`, `CallEvent` and `calls_rows` (from the deleted `SystemWriter`, `S/system/writer.rs:25-66`, `:252-300`). fg-node `stage.rs` gains `report_call` (the one writer, through `NodePublisher::record("fg.calls")`) and `call_partition` (root `_id`, `table.rs:1699-1706`). `RowOp::run` returns `(RowsResponse, CallTimes)`, measured as `compute.rs:180-217`. `RowOp::call_event` writes one row per unit with the six figures, `worker`, `partition` and `attempt` 1. Retries run within the call (`docs/design.md:486-488`), so a per-attempt row was rejected. `ExpandOp::call_events` writes one row per parent that ran, as `expand.rs:430-458` does, with the worker of the attempt the parent ended on and the time split NULL ("NULL for other calls"). `Produced` gains `call`, so `Outlets::produced` stays the one writer of `fg.errors` rows and names the call. `YieldChunk` gains `worker` and `gpu_seconds`, moved from `StreamChunk`. `fetch_blobs` returns at once for cached hashes and joins in-flight ones, so the `blob_s` measure adds no request. The rows ride the existing `calls_recent` Append part and its parallel cycle (LJ002 already counts it), so request counts and steps are unchanged. |
| R15-N1 | `UploadIn.files: VecDeque<UploadFile>` and `FileIn.hash: Option<Key>`, as spec 5.59 and base `UploadFile`. With None (a directory) the node takes its own key and does no comparison. Base re-exports `UploadFile`. |
| R15-N2 | `Pace` positions are `Vec<i64>`, like `SetRange.after` and `ShrunkUnits.after`. |
| R15-N3 | Closed by B1 (`collect` docs name `keep`). |
| R15-N4 | Spec §10 gains "Docs to update after the rewrite" (workers.md settle and Failures, transport.md and execution.md test mode, partitions.md, the `Batch` relay). |
| R15-N8 | Spec 5.50 names the two `calls_recent` feeds: node rows as Append parts, and hit-only records as pending records. |
| R15-N5–N7, N9 | No change: allowances (LJ058 C, LJ052 C) are at the limit and no step was added; budgets are reported. |
| Budget | store 9,712 → 9,757; node 11,561 → 11,636; `_native` 1,286 → 1,287; Rust 37,601 → 37,722; total 43,053 → 43,174 (spec §13). |

## Rejected options

- A fence of only the stalled lease at hand-off: parts waiting on a fenced generation's Appends
  rely on the whole job being re-leased, and its consumers would need the inbox rewind R7-B3
  removed.
- A partial re-lease (`MovedProducer`, `Peers.moved`, inbox rewind, voided dependent parts,
  `NodePublisher::dropped`, durable publish seq): replaced by the whole re-lease.
- A 65,536-row block layout for partitions: 2^21-row fragments would span 3–4 node ranges and
  most cells would be pushed.
- One key sequence per node pair for edges: a full `Bounded` edge could stall a `Stored` one.
- `DataReplacement` per op file (27 requests for LJ016), a Merge-then-Update pair per cycle,
  slicing at 14,480 B, compaction rule (d) on quiescence, a forwarding map for rewritten
  fragments, the LT005 bloom on nodes, the 1/8 op-file rule: each replaced by the rule cited in
  the rounds table.
- A `missing` round trip per lease for the plan cache: replaced by `Hello.graphs` (6.37).
- A snapshot check on reruns with an external input (req P9): a pinned view's key holds its
  snapshot, an unpinned one is not stored.

## Consolidation round (2026-11-25): leases as one mechanism

Gaps found in the lease rules, and the one design that replaced them:

- **Re-lease dropped queued parts.** The old 6.27 acked every queued part of a fenced
  generation None, including parts of a lease that had already sent `lease_done` ("a lease whose
  `lease_done` arrived is not leased again"), so committed-looking work vanished. Now a fence
  refuses only new publishes; queued parts commit by the normal rules, and only parts whose
  waits can never be met are dropped (the cancel drain of the old 6.25.7, now 6.27 step 2,
  shared by cancel, re-lease and hand-off). The re-plan then runs from committed state, so a
  done lease's units are covered and a dropped part's units are leased again.
- **`Covered.fragment: u64`** could not name a fragment made in the same job before its Lance
  id existed. It is now a `FragmentRef`, resolved through the (g, n) map when the publish's
  covered rows apply, which is after all its parts committed (5.36).
- **`Peers` / `LeaseSpec.peers`** could not express partition ranges or which producer
  generation feeds which range after a rebalance. Replaced by one route table
  (`LeaseRoute{node, generation, address, sets: Vec<SetRange>}`), sent whole in `LeaseSpec` and
  every `Peers`; routing and inbox acceptance both read it (7.8, 7.9).
- **One or several leases per node per job** was undefined. One: a lease covers every stage set
  of the job on that node; a node never holds two of one job (6.26).
- **`CommitBatch.job` / `fg.job`** named one job while a cycle mixes jobs, and "the job's last
  cycle" for the output tag was undefined. Now `jobs: Vec<String>` + `kind: VersionKind`,
  properties `fg.jobs` + `fg.kind`, and 5.44 defines the last cycle (all leases writing t done
  or fenced, and the cycle takes all remaining parts); otherwise settle PUTs the tag alone.
- **jobs.json one generation per job; restart fenced vs re-planned.** Generations left
  jobs.json. A restarted coordinator adopts nothing: it fences every generation below its first
  block, and re-plans every running job from committed state, the same step 3 as a re-lease.
  A job running in the catalog but without an `Entry` fails with a message (its request is
  lost). `fg.publishes` went with it: committed part seqs matter only within one coordinator
  process.
- **6.26 vs 6.45 node lost:** one rule in 6.26 with both detectors; 6.45 left as a pointer.

Rejected:
- Adopting leases at coordinator restart within a rejoin window (old 6.32 steps 7–8): needed
  durable committed seqs per generation (`fg.publishes`), a second path besides re-lease, and a
  rule for leases that were only half adopted. Restart is rare and has no gate; re-planning
  costs ≤ one `commit_interval` of work per node.
- Several leases per node per job (one per stage set): more generations, more route entries,
  and a rule for which lease a fenced node publish belongs to, for no case that needs it.
- Keeping `table_versions.key` (signatures-store C20): spec takes UA054 (no catalog column).

Other gaps closed in this round: compaction groups start a cycle alone after
`commit_interval` (6.10 e); 6.1 says memory grows with parts in flight, not table size;
`ShrunkUnits` names the given partition range; `VersionRow` matches `table_versions` column for
column and every maintenance commit has a `VersionKind`; client uploads commit blob rows through
`blob_rows` (5.59) and `settle` is deleted; node seal keys per join (6.47, today's at-rest
scheme kept); `FG_PARTITIONS` read at project creation (6.30); test-mode workers are threads,
DDP ranks child processes (9.4); `TableKind` gains `View`, `Of`, `Actor`; disk sweep has two
owners (5.3). Settled from source: Lance 13 Overwrite reuses existing data files but not ones
with deletion files (6.41); CommitHandler methods (signatures-store); JSON operators are our own
UDFs + `ExprPlanner` + dialect wrapper in fg-store (5.61; `datafusion-functions-json` absent
from the lock and vendor tree).

### Dedup fixes (plan/dedup.md, same day)

Applied in spec: one `Pipe<PublishLink>` per lease as the only publish queue, window and resend
layer (H4); `Pipe` methods on `&self` with `call` and `withdraw`, no `Driven` or mutex wrappers
(H5); bulk frames ≤ 16 MiB whole, chunks as slices (H1, H2); no `TableCommit` pipe (C11); one
`WireError` conversion with typed fields in `ids` (C2); cumulative progress per op, latest
replaces (C3); one `Notice` type (C5); `Maintenance::Records` a unit variant (C18); batched
client uploads with `has_blobs` and one `blob_rows` per upload (H16, the LJ023 gate); the client
hash taken from `path_hash` for files (H17; directories differ, `py/cache/keys.py:750-752`);
test mode passes batches, heads and frames in process (H10); `JobPub` is the fence (C8). The
other items change only the signature files.

Not applied: C12 (pickles in `jobs.json` as blob hashes). A blob is durable only once its
`blobs.lance` commit landed, which may be after the `Entry` line, so a restart could lose a
running job's call-site pickles; `jobs.json` keeps base64.

Call records stay in four places (owner question in dedup.md): each serves a reader the others
cannot (5.50). Dropping the catalog `calls` table puts a store read on planning; dropping
`fg.calls` breaks SQL joins on data nodes, which hold no catalog; dropping `calls_recent` makes a
rerun's record commit meet the big `fg.calls` manifest (C 900 against 600); dropping the property
lets recovery see a record before its outputs, or loses a pending hit-only record. What was
duplicated was the code: one write path now (`CommitBatch.records.calls`). Requests unchanged.

### Last gaps the node parts found (same day)

`fg_graph::stage_sets` moved from the coordinator so the node's `Wiring` and the lease cut use
one function; `Tables::read_fragment` reads a committed yield from its manifest entry (7.17);
`Tables::held` lets the node's catalog view answer without a request; `Store::page_lookup_path`
names the file `IndexPages` fills; the first `UploadChunk` carries the file list;
`Shrink.set` and per-set `units_left`; `LeaseSpec.orphans` (7.2); `PushBatch.msg: Option<Msg>`;
spec §7 gained `NodeRuntime::{run(.., graph, control, to), stop}`, the `Ctx` fields and
`drop_all`; `SourceCall` folds into `StreamCall` (D2); the worker's `value` request names
`{name, job}`; the C8 message order "<op> returned <value>, which ..., for row <_id>".
`LeaseSpec.orphans` is filled by the coordinator from catalog reads (`table_versions` kinds and
`jobs.inputs`). Budget after the round: 42,884 lines (Rust 37,411, Python 5,473) against the
first 37,815 (37,770 + `seal.rs` 45 in core); spec §13 has the reason per part.

### Review 14 and 13 fixes, coder gaps (2026-11-25)

**Rebalance (R14-B1, R14-B2).** Both bugs came from one mechanism, taking back work a holder
had already queued (`JobPool::withdraw`, `Batcher::withdraw`, `Pipe::withdraw`,
`Error::Withdrawn`) and answering on the uplink, which is not ordered with the lease's
publishes. A further fix of either (resubmitting withdrawn rows; a barrier between uplink and
publish stream) was rejected as patch stacking. The simpler design: a holder gives away only
units its reader has not handed on (6.31 rule 2), which pacing makes the larger share (7.5:
stages ask per unit, 2 × `inflight` asks, units of 1 row then ≤ 1 s, whole model batches for
`fg.Batch`); nothing admitted or queued is taken back, so withdrawal is deleted everywhere. The
answer rides `Publish.shrunk` on the lease's ordered publish pipe (rule 3), so it is applied at
receipt before any later `lease_done` (rule 4); a job ends only with no `Shrink` unanswered
(6.21); a late or stale `shrunk` is dropped (rule 4, R13-N5). The hand-off of
docs/features/partitions.md and its doubling wait are kept (6.34), and so is the slow-node test
(estimate above). Requests: the uplink `Shrunk` and its Ack become one publish with its
`Published` ack, off the path; the rebalance still costs 1.5 CN round trips. `BatchReq.op_node`
(R14-N1) is moot: `BatchReq` has no such field and nothing needs it now.

**System tables live (R14-B3).** `fg.calls`, `fg.errors`, `fg.logs` are live inputs of a
`follow=True` job (`fg_graph::APPENDED_TABLES`, 4.8). A row-local view over them streams; a
set-based one (decided by SQL shape, `ViewFacts.set_based`) is refused at `p.run` with
today's composed `FollowNeedsComplete` text (`reason` field). Rows reach a live reader by
`Committed.added` (inline ≤ 256 KiB, else fragment ids), sent only to nodes whose lease reads
the table live, followed by `Follower::run_appended`; this replaces today's poll every commit
interval, so requests go down. Path times in 3.38.

**R13 items.** 3.8 states that a cancelled lease still ends by the ack of its `lease_done`
publish; 5.50 notes Lance 13 accepts an empty Append (`validate.rs:44-46`); the gates header
lists the D rows rounded at the 150 ms trip (no CS step), and LJ003 at D passes while W ≤ 750
(review 13's 760 assumed a CS step); 9.3 states C8 is reported at the first batch that holds
the value and its limit.

**fg-graph coder gaps.** 4.9 defines the stage-set grouping (the coder's rule, confirmed);
4.10 moves the Keep* checks to the coordinator's `kept_keys`, which already runs before
planning and reads earlier jobs' graphs (a keep list in `Recorded` would duplicate it);
4.11 says the coordinator fills `Stale.rows_bound`; 4.12 adds the fields the texts need
(`LoopWaits.reason`, `LoopOwnStream`, `EditableUnread.readers`, `ReadTwice.through`,
`ValueOfOwnTable.value`); `Stale` row bounds per step (`StaleStep.rows`, 4.11, as today);
CTE names are left out at the source, `referenced_tables`, so the diagram draws `View.inputs`
with no new fact (a `ViewFacts.relations` list was rejected as a second copy) (4.7);
`Inputs.listed` is a `BTreeSet`; `LiveLog::rebuild` keeps today's callback; `stage_sets` is
exported; 4.4 states `push` ignores `Settled`/`ParentEnded` and eviction is a prefix.

**fg-protocol coder gaps.** 3.9 sessions: the first connection authenticates as today and the
acceptor's `Hello` returns a `session`; further path and bulk connections join it with
`Hello{session, bulk}`, so a client session needs no extra ticket and no extra coordinator
request (one ticket per connection was rejected: m + k requests). A peer is closed when any
connection ends (one recovery path). 3.12: bulk frames use path connections until the first
bulk connection opens. 3.1 defines L and the start values (dial's Hello round trip; `u64::MAX`
cap before an accepting side's first sample; edge budget ≥ `STORED_WINDOW`). `PipeOpts.link`
names the link in errors. 3.33: only the `end` upload chunk gets a reply. 3.22: headers go
through `message::from_json` because a `RawValue` cannot pass serde's tagged-enum derive.

Budget after the round: 43,053 lines (Rust 37,601, Python 5,452); core 1,065, protocol 4,773,
graph 3,304, store 9,712, coordinator 4,579, node 11,561. `Stale` row bounds stay per step as today
(`StaleStep.rows`, 4.11).

<!-- history-next -->

## Contradiction picks

Where `plan/interfaces.md` contradicted itself, `spec.md` took the version its latest changelog
entry (reviews 9-10) decided. Each pick:

1. **Two `PosRange` structs.** `PosRange{lo, hi: Vec<i64>, call}` stays for deletes. The
   `{table, producer, lo, hi: u64}` struct of `Publish.ranges`, `Committed.ranges`,
   `LiveLog::committed` and `NodePublisher::ranges` is renamed `ProducerRange` (spec 3.31).
2. **u64 positions** name the first element of `_pos` (spec 3.35).
3. **Catalog `leases` table** is kept (§4.7, reviews 9–10), not deleted as §7.3 says.
4. **`Window::Count`** is used by `Control` too (`Count(64)`); a slot frees on its reply (3.2).
5. **`Part.ids` over 4 MiB:** `Option<Ids>` with `enum Ids { Inline(BodyIdx), File(String) }`.
6. **Error kinds:** one list in core (2.1); `BlobGone` was missing from §1.2/§7.1, `TypeConflict`
   from §7.1.
7. **Node uplink** carries `Shrunk` as well as `Progress`; `Shrink` is on node control (3.17).
8. **`Committed.index_section`** is a field of the `ManifestDelta` in the `fragments` body row.
9. **`SqlStream` acks** at most once per MiB plus at the end (3.19), not per batch.
10. **Boot first row:** §9.5's 150–300 / 150–320 over req §6g's 300–450; the 8-step variant
    cannot occur (R9-N3).
11. **Committed egress:** §5.3 step 6's ≤ 107 MB/s worst shape over §2.2's ≤ 27 MB/s.
12. **req §6c/§6d** overridden by interfaces: node loss is a whole re-lease; T's "+1 step" is
    `head{at: Job}` from the pinned manifest copy; "wave" is "data step" and "manifest ∥ tag";
    rebalance messages and edits sharing a cycle added (spec 11.1).
13. **Cancel** has no gate (owner README "Rare operations"), and the cancel holes of
    `plan/open-fixes.md` §1 are closed (spec 6.25). Not an interfaces contradiction.
14. **`FragKey` and `PlanError::ExternalDeletes`** are deleted, and LJ009's "rerun, external
    input" has no case (`plan/open-fixes.md` §2; spec 5.36, 6.38, 7.19).
15. **`NodePublisher::ranges`** takes a `ProducerRange` (interfaces §2.6 wrote `PosRange`).
16. **open-fixes Rule 6 vs F5b.18:** spec takes Rule 6's `UnknownOp{worker, op}` and `Diamond`
    (F5b.18 had `UnknownOp{name}`, `LimitedUpstream`, `NeverComputed`, diamond as `ReadTwice`).
17. **open-fixes FRI 25 vs UA054:** spec takes UA054: switching params back restores a kept
    version with no catalog column (FRI 25 named a `table_versions.key` column).
18. **open-fixes types vs spec 3.31:** `Placement`, `Resources` and `CallRecord` gain fields
    (`start`, `devices`, per-GPU memory; `rows_cached`, `gpu_seconds`, `result_blob`); `declare`
    returns `Declared`; `StoreUnseen.nodes` holds (node, reason); `Config.inflight_batches` is
    deleted; the node-control window is capped at 64 MiB; `FG_SQL_MEMORY` is a new env var (no
    CLI flag is added).
20. **Closed in the final read of spec.md** (the source files left them open): `PublishAck.errors`
    per part; `Planned.hits`; how typed error fields travel (`ids`, `message`); `leases`
    statuses `running`/`cancelled`; the edge deadline is 70 s everywhere; one list of what ends
    a lease; the `refresh:<op>` counter row; `SlowRow` defined; `graph`/`bundle` may push a
    lease past 256 KiB; `ValueOfOwnTable` (the existing refusal at `C/streaming.rs:412-447`,
    named by `plan/signatures-base.md`).
19. **open-fixes §4.0:** the whole re-lease stands; eight cases change their expectation, not the
    design (spec 6.46). Reasons: results are equal; a surviving consumer may have read rows
    that never committed; the docs promise per call only what `resume=` gives.
