# Runtime contracts

The [local host](architecture.md#assembly) implements planning, SQL and health. The [local store](storage.md#local-implementation) implements metadata, payloads and conditional publication. The Python worker runs separately in component tests. This page distinguishes those paths from the execution, recovery and deployment requirements. See the [crate guide](crates/README.md), [CLI](cli.md) and [verification checklist](requirements.md).

## Preparation

[`Project::plan`](../crates/tl-coord/src/project/preview.rs) takes a trusted `&Caller` and an owned `tl_api::Plan`. No client supplies executable stages, callbacks, catalog views, provider configuration or protection sets. The local preview proceeds as follows.

1. Authorize the project and reserve capacity. Reopen the proposed [Git snapshot](architecture.md#source-handoff). Resolve the manifest, preset, branch, cache program and seed selector. Check source pins and mount dependencies. Compile all visible files once for this proposal. Parsed Python syntax can be reused across proposals. Reachability, configuration and pins are checked again.
2. Inspect the ordered [cache program](#cache-programs). [`PlanRequest::bind`](api.md#tl-plan) consumes the compilation, resolved paths, branch, optional cache text and optional archived compilation with its base. The owner retains names for diagnostics and rendering. Select a file's terminal tables or its named tables, aliases and columns. Keep unnamed and temporary prerequisites and loop bodies. Merge identical nodes with `Stored > Auto > Ephemeral`.
3. [`Catalog::base(caller, branch, from, retry, selected)`](../crates/tl-store/src/catalog.rs) reads the [seed and destination](cli.md#planning-and-runs) together. Normally `selected` comes from `PlanRequest::base_nodes`. When KEEP, UNKEEP or a predicate subquery needs history, read the header **before** binding. Recompile that archived source if present, bind against the same snapshot and call `Catalog::load_selected` by immutable commit ID. Validate predicate schemas without scanning rows.
4. [`owner::finish`](../crates/tl-coord/src/owner.rs) checks the seed and loads any `additional_nodes` needed after KEEP. `derive_keys(&request, &base.snapshot())` returns `DerivedKeys` borrowing the pinned base and one `ProbeSpec`. A different bound commit raises `PlanStale`. Rebind the visible names and pin [historical inputs](../crates/tl-coord/src/project/inputs.rs) by distinct reference. Separate historical versions can need extra header reads.
5. The [store probe](../crates/tl-store/src/history/probe.rs) returns `ProbeResult` and `InputSnapshots` in one logical batch. It checks owner term, authorization, epoch and selected roots. The project verifies required subquery ports and records file versions from Git blob IDs, format, identity and schema. The planner verifies the probe binding. Reject stale, unavailable or conflicting facts. A required upstream store or foreign origin needs grants that local preview cannot supply.
6. `finalize_plan(keys, probe, inputs, pricing)` fingerprints the closure, seed, destination, generation, owner term, epoch, targets, versions, rules and stages. The owner retains the fenced `Head` and base until it renders [`tl_api::PlanSummary`](cli.md#local-preview). Preview discards the executable plan. The [warm preview test](../crates/tl-coord/tests/catalog/preview.rs) measures two read transactions and zero internal object requests for an ordinary cached target. One probe does not imply one SQL statement.

**Run and hosting requirements.** The library's `Coordinator::prepare` accepts a prebound request and shares `owner::finish`. A production run must capture its own source revision and prepare independently, enforcing a supplied expected hash before dispatch. Match retry inputs to the failed run. Apply trusted branch policy and protected provenance before compilation or base access and recheck at publication. Carry exact [origin commits](cli.md#dependencies), permissions, pricing and availability proofs through publication. Check remote versions in parallel and read Parquet footers only on change. Keep seed and destination separate throughout.

The planner records retained executions in `reuse`. A valid target can prune an unavailable ancestor for that demand. Directly requested or forced work still runs when required. Missing order or sample facts appear in `report.pending` and block dependent hits. A sparse mask requires a matching comparison between the sealed and current inputs. Otherwise plan conservatively. The owner must resolve `WorkKind::Blocks` into assigned units before leasing work.

`WorkVolume::Exact { chunks, rows_upper_bound }` allows worker cache hits. `Dynamic { blocked_by }` lists unresolved upstream dependencies. A file source with an unknown row count can have an empty blocker list. Combine probes for newly available keys as upstream chunks commit. Match responses to the request, admitted base and live epoch. Explain recomputation with `OpCodeChanged`, `ArgsOrSqlChanged`, `UpstreamChanged`, `NewInputChunks`, `RefreshSlice`, `PriorFailures`, `NonDeterministicActor` or `Evicted`. Report `est_worker_s` and `est_usd` only with history or explicit cost information.

A plan contains [bounded metadata](storage.md#bounded-metadata) and references to immutable work ranges. Compute the admission hash over semantic roots and fences, independently of pagination. A preview must not expand every row, chunk, key or artifact. Keep unknown counts dynamic until the relevant stage resolves them.

**Incremental propagation.** A [work cursor](../crates/tl-coord/src/ranges.rs) checks page tokens, order, counts and byte limits before expanding a bounded stage into units. A verified `StageCompletion` binds the plan hash, stage index, completion proof and optional per-port changes. [`ExecutionPlan::complete_stage`](../crates/tl-plan/src/lib.rs) returns newly runnable stage indices. Equal projected outputs can satisfy a downstream dependency immediately. [Propagation tests](../crates/tl-plan/tests/propagation.rs) show when a sparse position can cross an aligned edge and when missing comparisons require full work. Live dispatch and collection of worker proofs remain scheduler work.

## Identity

Use the [value and function identities](storage.md#values-and-functions). Lineage survives edits, appends and branch overlays. A snapshot selects exact visible data, including writer occurrences, selections, masks and refresh deltas. An editable root uses `H(repo_rel_path, var_name)`. Reconcile compatible root schema changes in planning.

Bind each consumer to the versions of its projected columns and row domain. A whole-parent snapshot is a safe conservative dependency when projected versions are missing. Record visible system columns, state and actual order when observed. If the producer returns the same visible values, update provenance and reuse pure consumers whose other dependencies still match.

- Hash normalized reachable code, constants, constructor arguments, input and output delivery, grouping, order, emitted key ordinals, effective logical windows, rank count and assignment policy, and loop bounds. Include reached Python ASTs, worker locks and PEP 723 headers or the Rust crate tree, features, build script, path dependencies and locks. Reuse [parsed syntax](../crates/tl-lang/src/leaf/sources.rs) only at the same path with identical bytes. Recheck transitive imports and locks every time.
- Tag arguments by position or name (`slot_key`) and SQL inputs by normalized ordinal. Preserve writer order in spreads. Sorting bare hashes would collide `sub(a,b)` with `sub(b,a)`. Sort map keys deterministically with `BTreeMap` before hashing. See [operation slots](architecture.md#operation-calls).
- Exclude display names, comments, formatting, equivalent file moves, Git history, host paths, unreachable code and packages, secret values, physical hints and run options. Preserve `NodeId` and files across derived table and column renames. Project stored SQL, inline and destructured `PortId` names into current Arrow schemas at read time. Render virtual `_source` from `ChunkAlias` writer lineage as `file.tlane:var` or hex, without embedding display names in managed files.

## Cache programs

Bind branch-scoped `--cache` statements in order inside the target closure. Resolve an operation path, call site (`file.tlane:var`), comma list, glob (`ops/train.py:*`) or `*`. Before merging or resolving aliases, retain each occurrence, selected port, ordered slots, actual executable and rules. Two sites sharing a canonical hash can require different executions. Today one explicit refresh selects the original site's executable. The planner rejects simultaneous conflicting refresh executables for the same canonical node until it can represent separate occurrences.

The [project](../crates/tl-coord/src/project/predicates.rs) validates predicate expressions and binds qualified subqueries to available stored ports in the seed. The planner includes the ordered program and seed in the plan identity. A preview reports an upper bound or dynamic work. At execution evaluate all filters against the same pinned starting view, including existing overlays, or the pinned failed run's committed `errors` for filtered retry. Resolve matches to parent occurrences, then apply the ordered rules. An earlier rule cannot change which values a later predicate sees.

| Statement | Effect |
| --- | --- |
| `KEEP` | Resolve new hash to the base canonical hash by union-find **before** deriving downstream lineage, including loop bodies. Persist `keep_map` per commit. Keep the new executable hash for refreshed slices. |
| `UNKEEP` | Resolve against `base_commit.ops` and its map, removing the selected aliases. |
| `REFRESH target [WHERE …]` | Recompute a whole source or table even with unchanged arguments, or push a single-table predicate per chunk via `MaskSpec::PushdownSql`. |
| `UNREFRESH target [WHERE …]` | Restore original results for selected parents without recomputing or rewriting base data. `UNREFRESH *` clears overrides on selected mutable nodes. Reject refresh or rollback of read-only snapshots. |

Allow KEEP on changed Once, Source, 1→1, 1→N and N→M operations with compatible shape, exact or widened schema, scope, delivery, order and emitted key positions. Fail explicit incompatible selections, reductions, SQL and loop nodes. Report skipped wildcard matches. Compatible KEEP avoids downstream recomputation.

Map selected occurrences back to logical parents. A match on one child refreshes the entire invocation and its sibling ports, including a change of union variant. For an opaque reduction select the whole group. Reach an empty result through an unfiltered rule, sibling port or error. Compose selections in statement order and execute each selected scope once with its current executable. Bypass result reuse for forced work.

Pin original results while overrides exist. Coalesce successive changes into one effective overlay per base chunk. Read at most the base and one delta. Prior commits retain immutable deltas.

- **Stable 1→1 positions.** Use `old | pred` for refresh and `mask & ~pred` for rollback. Index by base `_pos`.
- **Changing counts or ports.** Keep original and replacement bundles keyed by parent occurrence, including every port, zero counts, ranges, keys, order, routes, provenance and child-to-parent mappings. Redirect the entire bundle atomically. If A becomes B, an undo selecting the visible B restores the original A. Reach a vanished leg via a sibling, error or unfiltered rule.

Remove empty overlays. Compare effective downstream values, membership and observable order before invalidating consumers.

A completed chunk can be skipped on a same-snapshot retry or a proven append. For an append, compare the old source prefix and verify each consumer's previous dependencies. A run that advanced only the producer may have changed an earlier selection. Propagate the full aligned row domain before removing completed chunks from the work list. A failure without a known chunk mapping keeps the candidate chunks eligible for reconciliation. Evicted receipts and checkpoints cannot authorize reuse.

## Cache and cost

| Decision | Hard rules | Runtime choice |
| --- | --- | --- |
| Durability | Ordinary bindings and `store = true` are stored. Explicit `temp` is ephemeral and unavailable to SQL. Merge shared demands as Stored > Auto > Ephemeral. | For `store = "auto"` only, decide whether to retain an eligible intermediate. |
| Reuse | Never skip a forced refresh, unsupported state transition or required effect. Respect KEEP and the bound snapshot. | Start with whole-result and block checks. Enable value indexes only for expected savings. |
| Local residency | `disk_cache = "off"` bypasses local disk caching. `"pin"` reserves local retention subject to admission. `tl pin` protects durable history separately. | Admit frequently reused or costly-to-restore data into host memory or NVMe. Evict by expected savings per byte. |
| Delivery | Honor order, closure, projection, trust and memory constraints. | Direct call, shared buffer, peer transfer, spill or durable read. |

The [planner](../crates/tl-plan/src/planning.rs) checks `auto` eligibility after selection and KEEP. Retain targets, SQL and `latest` inputs, loop captures, results used by several nodes and results of nondeterministic actors. Several slots on one consumer count once. Only consider dropping a replayable 1→1 intermediate with one consumer and no durability demand. Require more than 1 MiB per row at batch size one, break-even below one day and negative retention gain. Retain it when estimates are missing or the denominator is zero. The owner must durably freeze the stage decision before allowing a drop, including across restart. Until the cost policy and journal are integrated, an unresolved `Auto` assignment requires storage. A worker cannot downgrade it. Keep required recovery data. Recompute dropped values from pinned inputs on retry. Historical reads require the exact result or `VersionGone`. Reject an ephemeral-only demand that needs durability or lacks a safe recovery path.

Use elapsed time per scheduling unit to choose optional lookup and monetary cost across the reuse horizon to choose retention. For estimated hit probability `p`, compare these quantities in matching units.

```text
direct_ms       = compute_ms + direct_fill_ms
indexed_ms      = probe_ms + p × restore_ms + (1 − p) × (compute_ms + miss_fill_ms)
enable_probe    = indexed_ms < direct_ms   with margin for estimation error
fill_gain_usd   = expected_future_savings − index_write − storage − maintenance

break_even_days = recompute_usd / (output_gb × storage_usd_per_gb_day)
retention_gain = expected_reuses × (recompute_cost − restore_cost)
                 + expected_recovery_savings
                 − write_cost − retention_cost − maintenance_cost
```

Account for avoided input reads, provider requests and bytes, model load, CPU/GPU occupancy, transfer, queueing and unhidden I/O. Count shared costs once. Measure partial hits at the actual miss-batch width. A small miss fraction can still require a full GPU launch. A batch that costs 16 ms to compute cannot benefit from a 150 ms serial probe even if every value hits.

- Begin considering [per-value reuse](storage.md#optional-value-reuse) at 50 µs/row locally and 500 µs/row remotely. Measure compute excluding IPC over at least 64 rows when available. Use two-batch hysteresis. Earlier repeated hashing cost about 0.5 µs/row. Above 65,536 rows parallelize column hashing. Stable-sort cache runs, keep the first duplicate and decode no positions on misses.
- Keep host memory and persistent NVMe TinyLFU/LRU entries scoped by store, content, range and verified generation. Recheck permissions before serving even a local hit. Evict by expected savings per byte. Optional local SQLite indexes are disposable. The [local catalog](storage.md#layout) is durable.
- **Proposed owner API.** An authorized policy takes store, site, executable version, measured sizes, timings, prices, hit rates, recovery costs and allowed paths. Its typed decision has separate `probe` and `fill` modes (`auto`, `off`, `force`), retention and residency choices, and an ordered subset of permitted transports. Charge fill time only on paths selected to write the index. A disabled fill costs zero. Auto-fill only for positive future savings after future lookup costs. A probe miss can compute without filling. A skipped probe can still populate an index.
- Enforce durability, access, refresh, replay and declared constraints first. Apply authorized run overrides, site defaults, operation defaults, then estimates. Reject impossible overrides. On estimator failure honor explicit choices, retain eligible auto data, skip optional automatic index work and select a safe path. Record policy version, reason, estimates and actual costs. `--cache` controls semantic reuse. These placement and index choices are proposed runtime controls outside the grammar.

## Admission and completion

**Execution contract.** The following path requires a scheduler and dispatcher. [Local publication](storage.md#local-writes-and-reads) is available to library callers. The launcher cannot yet submit a run.

`Coordinator::start_run(caller, RunRequest, created_at_s)` checks nonempty ID, revision syntax, store and branch. `Scheduler::start(plan, scope)` returns a scheduler and initial decisions. The coordinator constructs `StartedRun`. Atomically register the run and initial subscription. Persist active runs and grants under the current owner term. A full hit has no compute leases and still needs a unique Git revision and durable publication.

Keep `transition(fact) → decisions[]` and `select_node(placement, heartbeats) → worker?` pure. Run effects in bounded background tasks. Keep admitting work, serving status and cancelling while any request blocks. No scheduling lock across I/O and no barrier across independent jobs.

| Step | Contract |
| --- | --- |
| Dispatch | Apply authorization, ABI, resource and pool constraints. Rank eligible nodes by data locality, warm worker locality and headroom, in that order. Break ties by estimated finish time, then stable ID. Register subscribers. `RunScope::assign` and `track` bind a [JobAssignment](../crates/tl-job/src/lib.rs) to store, run, revision, worker, lease generation and epoch. `StartedRun::dispatch → Dispatch::assign` returns on admission. |
| Accept | `WorkerEvents::report(JobEvent)` carries progress, metrics, receipt or terminal result. `ActiveJob::accept(live_epoch, event)` returns an `AcceptedEvent` and reserves each sequence once starting at zero. Verify pending, skipped, checkpoint and receipt IDs against granted outputs. For stored execution a zero-failure finish requires a validated unit receipt for every assigned unit. A skipped artifact or checkpoint cannot replace a receipt. A terminal event closes the lease. |
| Record | `RunJournal::record(accepted[])` precedes durable acknowledgement. Retry the same accepted batch on write failure. Release ready children as soon as inputs are valid and notify listeners. Ordinary jobs report handles and metrics. Stream events when needed for progress, recovery or backpressure. No per-row or per-batch coordinator call. |
| Cancel or expire | Reference-count shared work across users. Unsubscribe only the affected run. Revoke before replacement or `StartedRun::cancel → Dispatch::cancel(lease)`. Reject late events. On failure, cancellation, job end or lost lease, stop affected queued and running calls, transfers and multipart uploads within two seconds. Escalate SIGTERM to SIGKILL. Keep committed chunks and external effects. |
| Publish | Build the logical `CommitManifest` from `RunResults` and the base by replacing changed page roots, preserving active sibling inputs, nodes, blobs, checkpoints, origins, overlays and KEEP state. Retire deleted graphs. `PublicationStore::publish(head, manifest)` must implement [atomic publication](storage.md#publication). Stage shared immutable pages first. Commit the header, outcome, protections and conditional ref move together in the catalog. |

Report `succeeded` only after full coverage of the selection and required ports, zero unresolved failures and durable publication advancing `refs/heads/<branch>`. A verified empty result qualifies. Report `partial` for unresolved row failures with committed siblings. Fatal errors, all rows failing or a publication conflict yield `failed`. Record `cancelled` separately. Use [Outcome::published](../crates/tl-coord/src/owner.rs) to reconcile the proposed outcome with the catalog reply. A worker finish alone cannot advance the branch. Failures, partial results and head drift preserve `refs/failed/<run>`. These are logical catalog names. Check the owner term, expected head and ref generation, grants, coverage, availability and eviction fence in the transaction. Cap storage outage retries at about 15 seconds including SDK retries plus five seconds in flight. Mark the store lost until a write succeeds.

## Workers and delivery

The same contract applies to embedded and joined nodes. `JobTask` includes Build, StartActor and Execute. The optional [execute_compute](../crates/tl-cli/src/lib.rs) connects supplied components for compute inside Execute. The full scheduler, driver and process pools remain targets.

1. Admit only valid worker, lease, capacity and revision. `Execution::validate` checks operation, stage, inputs and ready units. Read the exact Git tree and pins via `at_commit` with scoped access. Local overrides apply only to the embedded deployment.
2. Build Rust binaries once per matching ABI on a capable node under a single build lease, or prebuild on client/CI. Key `cache/builds` and NVMe by `crate_tree_hash`, `cargo_lock_hash`, `rustc_version`, `target_triple`, `libc_abi`, `cuda_abi`, `cpu_features` and `worker_ipc_version`. Containers and Kubernetes package only the node runtime. Python workers share a uv package cache.
3. `WorkerProfile::from_compute(job, abi)` selects the session. `WorkerPool::acquire(lease, profile)` must become lazy. Today `Driver::execute(Task, view, &mut worker, &mut progress)` always takes a worker. Input, SQL and Union require none. Loops acquire sessions only for compute steps. Borrow operation, stage and units, never job identity or store layout.
4. `Machine::start(task)` and `step(InputEvent) → Action[]` govern batching, bounded expansion, prefix recovery, keyed reductions, checkpoints and loop steps. The driver performs I/O and retries and returns a report. `Invocation::bind` carries [delivery slots and worker metadata](architecture.md#operation-calls). Keep Python and Rust independent of compute shape.
5. Validate `Streams::input(Read)` units and checkpoints via `Read::validate`. Scan with `ArtifactReader` or a granted peer stream. `emit` delivers temporary data. `persist(Destination, batches)` protects pending uploads first, preserves transitive blobs and returns one `PortReceipt` via `ArtifactWriter`. After exhaustion and final validation, assemble all required ports, including empty ones, into a `UnitReceipt` with shared execution, dependencies, attempt and coverage. Pass it to `Progress::committed`. A prefix or single port cannot seal an incomplete unit. Nodes have no deletion rights.
6. Commit bounded child chunks during expansion, including 40 GB archives. Keep deterministic `_pos` and schema-checked tails. Never cache an incomplete parent as complete. Verify and replay committed prefixes exactly once. Use indexed offsets to mask deleted parent ranges. Seal [all ports](storage.md#output-completion) together. Preserve per-invocation checkpoints within physical buckets.
7. Record actual order and sampled versions for replay. Apply bounded buffers, backpressure and recovery to every incremental edge. `retries=N` allows N total attempts including timeouts, with capped exponential backoff starting at 100 ms. Split physical batches on OOM or all-row failure, preserve successful siblings and count deduplicated terminal errors once. Failed rows enter `errors` and never become valid cached nulls.

### Live streams

```tlane
from "stream_ops.py" import source, double, total
temp let xs = source()
temp let ys = double(xs group all)
let answer = total(ys group all)
```

If `source()` yields 11 and 12, `double(xs: Iterator[int])` can yield 22 before the producer computes 12. `total(ys: Iterator[int])` can consume 22 immediately and returns 46 after EOF. There are three logical calls. Replacing an iterator parameter with a list adds a closure barrier. Neither temporary edge needs an object PUT.

1. **Admit.** Distinguish an unresolved prerequisite from a valid open input with unknown final length. After access, schema, sides and barriers are ready, reserve capacity at both ends or fuse compatible calls. Bind the run, domain, slot, port, subscriber and lease generation. Open a global call once, even on empty input.
2. **Capture.** Freeze mutable yields before advancing the producer. Keep immutable references or transfer ownership when safe. Isolate subscribers from each other's mutations. Deliver the first item to a waiting reader immediately. Then flush on byte, row or time bounds and before blocking for input. A bounded writer must progress independently of synchronous producers. Isolate code that can starve it.
3. **Bound.** Negotiate maximum frame size and byte credits. Split on element boundaries. Use a typed handle or verified bounded fragments for an oversized value. Fail explicitly when required allocation is impossible. Reserve control traffic and capacity for calls that unblock others.
4. **Pull independently.** Maintain a cursor per argument and a shared order per domain. Drain output, serve page requests and return credits concurrently. A full A queue must allow a consumer to read B to EOF first. Use authorized extents, bounded local spool or deterministic replay for lagging readers. Reject a topology that requires unbounded retention without a safe fallback.
5. **Validate.** A stored writer can upload while a pure, replayable consumer explicitly admitted for speculation computes on provisional values. Defer reuse and publication until every required parent prefix, order and dependency is verified. Invalidate provisional descendants on late failure. Gate irreversible effects, `latest` and committed-input consumers on validated durable units. Keep the materialized SQL view barrier.
6. **Finish.** Tag data with logical ordinal ranges and generation. EOF carries final counts and a digest. A release only returns credit. Early exit detaches that cursor. Drain and validate the finite parent for a full-domain dependency. Stop an exclusively temporary producer only when no remaining demand, validation or effect needs it. Never claim completion for an undelivered suffix.
7. **Recover.** Treat disconnect as interruption. Fence the old producer, validate the prefix and suppress duplicates across different frames. Keep consumed positions, durable progress and published roots separate. Restart opaque consumers from the beginning unless an exact checkpoint exists.

### Native Python worker

[Build the worker](requirements.md#python-worker) with the `worker` extra. The [adapter](../py/tensorlane/worker.py) resolves one compiled call against the loaded snapshot. The [extension](crates/README.md#tl-python) works inside that interpreter. The SDK can run without the extension.

| Stage | Contract |
| --- | --- |
| [Inputs](../crates/tl-python/src/input.rs) | Import a PyArrow batch through the Arrow C Data interface. Retain its buffers while cursors are live. Bind scalar, record and aligned column projections once. Lists materialize their selection. Each iterator converts cells on demand. Global iterator slots can request more pages independently. |
| [Keys](../crates/tl-python/src/keys.rs) | Partition projected rows by ordered key tuples across the union of participating domains. Preserve first appearance and supply empty missing legs. The adapter applies window and rank positions, recorded order, shared inputs and sampled versions from the [bound call](architecture.md#operation-calls). |
| [Capture](../crates/tl-python/src/values.rs) | Check numeric types, nullability, dataclass fields and tensor width. Append scalars and nested data directly to Arrow. Resolve blob descriptors before the next yield. A returned list becomes rows. A list inside a field stays in one cell. |
| [Routing](../crates/tl-python/src/output.rs) | One writer tracks the current invocation or vector. Route aligned tuples, independently sized list ports, named alternatives and indexed children. Validate emitted keys per parent and port across drains. Preserve group, window, rank and parent metadata. |
| [Handoff](../crates/tl-python/src/frame.rs) | Expose a finished frame as a PyArrow batch or Arrow C Stream in process. For worker IPC, write Arrow directly to a sealed Linux `memfd` or send a length-prefixed Unix socket frame. Release the GIL during encoding. The descriptor stays valid through the send. |

The [stream adapter](../py/tensorlane/_stream.py) sends the first yield before advancing again. Later frames flush at 1,024 rows, at an estimated 8 MiB of payload, before asking for another input page or at exhaustion. A single worker timer checks for pending rows every 10 ms while user code runs. It can flush while the producer blocks and releases the GIL. Socket writes apply backpressure. A large row can exceed the payload target. The encoded frame limit is 256 MiB including schema and padding.

Physical flushes have no effect on grouping, `@batch`, identity or completion. A terminal worker error can follow valid frames. Only the execution driver can accept a completed parent or replay a committed prefix. The worker handles local actor objects and state serialization. Durable checkpoints, cross-process actor services, peer credit and GPU transport remain runtime integration work.

**Current limits.** The worker tests exercise finite global cursors and a test host forwarding pages. Keyed membership and emitted-key sets still reside in memory. Port drains can lose the original order of `A,B,A` and some empty invocations emit no frame. Add cross-port ordinals, parent mappings, routes and explicit final counts including zeros before relying on [durable completion](storage.md#output-completion). The [job boundary](../crates/tl-job/src/lib.rs) still rejects unresolved work. The [driver](../crates/tl-exec/src/lib.rs) needs independent pull and release across dispatches.

### Memory and throughput

Bound ready work, grants, pending receipts, retries, transfer queues and completion exceptions by bytes and count. Aggregate and persist progress as work finishes. Page any backlog by a stable cursor instead of keeping all unscheduled units in memory. Reserve capacity for cancellation, heartbeats, status and work that can unblock a dependency.

Workers must stream large iterator scopes and spill partitioning, sort, join, distinct, key validation and replay state within admitted budgets. A materialized list, broadcast, model or opaque user allocation must fit its admitted worker resources. Reject an oversized call explicitly or retry it on a capable worker. Never split one logical invocation or silently truncate it to fit. A global scan can take linear time while memory stays bounded.

Read the tightest ancestor cgroup v1/v2 limits, including fractional CPU quotas such as 61.4 CPUs. Monitor worker process trees when cgroups are read-only. Enforce a shared lease memory budget across processes. Earlier per-hop 64 MiB budgets amplified RSS by 1.2–1.5×. Throttle above 80% RAM or temp disk or at high upload queue depth. Reserve producer capacity to avoid consumers occupying every thread. Separate live-edge credit and locks from commit settlement. Nodes reclaim per-call `TMPDIR` after crashes or cancellation and attribute stdout/stderr FDs 1 and 2 to calls.

Historical tuning guidance needs measurement on the target workload. Keep the synchronous generator loop inside `tl-python`. Per-row IPC was over 100× slower in earlier measurements. Native row loops and shared Rust actor reply slots (`Arc<str>`) achieved 100–200× gains around 3M calls/s. Avoid static thread-local storage in Python extensions to keep torch and sklearn loadable. Accumulate `Vec<RecordBatch>` and call `concat_batches` once per flush. Record length before clearing flush buffers. Use inline positions, bit vectors for commits, lazy fresh/failed sets, thread-local Zstd contexts and uncompressed tiny indexes when cheaper. Start reads at 8,192 rows and concurrency eight. Bisect on Arrow 32-bit offset overflow.

## Checkpoints and replay

`H(previous_state, input_digest, canonical_op_hash)` locates a candidate. Validate the actual executable even under KEEP. Advance the following facts in one transaction after referenced bytes are durable or the temporary parent has a verified replay plan.

```text
invocation scope, lease generation and increasing checkpoint sequence
actual executable, canonical operation, codec, refresh selection and iteration
each domain’s stable order and trace prefix, sampled side versions
each iterator slot’s consumed position, observed EOF and input prefix digest
user state, RNG and actor log position
each output port’s verified prefix, key-set reference and routing digest
```

An iterator over `x` may have consumed nine rows while one over aligned `y` has consumed one. Record `(9,1)` even if the worker prefetched 1,024 rows of both. The owner checks slot and port identity, monotonicity, lease rights and prefix continuity. A mismatch falls back to the last consistent checkpoint or a fresh execution. An output published under a different executable after KEEP is never sufficient evidence for resuming the current implementation.

A linked `tl retry` uses the failed run’s archived seed, source, locks, input versions, recorded order and sampled side inputs. Keep its failure selection and committed progress separate. Validate recovered ranges against those pinned inputs. Return `VersionGone` for unavailable pins and reject conflicting recovery evidence. Keep intervening compatible destination edits when publishing. Use a fresh `tl run` to incorporate changed inputs.

Restoring the same run differs from extending a completed collection. Appending requires a declared append-safe transition with sufficient pre-finalization state. For example, an average needs sum and count. A finalized average alone is insufficient. Reopen short windows on append. For an edited input, rewind before the first changed consumed position and discard any derived suffix without valid dependencies. Use full replay for opaque Python functions. No general Python continuation or new resume syntax is assumed.

Retry independent rows at any legal vector width. Preserve committed siblings and [verify every port](storage.md#output-completion) at logical ordinals. A cursor alone cannot restore Python locals or side effects. Guarantee once-only publication per logical output. User code may execute repeatedly. Use sink idempotency keys or transactional integration for external writes and surface unknown irreversible outcomes for reconciliation.

Bind determinism, side effects, replay support, codecs and append guarantees from verified operation metadata. Unknown guarantees disable optimizations that need them. Persist these contracts with the executable version.

## Actors and loops

Start actors only for uncached stages, hoist inner actors and keep them alive across iterations until their owning work ends. `start_actor(spec, revision, lease)` restores replayable RPC logs and returns a service endpoint. Job events still need explicit readiness. Bound outstanding calls to 64 and retained arguments to 64 MiB. `Future.result()` propagates exceptions. A timeout raises `TimeoutError` without cancelling the call. Bypass reuse unless declared `deterministic actor`.

[LoopDriver](../crates/tl-exec/src/feedback.rs) runs one assigned loop with a supplied [LoopBody](../crates/tl-exec/src/lib.rs). The body uses the seed on its first call and borrows the previous sealed snapshot on subsequent calls. The driver validates the entire stop stream before sealing, including on the last allowed iteration. If evaluation or sealing fails, the same driver can retry from the last successful seal. [Tests](../crates/tl-exec/tests/loop_stop.rs) use an in-memory body. Production graph evaluation, durable seals and restoration after process loss still require a host implementation.

[Seeded loops](language.md#graph-macros-feedback-and-tuning) keep the outer graph acyclic. Persist iteration checkpoints and resume interrupted work. `keep_checkpoints` limits intermediate retention while final outputs remain protected. Finite snapshots permit streaming during a run. Submit a new run for later edits.

Bind an actor to its declaration occurrence and logical lifetime. Identical constructors create distinct instances unless a reference explicitly shares one. Serialize transitions per instance. Replicas cannot split mutable state. Journal ordered logical RPC IDs, arguments, state before and after, exceptions and observed replies independently of transport attempts. A deterministic hit must reproduce the transition and output. A changed transition invalidates later readers across branches and iterations until state and observable context converge. Persist the transition and reply before durable acknowledgement. A timed-out call may complete later. Deduplicate by logical ID and fence replies from superseded attempts or retired iterations.

Seal previous iteration roots, feedback, stop inputs and actor log position together. Re-evaluate the stop condition after changes and hide iterations beyond the new stop. In a finite RL iteration record the generating policy for each rollout. Stream scored samples into training, checkpoint weights, optimizer, RNG and consumed order, then expose a committed model to `latest`. Synchronized training needs a coordinated worker group and a common checkpoint barrier beyond independent `@ranks`.

## Transport

| Boundary | Data path |
| --- | --- |
| Same process | Borrow values or pass Arrow batches directly with no codec. |
| Same machine | Read-only mmap of Arrow IPC in sender `memfd` arenas, small `Ref` handles over Unix sockets and plain Unix fallback. Python/Rust use Arrow C Stream. For compatible GPU tensors use `uint64` CUDA IPC references in Arrow field metadata. |
| Across hosts | Parallel TCP+TLS, bounded queues and credit. Direct node links with a producer-initiated outbound TLS relay via the server behind NAT or firewalls. |
| Durable storage | Direct scoped GETs, PUTs and renewable multipart grants. |

### Connection reuse and parallelism

Reuse an authenticated connection for compatible work. Bind signed handshake tickets to both endpoints, authorized ranges, run, subscriber, generation, stream order and resume position. Revalidate on every dial. Apply the same isolation to shared memory, GPUs and relays. CUDA IPC requires a producer event and lifetime acknowledgement, with pinned host staging as fallback.

In [tl-net](../crates/tl-net/src/pool.rs), both peers construct the same `PoolLayout` with a connection count, ordered stream windows and an aggregate credit budget per direction. Bind one outgoing pool and one incoming pool to the grant. The caller supplies the authorized scope digest. Use `Connect::open` for a single dedicated stream.

- `OutgoingPool::open(i)` dials on first use. Concurrent opens for the same socket share one TLS handshake, even if the first caller stops waiting. Opening another authorized stream on a warm socket costs zero network round trips. Send many frames per stream. Finishing or cancelling one stream leaves its siblings available.
- Stream `i` uses socket `i % connections`. With four streams and two sockets, streams 0 and 2 share one and streams 1 and 3 share the other. Different sockets can authenticate and transfer concurrently. Each has an independent I/O task. A stream stays ordered on one socket. Parallelize independent ranges on separate streams and preserve logical ordinals.
- `IncomingPool::accept` checks the peer, ticket and complete layout before admitting each socket once. It returns the original stream indices even when sockets arrive out of order. An expired ticket cannot open another stream. Never reassign a closed stream, silently replay frames or pool by address alone.
- The host owns grant lifetime, revocation and recovery. Cancel revoked work. After interruption, obtain a fresh grant for the verified resume position. Carry temporary, live and actor streams directly. Retain bounded spools until downstream commit. Evict early only with a verified alternative or safe replay. Replay upstream and redial on producer loss.

For example, split 256 MiB across four streams on two sockets. The receiver uses `layout.incoming(server, client_pin, scope)` with its copy of the layout. The sender can open the first two streams in parallel and reuse socket 0 for the third.

```rust
let window = Credit { frames: 1024, bytes: 64 << 20 };
let budget = Credit { frames: 4096, bytes: 256 << 20 };
let layout = PoolLayout::new(2, &[window; 4], budget)?;
let pool = layout.outgoing(client, ticket, scope);
let (first, second) = tokio::try_join!(pool.open(0), pool.open(1))?;
let third = pool.open(2).await?;
```

**Node integration target.** `ComputeHost::connect_peer(ticket)` should prepare and retain the compatible pool. Prefer an existing socket when it meets demand. Open more when measurements show a gain from parallel TLS processing or independent TCP paths. [Compare multiplexing against parallel TCP](requirements.md#peer-transport-benchmark) at fixed total credit, including under loss. A single stream previously reached about 40% of 16 connections at zero loss. Suggested TCP keepalive settings (idle, interval, probes, user timeout) are 2 s, 2 s, 4, 10 s on loopback and 10 s, 5 s, 4, 30 s remotely.

### Credit and window sizing

Credit is permission to send before the receiver releases buffers. Each stream has independent frame and byte limits in each direction. `Credit::reserve(size)` takes one frame and its full payload size together. A blocked send spends neither. Reject frames larger than the window and check arithmetic for overflow. Dropping the [received buffer guard](../crates/tl-net/src/flow.rs) returns credit. It proves neither processing nor durable completion. Cancel blocked sends independently.

For uniform frames the usable window is at most `min(byte limit, frame limit × frame size)`. For example, 1,024 frames of 64 KiB cap outstanding data at 64 MiB even with 256 MiB of byte credit. With prompt release, 32 MiB at 200 ms RTT caps sustained throughput near 160 MiB/s. A slower consumer increases the time before credit returns.

Size aggregate in-flight bytes to **target bytes/s × time until credit returns**. At 1 Gb/s and 150 ms RTT the link alone needs about 18.75 MB. At 10 Gb/s and 200 ms it needs 250 MB (about 238 MiB). A 256 MiB window with 1 MiB frames needs at least 256 frame slots. Choose the window for the actual link and workload.

The current caller sets fixed windows at admission. `PoolLayout::new` rejects a sum above either budget, independent of socket count. For four equal streams sharing 256 MiB, allow 64 MiB each across one or four sockets. The node should choose windows using measured bandwidth, latency, frame sizes and consumer hold time. Budget both directions, all pools, queue overhead and socket buffers against [shared node memory](#memory-and-throughput). Reserve capacity for control and independent progress. Automatic sizing across grants remains node work.

Issue grants up front for compatible subgraphs. Scope receipts per operation and provide fallback locations for each range. Fuse scheduling and transfers while preserving isolation, call shapes, cache boundaries and error identities. Use the fastest authorized resident buffer, NVMe range, peer or object range. Share a buffer across local readers and send one copy per destination host where possible. Partition shuffles once per producer with independent destination credits. Share a pinned broadcast per host. For `latest` send the sampled version first and retain old weights until their last reader releases them.

## Historical reads

[Local branch SQL](../crates/tl-coord/src/project.rs) opens one protected `Store::read_branch` snapshot. It compiles the archived Git SHA with its pins and applies `resolve_historical` using the stored KEEP map. The owner loads available ports via `read_tables`. An empty branch exposes no tables. A retained commit may have evicted data. Missing inputs must never be replaced with current checkout data.

The owner supplies owned `tl_sql::CatalogView` values and holds `ReadSnapshot` and the admission permit in `QueryResult`. The server borrows its stream. Completion, error or disconnect releases that ownership. Reads need no new run or commit. The same [historical name binding](../crates/tl-coord/src/project/inputs.rs) resolves explicit pipeline versions during planning.

For future multi-version SQL, UI, diff, pin and SDK reads, authorize every requested project and version before opening source. Freeze each distinct reference once. Bind fetched aliases to recorded tracking revisions and read-only origins. Check caller, reader, view and store identities even for a local hit. Require `VersionGone` for unavailable versions. Restrict narrow grants to permitted ranges, safe projections or repacked data. Durable remote pins need origin retention or a durable copy.

## SQL execution

[DataFusion](../crates/tl-sql/src/engine.rs) reuses the project’s pre-warmed context and shared operator memory pool. The local host sets 256 MiB and two partitions. This budget excludes input and output buffers. Pipeline validation uses `tl_sql::validate_view`. Interactive `Engine::query` takes owned view records by reference and a lazy scan callback. `Logical::describe` supports schema checks. SELECT and EXPLAIN bind authorized inputs with scalar parameters. `ArtifactReader::scan` takes `Scan { root, projection, schema }`. An empty projection preserves row counts. The current request has no separate mask or predicate. `View::view` accepts ordered schema and stream pairs for a pipeline query.

**Execution targets.** Complete the [SQL surface](requirements.md#sql), including scoped system tables, historical aliases and incremental processing. Honor visibility at the pinned root. Independent mask and predicate pushdown require additional inputs.

For future offload, issue a read-only `job::QueryAssignment` with operation ID, expiry, normalized statement, bound literals, immutable aliases, projected schemas and scoped scan grants. Return a bounded stream over the original connection. Bind grant expiry, GC protection and cancellation to that stream. `JobTask` currently covers only runs. A node never resolves mutable names or accepts a client query directly.

Bind the full plan, including system columns, literals, engine settings, ordering demand, subqueries and side tables. Treat the compiler's incremental classification as a candidate. Pin volatile observations or recompute them. Keep the bound query and input snapshots for provenance, plus row mappings where available. Fall back to the full eligible projected input when finer impact cannot be proven.

| Operation | Representation and invalidation |
| --- | --- |
| Projection or rename | Rebind selected column roots without copying payload. Computed expressions are edges over referenced fields. |
| Filter | Reusable selection bitmap. Start with the documented 5% selectivity threshold for dense rewrites. Track predicate columns separately from projected columns. |
| Inner and left joins | For supported equijoins, broadcast only when the right side is at most 16 chunks and its in-memory footprint fits the byte budget. Partition both sides by key if either bound fails or size is unknown. Use bounded full-snapshot evaluation for unsupported predicates. Index matching and previously unmatched keys so right inserts and deletes update left outcomes. Include duplicate occurrences. |
| Aggregates and distinct | Store mergeable partials or exact counts where supported. Recompute affected groups for non-invertible changes, extrema loss, floating drift or unsupported state. |
| Partitioned windows | Invalidate affected partitions or proven frames. Preserve ordering, ties and required context. |
| Global sort, limit, cross, right and full joins, complex queries | Use a full projected snapshot as the correctness fallback. Materialize order when observable. A compact result does not imply a small dependency. |

A filter retains a mask at 5% selectivity or above. Below that, compact to dense chunks when cheaper. Apply predicates to the effective base and overlay. A base maximum of 4 cannot prune `WHERE x > 8` after a refresh introduces 9. Pass visibility, predicate and overlays to the reader. Disable pushdown without safe statistics.

For a left join, track qualifying matches including residual predicates. The first matching insert replaces the unmatched row, additional matches multiply rows and the last deletion restores the unmatched row. Visit both keys on moves. Retract each old pair before inserting its replacement. Apply SQL null semantics and residual predicates to each occurrence. Fall back to the full input snapshot when impact is uncertain. A Bloom filter can exclude candidate blocks. A hash partition alone cannot prove absence. Recompute affected aggregates on extrema loss, a change in `non_finite_count` or floating drift.

Stream bounded Arrow batches and preserve exact empty schemas. Commit rewritten views before leasing dependent columns. When ordering is observable, use a deterministic occurrence tie-breaker where promised. Otherwise record and replay the observed order or execute afresh. Include selection, order and writer occurrences through spreads and extensions.

## Storage layout

The [current implementation](storage.md#local-implementation) covers local objects and catalog records. The remaining layout and resource requirements apply to the target runtime. Both deployments use the same [catalog records and immutable file layout](storage.md#layout). The owner resolves logical IDs and issues grants. Nodes stream managed Lance values, Arrow maps and blob ranges directly. Keep live status in memory, small terminal summaries in the catalog and large calls, errors, logs and metrics in immutable Parquet segments. Batch writes without delaying live status. Include required durability in the publication time.

### Chunks and edits

For bulk writes start at roughly 100K–2M rows and a 4K minimum when byte limits allow. Flush smaller tails at closure. A 64 MiB flush buffer is independent of upload thresholds. Use catalog summaries and available file statistics for min/max, `null_count` and `row_count`. Revisit auxiliary statistics above 10,000 chunks. Masked aggregates require live values. Use `popcount(mask & ~deletions)` for counts. Sort and deduplicate unsorted `take` indices and scatter back to caller order.

The [store edit API](../crates/tl-store/src/data/edits.rs) supports append, keyed upsert, key deletion and sparse replacement. A deletion rewrites affected blocks and records surviving IDs. SDK edit submission and the mask design below remain targets.

SDK `append`, `upsert` and `delete` require Edit on the current `external` root. Reject derived, historical and read-only targets. Match `_id` or primary key. Validate schemas, widen int to float and null-pad added nullable columns across heterogeneous chunks at read time. The target `Project::edit` binds a public edit to `Editable::edit(Head, TargetPort, Edit<RecordBatch>) → CommitId` with conditional publication. Append logical blocks, record changed columns and positions for upserts and attach deletion masks for removed rows. Index masks by block and deletion sequence. Keep small masks through 4 KiB inline and larger vectors in Arrow maps. Preserve immutable 16-byte row hashes, explicit `_pos` and high-water marks across compaction and expansion resizing. A parent bit can hide a known child range in constant time after lookup. Account for index maintenance and downstream invalidation separately.

### Blobs and external data

- Keep values through 64 KiB inline for SIMD and GPU-direct reads, including flat structs and fixed embeddings (often 1–16 KiB). Pack larger items through 4 MiB in immutable packs up to 32 MiB. Store larger objects standalone without repacking. Bound pack writers separately, as 16 full buffers consume 512 MiB.
- A 52-byte descriptor has a 32-byte BLAKE3 hash, 8-byte store-scoped pack hint (zero for standalone), 4-byte offset and 8-byte length for objects over 4 GiB. Validate the generation in the authorized location map. For dense scans supply per-block pack directories and allowed ranges alongside the data so reads can overlap. Fetch a sparse payload lazily in one range GET when its location is known. Passing an already durable blob through copies only the descriptor, with zero download, rehash or upload. Preserve all transitive references, including masks, aliases and shared packs.
- Capture a newly returned temporary path or byte buffer as a verified transient extent before cleaning the worker directory. Pin its generation in memory, a peer or local spool until release or safe replay. A temporary-only result needs no durable payload or index write. If a durable descendant references it, promote the extent once, verify it and record the reference before sealing that descendant. Charge the PUT to the durable result.
- Support `pathlib.Path` behavior. `stat().st_size` downloads nothing. `open("rb")` provides a seekable `BufferedReader` with 256 KiB read-ahead over `read_blob_range(hash, offset, len)` and an LRU block cache persisted by mtime. Below 256 KiB use one in-memory request without a temp file. Seeking in a 10–58 MB file fetches under 512 KiB. `os.fspath` or `str` materializes once. Canonical deterministic directory tar archives start with `./` and unpack lazily once for child access.
- Local preview [pins Git-visible files](cli.md#local-preview). Execution must read external Parquet directly from local, `s3://`, `https://` or `hf://` sources. Remote identity is `(uri, etag, size, mtime, footer_hash)`. Enforce `If-Match: <etag>` and turn HTTP 412 into `VersionGone`. Local files and JSONL (local, S3 or HTTPS) use `(uri, size, mtime, head_hash)`. Use these tuples for change detection. Require a trustworthy immutable version or verified content for reuse. Disable unsafe hits when the source cannot be pinned. Record only hashes and anonymized URIs for external local paths.

## Uploads

The [local writer](../crates/tl-store/src/payload.rs) registers immutable keys, issues one conditional PUT through 32 MiB and uploads larger buffers in sequential 16 MiB parts. It attaches verified locations in a separate transaction. The remote service still needs the following capabilities.

Use scoped STS or presigned URLs directly from clients and nodes. Only exclusive maintenance holds `DeleteObjects` authority. Reserve a unique immutable object key before streaming and hash during upload. Bind the verified generation without a staging copy. Preserve the winning object on concurrent deduplication. Start with one PUT through 32 MiB and concurrent 16 MiB multipart writes above it, targeting eight parts in flight when memory permits. Benchmark a single PUT for larger known buffers. Adapt parts to size, retry cost and provider limits. Before transfer persist renewable 15-minute `pending_uploads` in the catalog across restarts. Refresh part URLs with `MintPartUrls` during uploads over an hour. Register `skipped_units` at the live `eviction_epoch` before discarding local buffers. Abort multipart on cancellation in under two seconds and confirm cancellation. On a missed deadline fence and report the pending upload as a failure, retain its cleanup record and retry. Configure lifecycle cleanup for abandoned parts.

`mint_part_urls(caller, scope, numbers)` and `finish(caller, scope, parts)` bind the transfer. Current `UploadScope` needs a worker lease. Push needs its own expiring grant bound to principal, store, head generation, epoch, manifest identity and missing set. A client cannot supply that set.

## Reclamation

Only the store owner runs GC. Local host selection uses flock. Hosted owners hold a fenced term in the catalog. No S3 lock objects, lease files or distributed clock arbitration.

[Local eviction and cleanup](../crates/tl-store/src/availability.rs) can invalidate a port and drain retired generations under reader protection. A complete retention policy and `tl gc` are still missing. The current [inventory interface](../crates/tl-store/src/lib.rs) returns a complete [`LiveObjectGraph`](../crates/tl-run/src/lib.rs), and `GcPlan` can hold every removal. Both need paged replacements for the [50B-row target](storage.md#bounded-metadata).

1. **Capture.** Pin an inventory snapshot, its epoch and a complete set of protected roots. Include branch and tag policy, `keep_history`, unexpired `keep_branch_tips` and `keep_failed`, scoped pins, active runs, readers, leases, pending and skipped uploads, transfers, recovery points, origins and backups. Track foreign dependencies while excluding foreign bytes from local deletion and cost.
2. **Trace.** Traverse shared catalog reference pages across partitions. Keep a disk-backed queue and visited set keyed by artifact and generation. Deduplicate shared packs and preserve them while any protected extent remains. Close every reachable path before sweeping. Missing pages or incomplete inventory block deletion. Never scan data payloads or issue a request per object to discover references.
3. **Select.** Feed bounded pages of logical facts to the pure retention policy. Apply `manual`, `ttl`, `break_even` or `budget` with `max_storage`, `min_break_even` and `gc_pricing`. Honor surgical drops and at least one hour of orphan grace. For global budgets merge sorted candidate runs across partitions, lowest break-even first, counting each physical generation once. Stream preview rows with action, item, size, cost, break-even and reason. Dry runs use disposable scratch with no durable changes or exclusive lock.
4. **Fence.** Before each bounded batch, acquire the owner’s exclusive publication fence. Recheck term, expected epoch, generations and all protections, including new readers without an epoch change. Abort and retrace when relevant facts drift. Atomically tombstone only the approved generations, invalidate affected availability proofs, enqueue deletion and advance the sweep cursor and epoch. Reject new acquisitions of tombstoned generations. Revalidate surviving work and renew its grants under the new epoch. Release the fence before provider I/O.
5. **Recover.** Persist apply progress and resume only against validated roots and fences. Drain the durable deletion queue idempotently. Retry failures without touching a later reupload. Report actual deleted bytes and incomplete cleanup. Recheck liveness under owner serialization before `RunHistory::release(run, expected SHA)`. Protect Git refs through active runs, history, pins and backup watermarks. Retain lightweight history and compact tombstones safely. Build and value caches have separate TTL/LRU policies.
