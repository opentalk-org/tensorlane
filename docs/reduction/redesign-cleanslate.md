# Fieldgraph runtime: clean-slate design (≈40.8k lines + 3k reserve)

Sources read: `docs/api/fieldgraph.pyi`, `docs/contract/*`, `docs/design.md`, `docs/architecture.md`, `docs/benchmarks.md`, `docs/api-consistency.md`, and the test names (plus a few bodies) in `next/tests/`. No runtime code was read.

**Core idea.** Every op shape is a *call* that reads ranges of input positions and writes rows. Each row's `_pos` is either derived from its input's position or taken from a block of positions sequenced per lease, and it is bounded by a watermark. Nodes write immutable files straight to object storage. For each table, the coordinator only sequences *references* to those files, with an O(1) fencing check per publish. Cache reuse, coverage, resume, delete propagation, ordering and recovery then all follow from four pieces of metadata: the fragment, the position, the watermark and the cursor. None of them needs per-row coordinator state.

## 1. Components

```text
┌──────────────┐  submit/edit/sql (1 RTT)  ┌────────────────────────────┐  cond. PUT   ┌──────────────┐
│ Python client│ ────────────────────────► │ Coordinator (fg server)    │ ───────────► │ Object store │
│ refs, keys,  │                           │ catalog · planner · leases │  manifests   │ Lance tables │
│ codec        │ ◄── actor/data direct ──┐ │ commit sequencer · maint.  │              │ blob packs   │
└──────────────┘                         │ └─────────────┬──────────────┘              └──────▲───────┘
                                         │   leases,     │ publishes (refs only)              │ data/blob PUT,
                                         │   notices     ▼                                    │ range GET
                                       ┌─┴──────────────────────────────┐   shm Arrow  ┌──────┴───────┐
                                       │ Node (fg node): stage sets,    │ ◄──────────► │ Workers      │
                                       │ edges, batcher, writer, blobs  │  unix/fgp    │ plain Python │
                                       └────────────────────────────────┘              └──────────────┘
```

| Component | Owns | Never does |
| --- | --- | --- |
| Client (Python + PyO3) | Lazy refs, binding, graph capture, op keys (code walker + worker lockfile), codec, bundle, `Result` streaming, actor link | Hold whole tables, except `get`/`to_*` |
| Coordinator | Catalog (SQLite WAL or Postgres), definitions/recipes/jobs, planning, leases and generations, per-table commit rounds, notices, edits, GC/compaction scheduling, secrets, store-ownership lease, snapshots, metrics | Run user code; hold per-row state; read row data except for edits and SQL |
| Node | Stage sets for its leases, edges (shm in-node, TCP across nodes), cache probe, batcher/OOM split, worker processes, blob range server and block cache, writer/publisher, actor hosting, SQL/data endpoint | Own authoritative state (it can vanish at any time) |
| Worker | One plain OS process per slot: executes functions, generators, async, classes, actors; sends yields in bounded chunks | Talk to the object store or coordinator (only to its node) |

The crate graph runs one way: `apps → coordinator | node → plan → store → wire → core`. Embedded mode (no `cluster=`) runs the coordinator and one node as tasks in the client process, over in-process frames.

## 2. Data model

- **Table** is one Lance dataset per name, in the store root recorded for it in the catalog (so per-table stores and moves work). Its rows carry `_id` (string), `_pos` (`list<int64>`), `_job`, `_parent`, `_call`, `_cursor`, `_source`, the user columns, and `__fg_hash` (a 64-bit hash of the row, used to reconcile retries).
- **`_pos` without a per-row sequencer.** Positions come from one of two rules:
  - **Derived**, for a single input: a 1→1 cell has no `_pos` of its own (it is attached to its row); a 1→N child is `parent._pos ++ [i]`; a single-input row-local view keeps the driving `_pos`; a single-producer source or stream call is `[call_ordinal, i]`.
  - **Sequenced**, at merge points where concurrent producers meet in arrival order: `by` outputs, writers of a multi-writer table, UNION ALL arms, and editable appends. These take `[seq]` from a per-table counter. The coordinator hands each lease *blocks* of 64k positions, refilled through publish acks before they run out (so no extra round trip), and persists each block before granting it, so positions are never reused after a crash.

  Fragments are written sorted by `_pos` and carry min/max position statistics. An ordered read is a streaming k-way merge, kept short by compaction, which merges by `_pos`.

  **Watermark rule.** Every producer and table publishes a *watermark* W: no future row will sort below W. W is the minimum over the open sequence blocks or in-flight parents. The coordinator tracks it per lease, not per row. Ordered readers, whether in-job edges or stored tails, consume only rows below W. That makes "position > cursor" mean "new row" and "position ≤ cursor changed" mean "edit", and it is why a slow row holds back only ordered readers.

  Deleting a parent deletes the position *prefix* range of its children. That one rule propagates deletes through 1→N outputs, row-local views and expression ids.
- **Head cache.** The coordinator holds each table head (manifest, fragment statistics, Lance footers and page offsets) in memory. Leases and SQL plans receive it, so a cold read needs no footer round trip.
- **Versions.** Lance versions, with one committer per table (the coordinator), so Lance never resolves write conflicts. The catalog `heads(table → version)` pointer is the visibility point. A commit round may cover several tables, and they become visible together in one local catalog transaction. `fg.versions` and job tags come from catalog rows. Each manifest also carries `{job, round, coord_epoch}` properties, so an empty catalog can be rebuilt from Lance.
- **Cells.** A computed column is stored as per-fragment column files, tagged `(column, op_key)`. The files are either full or *sparse patches* (row offsets + values + a state bitmap of computed/failed). Readers see the latest file whose `op_key` is the current recipe, or a key that `keep=` maps onto it. This makes recipe visibility a per-file metadata filter, identical for `sql` and `get`. Stale files stay until GC.
- **Coverage.** A catalog row `(fragment_id, data_file_ids_read, column, op_key, sample?)` records that every row of a fragment has a cell for that recipe. Reruns skip covered fragments entirely; 1B rows is about 500 fragments, so about 500 coverage rows per column. Compaction rewrites cells together with their rows and carries the coverage over.
- **Cache** per op is `cache/<op>.lance`, holding `cell_key → value`, where `cell_key = BLAKE3(op_key, call-site constants, hashes of the argument values read)`. It is indexed by size-tiered sorted runs of `(key16 → address)` with bloom filters. The index is probed in batches by nodes from their disk block cache. It serves slices, other tables and other placements; coverage serves unchanged fragments. Failures are never cached.
- **Calls.** The system datasets `calls`, `errors` and `logs` are written through the same publish path. `values.lance` holds return values keyed by `call_key`. A stream call's record stores the final cursor, the pass count and the completion state. A 1→N parent call stores `partial(last_i)` or `done(n)`; only `done` is a cache hit.
- **`_id` index** per table: size-tiered runs of `(xxh3-64(_id) → _pos)` stored with the dataset, used for edits, upserts and uniqueness (see §4.4).
- **Blobs.** `blobs.lance` maps a BLAKE3 hash to `(pack, offset, len)`. Packs are at most 32 MiB; a file over 4 MiB gets its own pack.

## 3. Write and commit path

1. The node writes data, column and patch files, `_id` runs and blob packs straight to the object store. Payloads up to 32 MiB use one PUT; larger ones use 16 MiB multipart parts. The upload window is at least 128 MiB, which covers the bandwidth-delay product of about 6.8 Gbit/s at 150 ms.
2. The node sends `Publish{job, lease, generation, seq, table, files, deletes(pos ranges), withdrawals(parent prefixes), cursors, call/progress records, cache index runs, deps}`. Up to 16 publishes per lease can be in flight; they are pipelined, not sequential per row.
3. The coordinator runs four checks, each a hash lookup and none per row:
   - generation equals `leases[lease].generation`;
   - `seq` follows that lease's last seq (duplicates are re-acked, which makes resends idempotent);
   - the table's write token matches;
   - `deps` (the upstream `(lease, seq)` watermarks the part read before they committed) are committed or in this round.
   A passing part joins the table's pending round. A part whose dependency belongs to a fenced generation is acked `none` and redone by the new lease.
4. **Round.** At most once per `FG_COMMIT_INTERVAL_MS` per table (10 s by default, 200 ms in test mode), and immediately after an idle period, the coordinator writes one Lance manifest per touched table. These conditional PUTs (`If-None-Match` on the version path) run in parallel. One local catalog transaction then advances the heads and records versions, coverage and call rows. After that the coordinator acks the publishes and pushes notices to followers. Lease renewal, snapshots and metrics run on separate tasks and add no request to this path.
5. **Ownership and fencing are one mechanism at three levels:**
   - **Store:** `_coordinator.lock` is held by conditional PUT with a 30 s TTL, renewed every 10 s, and carries a `coord_epoch`. Fencing is time-based:
     - the owner stops committing once it cannot renew within TTL minus a 5 s margin;
     - a new owner, forced takeover included, waits one full TTL before its first commit.

     Manifest PUTs use `If-None-Match` on the version path, so two writers can never both write one version.
   - **Table:** a write token `(table, owner, epoch)`. Editable tables are owned by organization tokens through their ACL; op tables are owned by the job lease that currently holds them.
   - **Lease:** a `generation`, incremented when a node is lost, a lease is stalled or moved, or a job is cancelled.

   Late publishes from a fenced holder are rejected, and their files become orphans that GC removes after a grace period.
6. **Coordinator restart.** The catalog is the truth. If Lance has a version beyond `head`, its publishes were never acked, so the first commit writes head's content as a new version (a restore). Nothing is ever overwritten. Jobs that were running are marked failed (owner decision). Committed data stays intact. The catalog is snapshotted every 60 s with online backup and zstd to `_catalog/snapshots/`, and `head.json` is advanced by a conditional write. A fresh host restores the latest snapshot. If no catalog exists, it is rebuilt from the manifest properties.
7. **Coordinator never crashes.** It runs no user code. Every queue is bounded (publishes per lease, rounds per table). Every handler returns errors. Each job's tasks run under `catch_unwind`, so a panic fails only that job.

## 4. The hard cases, kept simple

**4.1 Stale retries.** A retry is a new attempt under the same lease and generation, or a new generation after a move. Its output reuses the same positions and ids, because both derive from input positions. Generation fencing rejects the old holder's writes. Within one lease, `seq` makes resends idempotent. Workers that were killed or timed out send nothing, because the node owns the socket and discards late frames by attempt id.

**4.2 Deletes racing in-flight work.** Cells are attached to a *physical row* `(fragment, offset)`, never to `_id`. An update is a delete plus a reinsert with the same `_pos` and a new physical address. An in-flight cell computed for the old row lands on the old address, where the deletion vector hides it. Its cache entry stays correct for the old input. The new row is uncovered, so the follower computes it. No check is needed at commit time.

For 1→N children and stream yields, the node holding the lease receives the edit notice. It cancels the affected call, drops unpublished chunks, and publishes `withdraw(prefix)` after the chunks it has already published. Per-lease `seq` ordering guarantees the withdrawal lands after the appends. Without a running job, the next run of the op reconciles the missing parents.

**4.3 Compaction vs in-flight cells.** Compaction skips only fragments that some running op reading them has not yet covered. Covered fragments compact even under endless follow jobs, so manifests stay bounded. Prefix and call withdrawals are position-based, so they still land after a compaction. If a fragment disappears anyway (moved, compacted, dropped), its cell publish is acked `rebased`. The cache entry still commits, so the next pass hits the cache instead of recomputing.

**4.4 `_id` uniqueness across nodes, 1→N, writers and loops.** Uniqueness is checked at three levels:
1. The node rejects duplicates within a call chunk, using a hash set bounded by the chunk size.
2. Before publishing, the node probes the table's `_id` index (its blooms and runs are in the node's block cache) at the version its lease read:
   - a hit from an *earlier* job becomes an upsert, sent as a delete in the same publish, so it is atomic;
   - a hit from the *same* job fails the job with both positions as evidence;
   - if the earlier parent was deleted, its ids are free.
3. Two publishes in flight at once can still race. The table's maintenance indexer merges each round's sorted `_id` run into the index as a streaming merge on disk or object storage, with memory bounded by the run fan-in. If it finds a same-job duplicate, it fails the job. If it finds a cross-job duplicate, it deletes the older row (the later commit wins).

Job completion waits for the indexer to reach the job's last round. That adds at most one round, and only at job end.

**4.5 Resume and `_cursor`.**
- **Cursor contents.** Every yielded row stores `_cursor = [{param, pass, table, version, pos}]`, one entry per stream parameter. `pos` is the last input `_pos` consumed when the row was yielded. Because of the watermark rule (§2), `pos` is always below the input's watermark. Positions are compaction-safe; fragment ids are not. Past an unstored intermediate (such as a `store=False` batcher), the entry names the stored table the rows came from.
- **Checkpoint.** The last yield whose type matches the `resume=` annotation.
- **Decision**, a pure function in `plan` over the call record, the edit summary and the checkpoint:

  | Condition | Outcome |
  | --- | --- |
  | No previous call | New call |
  | An edited position ≤ cursor, and a checkpoint exists whose cursor < the first edited position | Rewind: withdraw the call's yields after the checkpoint, then restart from the checkpoint. The withdrawal is `(call, from_pos)`; the node scans only the `_call` column of fragments past the checkpoint |
  | An edited position ≤ cursor, no such checkpoint | New call |
  | Same key, `done`, no growth | Hit |
  | Same key, `resume=`, single complete pass, input grew past the cursor | Continue from the last checkpoint |
  | Otherwise | New call |

  The edit summary comes from the Lance version diff, bounded by fragments rather than rows.
- **Restart.** The worker calls the generator with the checkpoint value substituted, and the node feeds the streams starting after each cursor's `pos`. Rewinding a `by` bucket touches only that bucket's call.
- **Failure.** A failed attempt with a checkpoint continues the same way, replacing the tail. Without `resume=`, the call restarts, and its yields replace the old ones in one version.

**4.6 1→N with bounded memory.** The worker sends child chunks (at most 1,024 rows or 8 MiB) under credit backpressure from the node. Downstream stages consume them immediately. Each committed chunk advances the call record to `partial(last_i)`. A retry runs the generator again (or resumes from `resume=`):
- re-yielded children up to `last_i` whose `__fg_hash` matches are *not* rewritten, so their downstream cells stay valid;
- children that differ are replaced;
- when the call ends with `done(n)`, it withdraws the children `≥ n`, so tails reconcile.

A parent is a cache hit only when it is `done`. `keep=` maps the old parent `op_key` onto the new one; sliced `refresh` withdraws the selected parents' prefixes and recomputes them. Disk stays bounded because chunks flush to the writer and are never spooled whole.

**4.7 Loops.** The planner finds the strongly connected components. Each loop component is one stage set under one lease, placed on one node unless worker `hosts` spread its members. Members read each other's rows live through edges, before commit. The `deps` watermarks let mutually waiting parts commit in the same round. Nothing inside a loop is cached on its own. The component has one loop call keyed by `hash(member op_keys, external input versions)`, so a rerun is a hit. The loop ends when every returning call (trainer) has returned; endless members are then cancelled. After a kill, the trainer resumes from its checkpoint. The planner rejects completion waits inside a loop, and a call reading its own output live.

**4.8 Rank groups and partitions.** Partitioning works the same way for each kind of work:
- **Per-row work on stored inputs** is split into units of `(fragment, row range)` at the pinned version. A lease covers a set `{set, lo, hi}` of units. Work stealing is a 1-RTT *shrink*: the holder returns the boundary it has not handed to its stages.
- **Rows produced inside the job** stay on their producer's node, because per-row chains fuse into the producer's stage set.
- **`by=`** routes rows by `hash(key) mod P`, where P is fixed per project. Each bucket is one call; a worker multiplexes many bucket generators.
- **`count=N` without `by`** is one call of N processes, possibly on several nodes:
  - environment: `RANK`, `LOCAL_RANK`, `WORLD_SIZE`, `MASTER_ADDR`, `MASTER_PORT` (rank 0's node), and `PEERS`;
  - rows are dealt round-robin, and the remainder `len mod N` is dropped;
  - only rank 0's yields and return are kept;
  - any rank's death bumps the group's generation and restarts the whole group from its checkpoint.

## 5. Execution model per shape

Every shape runs as a stage set on a node: read, then probe, then batch, then worker, then write, then publish.

| Shape | Unit of work | Reuse | Output |
| --- | --- | --- | --- |
| 1→1 (`batch=`, async `concurrency=`) | Row in a batch; the batcher sorts a bounded window by cost; on OOM or all-rows-failed it splits in halves, keeping successful siblings | Coverage, then cache probe | Column files and patches on the input fragments |
| 1→N | Parent call, streamed in chunks | `done` parent; `keep`/slice per parent | Child rows `parent_pos ++ [i]` |
| Source | One call, resumable | Call record plus checkpoint | `[ordinal, i]`; `limit` caps reads |
| N→1 / N→M | One call; the node feeds streams in table order (stored part from Lance, then the live tail from edges); each `iter()` is a new pass | §4.5 decision | Value in `values.lance` / yields with `_cursor` |
| Row + stream | One call per row, each with a full stream pass | Per-row call key | Column or child rows |
| `by=` | One call per bucket | Per-bucket decision | Sequenced `[seq]` in arrival order |
| `count=N` | Rank group (§4.8) | Group-size is part of `op_key` | Rank 0 only |
| View (`store=True`) | DataFusion over live/fixed inputs. Row-local (filter, project, UNION ALL, id/parent joins) streams per batch and keeps driving positions. Set-based waits for complete inputs, spills, and is written in batches | Coverage of the driving fragments | Rows with unique `_id` (checked per §4.4) |
| View (`store=False`) | Computed inside its readers | — | — |
| Actor | One class instance (or N ranks) on one node; the client connects directly (relayed only if unreachable); calls run in order; at most 64 unanswered calls and a 64 MiB retained-argument budget | None: no replay or rewind (owner) | Log table `[seq]`: method, args, reply/error |
| Loop | One stage set (§4.7) | Whole-loop key | Member tables |
| `follow=True` | Leases stay open; notices (ordered by version, gaps buffered) feed deltas: new fragments and deletion position ranges | Coverage | Incremental |

- **Actors.** On restart, the instance is built as `Class(**init, <resume>=last logged value of that type)`. A reply of the checkpoint type commits before it returns. A resent call is deduplicated by `(session, seq)` against the log, so it is not logged twice. `idle` stops the processes; the next call restarts them.
- **Fusion** is placement only: co-located per-row chains run in one worker process.
- **Values.** `Table.result` reads `values.lance`. In-job consumers wait on the call's return over an edge.
- **Workers.** Plain processes, launched by the node. `env` is one of:
  - a uv environment directory, built once per machine;
  - `docker://img@sha256:…`, whose layers are pulled and unpacked into a rootfs and run as a process (no Docker daemon);
  - the client's lock.

  Each call gets a temporary directory owned by the node and removed on completion, cancel or death. Memory is enforced by cgroup (v1 or v2, using the tightest ancestor) when present, and otherwise by watching the process tree's RSS. A kill reports `OutOfMemory`, which goes through the split/retry path.
- **Admission.** New concurrency is throttled when RSS or temporary disk passes 80% or the ingest queue is deep. Profiles `io`/`cpu`/`gpu` size the implicit workers from node-local resources and never enter keys. GPU tensors pass between processes on one machine as CUDA IPC handles, and as host copies across machines.
- **Blobs.** Reads use a `Path` subclass carrying `(hash, size, link)`. `open('rb')` returns a seekable `RawIOBase` wrapped in a 256 KiB `BufferedReader`, served by the node's blob server: memory block cache, then disk, then a peer node, then a coalesced range GET. `str()` or `fspath()` materializes the file once. An untouched returned Path keeps its hash with no download or PUT. FUSE `<dir>/<hash>` is optional and uses the same path.
- **Cancel, failure, no lease.** The coordinator bumps the generation and broadcasts `Cancel`. The node drops queues, sends SIGTERM and then SIGKILL to the call's process group after a grace period, discards late frames, and reclaims temporary directories.
- **Preflight** runs before any lease is granted: secrets must decrypt (target under 1 s), environment capacity must exist, and working directories must be valid.

## 6. Request counts at 150 ms round trips

All parties are taken to be 150 ms apart (client, coordinator, nodes, R2). One RTT is 150 ms; a one-way hop is ½. Throughput paths are pipelined: windows are at least the bandwidth-delay product (BDP), so RTT bounds latency, not throughput.

| Path | Sequential RTTs | Floor | Ratio |
| --- | --- | --- | --- |
| Submit → job id (bundle ≤1 MiB inline; content-addressed, +1 only if new and large) | 1 | 1 | 100% |
| Hit-only rerun (coverage in catalog, no lease, terminal state in the reply) | 1 | 1 | 100% |
| Submit → first committed output: submit 1, lease ½, read 1, cache probe 1, PUT 1, publish ½, manifest 1 | 6 + compute + round | 5 (submit, read, probe, PUT, commit) | 83% |
| One commit from the node: data PUT 1 (parallel), publish ½, manifest PUT 1 (parallel across tables) to durable | 2.5 | 2 (PUT plus conditional commit) | 80% |
| Downstream in-job read of a fresh row | edge only, 0 store RTT | 0 | — |
| `append`/`update`/`delete`, small: client→coord 1; data or deletion file and manifest PUT in parallel 1; catalog local | 2 | 2 | 100% |
| Large append: streamed to the coordinator data endpoint, multipart in parallel | 2 + bytes/bandwidth | same | ≈100% |
| SQL warm (heads in memory, pages in block cache) | 1 + transfer | 1 | 100% |
| SQL cold (footers and page offsets from the head cache; page GETs in parallel) | 2 | 2 | 100% |
| Actor call (direct to the node, 64 pipelined) | 1 | 1 | 100% |
| Actor call whose reply is a checkpoint (+PUT, publish, manifest) | 3.5 | 3 | 86% |
| Blob range read: cached / peer / cold | <1 ms / 1 / 1 | 0 / 1 / 1 | ≥80% |
| Follow: edit → derived row durable: edit 2, notice ½, read 1, PUT 1, publish ½, manifest 1 | 6 + compute | 5 | 83% |
| Node lease renewal, metrics, snapshots | off-path, 1 per 2 s per node | — | — |

Scale check (100 nodes, 1B rows):
- **Coordinator load** is proportional to publishes, about one per lease per table per round, so about 2k per round. Rows never reach the coordinator.
- **Catalog size** is proportional to fragments and calls, not rows; per-row calls are batched into call records per batch.
- **Per-row Rust overhead** is vectorized: BLAKE3 over Arrow buffers, with batch probes.
- **Python per-call overhead** is a shared-memory frame of about 20 µs; small rows are batched automatically.

## 7. Changes vs current docs and tests (owner decisions)

| Decision | Docs to change | Tests dropped or changed |
| --- | --- | --- |
| Actors: call log plus resume checkpoint, no replay, rewind or history matching | `p.actor` docstring ("Matching histories reuse replies; divergence rewinds"), `Actor.stop` ("replaying the logged calls"), actors.md, conformance "Actor replay" | Drop `a_rerun_with_the_same_calls_is_all_hits`, `a_different_call_rewinds`, `a_changed_init_is_a_rewind_at_row_zero`, `without_resume_catch_up_replays_from_init`, `catch_up_keeps_logged_replies`, `methods_with_replies_of_different_types_replay`, `an_agent_tool_loop_replays_and_rewinds_to_its_snapshot`. Change `a_rerun_past_the_log_catches_up_from_the_last_resume_value` to "restarts from the last resume value, no catch-up". Keep `a_killed_process_resends_without_duplicates` |
| No set-based views under `follow=True` over live inputs (op outputs *or* editable tables) | streaming.md "follow and loops", sql.md | Drop `follow_job_keeps_a_group_by_over_an_unlisted_editable_table_up_to_date`. Keep `continuous_jobs_take_a_set_based_view_over_fixed_inputs` (fixed inputs are computed once) |
| Coordinator restart: committed data intact, running jobs fail | architecture §3, design §4 | Drop `a_coordinator_restart_replans_a_follow_job_from_jobs_json`, `sim_a_follow_job_survives_a_coordinator_restart`, `continuous_job_survives_a_coordinator_restart`, `a_partitioned_job_is_leased_again_after_a_coordinator_restart`, `lease_clocks_pause_while_the_coordinator_is_stopped`. Change `a_restarted_coordinator_fences_old_generations_and_re_leases_running_jobs` to fence and fail. Keep `an_empty_catalog_is_rebuilt_from_lance`, `positions_after_a_coordinator_crash_are_never_reused` |
| Workers are plain processes | stub CLI `fg node --runtime` removed (frozen API: needs owner sign-off with the stub); design §5, workers.md | Docker/k3s modes go. `env=docker://…` stays as an unpacked image run as a process (`a_docker_env_runs_unpacked_in_process_mode`) |
| No external lake tables | sql.md "external Iceberg/Delta/Parquet" | Drop `parquet_snapshots`, `delta_versions`, `iceberg_snapshots`, `lookup_against_an_external_snapshot_streams`, `unversioned_external_reads_need_store_false`, `rerun_of_a_pinned_external_view_makes_no_external_request` |
| `p.diagram` without layout | stub docstring already layout-free | Diagram returns boxes, edges, groups and previews only |
| Table ownership by tokens | storage.md | The write token of §3.5; no new public names |

## 8. Module line budget (≤400 lines per file; tests excluded)

| Module | Files | Lines | Contents |
| --- | ---: | ---: | --- |
| `core` | 5 | 1,700 | ids, BLAKE3/xxh3 keys, errors, config, memory budgets and cgroup v1/v2 reading, metric primitives |
| `wire` | 8 | 2,600 | FGP frames and message enums, shm Arrow arena (zero-copy handles), unix/TCP-TLS/in-proc transports, keepalive profiles, credit streams, relay |
| `store/obj` | 3 | 1,000 | object_store wrapper (local/S3/R2/GCS), BlockCache, multipart, conditional PUT |
| `store/table` | 7 | 2,400 | Lance fragments, column/patch files, deletion vectors, manifests, version diff, ordered k-way merge, position ranges |
| `store/blob` | 4 | 1,200 | packs, hash index, dedupe, coalesced range reads |
| `store/catalog` | 5 | 1,700 | one schema on sqlx (SQLite/Postgres), heads/coverage/calls/jobs/recipes, snapshot/restore, rebuild-from-Lance |
| `store/index` | 4 | 1,300 | size-tiered runs plus blooms: cell cache index and `_id` index, streaming merge |
| `store/sql` | 7 | 2,400 | DataFusion table provider with recipe overlay, `FOR VERSION AS OF` rewrite, 12 system tables via one generic catalog provider, access checks |
| `store/maint` | 4 | 1,300 | compaction, btree/zone-map index builds, GC/retention/pins, orphan sweep |
| `store/auth` | 3 | 1,000 | orgs, tokens (client/node/owner), sharing, store registrations, sealed secrets, host policies |
| `plan` | 10 | 3,500 | graph spec, shapes, binding validation, selection expansion, SCC loops, SQL row-local/set-based classifier, stale/sample/keep/refresh checks, resume decision, stage-set cutting, diagram |
| `coordinator` | 13 | 4,400 | RPC dispatch, jobs and preflight, leases/units/shrink/generations, publish checks, commit rounds, notices, edits, store-ownership lease, snapshots, cancel broadcast, metrics/status/top aggregation, maintenance scheduler |
| `node` | 20 | 6,800 | stage runtime (edges, ordered merge with watermarks, backpressure, spill), readers (fixed/live/delta), cache probe, batcher/OOM split/retries, call executors (row/expand/source/stream/by/rank), actor host, process pool (uv env, image unpack, RSS/cgroup watchdog, temp dirs), writer/publisher, blob server and optional FUSE, data/SQL endpoint |
| `apps/fg` | 6 | 2,000 | all available commands plus status, top, cancel, retry, errors, nodes/leases, doctor, cache gc, worker scale, node join, cluster token/add (ssh)/rm |
| `apps/py` | 4 | 1,200 | PyO3: Runtime/Client, Arrow C stream, error mapping, worker link |
| **Rust subtotal** | **103** | **34,500** | |
| `python/api` | 4 | 1,400 | project, table/view/worker/run/sql/get/drop/rename/gc, refs |
| `python/bind` | 2 | 600 | recursive binding (args, containers, `**kwargs`), `fg.graph` capture and input-mutation rejection |
| `python/keys` | 4 | 1,300 | code walker, constants/partials/paths hashing, lockfile package identity, warnings |
| `python/codec` | 3 | 1,100 | dataclasses, schemas, tensors/memmaps/GPU handles, pickle fallback |
| `python/blobpath` | 1 | 350 | Path subclass, range reader, materialize-once |
| `python/worker` | 3 | 1,100 | worker main loop: functions, generators, async, classes, actors, rank environment, chunked yields, fd log capture |
| `python/results` | 2 | 400 | Job, Result, Actor, Future |
| **Python subtotal** | **19** | **6,250** | |
| **Total** | **122** | **40,750** | plus a 3,000 reserve = **43,750 < 45,000** |

Line counts are averages of about 340 per file, so each file fits under the 400-line cap with headroom.

## 9. Why this stays small

- One publish path serves data, cells, call/error/log records, cache index runs, withdrawals and actor logs.
- One fencing check (lease, generation, seq, token) serves every writer.
- Two position rules (derived or block-sequenced) plus watermarks handle order, deletes, continuation, rewinds and tails.
- One resume decision serves sources, streams, `by` buckets, 1→N with `resume=`, and loop trainers.
- One partition mechanism (units plus shrink) serves per-row work, and `hash mod P` serves shuffles.
- Coordinator restart fails jobs instead of replanning, and actors have no replay engine.
- External lake tables and container runtimes are removed.
