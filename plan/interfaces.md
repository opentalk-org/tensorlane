# Interface plan of the rewrite (2026-11-25)

This is the interface plan for the rewrite. It is written so that the code can be written from it without inventing interfaces. It follows `plan/README.md`. Nothing was run to write it. Line numbers were read on 2026-11-25. Paths have these prefixes unless they say otherwise:

| Prefix | Path |
|---|---|
| `C/` | `crates/coordinator/src/` |
| `N/` | `crates/node/src/` |
| `E/` | `crates/node/src/execution/` |
| `S/` | `crates/store/src/` |
| `P/` | `crates/protocol/src/` |
| `G/` | `crates/graph/src/` |
| `K/` | `crates/core/src/` |
| `PY/` | `apps/py/src/` |
| `FG/` | `apps/fg/src/` |
| `py/` | `python/fieldgraph/` |

"req" is `redesign-requests.md` and "s4" is `redesign-step4.md`; "s1" is `redesign-step1.md`. "design" is `docs/design.md`. Library paths are under `~/.cargo/registry/src/*/`.

The plan builds the design of s4 and of req §6c–§6f.

- Rows move only on edges.
- Nodes PUT files and send a publish.
- The coordinator is the only process that commits Lance versions. It commits one Lance version per table per cycle, one cycle in flight per table.
- One `Pipe` type serves every link, and every framed pipe delivers in order.
- Every API, feature and CLI command stays the same (`plan/README.md`, "Hard rules").

Each rule is stated once, in the section named below. Where an earlier review or version said something else, the changelog (§10) says what changed and why; the body holds only the current rule.

Contents:

1. Workspace layout and line budget
2. Public types and signatures
3. Protocol messages
4. Storage layout and catalog schema
5. The commit path on the coordinator
6. Feature map
7. Reused, rewritten and deleted
8. Decided questions
9. Coverage index, gates, request counts and known bugs
10. Changelog

Prices used throughout (README "Notation"): A = 0.2 ms on every link (½ = 0.1); B = 20 ms; C = 150 ms; D = client↔coordinator 150, node↔coordinator (NC) 150, node↔node 150, node↔store (NS) 170, coordinator↔store (CS) 20.

---

## 1. Workspace layout and line budget

### 1.1 Where the new code lives

- **Workspace.** The new code lives in `~/projects/fieldgraph/next/`, in a workspace of its own (`next/Cargo.toml` with its own `[workspace]`).
  - The root workspace lists `members = ["crates/*", "apps/*", "benches"]` (`Cargo.toml:3`). None of those globs matches `next/...`, so the old and the new workspaces do not overlap.
  - unverified: that Cargo picks `next/Cargo.toml` as the workspace root for crates under `next/`. It should, because Cargo takes the nearest `[workspace]` above a crate. `cargo metadata` run inside `next/` settles it; that is allowed after planning.
- **Dependency versions.**
  - `next/Cargo.toml` copies `[workspace.dependencies]` from `Cargo.toml:11-60` with the same pins.
  - It uses `fg-deps` and `fg-deps-dylib` by path: `../crates/deps` and `../crates/deps-dylib`. These are the dylib trick of `AGENTS.md` "mold links". Both crates have no feature logic (`crates/deps/src/lib.rs:1-2`).
  - `next/Cargo.lock` starts as a copy of `Cargo.lock`, so both workspaces resolve the same versions.
- **Build output.**
  - `next/.cargo/config.toml` holds only `[build] target-dir = "../target"`. It inherits the root `.cargo/config.toml` (Cargo merges parent configs), so mold flags and profiles are not doubled.
    - Dependency artifacts are then shared: they have the same versions and features, so the same metadata hashes.
    - unverified: that the hashes really match across the two workspaces. Comparing `target/debug/deps` file names after the first `next/` build settles it.
  - Until the swap, the new binary is `[[bin]] name = "fg-next"` and the new Python module is `fieldgraph._native` built into `next/.venv` only. The two builds then never overwrite each other's uplifted files (`target/debug/fg`, the cdylib).
  - At the swap, `fg-next` becomes `fg`.
  - The disk has 61 GB free (88% used, `df` on 2026-11-25). The memory note `local-node-disk-cache` (99% full) is older.
- **Python package.**
  - The package goes in `next/python/fieldgraph/`, with `next/pyproject.toml` (maturin, module `fieldgraph._native`).
  - Tests of the new code use `next/.venv`.
- **The swap.** `next/crates`, `next/apps` and `next/python` replace the old directories in one change, and the old ones are deleted in that change (req §7, last paragraph).
- **Dependency direction.** It stays as in `AGENTS.md:180-181`: `apps` → `coordinator`, `node`, `ui` → `store` → `graph` → `protocol` → `core`. `node` never depends on `coordinator`, nor the other way. Wire types used by several crates live in fg-protocol (`VersionRef`, `YieldPoint`, `EdgeId`, `RowKind`, `Params`, `BodyIdx`); fg-graph and fg-store re-export them.
- **Test mode.** It is `ProjectHost` in-process, as today (`PY/runtime.rs:1-2`). `apps/py` therefore depends on both `fg-coordinator` and `fg-node`, as today (`apps/py/Cargo.toml:15-19`).

### 1.2 Files and budgets (Rust)

Budgets count code without tests (req §7 "tests not counted").

- "reused" means the file is copied unchanged. Its budget is today's line count before its `#[cfg(test)]` module.
- "from X" means the file is rewritten, and X is the code it replaces.
- Every row holds its final budget; each part's total is the sum of its rows (§1.4 gives the history).

**`next/crates/core` (`fg-core`): 1,116, all reused except `error.rs`**

| File | Job | Budget |
|---|---|---|
| `lib.rs` | modules, `BLOB_CHUNK = 8 MiB` (`K/lib.rs:29`) | 29 |
| `error.rs` | `Error`, `Result`, wire kinds; + `Fenced`, `DuplicateId{table, ids}`, `PublishBufferFull`, `SecretRevoked`, `TypeConflict{table, column}`, `is_transient` (from 132) | 157 |
| `hash.rs` | `Key([u8;32])`, `StoredKey([u8;16])`, `Hasher` | 128 |
| `ids.rs` | `SYSTEM_COLUMNS`, `new_job_id`, `new_call_id`, `new_store_id` | 61 |
| `config.rs` | `Config{commit_interval 10 s, commit_bytes 64 MB, batch_rows 1024, inflight_batches 4}` (`K/config.rs:5-32`) | 36 |
| `memory.rs` | `Budget`, `Holder`, `STORED_WINDOW = 64 MB`, `MIN_BUFFERS`, `parse_size` | 372 |
| `partition.rs` | `fragment_class` (fib lease classes), `PartitionRange` | 96 |
| `logging.rs` | `FG_LOG` setup | 15 |
| `update.rs` | `fg update` download and replace | 222 |

**`next/crates/protocol` (`fg-protocol`): 3,648**

| File | Job | Budget |
|---|---|---|
| `lib.rs` | re-exports | 20 |
| `message.rs` | `enum Message` (section 3), `reply_seq`, `request_seq`, `name`; + `Peers`, `Chunk`, `SecretRevoked`, `Hello.protocol/process_start/leases/graphs`, `Shrink`, `Shrunk` (from `P/message.rs`, 337) | 295 |
| `control.rs` | `Publish`, `Part`, `PartKind`, `DependsOn`, `Committed`, `LeaseSpec`, `OutputHead`, `InputHead`, `CacheHead`, `Progress`, `CallRecord`, `Placement`, `WireError`, `VersionRef`, `YieldPoint`, `EdgeId`, `RowKind`, `Params`, `SplitMode`, `TailKeys`, `BlobLoc`, `LeaseReport`, `Peers`; the control body (`BodyIdx`, `Body`); `FileRef.pos`, `LeaseSpec.{rerun, replace_children, after}`, `Progress.units_left`, `Committed` index section, `PosRange` (from `P/control.rs`, 164) | 355 |
| `graph.rs` | `GraphSpec`, `OpSpec`, `NodeSpec`, `ArgSpec`, `TableSpec`, `WorkerSpec`, `RunRequest`, `JobPlan`, `CallPlan`, `LoopPlan`; − legacy keys, `keys_v2`, − base64 helpers (binary fields move to the body, §3.1) (from `P/graph.rs`, 749) | 500 |
| `frame.rs` | `Frame`, `BodyKind`, `encode_raw`, `decode_raw`, `FrameSplitter`, GPU handle columns, `seed` (reused, `P/frame.rs:1-209`) | 210 |
| `pipe.rs` | `Pipe<S>`, `PipeSend`, `Window`, `Retry` with deadline, `PipeOpts`, `PipeBudget` (k, k_open), throttling, `Chunk` split over path connections, `PipeRecv` ordered release with contiguous `Ack` on every ordered stream, per-process pipe ids and `from` recovery (new, req §6f) | 510 |
| `transport/conn.rs` | `Conn` over Shm/Unix/Tcp; Direct deleted (from `P/transport/conn.rs`, 583) | 220 |
| `transport/net.rs` | `Address`, `dial`, `dial_through`, `introduce`, `handshake`, `pass_through`; `TCP_NODELAY` only; `RLIMIT_NOFILE` raise (from 463) | 290 |
| `transport/peer.rs` | `Peer`: seq routing of replies, path and bulk connection sets per peer; windows move to `Pipe` (from 293) | 140 |
| `transport/data.rs` | client data connection: race direct and relay (`DIRECT 3 s`, `RELAY_AFTER 1 s`) (from 231) | 60 |
| `transport/tls.rs` | `Authority`, `Identity`, `ClientAuth` (reused) | 213 |
| `transport/arena.rs` | shm arena ring, `Release` (reused to :319) | 320 |
| `transport/buffers.rs` | zero-copy region layout, `Ref`/`Unref` (reused to :311) | 311 |
| `transport/shm.rs` | one-off `/dev/shm` segment when the arena is full (reused to :79) | 79 |
| `transport/shareable.rs` | registering buffers already in shm (reused to :71) | 71 |
| `transport/liveness.rs` | TCP keepalive, `DEAD_PEER = 10 s` (reused to :54) | 54 |

**`next/crates/graph` (`fg-graph`): 2,727**

| File | Job | Budget |
|---|---|---|
| `lib.rs` | re-exports (`YieldPoint` from fg-protocol) | 15 |
| `index.rs` | `GraphIndex`: lookups, producers, inputs, listed, shapes (from `G/index.rs`, 761) | 300 |
| `loops.rs` | Tarjan SCC of the graph, `deps` (reused, `G/loops.rs`) | 300 |
| `keys.rs` | `Identities`: call keys, input identities, loop key, `group_op_key`, per-bucket `derive`, tombstone counter (from `C/streaming.rs:117-300`, `E/stages/stream.rs:166`) | 310 |
| `checks.rs` | planning errors that need no I/O: the 23 `PlanError` variants of §2.4 (design §3.4 "Rejected when the job is planned") (from parts of `C/coordinator.rs`, `C/streaming.rs:509`) | 520 |
| `streaming/cursor.rs` | `Position`, `CallCursor`, `ReadOrder`, `resume_point` (reused, `G/streaming/cursor.rs`) | 222 |
| `streaming/live.rs` | `LiveLog`: the in-job log a pass reads; spills past `STORED_WINDOW`; evicts committed segments (from `G/streaming/live.rs`, 676) | 520 |
| `streaming/resume.rs` | the resume rule: hit, continue, rewind, new call (design §3.5) (from `C/streaming.rs::check`, `E/stages/stream.rs:966-1055`) | 190 |
| `diagram.rs` | `describe`, `merge`, `Diagram`, `NodeBox`, `Edge` (from `G/diagram.rs`, 1,263) | 350 |

**`next/crates/store` (`fg-store`): 9,504**

| File | Job | Budget |
|---|---|---|
| `lib.rs` | re-exports | 25 |
| `layout.rs` | store paths, `_fieldgraph.json` contract 4 (no refusal), `_coordinator.json` claim; `pool_idle_timeout` on every store, one `Dataset` per prefix kept open (from `S/layout.rs`, 798) | 240 |
| `credentials.rs` | cloud credentials for object_store (from `S/credentials.rs`, 122) | 100 |
| `auth/policy.rs` | host `Policy`, `policy_rejects` (reused) | 97 |
| `auth/registry.rs` | tokens, grants, orgs, `auth.json` (from 532) | 350 |
| `auth/sts.rs` | AssumedRole for client-owned stores (reused) | 75 |
| `tables/mod.rs` | `Tables`: open by name, heads, kinds, tag PUT/delete with Lance's `TagContents`, `copy_to` | 80 |
| `tables/schema.rs` | `unify`, `cast_unified`, `align_to_schema`, `type_conflict`, `RecipeConflict` types; `cast_file` (one file's columns cast to the head types, §4.2 "Types"), all-null files for `Widen` (from `S/tables/schema.rs`, 391, and `S/tables/handle/retype.rs`) | 310 |
| `tables/columns.rs` | system and internal columns, `is_internal`, `internal_key_column` (from 214) | 150 |
| `tables/open.rs` | open a version from manifest bytes (`with_serialized_manifest`), tags, refs (from `handle.rs`, `handle/versions.rs`, `refs.rs`) | 200 |
| `tables/write.rs` | write one data file without field ids: a fragment's base rows, a (fragment, op) cell file, an editable append/update/delete file; `DeleteRows` variants; `sync_literal` (from `handle/write.rs`, `handle/cells.rs`, `editable.rs`, `partitions/write.rs`); `resolve_deletes` at take (`DeleteRows::Pos` over fragment `_pos` bounds and earlier taken parts), the kind check before writing | 460 |
| `tables/read.rs` | scans, `_pos` order, `_id` lookups (`existing_rows`), version diff for lookup joins (from `handle/read.rs`, `order.rs`, `diff.rs`, `changes.rs`) | 250 |
| `tables/compact.rs` | compaction groups of covered, unleased fragments toward the table's target, also during a job, their files PUT off the slot with the read entries recorded; op-file merge; size classes by 8 in runs adjacent in `_pos` order, the end-of-run merge, mostly deleted fragments (from `handle.rs:62`, `order.rs:283`) | 245 |
| `tables/indexes.rs` | `__fg_id_idx` with its per-segment membership filter (`_fg/idbloom/<segment>.bin`), `__fg_btree_<c>`, `__fg_zone_<c>` on every other scalar column, `drop_index`; `IndexSpec`; `__fg_id_idx` deltas after cycles that add rows with ids (from 805) | 265 |
| `tables/sizes.rs` | sizes and samples from metadata, cached by version, for `fg ui` (from `S/tables/sizes.rs`, 321) | 250 |
| `tables/refs.rs` | stored views as position references (design §8) (from `S/tables/refs.rs`, 452) | 300 |
| `refs.rs` | blob references inside Arrow values (`fg.blob` field metadata) (reused, `S/refs.rs`) | 53 |
| `commit.rs` | Lance side of the group commit: `CommitBatch` → one Lance transaction per cycle (`Update`, or `Merge` when it adds fields), field ids filled at take, `Maintenance` (with `Widen`, `Records`), compaction groups checked at take and carried in the cycle's `Update`, `Job{generation, n}` fragment refs resolved from base-file names, R3 settings, records sidecar; `HeadsHandler` (copied from `S/session.rs:155-345`, not counted as new) with armed writes; a part whose schema or kind does not unify fails alone (new; replaces `partitions/write.rs`, `partitions/log.rs`) | 430 |
| `cache/keys.rs` | `cell_keys`, canonical value encoding (reused) | 387 |
| `cache/keyset.rs` | key sets (reused) | 188 |
| `cache/probe.rs` | probe result type (reused) | 32 |
| `cache/store.rs` | op cache: probe by `__fg_key` (segments in parallel), entries file, index deltas with `Some(0)` and tiers; the same probe serves `blobs.lance` `hash_idx` (from 681) | 380 |
| `coverage.rs` | coverage rows per (table, consumer, fragment), maintained uncovered set, `record`, `carry`, `remove`, per-block `digest` from manifest entries (from `S/coverage.rs`, 279) | 340 |
| `blobs.rs` | `blobs.lance` rows (hash → pack, offset, len), pack objects, put/fetch by hash, `put_file`, `known`, `locate`, location cache, `prune` with the deleted-hash set and the after-restart `known` probe (4.4 rule 6); blob read budgets deleted (from 1,519) | 370 |
| `disk.rs` | node disk cache: `blobs/<hash>`, `blocks/<hash of path>.<n>` (16 MiB), `BlockWrap` for Lance I/O, read-ahead fill, data-file tail prefetch (§9.3 rule 3), inline-sized txn PUTs answered without a request, whole-object manifest reads of a known size, pins, ENOSPC as full; coordinator id pages, decoded lookups, page metadata, pinned job-ref manifest copies (`manifests/`, §4.1), background refill (from 1,286) | 560 |
| `catalog/schema.rs` | `CREATE TABLE IF NOT EXISTS` list (section 4.7), no migrations | 30 |
| `catalog/db.rs` | `Catalog`: SQLite or Postgres via sqlx; `table_versions` rows per commit with `kind`, `manifest_size`, `files`; durable counter blocks; reads wait for transactions in flight; − `kept_calls`; the `leases` table kept (from 2,019) | 640 |
| `catalog/records.rs` | row types | 120 |
| `sql/engine.rs` | `SqlEngine` over `CatalogView`: DataFusion session, `FOR VERSION AS OF` job and call refs; − `kept_calls` mapping (from 1,634) | 380 |
| `sql/provider.rs` | Lance table provider over a version, plus `calls_recent`'s pending rows (from 292) | 160 |
| `sql/refs.rs` | version refs from `table_versions`, `VersionGone`, running and not-a-call errors (from 155) | 120 |
| `sql/classify.rs` | `ViewShape::{RowLocal, SetBased}`, `parent_join`, `monotone`; the plain LEFT JOIN on `_parent` marked for the planner (from 953) | 310 |
| `sql/rewrite.rs` | normalized SQL, referenced tables (from 537) | 150 |
| `sql/functions.rs` | UDFs (reused) | 177 |
| `sql/current.rs` | current definitions (from 156) | 50 |
| `sql/writers.rs` | `_source` writer arms (from 79) | 50 |
| `sql/external.rs` | Iceberg, Delta, Parquet, Avro tables, read-only (from `sql/external/*`, 1,019) | 400 |
| `system.rs` | `fg.*` tables as DataFusion providers; `fg.calls` as `fg.calls` ∪ `calls/recent`; `Fleet` with `Access` (from `system/*`, 1,592) | 350 |
| `gc.rs` | retention, `p.drop` plans, `fg gc`, pinned jobs; returns commits for the queue; per-version file lists plus the head manifest's files; `Collected` (from `cache/gc.rs`, `cache/history.rs`) | 430 |

**`next/crates/coordinator` (`fg-coordinator`): 4,220**

| File | Job | Budget |
|---|---|---|
| `lib.rs` | re-exports | 20 |
| `host.rs` | `ProjectHost`: one project's store, catalog, tables, heads, SQL; edits, `drop`, `stored_recipes`; test mode entry (from `C/host.rs`, 1,676) | 315 |
| `plan.rs` | `submit`: keep, stale-code check, recipes, input and output heads, running calls, `JobPlan`; combined-writer choice, orphan-check mark, rows in the lease; − legacy keys, − slice evaluation (moved to the node) (from `C/coordinator.rs`, 2,173) | 600 |
| `streaming.rs` | `CallPlan`s, DDP ranks, loop plans, call hits (from `C/streaming.rs`) | 250 |
| `jobs.rs` | job records, finish, status, wait, cancel, progress, pin; hit-only `fg.calls` Append; `fail_orphans` reads output tags first (5.5 step 7) | 340 |
| `publish.rs` | per-table queues in FIFO order per (lease, table), cycle triggers, dependent parts (4 kinds, loop cycles), one committed part seq per (lease, table), duplicate and upsert `_id` check (membership filter, id tail), type widening and schema history, fencing, None acks for fenced parts, maintenance batches, `Committed` notices (header-only to cursor holders), `calls_recent` pending records, known-blob check, restart replay over every table; fragment `_pos` bounds, the committed n ranges per (generation, table), wait sets across publishes, edits sharing a cycle (new; replaces `C/appends.rs`, `host.rs:24-891`, `server/calls.rs:98-167`) | 805 |
| `server.rs` | `fg server`: listen, authenticate, dispatch, relay, tickets, append-only `jobs.json` with the stored `RunRequest`, `Ended` and fsynced `Cancelled` lines, unknown-job fence; − `reserve`, `secret` routes (from `C/server.rs`, `server/calls.rs`) | 460 |
| `leases.rs` | partition leases with previous holders, generations, hand-off, liveness, rejoin adoption from `LeaseReport` (same node process only), the one recovery path (whole re-lease of the job for any lost lease), `partition_leases` and row mode, rebalance (`Shrink`/`Shrunk`), the stall rule of the hand-off with doubling per range, progress from `Progress.done + failed` (from `server/leases.rs`) | 545 |
| `nodes.rs` | join, rejoin, fleet, stores seen (from `server/nodes.rs`, `fleet.rs`, `stores.rs`) | 250 |
| `placement.rs` | `plan_placement`, `place_serving`, `deal` (from `server/placement.rs`) | 300 |
| `actors.rs` | `actor_open` | 80 |
| `version.rs` | `fg update` across nodes (from `server/version.rs`) | 90 |
| `secrets.rs` | sealed secrets; `SecretRevoked` push (from `C/secrets.rs`) | 165 |

**`next/crates/node` (`fg-node`): 10,140**

| File | Job | Budget |
|---|---|---|
| `lib.rs` | re-exports | 20 |
| `host.rs` | `fg node`: join and rejoin report (`LeaseReport`), the coordinator link, leases, `Committed` notices, `SecretRevoked`, the Lance writer reservation; − edit route; `Shrink` (stop the given units, answer `Shrunk`), `Progress.units_left` (from `N/node.rs`, `N/node/coordinator.rs`, `N/node/leases.rs`) | 495 |
| `peers.rs` | data port: tickets, SQL stream with the (job, table) → version map from `Committed`, blob serving, actor calls, edge pushes in; − edit requests (from `N/node/peers.rs`, `N/node/actors.rs`) | 245 |
| `processes.rs` | ensure, admit, supervise, assign, reap workers (from `N/node/processes.rs`, `worker_link.rs`) | 400 |
| `pool.rs` | `JobPool`: `WorkerPool` impl, two batches per process, fused slots, rank placement (from `N/pool.rs`, 1,684) | 450 |
| `launch.rs` | `Mode{Process, Docker, K3s}`, cgroup and OOM wrappers (from 415 without tests) | 350 |
| `env.rs` | uv envs, `Python{Own, Version}`, env check remembered per lock digest (from :224, K-REUSE) | 240 |
| `docker.rs` | Docker Engine API (from 198) | 150 |
| `kube.rs` | k3s pods (from 142) | 120 |
| `image.rs` | `docker://` in process mode (from 399 without tests) | 350 |
| `check.rs` | `fg node --check`; + socket limits, slow start after idle, `RLIMIT_NOFILE`, link speed (from 81) | 120 |
| `bundle.rs` | unpack code bundles (reused) | 148 |
| `batching.rs` | `fg.Batch` queues, OOM split; in-flight cap, prepared next batch, ENOSPC text; dispatch batches of rebalanced stage sets (1 row first, then ≤ 1 s), unstarted batches withdrawn (from :362) | 400 |
| `budget.rs` | disk budget (reused to :183) | 183 |
| `wait.rs` | `StartWait`, `LongWait` (reused) | 115 |
| `http.rs` | HTTP/1.1 over a Unix socket for Docker (reused) | 119 |
| `execution/mod.rs` | re-exports | 20 |
| `execution/runtime.rs` | `NodeRuntime`, `Ctx`, wiring of stages and edges for a lease; `CatalogView` backed by the lease (from `E/runtime.rs`, 1,560) | 415 |
| `execution/edge.rs` | `Msg`, `RowKind` use, `EdgeKind`, in-node edges with spill, `Inbox` rules over the ordered pipe, ack at end of stream, `route` by lease map over `FragmentRef`, `Cells`/`FragmentEnd`; − child `_id` set compare and reader restart (from `E/edge.rs`, 551) | 435 |
| `execution/reorder.rs` | `ReorderBuffer` (reused) | 200 |
| `execution/util.rs` | Arrow helpers shared by stages, `seeds` (from `E/util.rs`, 324) | 200 |
| `execution/worker.rs` | `WorkerPool` trait and request types; − `call_costs`, `code_version` (from `E/worker.rs`) | 130 |
| `execution/stage.rs` | the one stage loop: read edge → coverage → probe → dispatch → emit, plus retries, timeouts, prefetch, bisect, sub-batch joining (§9.1) | 760 |
| `execution/row.rs` | 1→1 and 1→1 with a stream parameter, `Batch` use | 300 |
| `execution/expand.rs` | 1→N; orphan check off the path; a parent's children range sent with its first new children (§4.2 "1→N children") | 345 |
| `execution/stream.rs` | N→M, N→1, sources, `by=`, DDP groups | 550 |
| `execution/resume.rs` | `_cursor`, `resume=` per bucket, rewinds, `drop_after` | 310 |
| `execution/loops.rs` | feedback loops | 250 |
| `execution/follow.rs` | `follow=True`, settle markers, followed-view diff and deletes | 260 |
| `execution/actor.rs` | actors: call log, replay, rewind, catch-up | 600 |
| `execution/view.rs` | row-local and set-based views over edges and the live log; `_parent` index | 500 |
| `execution/writers.rs` | several writers per table, `_source` | 120 |
| `execution/of.rs` | `t.of(T)` | 100 |
| `execution/publish.rs` | node side of publish: parts with ids and schema, inline rows, the `Pipe` to the coordinator, kept until acked, disk spill, `flush`, `last_pending`, `drop_after`, part seqs per table, `Part.known` blob hashes, fragment numbering `Job{generation, n}`, cache entries on their own triggers; base files closed by T, `Trigger::BlobPack`, `DeleteRows::Pos` withdrawals | 470 |
| `execution/cells.rs` | cell files per (fragment, op), written by the one writer of the pair: when to write, `merged_with_old`, cast to the lease's output types, combined writer, row counting from `FragmentEnd` | 270 |

**`next/crates/ui` (`fg-ui`): 450 Rust, plus `page.html` reused**

| File | Job | Budget |
|---|---|---|
| `lib.rs` | `Backend` trait, `Local`, `Cluster` (from 223) | 150 |
| `http.rs` | routes `/`, `/graph`, `/progress`, `/sql`, `/storage`, `/sample`, `/sizes`, `/source` (from 449) | 300 |
| `page.html` | the page (reused, 1,597 lines of HTML and JS, not counted) | — |

**`next/apps/fg`: 913**

| File | Job | Budget |
|---|---|---|
| `main.rs` | calls `run` | 3 |
| `lib.rs` | clap `Cli`, `Command`, handlers; no new flag (from `FG/lib.rs`, 990) | 910 |

**`next/apps/py` (`_native`): 970**

| File | Job | Budget |
|---|---|---|
| `lib.rs` | module `_native`, `hash_bytes`, `referenced_tables`, `normalized_sql`, `type_conflict`, `selects_id`, `cli` (from 104) | 100 |
| `client.rs` | `Client`: cluster calls; edits, `upload_bundle`, `stored_recipes` to the coordinator; − `table_version`, `table_uri` (from 849) | 330 |
| `runtime.rs` | `Runtime`: test mode, `ProjectHost` in-process (from 673) | 190 |
| `actor.rs` | `ActorLink`: durability window, resend (from 441) | 200 |
| `link.rs` | the worker process's connection to its node (from 329) | 100 |
| `workers.rs` | `PyWorkerPool`: test-mode workers in the client (from 320) | 50 |

### 1.3 Files and budgets (Python package, `next/python/fieldgraph/`)

| File | Job | Budget | From |
|---|---|---|---|
| `__init__.py` | exports, `project` | 40 | 35 |
| `__init__.pyi` | the stub (reused unchanged; the API is fixed) | — | 471 |
| `project.py` | `Project`, `Job`, `Result`, `project()`; uploaded-bundle record, name rules, `_id` check before append, positional or named `sql` params | 525 | 947 |
| `graph/refs.py` | `Column`, `Table`, `Value`, `Writer`, node types | 300 | 352 |
| `graph/ops.py` | `Op`, `op`, `graph`, `Batch`, `secret`; − `LEGACY_ONLY`, old-pickle `__setstate__` | 390 | 657 |
| `graph/spec.py` | `Builder`, `spec`: `GraphSpec` JSON; `_named_twin`, `_same_call` kept (W1) | 300 | 451 |
| `cache/keys.py` | op key from reached code, `uv.lock`, git state, on-disk cache of hashes (s4 §6); − legacy keys | 680 | 787 |
| `tables/codec.py` | Python values ↔ Arrow; `unfit` range checks (C8) | 550 | 804 |
| `tables/tensors.py` | tensors, devices, CUDA handles | 300 | 532 |
| `workers/worker.py` | the worker loop: one loop for the process and for test mode; async functions and generators, `close()` with a 30 s kill | 630 | `process.py` 400 + `inprocess.py` 1,394 |
| `workers/bundle.py` | code bundles | 200 | 259 |
| `workers/__main__.py` | `python -m fieldgraph.workers` | 3 | 3 |
| `streaming/__init__.py` | `Actor`, `Future` | 150 | 177 |
| `cli.py` | `fg` entry point | 14 | 14 |
| **Total** | | **4,082** | **6,816** (with the stub 7,287) |

### 1.4 Totals and where this plan disagrees with req §7

"Today" is `wc -l` over each crate's `src/` on 2026-11-25, so it includes the `#[cfg(test)]` modules and is not directly comparable with the budgets, which count code without tests (req §7). Each later column is the sum of the file rows at that pass; the last column is the sum of the rows of §1.2 and §1.3 as they now stand.

| Part | Today (with tests) | First version | Completeness pass | Reviews 1-2 | Reviews 3-4 | Reviews 5-6 | Reviews 7-8 | Now (reviews 9-10) | Change in the last pass and reason |
|---|---|---|---|---|---|---|---|---|---|
| Rust core | 1,091 | 1,091 | 1,091 | 1,116 | 1,116 | 1,116 | 1,116 | 1,116 | 0 (`TypeConflict` was already listed) |
| Rust protocol | 4,889 | 3,208 | 3,378 | 3,508 | 3,618 | 3,638 | 3,618 | 3,648 | +30: `Shrink`, `Shrunk` (`message.rs` 285 → 295, R10-B3); `FileRef.pos`, `PosRange` for `Part.deletes`, `FragmentDeletes` moved to fg-store (coordinator only), `LeaseSpec.{rerun, replace_children, after}`, `Progress.units_left`, `Committed` index section (`control.rs` 335 → 355, R10-B1, R10-B2, R10-B3, R9-N7) |
| Rust graph | 3,259 | 2,587 | 2,727 | 2,727 | 2,727 | 2,727 | 2,727 | 2,727 | 0 |
| Rust store | 27,584 | 8,699 | 8,884 | 9,129 | 9,299 | 9,279 | 9,354 | 9,504 | +150: the catalog `leases` table kept for the kept tests (`catalog/db.rs` 620 → 640); the plain LEFT JOIN on `_parent` marked (`sql/classify.rs` 300 → 310, UA057, C3); `resolve_deletes` at take with `DeleteRows::Pos` over `_pos` bounds and earlier parts, the kind check before writing (`tables/write.rs` 420 → 460, R10-B1, R10-B2, R9-B4); size classes in adjacent runs, the end-of-run merge, mostly deleted fragments; the "not final" clause removed (`tables/compact.rs` 185 → 245, R10-B1, R10-N2, R10-N4); a part that does not unify fails alone (`commit.rs` 410 → 430, R10-N3, R9-B4) |
| Rust coordinator | 10,668 | 3,440 | 3,560 | 3,830 | 3,995 | 4,065 | 4,000 | 4,220 | +220: fragment `_pos` bounds and their refill, committed n ranges per (generation, table), wait sets across publishes and tables, edits sharing a cycle, failing parts at take (`publish.rs` 700 → 805, R10-B1, R10-B2, R9-N6, R10-N5, R9-N5, R10-N3); rebalance and the stall rule with doubling (`leases.rs` 430 → 545, R10-B3) |
| Rust node | 25,978 | 9,562 | 9,715 | 9,925 | 10,010 | 10,055 | 10,040 | 10,140 | +100: `Shrink` handling and `units_left` (`host.rs` 455 → 495, R10-B3); dispatch batches of rebalanced stage sets (`batching.rs` 380 → 400); the `Inbox` child-set restart removed (`execution/edge.rs` 450 → 435); a parent's children range (`execution/expand.rs` 315 → 345, R10-B2); base files closed by T, `Trigger::BlobPack`, `Pos` withdrawals (`execution/publish.rs` 445 → 470, R10-B1, R9-B3) |
| Rust ui | 672 | 450 | 450 | 450 | 450 | 450 | 450 | 450 | 0 |
| Rust apps (`fg`, `_native`) | 993 + 2,779 | 1,903 | 1,883 | 1,893 | 1,893 | 1,883 | 1,883 | 1,883 | 0 |
| **Rust total** | **77,913** | **30,944** | **31,688** | **32,578** | **33,108** | **33,213** | **33,188** | **33,688** | **+500** |
| Python | 6,816 | 4,057 | 4,077 | 4,082 | 4,082 | 4,082 | 4,082 | 4,082 | 0 (`Backend.gc` keeps its signature, R10-N6) |
| **All** | **84,729** (≈ 82k in req §7) | **35,001** | **35,765** | **36,660** | **37,190** | **37,295** | **37,270** | **37,770** | **+500** |

Each part's total equals the sum of its §1.2 rows (checked for every crate in this pass). Bench code is outside the budget: `benches/cluster_sim.py` gains ≈ 40 lines (§6.6).

req §7 asks for about 28.6k: Rust 24.9k (the sum of the Rust lines of its per-feature table) and Python 3.7k. Its prose says Python 2.5k, but its table also lists 1.2k for "Op version from code and packages, call-site keys (Python)".

This plan adds about 9.17k (37,770 − 28,600). No feature is dropped for budget; every addition is a coverage.md gap or conflict (case IDs in §9.1) or a review fix (§10). The first version's 6.4k is reasoned here:

- **+1.5k: table storage.** This is the writer, `_pos` order, compaction, type widening and editable upserts. req §7's first table gives it 1.5k ("File writer and reads"). The per-feature table has no line for it.
  - Here it is the Rust `tables/*`: 2,395 lines (sum of the §1.2 rows). That includes `store=`, `disk_cache` and `index`, which have their own 0.5k line, and `sizes.rs` and `refs.rs` (550), counted again under "fg ui stats" and "views" below; without them 1,845.
- **+0.6k: the op cache probe.** It is in the first table ("Op cache 0.6k") and missing from the second. Here it is `cache/store.rs` plus `keyset.rs` and `probe.rs`: 600.
- **+0.25k: coverage.** s1 keeps coverage per (column, fragment). No line of req §7 counts it. Here it is `coverage.rs`: 340.
- **+1.1k: `fg-core`.** No line of req §7 names it. Two of its files serve req §7 feature lines: `memory.rs` (372, workers and edges) and `update.rs` (222, `fg update`). Those lines' budgets are spent on other files in this layout, so all 1.1k comes on top of them. It is reused as is.
- **+1.15k: protocol and transport.** The 1.5k line ("message types, framing, shm, TLS") does not fit today's working shm arena, zero-copy buffers, TLS and keepalive, 1,048 lines without tests. Here they are reused unchanged.
  - The simple-code rule (memory note `simple-code-is-fast`) argues for reuse over a smaller rewrite.
  - The S1 path depends on them, and req §3 N13 keeps shm "same as today".
  - The graph types (500) are counted in the protocol crate, because the client, the coordinator and the node all use them.
- **+0.35k: Python `codec.py` and `tensors.py`.** The API line of 2.5k does not hold the value codec. Tensors, dataclasses, `Path` blobs and CUDA handles are features (`docs/features/transport.md`).
- **+0.2k: SQL.** `fg.*` and `FOR VERSION AS OF` come to 1.7k against 1.5k, because `system.rs` alone replaces 1,592 lines.
- **+0.4k: envs.** `launch.rs`, `docker.rs`, `kube.rs`, `image.rs`, `env.rs`, `check.rs` and `bundle.rs` are reused nearly as is: 1,433 against 1.2k.
- **+0.2k: `_native`.** It is 1.0k against 0.8k. The actor durability window (`PY/actor.rs`) is a feature (design §3.11, "Durability window and resend").
- **+0.3k: views.** Stored views as position references (design §8, `S/tables/refs.rs`) are a feature the 0.8k views line leaves out. Views come to `view.rs` 500 + `classify.rs` 300 + `tables/refs.rs` 300 = 1.1k.
- **+0.2k: stage helpers.** `execution/util.rs` (Arrow helpers, `seeds`) sits outside the 3.5k stage driver in this layout.
- **+0.1k: `fg ui` stats.** `fg-ui` 450 + `tables/sizes.rs` 250 = 0.7k against 0.6k. Sizes are cached by version (memory note `ui-scale`).
- **+0.05k: blob references.** `S/refs.rs` is reused (53).

The completeness pass added 0.76k, reviews 1-2 0.9k, reviews 3-4 0.49k, reviews 5-6 0.1k, reviews 7-8 removed 45 lines, and reviews 9-10 added 0.5k (base-file lifecycle and compaction of running jobs, children replacement, rebalance and hand-off, the kept `leases` table), each reasoned per part in the table above. The net cut against today is about 82k → 37.8k, or −54%. That meets the memory note `internals-free-api-fixed` ("big LOC cut wanted").

---

## 2. Public types and function signatures

Signatures are Rust 2024. `Result<T>` is `fg_core::Result<T>`, and `BoxFuture<'a, T>` is `futures::future::BoxFuture`. Fields listed as "kept" keep today's name and type at the cited line.

### 2.1 `fg-protocol`: the shared `Pipe` (`pipe.rs`)

req §6f asks for one type that every link uses. It must cover:

- byte windows (network) and count windows (worker processes: 2, s4 §3.2);
- a reply per request (store, worker, publish) and cumulative acks (edges: at most one per MiB, req §6c);
- framed messages and HTTP requests;
- ordered delivery (req §6f "Ordered delivery"): the receiver hands messages on in the order they were pushed, whatever connection each one took.

The sender trait carries the first three. A count window is `Window::Count`. A cumulative ack is resolved inside the framed `send`: `Peer::acked(pipe, key)` returns once an `Ack{pipe, key: k}` with `k ≥ key` arrives. So each request still has its own future. HTTP is just another `PipeSend` impl. The receiving half (`PipeRecv`) gives the fourth.

```rust
/// One kind of request to one peer. One impl per link (table below).
pub trait PipeSend: Send + Sync + 'static {
    type Req: Send + Sync + 'static;
    type Resp: Send + 'static;
    /// Bytes the request puts in flight; counted against `Window::Bytes`.
    fn bytes(&self, req: &Self::Req) -> u64;
    /// Sends `req`. A resend after an error or a reconnect passes the same `key`,
    /// so the receiver can drop a duplicate.
    fn send<'a>(&'a self, key: u64, req: &'a Self::Req) -> BoxFuture<'a, Result<Self::Resp>>;
    /// Whether `err` may be retried with the same key. Default: connection lost or timed out.
    fn retryable(&self, err: &fg_core::Error) -> bool { err.is_transient() }
}

/// What frees the window. A framed pipe (an ordered stream of §2.1: node control, publishes,
/// edges, uplink, SQL, actor calls, uploads) frees a message's bytes when the stream's
/// cumulative `Ack` covers its key (§3.1 "Envelope"); its reply, where it has one
/// (`Published`), only resolves that request's future. An HTTP pipe (store links) and the
/// worker pipe free a request on its reply.
pub enum Window {
    /// At most n requests pushed and not yet freed. Only for worker processes
    /// and the per-table commit queue.
    Count(usize),
    /// Bytes pushed and not yet freed ≤ clamp(2 × rate × rtt, floor, cap); always ≥ 1 request.
    /// rate: bytes completed during the last rtt (so the window can double once per round
    /// trip); rtt: moving average of request time (weight 1/8 per sample). Both come from the
    /// pipe's own replies (req §6f). A 503 or 429 halves the window; each success adds one
    /// request's bytes per rtt (LT051). cap = the node's share of 2·BW·L (`PipeBudget`, edges
    /// only); u64::MAX elsewhere. When floor > cap (one peer pair carrying many `Stored`
    /// edges, req §6e F12), the cap wins: the window is min(max(2 × rate × rtt, floor), cap),
    /// still ≥ 1 batch, so the pair's edges together never pass the pair's share of 2·BW·L and
    /// a `Stored` edge that wants more spills, as it does past its window today (R8-N8).
    Bytes { floor: u64, cap: u64 },
}
/// Floor of every framed stream that is not an edge or SQL stream (node control, publishes,
/// uplink, actor calls, uploads): 16 MiB, so no message on a done path waits for an `Ack`
/// (the largest path message is 256 KiB, §3.1; a lease, a `Committed` and a `JobDone`
/// together are < 1 MiB; a publish is capped at 4 MiB of body, §3.1 "Inline publish parts",
/// so even 3 publishes in flight on one stream stay under the floor, R7-N5). Bound on the receiver: `PipeRecv` holds only messages
/// that arrived ahead of a missing key, ≤ the sender's window; a node's publish streams share
/// one 16 MiB counter (`PipeBudget`), so the coordinator holds ≤ 16 MiB × nodes of such
/// bytes (1.6 GiB at 100 nodes as a worst case, reached only if every node's stream misses one
/// early chunk at once; held bytes are counted in the coordinator's `Budget` for reporting,
/// and reading never pauses on them, since the missing key must still be read).
pub const CONTROL_FLOOR: u64 = 16 << 20;

pub struct Retry {
    /// None: retry until `deadline` passes or the pipe is dropped.
    pub attempts: Option<u32>,
    /// Backoff: `first`, doubled per attempt, capped at `max`.
    pub first: Duration,
    pub max: Duration,
    /// Give up this long after the request's first send, with the last error and its link
    /// name as the reason (`fg.edges.reason` for edges, the job error otherwise). UC029-31.
    /// None: never give up while the pipe lives.
    pub deadline: Option<Duration>,
}

/// What a pipe starts with and how it uses the network (risks-network:22-26).
pub struct PipeOpts {
    pub window: Window,
    pub retry: Retry,
    /// Starting window: the last `limit()` to the same (peer, link kind), kept per peer on
    /// the node in memory (LT003, LT023). None: the floor.
    pub start: Option<u64>,
    /// true (bulk links): requests are spread over the peer's bulk connections (below).
    /// false (path links): the peer's m = 19 path connections, used to split a message
    /// over 14,336 B into `Chunk` frames. Path and bulk links never share a connection
    /// (risks-network:24).
    pub stripe: bool,
}

/// One per process. Holds BW, the bulk connections per peer and the edge-window bytes.
/// BW: the link speed of the interface that routes to the peer
/// (`/sys/class/net/<if>/speed`, read at start), replaced by the highest rate any pipe
/// measured once one has (LT017, LT019, LT021); no CLI flag.
pub struct PipeBudget { /* BW, k and k_open per peer, atomic edge bytes ≤ 2 × BW × L */ }

pub struct Pipe<S: PipeSend> { /* connections, window, queue of (key, req, JoinHandle), ready results */ }

impl<S: PipeSend> Pipe<S> {
    /// `connect` dials one more connection to the same peer when the peer's k grows.
    pub fn new(connect: Arc<dyn Fn() -> BoxFuture<'static, Result<Arc<S>>> + Send + Sync>,
               opts: PipeOpts) -> Self;
    /// Admits `req` and returns as soon as the window has room; never waits for a reply.
    /// Keys are 1, 2, 3, ... per pipe, in push order.
    pub async fn push(&mut self, req: S::Req) -> Result<u64 /* key */>;
    /// The next result in push order; None when nothing is pushed and not taken.
    pub async fn next(&mut self) -> Option<Result<S::Resp>>;
    /// Pushes every request of `reqs` and yields results in order; the usual way to use a pipe.
    pub fn run(self, reqs: impl Stream<Item = S::Req> + Send + 'static)
        -> impl Stream<Item = Result<S::Resp>> + Send;
    /// Waits for every pushed request; results in order.
    pub async fn drain(&mut self) -> Result<Vec<S::Resp>>;
    /// Requests pushed and not yet replied to. After a reconnect `Pipe` sends each again,
    /// in key order, with the same key.
    pub fn unacked(&self) -> usize;
    /// The current window in bytes (for `fg.edges` and tests).
    pub fn limit(&self) -> u64;
}
// Drop aborts every request in flight (cancel on drop).

/// The receiving half of every framed pipe. A message arrives with `env{pipe, key, from}`
/// (§3.1 "Envelope", with the recovery rules), whole or as `Chunk` frames over any
/// connection of the peer.
pub struct PipeRecv<M> { /* next: u64 (from the first message's `from`), held: BTreeMap<u64, M>, held_bytes */ }
impl<M> PipeRecv<M> {
    /// Takes a reassembled message; first sets next = max(next, from).
    /// key < next, or a key already held: a resend, dropped.
    /// Returns the messages that are now contiguous from `next`, in key order; the rest
    /// are held. Held bytes never exceed the sender's window, because the sender's window
    /// counts every unacked message and the ack below covers only released ones; so this
    /// buffer needs no spill and no budget of its own.
    pub fn accept(&mut self, key: u64, msg: M, bytes: u64) -> Vec<M>;
    /// The highest key k with every key ≤ k released: the only value an `Ack` may carry.
    pub fn released(&self) -> u64;
}
```

**Ordered streams.** Every framed pipe is ordered: the receiver acts on its messages in push order and nothing else. The streams are:

| Stream | Sender → receiver | Messages, in one key sequence | Why order matters |
|---|---|---|---|
| node control | coordinator → each node, one per node | `Lease`, `Peers`, `Cancel`, `JobDone`, `Committed`, `SecretRevoked` | a `Cancel` or `Peers` never overtakes the `Lease` it names; a `Lease` of a higher generation for a job replaces the node's older lease of that job (§5.6); `Committed` notices of one table arrive in commit order (backlog 2(b): a journal ignores an edit older than its latest, `docs/features/workers.md:64-66`) |
| publishes | node → coordinator, one per lease (job, generation) | `Publish` | a withdrawal (`drop_after`) never arrives before the Append it withdraws; part seqs of one table arrive in order, so the coordinator keeps them FIFO (§5.2 step 2) |
| edges | node → node, one per (edge, generation); the streams between two nodes share that pair's connections and `PipeBudget` share, but never one key sequence, so a full `Bounded` edge never stalls a `Stored` one (no deadlock, `docs/features/execution.md`) | `Push` (rows, `Settled`, `ParentEnded`, `Cells`, `FragmentEnd`, end) | `Inbox` keeps today's in-order rules: an end marks the range ended (`E/split.rs:83-87`), a row must be after the last one passed (`:255-266`, "out of table order" otherwise). A stream belongs to one generation; a re-lease gives every lease of the job a new generation (§5.6), so the new streams start fresh and nothing is rewound |
| node uplink | node → coordinator, one per node | `Progress` | none needed; ordered because every framed pipe is |
| SQL results | data node → client, one per query | `SqlRows` | result order |
| actor calls | client → data node, one per (client, actor) | `actor_call` | the call log order (design §3.11) |
| uploads | client → data node, one per upload | `upload` chunks | file byte order |
| client control | client → coordinator | `Request` (`wait`, `status`, `cancel`, edits, ...) | none needed: each request has its own reply |

`IndexPages` go on the bulk connections as their own stream; a node that needs a segment's lookup waits for it by segment name, so its order against the lease does not matter. Edge streams also go on the bulk connections (links table). Head-of-line cost: a message waits only for earlier messages of its own stream. On every gate path each control stream carries messages ≤ 256 KiB (path size), so none waits behind a bulk transfer; a node whose publish exceeds 256 KiB (a long cycle of inline parts) delays only its own later publishes, by that transfer.

**`Retry` rules.**

- `Retry::BACKOFF`: `first` is 100 ms and `max` is 5 s, as worker restarts do (`N/node/processes.rs:292-357`). The 100 ms start is also `with_retries` (`E/stages/mod.rs:124-171`).
- **One retry layer of fieldgraph's own: the `Pipe` (risks-lance R12); Lance's reader keeps its 3 built-in retries, as stated below.** Every lower layer is set to 0 retries: `client_max_retries=0` and `lance_aimd_max_retries=0` in every Lance `ObjectStoreParams`; fg's own object_store 0.14.2 clients (and DataFusion's 0.13.2 copy) get `RetryConfig { max_retries: 0, .. }` (its default is 10). Lance's reader keeps its hard-coded 3 retries (`do_with_retry`, lance-io-13.0.0 `src/object_reader.rs:119`, not configurable), so a Lance read can take up to 4 tries inside one `StoreRead` attempt; that is accepted.
- **Store deadline.** Store links (`StoreRead`, `StorePut`, `TableCommit`) use `Retry::STORE = {attempts: None, first: 100 ms, max: 30 s, deadline: Some(600 s)}`: back off up to 10 minutes, then fail with the store's error and the reason `store` (UC029, UC030, UC031, risks-fieldgraph K5).
- **Edge deadline.** `EdgePush` uses `{attempts: None, first: 100 ms, max: 5 s, deadline: Some(DEAD_PEER + EDGE_GRACE)}`: `DEAD_PEER` is 10 s (`P/transport/liveness.rs:14`); `EDGE_GRACE` = 60 s, the lost-connection grace of a node↔node edge (risks-fieldgraph K1; not the 10 s rejoin grace of §5.6). After it the edge is cut and the coordinator moves the reader or fails the job naming both nodes (§5.6).
- **Publish link: no deadline.** `PublishLink` uses `{attempts: None, first: 100 ms, max: 5 s, deadline: None}`. While the coordinator is unreachable the node keeps every unacked publish in its spill and resends it after reconnect; when the spill reaches the node's disk budget, writers pause with the reason "publish buffer full" (§2.6 `NodePublisher`). A lease ends only by `Cancel`, `JobDone`, a fence or `LeaseEnd::Moved`, never because the coordinator was away (UC021, `usecases-cluster.md:431-436`).
- **Control link.** Client requests redial for 60 s and resend `wait`/`progress`/`cancel`/`pin` with the same key (UC027).

**Connections per peer.**

- **Path connections.** Every fg peer pair (client, coordinator, node) keeps m = 19 path connections, dialled at join or connect and kept for the peer's life. Units (R7-N10): a connection idle past its RTO restarts at 10 segments (`tcp_slow_start_after_idle` = 1, the Linux default, read on this host from `/proc/sys/net/ipv4/tcp_slow_start_after_idle`); with TCP timestamps on (`/proc/sys/net/ipv4/tcp_timestamps` = 1, the Linux default) the MSS on a 1,500 B MTU is 1,448 B, so the restart window is 14,480 B. A `Chunk` frame spends ≈ 100 B on its frame and JSON header and ≈ 22 B on its TLS record, so a chunk carries ≤ 14,336 B (14 KiB) of message. m = ⌈262,144 / 14,336⌉ = 19. A path message over 14,336 B is split into `Chunk` frames sent at once over all 19, so a message up to 256 KiB (262,144 B) costs ½ round trip after idle. Every size bound on a path message in this file is in KiB of that unit. The coordinator holds 1,900 for 100 nodes. unverified: links with a smaller MTU (tunnels) have a smaller MSS; `fg node --check` prints the MSS of its coordinator connection (`TCP_INFO.tcpi_snd_mss`), and a smaller one only makes the after-idle cost of a full 256 KiB message ½ + 1 round trip. One message with one reply still counts as one request in req §6c.
- **Bulk connections.** A bulk link to one peer stripes over k = ⌈BW_p × rtt / 3 MiB⌉ connections, where BW_p is the bandwidth the node gives that peer (BW over the peers it currently streams to) and 3 MiB is the usable payload of the 4 MiB `tcp_wmem` send buffer (risks-network:9-11, R2-N4). No cap but `RLIMIT_NOFILE`, which `fg node` and `fg server` raise from the soft to the hard limit at start and `fg node --check` reports. 10 Gbit/s at 150 ms: 60; 1 GB/s at 150 ms: 48; the owner's target (memory note `performance-target-80pct`, 4 GB/s at 170 ms): 217.
- **Ramp after idle.** The node keeps k_open = max(k, ⌈BW × rtt / (14,480 B × 16)⌉) bulk connections open in total, over all peers: 810 at 10 Gbit/s and 150 ms (187.5 MB / 231,680 B), 2,936 at 4 GB/s and 170 ms (680 MB / 231,680 B) (an idle socket costs a few KB of kernel memory and ≈ 40 KB of TLS state, ≤ 120 MB). `PipeBudget` splits them over the peers it streams to in proportion to their bandwidth share, so one peer gets all k_open when it is the only one, and p peers get k_open / p each, which is what each needs to reach BW / p in the same 4 round trips. Time after idle for S bytes on a link of bandwidth-delay product BDP: ⌈log2(16 S / BDP + 1)⌉ RTT when S ≤ 15/16 BDP, else 4 + (S − 15/16 BDP) / BDP RTT. Store links get the same count as HTTP connections kept in the pool.
  - LJ022 (2 GB peer read, C, one peer, BDP 187.5 MB): 4 + 9.7 = 13.7 RTT = 2.06 s + 0.225 s = 2.28 s against 2.7 s: pass.
  - LJ058 (100 MB result, C): ⌈log2(16 × 100 / 187.5 + 1)⌉ = 4 RTT: 75 + 600 = 675 ms against 750: pass. The client opens its k_open data connections at the session's first query, which already pays the ticket and one TCP + TLS (req §6d S).
  - Case H (3 × 2 GB node PUTs, LJ021): `Pipe<StorePut>` keeps k = 60 parts in flight at 10 Gbit/s and 150 ms: 1.2 + 4.8 = 6.0 s warm, + 0.6 s ramp after idle, against 9.75 s: pass.
- **Store connections stay pooled.** object_store 0.14.2 leaves `pool_idle_timeout` None (`object_store-0.14.2/src/client/mod.rs:397`), so reqwest's 90 s default applies (`reqwest-0.13.5/src/async_impl/client.rs:302`, `Cargo.lock:5975`). Every object_store client fg builds gets `ClientOptions::with_pool_idle_timeout(24 h)` (`client/mod.rs:754`), and every Lance `ObjectStoreParams` always gets a `storage_options_accessor` with `pool_idle_timeout = "24h"` (today only stores with credentials get one, `S/layout.rs:307-311`; Lance forwards an unknown S3 key to the client, `lance-io-13.0.0/src/object_store/providers/aws.rs:136-139`, `object_store-0.14.2/src/aws/builder.rs:562-564`; GCS likewise). Lance drops a store's pool when no `Dataset` on its prefix is open (`providers.rs:121`), so the coordinator and every node keep one `Dataset` per store prefix open for the process's life. An after-idle store request then pays only slow start. A provider that closes idle keep-alive connections from its side (risks-network N2) would add one TCP + TLS 1.3 dial, +2 round trips per store link, once after such an idle; fg cannot set that. Step 8.7 measures it on S3, R2 and GCS; every "after idle" number here assumes the provider keeps a connection for the project idle time (5 min, redesign.md:287-288).
- **Sockets.** `transport/net.rs` sets only `TCP_NODELAY`; `SO_SNDBUF`/`SO_RCVBUF` stay unset so both sides autotune (send ≤ 4 MiB, receive ≤ 32 MiB here, risks-network:9-11); striping works around the send cap. No kernel setting is changed (invariant FRI 45): no `tcp_slow_start_after_idle`, no sysctl buffers. `fg node --check` (`check.rs`) prints `tcp_wmem`, `wmem_max`, `rmem_max`, `tcp_slow_start_after_idle`, `RLIMIT_NOFILE`, the link speed and the k they imply (LT003, LT015, LT045); it warns, never refuses.
- **Lance's own writers.** Lance still writes through its `ObjectWriter` for compaction rewrites and index segments (node-written base and cell files and blob packs go through `Pipe<StorePut>`). `fg node` and `fg server` set at start, before any Lance call: `LANCE_INITIAL_UPLOAD_SIZE` = 8 MiB, `LANCE_UPLOAD_CONCURRENCY` = k of the machine's store link (60 at 10 Gbit/s and 150 ms; from the link speed and the store rtt the last run stored in the state dir, 150 ms on first start) (`lance-io-13.0.0/src/object_writer.rs:33`, `:55-69`). fg cannot meter those buffers, so it reserves them: each Lance write task takes `LANCE_UPLOAD_CONCURRENCY × 8 MiB` (480 MiB) from the process `Budget` before it starts and returns it when it ends, and a semaphore lets at most 2 such tasks run per process (≤ 960 MiB).

**Links that use it.** Every link of req §6f is a `PipeSend` impl.

| Impl (file) | Link | `Req` | `Resp` | Window | Retry | Stripe | Replaces |
|---|---|---|---|---|---|---|---|
| `StoreRead` (`store/disk.rs`) | node or coordinator → store | `ReadRange { path: object_store::path::Path, range: Range<u64> }`; adjacent ranges of one object joined up to 16 MiB | `Bytes` | `Bytes{floor: 0, cap: MAX}`; per-prefix cap 5,500 GET/s (S3's GET/HEAD rate; `StorePut` has S3's 3,500 PUT/s; `plan/latency-throughput.md:86`, unverified figures, R9-N2) | `STORE` | yes (in-flight GETs = k × 4 MiB / request size; a scan reads 256 KiB pages, P18: 8 GB in ≈ 30,500 GETs) | per-stage reads, 200 ms tail poll (`E/stages/table.rs:1313-1388`) |
| `BlobFetch` (`store/blobs.rs`) | node → peer node, then store | `BlobRange { hash: Key, loc: Option<BlobLoc>, offset: u64, len: u64 }`; blobs of one pack object joined into one range ≤ `BLOB_CHUNK`; read ahead for the next 2 queued batches, their locations looked up in the same step (§4.4) (LT010, LT013, LJ025) | `Bytes` | `Bytes{floor: 0, cap: MAX}` | `STORE`; a peer error falls back to the store | yes | `Fetch` per blob (`N/node/worker_link.rs:263-340`); `READ_BYTES`, `READ_MIN` |
| `EdgePush` (`node/execution/edge.rs`) | node → node | `PushBatch { edge: EdgeId, msg: Msg }`; blobs ≤ 1 MiB (the push batch limit, §3.1 "Row batches") that the rows name go just before them on the same stream as a `RowKind::Blobs` batch (§3.2 `Push`) | `()` (cumulative `Ack` of the released prefix, sent when the receiver's `Inbox` has dequeued the batch or written it to its spill within the disk budget, at most one per MiB, LT016, and always once on the stream's end message, so a tail under 1 MiB is freed, R8-N5) | `EdgeKind::Stored`: `Bytes{floor: STORED_WINDOW, cap: share}`; `Bounded`: `Bytes{floor: 4 batches, cap: share}`, grown to 2·r·s·L; one pipe (one ordered stream) per (edge, generation), its window per its `EdgeKind`, each edge ≥ 1 batch; the pipes of one peer pair share its bulk connections | edge deadline; unacked batches are kept as references into the sender's spill (LT023) | yes, for both kinds: every edge is bulk traffic on the bulk connections, never on the path connections (`PipeRecv` restores order; R5-N1, R6-B4) | stop-and-wait push (`E/split.rs:342-347`, `N/node.rs:955-971`) |
| `WorkerBatch` (`node/pool.rs`) | node → worker (shm) | `BatchReq { msg: Message::Batch, body: RecordBatch }` | `BatchReply { result: Message::Result, body: Option<RecordBatch> }` | `Count(n)`, n = ⌈2 × rate × T_batch⌉ ≥ 2 per process, `Count(1)` when the op has `timeout=` (UA025, LT026) | `Some(1)`; stage retries re-acquire a process (`N/pool.rs:642-650`) | – | `busy` flag (`N/node.rs:107`, `N/pool.rs:133-154`) |
| `PublishLink` (`node/execution/publish.rs`) | node → coordinator, one per lease | `Publish` with its body; path; over 256 KiB on the bulk connections (§3.1) | `PublishAck` (resolves the future only; the stream `Ack` frees the window) | `Bytes{floor: CONTROL_FLOOR, cap: MAX}`, one counter shared by the node's publish streams | no deadline (above); resent after reconnect of the same processes with the same key and part seqs | path chunks; bulk when larger | commit log (`N/commit_log.rs`) |
| `Control` (`node/host.rs`, client `PY/client.rs`) | node or client → coordinator: `head`, `job_status`, edits, `wait`, `progress`, `cancel`, `pin` | the request; path | the reply | `Count(64)` | client: redial for 60 s and resend with the same key (UC027); node: edge deadline | no | `CoordLink` calls |
| `NodeControl` (`coordinator/server.rs`) | coordinator → node | the pushes of the node-control stream | none per push; the stream's cumulative `Ack` (§3.1 "Envelope") frees the window and the resend set | `Bytes{floor: CONTROL_FLOOR, cap: MAX}` | the unacked pushes are resent after reconnect while the node is not lost | path chunks | `Request job_done`/`edit` pushes |
| `ActorCall` (`PY/actor.rs`, `node/peers.rs`) | client ↔ data node | an actor call | the reply | `Bytes{floor: CONTROL_FLOOR, cap: MAX}` | `None` within the durability window (design §3.11) | no | per-call round trip (LT057, LJ049) |
| `StorePut` (`store/disk.rs`) | node or coordinator → store | `PutPart { path, part: u32, bytes: Bytes }`; one-shot PUT when the file ≤ 16 MiB, else `CreateMultipart`, 16 MiB parts, `Complete` (LJ021, LJ024) | `PartId` | `Bytes{floor: 0, cap: MAX}`; per-prefix cap 3,500 req/s | `STORE` | yes | per-file PUT chains |
| `TableCommit` (`coordinator/publish.rs`) | coordinator → store | `CommitBatch` (section 2.3) | `u64` (the version: every batch is one Lance transaction, §5.3 step 2) | `Count(1)`, one pipe per table | `STORE`; a `CommitConflict` rebuilds on the new head (section 5) | no (the manifest is one put-if-absent; object_store 0.14.2 has no conditional multipart: `PutMultipartOptions` has no `mode`, `object_store-0.14.2/src/lib.rs:2016`) | per-log lanes, stale retry (`C/host.rs:379-602`) |
| `SqlStream` (`node/peers.rs`) | data node → client | `SqlRows` batch | `()` (per-batch `Ack`) | `Bytes{floor: 8 MiB, cap: MAX}` (LJ058); `SQL_WINDOW` (`P/message.rs:71`) deleted | `Some(1)` | yes | semaphore (`N/node/peers.rs:180-187`) |
| `Upload` (`protocol/transport/data.rs`) | client → data node (file values), and client → coordinator (an edit over 16 MiB, §3.1 "Edits") | `upload` chunk ≤ `BLOB_CHUNK`; many small files joined into one chunk (LJ023) | `()` | `Bytes{floor: CONTROL_FLOOR, cap: MAX}` | `Some(1)` | yes | chunk loop (`P/transport/data.rs:70`) |

Lance's own reads and writes go through `BlockWrap` (`S/disk.rs:551`), which wraps every `ObjectStore` that Lance builds. Read-ahead does not change Lance. `StoreRead` fills the block cache (`blocks/<hash of path>.<n>`, 16 MiB blocks; the 4 MB block is gone) for the next fragments' pages before the stage asks. Lance's request then hits the disk cache. `OpCache::probe` index pages and `sql/provider.rs` scans read through `Pipe<StoreRead>` with in-flight ≥ 2 × rate × rtt / request size (LJ005, LJ013, LJ014, LJ055, LJ056).

### 2.2 `fg-protocol`: control types (`control.rs`) and graph types (`graph.rs`)

Binary fields of control messages never go into the JSON header. Each is a `BodyIdx`, a row of the message's body (§3.1 "Control body"): one Arrow batch with the single column `b: LargeBinary`.

```rust
/// Row index into the control body's `b` column (§3.1).
#[derive(Serialize, Deserialize, Clone, Copy)]
pub struct BodyIdx(pub u32);

/// A node's publish (s4 §4.1). Identity of each part: (job, generation, table, `Part.seq`);
/// a generation belongs to one lease on one node (§5.6), so the node is implied. The
/// `Published` reply is matched to its publish by the stream key (§3.1 "Envelope").
#[derive(Serialize, Deserialize, Clone)]
pub struct Publish {
    pub job: String,
    pub generation: u64,
    pub node: String,
    pub parts: Vec<Part>,
    /// `_pos` ranges this publish completes, gaps included (s4 §4.3).
    pub ranges: Vec<PosRange>,
    /// Calls that ended; their catalog records apply after their parts commit (s4 §4.3).
    pub calls: Vec<CallRecord>,
    /// Coverage rows of fragments this node finished (s1 `covered`, `P/control.rs:92`).
    pub covered: Vec<Covered>,
    /// The node's last publish for this lease ("lease done", s4 §4.4).
    pub lease_done: bool,
    /// Set by the triggers `Idle`, `Cancelled`, `ReaderWaits` and by `flush()`: the
    /// coordinator starts a cycle for these parts' tables at once (§5.3 "When a cycle starts").
    pub now: bool,
    /// A lease-level failure (env build, ENOSPC, store deadline, edge cut): the job ends
    /// `failed` with this error after the parts before it commit (UC029, UC030, UC054, UC078).
    pub error: Option<WireError>,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct Part {
    pub table: String,
    /// Per (job, generation, table), from 1, no gaps, in publish order (R7-B4). The
    /// coordinator takes the parts of one (generation, table) in seq order (§5.2 step 2),
    /// so "committed" is always a prefix and `fg.publishes` keeps one integer for it.
    pub seq: u64,
    pub kind: PartKind,
    /// Files already PUT by the node, UUID names under the table's `data/`.
    pub files: Vec<FileRef>,
    /// This part's rows as an Arrow IPC stream in the body (inline parts < 256 KB; larger
    /// parts are node PUTs, §3.1).
    /// For `table == "blobs.lance"` the rows are (hash, bytes) of blobs ≤ 256 KB, and the
    /// coordinator writes them into the cycle's pack object (§4.4).
    pub inline: Option<BodyIdx>,
    /// Blob pack name chosen by the node (a UUID), for both a pack the node PUT and inline
    /// blobs the coordinator packs; `DependsOn::BlobPack` names it.
    pub pack: Option<String>,
    /// Rows this part removes, by key, never by fragment offset: a `drop_after` withdrawal
    /// or a 1→N parent's old children (§4.2 "1→N children"). The coordinator resolves
    /// them at take as `DeleteRows::Pos` (§2.3, §5.3 step 2.3), so a compaction between
    /// publish and take cannot misplace them (R10-B1).
    pub deletes: Vec<PosRange>,
    /// Rows that bring `_id` by value (editable appends, source and writer rows with a
    /// given `_id`, 1→N yields with `key="id"`): an Arrow IPC stream in the body with
    /// columns `file: UInt16` (index into `files`, or 0 for inline rows), `_id: Utf8`,
    /// `_pos: UInt64`, `_parent: Utf8` (nullable), in file row order. The coordinator's
    /// duplicate and upsert check reads it (§5.2 step 3). None for rows whose `_id` is
    /// derived (cells, `_parent:index`, `_call:index`).
    pub ids: Option<BodyIdx>,
    /// The Arrow IPC schema of this part's files when any column differs from
    /// `LeaseSpec.outputs[table]` at `schema_version` (a column new to the table, a type
    /// wider than the stored one, or a first value kind (`fg.*` field metadata) for a
    /// column that is new or `fg.none`, §4.2 "Types" rules 1 and 6); None when the files
    /// follow it exactly.
    pub schema: Option<BodyIdx>,
    /// The `OutputHead.schema_version` the node wrote under (raised by `Committed.schema`).
    pub schema_version: u64,
    pub depends_on: Vec<DependsOn>,
    /// Blob hashes this part's rows name that are not in this publish's own packs (the
    /// node's `Blobs::known` said yes, or the value came from a cache hit or a read):
    /// sorted 32 B keys, zstd. The coordinator checks them against the blobs gc deleted
    /// or is deleting (§4.4 "gc"); None when the part names no such blob.
    pub known: Option<BodyIdx>,
}

/// What a part brings. The coordinator merges every part a cycle takes into one Lance
/// transaction per table (§5.3); a kind is not a transaction.
#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum PartKind {
    /// New fragments: every file of each new fragment (base and op files) in one part.
    Append,
    /// Op files (one per (fragment, op)) for fragments that already have an id, or that an
    /// Append of this job created on any node (`FragmentRef::Job`).
    OpFiles,
    /// Deletes only: `deletes` (`PosRange`, resolved by the coordinator at take).
    Delete,
    /// Deletes and new rows that replace them: editable update of a whole row, re-append
    /// of an `_id`, 1→N refresh (invariant FRI 13).
    Update,
}

/// The files the node wrote for one fragment (several for a new fragment: its base file
/// and the op files written with it, risks-lance R6).
#[derive(Serialize, Deserialize, Clone)]
pub struct FileRef {
    pub files: Vec<WireDataFile>,
    pub rows: u64,
    pub fragment: FragmentRef,
    /// First and last `_pos` of the fragment's rows (a base file is sorted by `_pos`,
    /// `docs/features/tables.md:22`). The coordinator keeps them per head fragment (§5.1
    /// "Fragment `_pos` bounds") to resolve `DeleteRows::Pos`. Empty for op files.
    pub pos: Option<(Vec<i64>, Vec<i64>)>,
}

/// lance-table-13.0.0 `DataFile` (src/format/fragment.rs:32-61) field for field. That type
/// derives no serde (`:31`), so this mirror has `From` both ways.
#[derive(Serialize, Deserialize, Clone)]
pub struct WireDataFile {
    pub path: String,
    /// Empty from the node; the coordinator fills both at take from its head schema with
    /// `lance_file::versions::data_file_columns(version, &file_schema)` (§5.3 step 2).
    pub fields: Vec<i32>,
    pub column_indices: Vec<i32>,
    /// Top-level column names in file order (the node's file schema, §4.2 "Field ids").
    pub columns: Vec<String>,
    pub file_major_version: u32,
    pub file_minor_version: u32,
    /// Always set (risks-lance R3 (a)): with it and `physical_rows`, Lance does no HEAD at
    /// commit or open.
    pub file_size_bytes: u64,
    pub base_id: Option<u32>,
}

/// The one name of a fragment on every node and on the coordinator (R7-B2).
#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum FragmentRef {
    /// A fragment that is in a committed version: its Lance id.
    Id(u64),
    /// A fragment a lease creates: the lease's generation (server-wide unique, §4.7
    /// "Counters") and n = 1, 2, 3, ... per (generation, table), assigned by the producer
    /// when it starts the fragment's base file (§4.2 "Base files"). Two producer stages of
    /// one lease may write one table, so base files may close out of n order; the
    /// coordinator therefore keeps the committed n of each (generation, table) as ranges. The base file is named
    /// `data/g<generation>-n<n>-<uuid>.lance`, so the coordinator recovers (generation, n) →
    /// Lance id from the head's base-file names (§5.3 step 2). Every node that gets the
    /// fragment's rows gets this name with them (`RowKind::Cells`, `FragmentEnd`,
    /// `DependsOn::Cells`), and `route` places it (§2.6, §4.2 "Who writes"). Only op files
    /// and `DependsOn::Cells` name a fragment after its Append is taken, and both only
    /// while some running op has not covered it, when it cannot be compacted (§4.2
    /// "Compaction"); a ref whose n is in the committed ranges (`fg.publishes`) but whose base file left
    /// the head was rewritten after every running op covered it (§5.2 step 5).
    Job { generation: u64, n: u32 },
}

/// Rows with lo ≤ `_pos` < hi (lexicographic on `list<int64>`), and `_call` = call when
/// set: the wire form of a node's delete (`Part.deletes`); the store wraps it as
/// `DeleteRows::Pos` (§2.3), so fg-protocol needs no Arrow type here.
#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct PosRange { pub lo: Vec<i64>, pub hi: Vec<i64>, pub call: Option<String> }

#[derive(Serialize, Deserialize, Clone)]
pub enum DependsOn {
    /// A pack in `blobs.lance`, by the node-chosen name. Met when the `blobs.lance`
    /// version holding the pack's rows is committed (invariant FRI 47, K-US1). What may run
    /// before a `DependsOn` is met is one rule for every variant (§5.4).
    BlobPack { pack: String },
    /// Every row of this job in `table` at positions ≤ pos is committed (s4 §4.3; LJ031, LJ033).
    Rows { table: String, producer: String, pos: u64 },
    /// The call's record has committed (UA015, UA085, US003, US091).
    Call { call: String },
    /// These fragments' `column` files are committed (US018, US020, US048, US085, US090).
    Cells { table: String, column: String, fragments: Vec<FragmentRef> },
}

#[derive(Serialize, Deserialize, Clone)]
pub struct PosRange { pub table: String, pub producer: String, pub lo: u64, pub hi: u64 }

/// The `Published` reply; matched to its publish by the stream key.
#[derive(Serialize, Deserialize, Clone)]
pub struct PublishAck {
    /// Per part, in part order: the version that took it, or None when the coordinator
    /// dropped it without committing it, which happens only to a part of a fenced
    /// generation (§5.6: the whole job was re-leased, and the new leases redo its rows from
    /// committed state). The node then just releases the part.
    pub versions: Vec<Option<u64>>,
    /// The coordinator's inline budget (20% of its link, §5.2 step 6) is full: the node
    /// writes its next inline parts as files itself until an ack says false (LT037).
    pub budget_full: bool,
}

/// Pushed by the coordinator on the node-control stream (§2.1) after each commit to the
/// nodes that need it. Two shapes (R8-N1):
/// - **full** (`fragments`, `rows`, `schema` filled within their caps) to the nodes that open
///   the version: nodes that follow the table, nodes serving SQL on it, a loop's live reader,
///   and nodes holding a lease that reads or writes the table when `schema` is set
///   (US010, US043, US054, LJ044, LJ054);
/// - **header only** (`fragments` and `rows` None) to the job's other nodes, which need only
///   the version and `ranges` (covering versions for cursors, s4 §4.3; job refs, §5.4).
/// Egress bound: a full notice is ≤ 256 KiB and goes to the nodes that serve or follow the
/// table, f of them; every other node gets ≤ 1 KB. Per table and commit ≤ f × 256 KiB +
/// n × 1 KB, and a table commits at most once per 2 CS steps, so at D (40 ms) with f = 4
/// and n = 100 ≤ 27 MB/s worst case, 0.1 MB/s for header-only fan-out at 100 nodes.
/// Every notice, edits included, goes out after its commit landed (§5.3 step 6); one
/// table's commits land one at a time, so notices of one table leave and arrive in commit
/// order. A notice never names a version that may not commit, so it needs no state field.
#[derive(Serialize, Deserialize, Clone)]
pub struct Committed {
    pub project: String,
    pub table: String,
    pub version: u64,
    pub ranges: Vec<PosRange>,
    pub job: Option<String>,
    /// The manifest delta, zstd: a `pb::ManifestDelta { removed: Vec<u64>, fragments:
    /// Vec<pb::DataFragment> /* added or changed, Lance's own protobuf */, manifest_size,
    /// index_section: Option<Vec<u8>> /* the version's index section when this commit
    /// changed it (an index delta, a merge, a drop): Lance's `IndexSection` bytes, a few
    /// KB (4.2 "Manifest bound": schema and index ≈ 6 KB) */ }` (fg's own message wrapping
    /// Lance's protobufs). The reader replaces its index section with it, so an index
    /// commit costs no `head` request on receipt or at the next query (R9-N7).
    /// The reader holds the previous version's `pb::Manifest` (from its lease or an earlier
    /// notice); it drops `removed`, replaces fragments by id, appends new ones, sets
    /// `version`, and opens with `with_serialized_manifest` (lance-13.0.0
    /// `dataset/builder.rs:295-299`) after `know_size(table, version, manifest_size)`
    /// (`S/session.rs:96`, kept), so no GET and no HEAD (R7-N1, R7-N2). A reader whose held version is
    /// not `version − 1` reads the version through `head` (§3.3). ≤ 256 KiB, else None and the reader asks `head`.
    pub fragments: Option<BodyIdx>,
    /// New rows ≤ 256 KB inline (follow edits, US046, LT004); one cap with req §6d P.
    /// For `system/calls_recent.lance`: the pending records (rows of property-only
    /// versions not yet in a fragment, §4.6 "calls_recent"), which SQL readers add to the
    /// version's rows.
    pub rows: Option<BodyIdx>,
    /// Set when this version changed the schema (new or widened fields, §4.2 "Types"):
    /// the new Arrow schema; the receiver raises its `OutputHead.schema_version`.
    pub schema: Option<(BodyIdx, u64 /* schema_version */)>,
}

/// What one node runs for one job (replaces `Message::Lease`, `P/message.rs:210`).
/// One message, always whole (R8-B3: `LeaseMore` is deleted). Within the field budgets
/// below it is ≤ 256 KiB and goes as `Chunk` frames over the path connections: ½ round
/// trip after idle. A lease past 256 KiB (only `inputs` and `files` can grow, with leased
/// fragments) goes whole as `Chunk` frames over the bulk connections, priced by the ramp
/// rule (§2.1): a 1 MiB lease at C after idle is ⌈log2(16 × 1 MiB / 187.5 MB + 1)⌉ = 1
/// round trip on the k_open connections, so ½ + ½. No gate lease passes 256 KiB: the
/// largest, LJ015's, is ≈ 206 KB (§8 Q15). Stages start when the whole message is in.
#[derive(Serialize, Deserialize, Clone)]
pub struct LeaseSpec {
    pub project: String,
    pub store: String,
    pub job: String,
    pub generation: u64,
    /// The job's plan with `graph` left empty: small, sent on every lease (≤ 16 KB; refresh
    /// slices go by reference: the slice SQL once per op; a `refresh=` `_id` list over
    /// 16 KB is uploaded as a blob and named by hash).
    pub plan: Box<JobPlan>,
    /// Hash of the project's `GraphSpec` and `CodeRef` (bundle). They are the same on
    /// every run of an unchanged script, so the node caches them by this hash (req §3 P6).
    pub graph_hash: Key,
    /// Sent only when the coordinator has not sent `graph_hash` to this node since it
    /// joined, and the node's `Hello.graphs` did not list it (§8 Q9).
    pub graph: Option<Box<GraphSpec>>,
    /// Nodes of `plan.graph` whose stages run here.
    pub stages: Vec<String>,
    /// Partition range [lo, hi] this node holds (None: a home lease of unsplit stages),
    /// the mode, and per input table the fragments (fragment mode) or tables (row mode) it
    /// reads, resolved by the coordinator (§5.8).
    pub partitions: Option<(u32, u32)>,
    /// Row mode after a rebalance (§5.8): only rows with `_pos` > this of the range.
    pub after: Option<Vec<i64>>,
    pub mode: SplitMode,
    pub fragments: BTreeMap<String, Vec<u64>>,
    /// Per input table: version and the manifest of only the leased fragments (s4 §6);
    /// ≤ 160 KB raw (≈ 460 entries of 348 B, risks-lance R5).
    pub inputs: BTreeMap<String, InputHead>,
    /// Per output table: the stored schema the node writes (§4.2 "Field ids", "Types").
    pub outputs: BTreeMap<String, OutputHead>,
    /// Op files of the leased fragments per table (≤ part of `inputs`' budget).
    pub files: BTreeMap<String, Vec<WireDataFile>>,
    /// Per op cache: version, unindexed fragments, tail keys (≤ 48 KB; `IndexPages`
    /// lookups go beside the lease on the bulk connections, never inside it).
    pub caches: BTreeMap<String, CacheHead>,
    /// Uncovered fragments per (table, consumer).
    pub coverage: BTreeMap<String, Vec<u64>>,
    /// `_pos` ranges for this node per output table, several per table, each with the
    /// producer id it is published under; a re-lease hands over the old leases' ranges and
    /// their committed prefix (UC008, UC010, UC013, US044, US082). With `peers` and
    /// `placement` ≤ 16 KB at 100 nodes.
    pub positions: BTreeMap<String, Vec<LeasedRange>>,
    /// True when an earlier generation of this job ran (a re-lease or a hand-off, §5.6):
    /// 1→N calls then send their parent's children range with their first new children,
    /// and calls without `resume=` withdraw an earlier attempt's committed yields (§4.2
    /// "1→N children", US015).
    pub rerun: bool,
    /// Per 1→N op of this lease, the leased fragments whose parents had the op computed
    /// before under another input or recipe, or that a `refresh=` slice covers (§4.2
    /// "1→N children"); empty on a first run.
    pub replace_children: BTreeMap<String, Vec<u64>>,
    /// Where every other stage of the job runs, for edges.
    pub peers: BTreeMap<String /* stage node id */, String /* address */>,
    pub placement: Vec<Placement>,   // kept, `P/control.rs:154`
    /// ≤ 4 KB.
    pub credentials: Option<BTreeMap<String, String>>,
    /// The job's secrets, sealed to this node; replaces `ControlPlane::secret` (UA041).
    /// With `values` ≤ 8 KB.
    pub secrets: BTreeMap<String, Sealed>,
    /// Result-blob hash of each `Value` the job reads (risks-fieldgraph R7b).
    pub values: BTreeMap<String, Key>,
    /// Blobs the lease's rows name that this node may lack, to prefetch (§4.4).
    pub blobs: Vec<Key>,
}

#[derive(Serialize, Deserialize, Clone, Copy)]
pub enum SplitMode { Home, Fragments, Rows }

#[derive(Serialize, Deserialize, Clone)]
pub struct LeasedRange { pub producer: String, pub range: Range<u64>, pub committed: u64 }

/// One lease a node still runs, in `Hello.leases` when the same node process reconnects
/// (§5.6 "Node rejoin"; a restarted process has a new `Hello.process_start` and reports
/// nothing). `positions` are the lease's `LeaseSpec.positions` as the node holds them now,
/// so a restarted coordinator can rebuild every leased `_pos` range and so the committed
/// prefix (R5-B3). ≤ 16 KB per lease, as in the lease.
#[derive(Serialize, Deserialize, Clone)]
pub struct LeaseReport {
    pub job: String,
    pub generation: u64,
    pub partitions: Option<(u32, u32)>,
    pub positions: BTreeMap<String, Vec<LeasedRange>>,
}

/// Pushed on the node-control stream when a peer's address changes without a re-lease:
/// a node of the job rejoined from a new address with the same process and its leases were
/// adopted (§5.6 "Node rejoin"; UC007, UC020). Rows are not rewound by it: every lease change that can lose rows is a whole re-lease
/// with new generations (§5.6), which brings new `Lease` messages instead.
#[derive(Serialize, Deserialize, Clone)]
pub struct Peers {
    pub job: String,
    pub generation: u64,
    pub peers: BTreeMap<String /* stage node id */, String /* address */>,
}

/// Today's sealed secret (`C/secrets.rs`), encrypted to the node's key.
#[derive(Serialize, Deserialize, Clone)]
pub struct Sealed(pub BodyIdx);

#[derive(Serialize, Deserialize, Clone)]
pub struct InputHead {
    pub version: u64,
    /// zstd of a filtered `pb::Manifest` (Lance's own protobuf, schema and properties
    /// included) whose `fragments` holds only the leased fragments (R7-N2, risks-lance
    /// R16). The node opens it with `with_serialized_manifest` (lance-13.0.0
    /// `dataset/builder.rs:295-299`).
    pub manifest: Option<BodyIdx>,
    /// The whole manifest file's size. Before the open the node calls
    /// `know_size(table, version, manifest_size)` (`S/session.rs:96`, kept) on its own
    /// session, whose `HeadsHandler` is installed on nodes too (§2.3), so
    /// `resolve_version_location` (`builder.rs:878`, answered by `named`, `S/session.rs:178`)
    /// makes no HEAD (R7-N1).
    pub manifest_size: u64,
    /// The bytes of the manifest file from its `index_section` offset to its end. The node
    /// writes them into its block cache as the tail range of that manifest path (the file's
    /// last bytes, `BlockCache::put_range(path, manifest_size − len, bytes)`), so Lance's
    /// index-section read (`read_manifest_indexes`, a ranged read at `index_section`) is a
    /// block-cache hit and makes no GET (R7-N2).
    pub index_section: Option<BodyIdx>,
    /// The uncovered input rows when the coordinator wrote them (edits, inline parts) and
    /// they total ≤ 256 KB within the lease's budget: the node makes no input GET (§9.5).
    /// In a `head` reply for `system/calls_recent.lance`: its pending records, as in
    /// `Committed.rows`.
    pub rows: Option<BodyIdx>,
}

/// The stored schema of a table this lease writes. Field ids are not sent: the
/// coordinator fills them at take (§4.2 "Field ids").
#[derive(Serialize, Deserialize, Clone)]
pub struct OutputHead {
    /// Arrow IPC schema of the stored columns, in stored order; empty for a new table.
    pub schema: BodyIdx,
    /// The table version of its last schema change (`Merge`).
    pub schema_version: u64,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct CacheHead { pub version: u64, pub unindexed: Vec<u64>, pub tail: Vec<TailKeys> }

/// Keys of one unindexed cache fragment the node has not yet received.
#[derive(Serialize, Deserialize, Clone)]
pub struct TailKeys { pub fragment: u64, pub keys: BodyIdx /* sorted 16 B keys, zstd */ }

/// Pushed beside the lease on the bulk connections, by segment name.
#[derive(Serialize, Deserialize, Clone)]
pub struct IndexPages { pub segment: String, pub lookup: BodyIdx /* page_lookup.lance bytes, zstd */ }

/// Where a blob's bytes are: a pack object and a byte range in it (§4.4).
#[derive(Serialize, Deserialize, Clone)]
pub struct BlobLoc { pub pack: String /* object path */, pub offset: u64, pub len: u64 }

pub enum VersionRef { Version(u64), Job(String), Call(String), Tag(String) }
/// The last committed yield of a call per bucket (wire type; fg-graph re-exports it).
pub struct YieldPoint { pub call: String, pub bucket: u32, pub pos: u64, pub yields_version: u64,
                        pub fragment: Option<BodyIdx> /* manifest entry of its fragment */ }
pub struct EdgeId { pub from: String, pub to: String, pub table: String }
/// Kinds of an edge message: Fresh, Replayed, Deleted, Settled(version) (follow settle marker
/// per (stage, generation), voided on re-lease, US090), ParentEnded{call} (UA057, US070),
/// Cells{fragment} and FragmentEnd{fragment, rows} (one writer per (fragment, op), §4.2;
/// `fragment` is a `FragmentRef`, so a fragment made on another node is named by its
/// `Job{generation, n}`, R7-B2), Blobs (a batch of (hash, bytes) of blobs ≤ 256 KiB named by
/// the next rows, §3.2 `Push`). Every row batch of a fragment's rows carries that
/// fragment's ref in the `Push` header (`fragment: Option<FragmentRef>`).
pub enum RowKind { Fresh, Replayed, Deleted, Settled(u64), ParentEnded { call: String },
                   Cells { fragment: FragmentRef }, FragmentEnd { fragment: FragmentRef, rows: u64 }, Blobs }
/// One frame of a split message (§3.1).
pub struct Chunk { pub pipe: u64, pub key: u64, pub index: u16, pub count: u16 }
pub enum Params { Positional(Vec<ScalarValue>), Named(BTreeMap<String, ScalarValue>) }
```

All types above derive `Serialize, Deserialize, Clone`. These are kept as they are today: `Progress` (`P/control.rs:73`), `CallRecord` (`:52`), `CallStatus` (`:19`), `Covered` (`:92`), `Placement` (`:154`), `WireError` (`P/message.rs:49`, + `ids: Option<Vec<String>>` for `DuplicateId`), `Resources` (`:61`), `BatchMode` (`:8`), `StreamStart` (`:25`) and `RankPlace` (`:41`). `CommitRecord` (`P/control.rs:7`) is deleted.

**Lease size.** The 256 KB bound is counted in raw bytes, because every binary field is a body row (Arrow IPC overhead ≈ 200 B of schema plus 8 B per row): `plan` ≤ 16 KB of JSON; `inputs` and `files` ≤ 160 KB; `caches` ≤ 48 KB; `positions`, `peers`, `placement` ≤ 16 KB at 100 nodes; `secrets` and `values` ≤ 8 KB; `credentials` ≤ 4 KB; `InputHead.rows` only within what is left. Sum ≤ 252 KB + < 1 KB of IPC framing ≤ 256 KB. With today's base64 (`P/graph.rs:710-728`) the same fields would be 1.33× larger; as JSON number arrays (today's `manifests`, `P/graph.rs:522-523`) 3.5×.

**`ControlPlane`** (kept trait, `P/control.rs:120-149`, new method set). The node runtime calls the coordinator only through this trait. In test mode `ProjectHost` implements it in-process; on a cluster `CoordLink` (`node/host.rs`) implements it over `Pipe<PublishLink>` and `Pipe<Control>`.

```rust
pub trait ControlPlane: Send + Sync {
    fn publish(&self, p: Publish, body: Option<RecordBatch>) -> BoxFuture<'_, Result<PublishAck>>;
    /// Fire and forget, at most once per second (req §6c).
    fn progress(&self, job: &str, generation: u64, p: Progress);
    /// Committed notices for this node, in the order of the node-control stream.
    fn committed(&self) -> tokio::sync::broadcast::Receiver<Committed>;
    /// Head of a table at a version or job ref, for node-side SQL and `FOR VERSION AS OF`;
    /// job refs resolve from memory or `table_versions`.
    fn head(&self, table: &str, at: Option<&VersionRef>) -> BoxFuture<'_, Result<InputHead>>;
    fn job_status(&self, job: &str) -> BoxFuture<'_, Result<Option<String>>>;
    fn is_cancelled(&self, job: &str) -> tokio::sync::watch::Receiver<bool>;
}
```

`reserve` is deleted: edits go client → coordinator (§3.3). `secret` is deleted: secrets ride the lease. The worker `secret`/`value` requests read the lease's copies on the node.

**Graph types (`graph.rs`).** They are kept with these changes:

- Kept unchanged: `GraphSpec` (`P/graph.rs:9`), `OpSpec` (`:30`), `ParamSpec` (`:70`), `OpOptions` (`:80`), `BatchSpec` (`:92`), `Cost` (`:102`), `Shape` (`:112`), `NodeSpec` and `NodeKind` (`:161`, `:169`), `ArgSpec` and `ArgValue` (`:223`, `:231`), `TableSpec` and `TableSource` (`:273`, `:298`), `Writer` and `WriterRows` (`:331`, `:344`), `SourceArm` (`:359`), `ColumnSpec` (`:369`), `WorkerSpec` (`:378`), `Target` (`:394`), `SliceSpec` (`:402`), `RunRequest` (`:410`), `CodeRef` (`:447`), `CallPlan` (`:605`), `LoopPlan` (`:635`), `BY_BUCKETS = 4096` (`:602`) and `DEFAULT_WORKER` (`:679`).
- Deleted (old data is reimported, README "Old data"): `OpSpec.legacy_op_key` (`P/graph.rs:38`), `legacy_key_base` and `legacy_key_rest` (`:182-184`), `RunRequest.keys_v2` (`:440-442`). `keep=` needs only catalog `kept` and `fg.ops.keeps` (memory note `keep-approved`); its legacy branch (`C/coordinator.rs:382`, `:425-471`, `py/graph/ops.py:278-300` `LEGACY_ONLY`) goes. `RunRequest` is otherwise kept, and gains `index: BTreeMap<String, Vec<IndexSpec>>`, `docs`, `stores` (UA045, UA049, UA050) and `bundle: Key` (hash only, UA091). Its binary fields (`blobs`, today base64 at `:430`) are body rows of the `submit` request.
- The "parent call ended" marker that lets a streaming LEFT JOIN on `_parent` emit childless parents is the edge message kind `RowKind::ParentEnded` (UA057, US070).
- `JobPlan` keeps the fields that describe *what* runs: `job_id`, `graph`, `listed`, `live_tables`, `fixed`, `recipes`, `refresh`, `slices`, `limit`, `follow`, `calls`, `loops`, `bundle`, `code`, `idle_ms` and `stores`.
  - Moved to `LeaseSpec`: `heads`, `manifests`, `files`, `blobs`, `cache_versions` and `coverage`. They describe *where* and *from which version* one node reads.
  - Deleted, with the commit log and partition chunks: `codes`, `declared`, `partition`, `split_rows`, `sizes`, `partitions`, `new_tables` and `split`/`SplitPlan`.
  - Kept methods: `refreshes`, `loop_of` and `cap` (`P/graph.rs:592`, `:660`, `:673`).
  - `CallPlan` gains `resume: BTreeMap<u32 /* by= bucket, 0 without by= */, YieldPoint>`: the last committed yield per bucket, recomputed from committed state on every re-lease (US005, US030, US031, US033, US037, US041, US051, US060, US085, UC011, UC012, UC014, UC017). The node then needs no `latest_call` request (§3.3); `latest_call` reads `calls` by `calls_by_base` alone (no `kept_calls` join).

### 2.3 `fg-store`

```rust
// layout.rs
pub struct Store { pub root: String, pub object_store: Arc<dyn ObjectStore>, pub cache: Arc<BlockCache> }
impl Store {
    pub async fn open(uri: &str, creds: Option<&Credentials>, cache: Arc<BlockCache>) -> Result<Store>;
    pub fn table_uri(&self, table: &str) -> String;        // <root>/tables/<t>.lance  (S/layout.rs:784)
    pub fn cache_uri(&self, op: &str) -> String;           // <root>/cache/<op>.lance  (:789)
    pub fn system_uri(&self, name: &str) -> String;        // <root>/system/<name>.lance (:454)
    pub fn blobs_uri(&self) -> String;                     // <root>/blobs.lance (:198)
    pub fn pack_path(&self, name: &str) -> Path;           // <root>/blobs/<first hex digit of name>/<name>.pack (§4.4)
    pub async fn write_contract(&self) -> Result<()>;     // _fieldgraph.json, contract 4 as today (FRI 5); no refusal of old stores
    pub async fn claim_commits(&self, owner: &str) -> Result<()>;   // _coordinator.json (:616)
    pub async fn check_not_claimed(&self) -> Result<()>;  // (:626)
}

// tables/mod.rs, tables/open.rs
pub struct Tables { /* store, heads: Mutex<HashMap<String, Head>> (coordinator only) */ }
/// The head the coordinator commits on. `dataset` is reused for the next commit, so Lance
/// reads nothing back (risks-lance R3 (d)); `rows` answers row counts (UA074);
/// `manifest.len()` is the measured manifest size the fragment rule of §4.2 uses.
pub struct Head { pub version: u64, pub manifest: Bytes, pub schema: SchemaRef /* with Lance field ids */,
                  pub schema_version: u64, pub dataset: Dataset, pub rows: u64 }
impl Tables {
    pub fn new(store: Arc<Store>) -> Self;
    pub async fn head(&self, table: &str) -> Result<Head>;                 // one read, then memory
    /// `know_size` first, `index_section` into the block cache, then
    /// `with_serialized_manifest`: no LIST, HEAD or GET (§2.2 `InputHead`). Node and
    /// coordinator alike install `HeadsHandler` on their session.
    pub async fn open(&self, table: &str, at: &InputHead, body: &Body) -> Result<Dataset>;
    pub async fn declare(&self, table: &str, schema: SchemaRef, kind: TableKind) -> Result<Head>;
    /// Job tags: one put-if-absent of `_refs/tags/<tag>.json`, Lance's own `TagContents`
    /// (`lance-13.0.0/src/dataset/refs.rs:758`) serialized by serde, beside the manifest,
    /// no HEAD (risks-lance R10).
    pub async fn tag_put(&self, table: &str, tag: &str, version: u64, manifest_size: u64) -> Result<()>;
    pub async fn tag_delete(&self, table: &str, tag: &str) -> Result<()>;  // failed manifest, drop job (UD042, UD044)
    pub async fn tag_move(&self, table: &str, tag: &str, version: u64) -> Result<()>;   // refs.rs:268, fgref.* and literal-* (sync_literal)
    pub async fn versions(&self, table: &str) -> Result<Vec<VersionInfo>>;
    pub async fn copy_to(&self, table: &str, dest: &Store) -> Result<()>;  // `store=` move (UD062, UA048)
}
pub enum TableKind { Editable, Output, Cache, System, Blobs, External }

// tables/write.rs (node and coordinator). Files carry no Lance field ids (§4.2 "Field ids").
/// Columns in `out`'s stored order; each column cast to its stored type when the values
/// fit (`schema::cast_unified`); a column whose values need a wider type is written at
/// `unify(stored, batch)` and the part gets `Part.schema` (§4.2 "Types").
pub async fn write_fragment(store: &Store, table: &str, out: &Schema, rows: RecordBatch) -> Result<(FileRef, Option<SchemaRef>)>;
pub async fn write_cells(store: &Store, table: &str, out: &Schema, fragment: FragmentRef, op: &str,
                         cells: RecordBatch /* op columns + __fg_key_* + __fg_recipe_* */) -> Result<(FileRef, Option<SchemaRef>)>;
/// Coordinator only, at take (§5.3 step 2.3): the offsets of the rows `which` names in the
/// head plus the parts of lower seq taken earlier in the same cycle, never the deleting
/// part's own rows or later ones. For `Pos` it reads `_pos` and `_call` only of the head
/// fragments whose `_pos` bounds (§5.1) overlap [lo, hi) and of the earlier parts' files
/// (inline rows in memory; a node file by one ranged GET), block cache first.
pub async fn resolve_deletes(head: &Head, earlier: &[TakenPart], which: &DeleteRows) -> Result<Vec<FragmentDeletes>>;
/// Rows to delete in one fragment, as offsets in the fragment's current post-image.
/// Coordinator only: built at take by `resolve_deletes` and the upsert check (§5.2 step 3,
/// §5.3 step 2.3); no node sends offsets.
#[derive(Clone)]
pub struct FragmentDeletes { pub fragment: FragmentRef, pub offsets: Vec<u32> }
pub enum DeleteRows {
    Ids(StringArray),             // editable delete (coordinator)
    /// A node's `PosRange` (§2.2). A `drop_after` withdrawal is `{lo: first withdrawn
    /// position, hi: the end of the call's producer range, call: Some(call)}` (US014,
    /// US015); a 1→N parent's old children are `{lo: P, hi: P with its last element + 1,
    /// call: None}`, P the parent's `_pos`, since a child's `_pos` is P ++ [index]
    /// (`docs/design.md` "Order", `S/tables/columns.rs:140` `pos_array`) (R10-B2).
    /// Replaces `CallAfter`.
    Pos(PosRange),
    Keys(FixedSizeBinaryArray),   // cache `__fg_key IN` (UD013, UD014)
    Source(String),               // a writer's rows by `_source` (UD041)
    Job(String),                  // a dropped job's rows (UD042, LJ036)
}
/// A part taken into the cycle being built, with its inline rows when it has them.
pub struct TakenPart { pub part: Part, pub inline: Option<RecordBatch> }
/// The stored value of rows not yet done, read by `__fg_key_<c>` (s4 §5 "merged_with_old").
pub async fn merged_with_old(ds: &Dataset, fragment: u64, op_fields: &[String], cells: RecordBatch) -> Result<RecordBatch>;
/// Coordinator only. Checks every `_id` of an update or delete exists through `__fg_id_idx`
/// and names the missing ones (UD027, UD030, UA044); an append goes through the same
/// duplicate and upsert check as a node part (§5.2 step 3); reads unchanged columns for a
/// partial update. The data file PUT runs before the cycle's manifest PUT; no transaction file is written (§5.3).
/// Append → `PartKind::Append`. Update → `PartKind::Update`: deletion file for the old rows
/// ∥ a file of the new rows with the same `_id` and `_pos` values, one version (a partial
/// update first reads the unchanged columns of the named rows). Delete → `Delete`.
/// Request counts: §9.2.
pub async fn write_edit(head: &Head, store: &Store, edit: Edit, positions: Range<u64>) -> Result<Part>;
pub enum Edit { Append(RecordBatch), Update(RecordBatch /* _id + columns */), Delete(Vec<String> /* _id */) }
/// `p.table(name, rows)` on a literal: the `_id` diff against the stored rows (UD031);
/// on success it moves `literal-<hash24>` to the new version and deletes every other
/// `literal-*` tag of the table (C6, §9.7).
pub async fn sync_literal(head: &Head, rows: RecordBatch, hash: Key) -> Result<Option<Vec<Part>>>;

// tables/schema.rs (reused rules of S/tables/schema.rs; the cast of S/tables/handle/retype.rs)
pub fn unify(a: &DataType, b: &DataType) -> Option<DataType>;     // S/tables/schema.rs:15
pub fn cast_unified(col: &ArrayRef, to: &DataType) -> Result<ArrayRef>; // :181; refuses an int beyond 2^53 into Float64 (C8)
/// Rewrites one data file with `columns` cast to `to` (GET the file's ranges, cast, PUT a
/// new file); returns its `FileRef` (§4.2 "Types").
pub async fn cast_file(store: &Store, file: &WireDataFile, to: &Schema) -> Result<WireDataFile>;

// tables/read.rs
pub fn scan(ds: &Dataset, columns: &[String], filter: Option<&str>, order: Order) -> Result<SendableRecordBatchStream>;
pub enum Order { Any, Pos }
pub async fn by_ids(ds: &Dataset, ids: &StringArray, columns: &[String]) -> Result<RecordBatch>;
/// Committed rows with these `_id`s: (row address, `_pos`, `_job`, `_parent`), through
/// `__fg_id_idx` pages and the in-memory tail (kept, `S/tables/handle/read.rs:332-358`).
pub async fn existing_rows(ds: &Dataset, ids: &[&str]) -> Result<HashMap<String, (u64, Origin)>>;
pub async fn changed_ids(old: &Dataset, new: &Dataset) -> Result<Changes>; // lookup-join re-join (design §4 table)

// tables/compact.rs, tables/indexes.rs
/// Compaction and op-file merge of §4.2 "Compaction": plans groups from the held head over
/// fragments no lease holds and every running writer has covered (`open`), reads them and
/// PUTs the new files outside the table's commit slot, and returns the groups. They are
/// queued as `Publisher::submit_rewrites` and ride the table's next `Update` cycle (§5.3
/// step 2); coverage moves by `Coverage::carry` when that cycle commits (UD024).
pub async fn compact(tables: &Tables, table: &str, open: &BTreeSet<u64>) -> Result<Vec<RewriteGroup>>;
pub const FRAGMENT_ROWS: u64 = 1 << 21;   // default target; 1 << 22 past 200 KB of head manifest (§4.2)
pub const BLOCK_ROWS: u64 = 1 << 16;      // coverage-digest unit (§4.2)
/// `__fg_id_idx`: created once a table has 50k rows; then a delta after every cycle that
/// added rows with ids by value or rewrote fragments of a table with ids by value, and for
/// other tables when ≥ 65,536 rows are unindexed (§4.2 "Indexes"). A delta reads the `_id`
/// column of the fragments it covers and also writes the segment's membership filter
/// (`IdFilter`, PUT to `_fg/idbloom/<segment uuid>.bin` beside the index files, R7-B5).
pub async fn index_ids(tables: &Tables, table: &str) -> Result<Option<CommitBatch>>;
/// A blocked Bloom filter over one `__fg_id_idx` segment's ids: 10 bits per id, 7 hashes
/// in one 512-bit block chosen by the id's xxh3 (false-positive rate ≈ 1%). An id the
/// filter rejects is not in the segment, so its page is never read.
pub struct IdFilter { /* segment, blocks: Bytes */ }
impl IdFilter {
    pub fn build(segment: &str, ids: &StringArray) -> IdFilter;
    pub fn may_contain(&self, id: &str) -> bool;
}
pub async fn index_column(tables: &Tables, table: &str, column: &str, kind: IndexKind) -> Result<CommitBatch>;
pub async fn drop_index(tables: &Tables, table: &str, column: &str) -> Result<CommitBatch>; // `index=` without the column (UA049)
pub enum IndexKind { BTree, Zone }
pub struct IndexSpec { pub column: String, pub kind: IndexKind }

// commit.rs: Lance side of the group commit (coordinator only)
/// Everything one cycle commits to one table. It is always exactly one Lance transaction,
/// so one version (R5-B4):
/// - `maintenance` set: that maintenance transaction alone (nothing else in the batch);
/// - else `new_fields` non-empty: one Lance `Merge` carrying the whole cycle: the schema with
///   the new fields; every fragment of the head, each touched one as its post-image (new
///   deletion file, op files added, replaced fields tombstoned); this cycle's new fragments
///   with new ids. Lance allows this: `Merge` validation checks only that every original
///   fragment is kept with its `physical_rows` (lance-table-13.0.0
///   `src/transaction/validate.rs:204-252`) and that field bindings are kept (`:257-357`;
///   new ids on new paths are not checked); "Deletion file changes alone are not treated as
///   rewrites" (`:177-183`); the build takes the fragments as given, new ids included
///   (`manifest_build.rs:1183-1221`), and withdraws index coverage per fragment only for
///   fields whose file changed (`index_maintenance.rs:440-465`). `preserves_nullability` =
///   true (every new field is nullable; nothing changes type here, widening is
///   `Maintenance::Widen`). `Merge` conflicts with any concurrent commit
///   (`lance-13.0.0 src/io/commit/conflict_resolver.rs:1647-1648`); the table's queue is the
///   only writer, so that is the outside-writer case of §5.3 step 5;
/// - else one Lance `Update`: one post-image per touched fragment (its new deletion file and
///   every op file merged, replaced fields tombstoned), `fields_modified` = op fields added
///   or replaced, new fragments in `new_fragments` (risks-lance "R8 settled").
///   `fields_modified` is one list for the transaction, and Lance applies it to every
///   fragment the `Update` touches (`index_maintenance.rs:95-130`): a fragment that only
///   gets a deletion file in the same cycle loses index coverage of those op fields too. The
///   data stays correct (an unindexed fragment is scanned) and the next index delta covers
///   it again, off the path (R5-N5).
pub struct CommitBatch {
    pub table: String,
    pub job: Option<String>,                    // `fg.job` property on every txn (invariant 37)
    pub appends: Vec<FileRef>,                  // new fragments, all their files
    pub op_files: Vec<FileRef>,                 // op files of fragments, resolved to Lance ids at build
    /// Compaction, op-file merge and pack-row rewrites that ride this `Update` (§4.2
    /// "Compaction"): each old fragment goes to `removed_fragment_ids`, each new one to
    /// `new_fragments` (lance-table-13.0.0 `manifest_build.rs:798-830` drops removed ids
    /// and keeps nonzero new ids, `:125-138`). Never in a `Merge` cycle (`Merge` keeps every
    /// fragment, `validate.rs:204-252`): there the groups wait for the next `Update`.
    pub rewrites: Vec<RewriteGroup>,
    pub deletes: Vec<FragmentDeletes>,          // merged after the appends (a `drop_after` may name them)
    pub updates: Vec<UpdatePart>,               // editable updates, re-appends, upserts, 1→N refresh
    pub new_fields: Vec<Field>,                 // fields the head lacks (first cells of a new column, a struct's new child)
    pub maintenance: Option<Maintenance>,
    pub properties: BTreeMap<String, String>,   // section 4.6
    pub records: Records,                       // `fg.calls`/`fg.covered` of this commit (§4.6)
}
pub struct UpdatePart { pub deletes: Vec<FragmentDeletes>, pub appends: Vec<FileRef> }
pub struct Records { pub calls: Vec<CallRecord>, pub covered: Vec<Covered> }
/// Coordinator-made commits; all go through the same per-table queue.
pub enum Maintenance {
    AddColumns(Vec<Field>),                      // a `Merge` with no files: `declare` of typed columns (4c.6)
    Widen(Widen),                                // a column changes type (§4.2 "Types" rule 2): one `Merge`
    Records(Vec<CallRecord>),                    // `calls_recent`: an `Append` of no fragments whose `fg.calls` property holds every pending hit-only job's records (§5.5 step 5)
    CreateIndex(IndexDelta),                     // __fg_id_idx, hash_idx, btree, zone, cache deltas (UD064, UD065)
    DropIndex(String),                           // UA049
    DropColumns(Vec<String>),                    // `del t[col]` once unused (UD049)
    Overwrite(SchemaRef),                        // `p.drop(table)`: empty latest version (UD040; a cache drop is a tombstone, then a `Delete`, UD043)
    Restore(u64),                                // version copy (UD044)
}
/// One rewrite: `old` fragments as they were read (id, deletion-file id, data-file paths),
/// `new` fragments written from them with the deleted rows left out (UD024, UD050, UD066).
/// At take the group is dropped, and planned again from the new head, if any old fragment's
/// entry in the head differs from `old` (a delete, an op file or a rewrite landed since the
/// read) or a part of the same cycle touches it (R8-B1: Lance replaces fragments by id and
/// checks nothing, `index_maintenance.rs:732-777`).
pub struct RewriteGroup { pub old: Vec<ReadFragment>, pub new: Vec<FileRef> }
pub struct ReadFragment { pub id: u64, pub deletion_file: Option<u64>, pub files: Vec<String> }
/// One top-level column at a new type. `files` has exactly one entry per fragment of the
/// head (Lance requires the new field ids in every fragment, `validate.rs:330-353`): the
/// cast values for a fragment that holds the column, an all-null file for one that does not.
/// The old ids are tombstoned (-2) in the old files; `preserves_nullability` = false.
pub struct Widen { pub column: String, pub to: arrow_schema::Field, pub files: Vec<(u64 /* fragment */, WireDataFile)> }
pub struct IndexDelta { pub index: String, pub segment: String, pub files: Vec<String>, pub fragments: Vec<u64> }
pub struct Committer { /* heads in memory, HeadsHandler per table */ }
impl Committer {
    pub fn new(tables: Arc<Tables>) -> Self;
    /// Builds the one transaction of `batch` on the head and commits it. Before building,
    /// it fills `fields`/`column_indices` of every node file from the head schema (plus
    /// `new_fields`) by column name with `lance_file::versions::data_file_columns`
    /// (lance-file-13.0.0 `src/versions/mod.rs:215`), and gives every new fragment its Lance
    /// id: max(`max_fragment_id`) + 1 onward in append order (risks-lance R9), set on the
    /// fragment so Lance keeps it (`manifest_build.rs:125-138` assigns only id 0). A
    /// `FragmentRef::Job{g, n}` resolves through the head's base-file names
    /// (`g<g>-n<n>-…`), or to an Append of the same cycle (appends are built first).
    /// `HeadsHandler` awaits `writes` (the inline data PUTs of the cycle's parts, started at
    /// receipt, and the records sidecar) before it PUTs the manifest (risks-lance R2).
    /// **No transaction file is written (R7-N4).** Lance always writes one: the switch is
    /// test-only (`with_transaction_file_disabled`, lance-13.0.0 `src/dataset.rs:4151-4155`,
    /// called at `src/io/commit.rs:461`), and the manifest then names it in
    /// `transaction_file` (`:527-528`). But every reader takes the inline copy first
    /// (`read_transaction_from_storage`, `src/dataset.rs:1293-1310`;
    /// `read_manifest_transaction`, `src/io/commit.rs:334-356`, the conflict path's reader
    /// via `:281`) and reads the file only when the manifest has no `transaction_section`;
    /// the other non-test uses only list the name (`dataset/files.rs:92`) or mark it for
    /// Lance's cleanup (`dataset/cleanup.rs:672`), which fg never runs (risks-lance R3); Lance inlines every transaction up to
    /// 20 MiB (`src/io/commit.rs:403`, `:1681`), and fg's stay far below it (§4.2 "Manifest
    /// bound"). So `BlockWrap` answers a PUT of an inline-sized `_transactions/*.txn` object
    /// (`is_inline_transaction`, `S/disk.rs:573-578`, kept) with Ok and sends nothing, and
    /// answers a later delete of it (`cleanup_transaction_file`, `src/io/commit.rs:190-214`)
    /// with Ok. A reader outside fieldgraph that opens such a version reads the inline copy
    /// too. So a commit is data (when it has data PUTs), then the manifest; a commit with no
    /// data file (`Maintenance::Records`, `AddColumns`, `DropIndex`) is one step, one request.
    /// Returns the version.
    pub async fn commit(&self, batch: CommitBatch, writes: Vec<JoinHandle<Result<()>>>) -> Result<u64>;
}
/// Reused: `HeadsHandler` (`S/session.rs:155-345`), the listing handler that answers
/// latest-version and version-exists from memory (risks-lance R1); installed on nodes as
/// well as on the coordinator, so a node's open of a version whose size it was told makes
/// no HEAD (R7-N1). New: `arm(table,
/// writes)` stores the futures its `commit` awaits before the manifest PUT. Settings on
/// every coordinator commit (risks-lance R3): `with_skip_auto_cleanup(true)`,
/// `LANCE_USE_VERSION_HINT=0` (also in test mode, set by `_native`, §6.7), the `Head.dataset` reused. A `CommitConflict` re-reads the
/// head once through the default listing. Conflicts are matched by Lance error variant.
pub use crate::session::HeadsHandler;

// cache/*
pub fn cell_keys(base: &Key, args: &[ArrayRef], extra: &[Key], rows: usize) -> Vec<StoredKey>; // reused, S/cache/keys.rs:225
pub struct OpCache { /* op, uri, head */ }
pub struct Probe { pub hits: Vec<Option<u32>> /* row → index in values */, pub values: RecordBatch }
impl OpCache {
    pub fn open(store: &Store, op: &str, head: &CacheHead, body: &Body) -> Self;
    /// Index page (disk cache) + unindexed tail. Segments are searched in parallel; deletion
    /// vectors are read only where a row was found; a small first batch; a whole segment is
    /// read when probes exceed its pages / 8 (LJ005, LJ014, LT006). `Blobs::locate` uses the
    /// same code on `blobs.lance` `hash_idx`.
    pub async fn probe(&self, keys: &[StoredKey]) -> Result<Probe>;
    pub fn entries(op: &str, table: &str, column: &str, keys: &[StoredKey], ids: &StringArray,
                   job: &str, values: ArrayRef, index: Option<&UInt32Array>) -> Result<RecordBatch>;
    /// Coordinator, during the job as well as after the reply: when ≥ 65,536 entries are
    /// unindexed and no delta of this cache is in flight, a delta segment with
    /// `OptimizeOptions::append()` (`num_indices_to_merge: Some(0)`,
    /// `lance-index-13.0.0/src/optimize.rs:78-84`), which indexes every fragment unindexed at
    /// that moment; so a delta is not a fixed 65,536 entries, and a queue that falls behind
    /// makes bigger deltas, never more of them. `merge(k)` tiers keep ≤ 8 live segments
    /// (risks-lance R14). No membership filter (LT005's bloom idea is dropped).
    pub async fn index_delta(&self) -> Result<Option<(CommitBatch, IndexPages)>>;
}

// coverage.rs (coordinator memory, persisted in the catalog `coverage` table)
pub struct Coverage { /* (table, consumer) → fragment → Covered; uncovered set per (table, consumer) */ }
/// A fragment key: a Lance fragment id or an external file path (UD072, LJ009).
pub enum FragKey { Id(u64), Path(String) }
impl Coverage {
    pub fn load(rows: Vec<Covered>) -> Self;
    /// Read from the maintained uncovered set, updated at commit: O(uncovered), not
    /// O(fragments) (LJ007, US051).
    pub fn uncovered(&self, table: &str, consumer: &str, base: &Key, version: u64) -> Vec<FragKey>;
    /// Fragments with failed rows get no row (UD021).
    pub fn record(&mut self, rows: &[Covered]);
    pub fn carry(&mut self, table: &str, rewrites: &[RewriteGroup]);           // compaction (UD024)
    pub fn remove(&mut self, table: &str, consumer: Option<&str>, column: Option<&str>); // drop (UD040, UD043, UD049)
    /// Per 65,536-row block: the block's deletion offsets (from deletion files the
    /// coordinator wrote and keeps on its disk) and the fragment's per-field file paths,
    /// never rows (UD003, UD004, UD006, UD028). A one-row delete re-probes 65,536 keys.
    pub fn digest(fragment: &lance_table::format::Fragment, block: u32, columns: &[String]) -> Key;
}

// blobs.rs (§4.4)
pub struct Blobs { /* store, BlockCache, location cache */ }
impl Blobs {
    /// One pack object of concatenated blob bytes (one PUT, multipart over 16 MiB) and its
    /// `blobs.lance` rows (hash, pack, offset, len, written) as an Append part's rows.
    pub async fn put_pack(&self, blobs: Vec<(Key, Bytes)>) -> Result<(PackFile, RecordBatch)>;
    /// Streams a file to the store as one pack through `Pipe<StorePut>`; a local store
    /// takes it by rename or hard link (US019, UD054, LJ021).
    pub async fn put_file(&self, path: &Path, hash: Key) -> Result<(PackFile, RecordBatch)>;
    /// Which hashes are already committed (UD052, UD056): the `hash_idx` probe.
    pub async fn known(&self, hashes: &[Key]) -> Result<Vec<bool>>;
    /// Where each blob is: the location cache, else the `hash_idx` probe and the row's
    /// (pack, offset, len); all hashes of a batch in one step (§4.4).
    pub async fn locate(&self, hashes: &[Key]) -> Result<Vec<Option<BlobLoc>>>;
    /// Adds rows to the location cache (packs this node wrote or read, and `loc`s that
    /// producers sent with hashes).
    pub fn learn(&self, rows: &RecordBatch);
    pub fn fetch(&self, peers: &[String]) -> Pipe<BlobFetch>;
    pub async fn path(&self, hash: &Key) -> Result<PathBuf>;                     // node disk cache path
    /// gc: rewrite pack objects whose live share fell under half (UD050): new pack
    /// objects and the rewrite groups of their rows (ride the next `blobs.lance` cycle),
    /// plus a Delete part of the dead hashes. The dead hashes enter the coordinator's
    /// deleted-hash set when that Delete is queued (§4.4 "gc").
    pub async fn prune(&self, live: &KeySet) -> Result<(Vec<RewriteGroup>, Option<Part>)>;
}
pub struct PackFile { pub name: String, pub path: String, pub hashes: Vec<Key>, pub bytes: u64 }

// disk.rs
pub struct BlockCache { /* root, limit (FG_DISK_CACHE, default 64 GiB), per-project directories */ }
impl BlockCache {
    pub fn open(root: &Path, limit: u64) -> Result<Arc<Self>>;
    pub fn wrap(self: &Arc<Self>) -> Arc<dyn lance::io::WrappingObjectStore>; // BlockWrap, S/disk.rs:551
    pub fn read_ahead(self: &Arc<Self>, store: &Store) -> Pipe<StoreRead>;   // 16 MiB blocks
    pub fn pin(&self, path: &str) -> Pin;    // unpinned on drop; `disk_cache` tables get a priority class (UD059, UC066)
    /// LRU by mtime, `disk_cache=True` tables last; envs and images go only when the disk has
    /// under 10% free. A spill that would pass `FG_DISK_CACHE` pauses its writer with that
    /// reason in `fg.edges`; a real ENOSPC fails the job with the OS error's text
    /// (`Publish.error`), never a hang (UC078, LT049).
    pub async fn sweep(&self) -> Result<u64>;
}
/// Coordinator only, cluster only: `__fg_id_idx` pages of tables that take edits or ids by
/// value, outside the LRU, with each segment's `page_lookup` decoded in memory, every
/// `page_data` file's metadata cached, and each segment's `IdFilter` in memory (§4.2
/// "Indexes"). Pages missing locally are read through `Pipe<StoreRead>` and kept; filters
/// are GET from `_fg/idbloom/` (one request per segment); `refill` runs in the background
/// after start. A segment without its filter yet is probed by page, as before.
pub struct IdPages { /* root, per table: segments, decoded lookups, page metadata, filters */ }
impl IdPages {
    pub fn open(root: &Path) -> Result<Arc<Self>>;            // rebuilds lookups from local files, no store request
    pub fn refill(self: &Arc<Self>, tables: &Tables) -> JoinHandle<()>;
}

// catalog/db.rs (section 4.7 lists the tables)
pub struct Catalog { /* sqlx AnyPool, transactions in flight */ }
impl Catalog {
    pub async fn open(url: &str) -> Result<Catalog>;
    /// A transaction that is not synced (§4.7 "Sync mode"). Reads issued while one is in
    /// flight wait for it, so a reader after a reply sees what the reply implied.
    pub async fn begin(&self) -> Result<CatalogTx<'_>>;
    /// Reserves `[upto, upto + size)` of the counter `name` in a synced transaction
    /// (`synchronous=FULL` / `synchronous_commit = on`); used for the generation, `_pos` and
    /// tombstone counters (§4.7 "Counters").
    pub async fn reserve_block(&self, project: &str, name: &str, size: u64) -> Result<Range<u64>>;
    // reads
    pub async fn job(&self, project: &str, id: &str) -> Result<Option<JobRow>>;
    pub async fn jobs(&self, project: &str, limit: usize) -> Result<Vec<JobRow>>;
    pub async fn find_call(&self, project: &str, call_key: &Key) -> Result<Option<CallRow>>;
    pub async fn latest_call(&self, project: &str, base: &Key) -> Result<Option<CallRow>>;
    pub async fn recipes(&self, project: &str) -> Result<Vec<RecipeRow>>;
    pub async fn ops(&self, project: &str) -> Result<Vec<OpRow>>;
    pub async fn coverage(&self, project: &str) -> Result<Vec<Covered>>;
    pub async fn kept(&self, project: &str) -> Result<Vec<KeptRow>>;
    // ... one getter per table of section 4.7
}
impl CatalogTx<'_> {
    pub async fn insert_job(&mut self, row: &JobRow) -> Result<()>;
    pub async fn set_job_status(&mut self, project: &str, job: &str, status: &str, error: Option<&str>) -> Result<()>;
    pub async fn record_calls(&mut self, project: &str, calls: &[CallRecord]) -> Result<()>;
    pub async fn record_versions(&mut self, project: &str, rows: &[VersionRow]) -> Result<()>;
    pub async fn record_coverage(&mut self, project: &str, rows: &[Covered]) -> Result<()>;
    pub async fn define_recipe(&mut self, row: &RecipeRow) -> Result<()>;
    pub async fn record_op(&mut self, row: &OpRow) -> Result<()>;
    pub async fn commit(self) -> Result<()>;
}
pub struct VersionRow { pub table: String, pub seq: u64, pub version: u64, pub job: Option<String>, pub kind: VersionKind,
                        pub manifest_size: u64, pub rows: u64, pub columns: Vec<String>, pub added: Vec<String>, pub removed: Vec<String> }
pub enum VersionKind { Job, Edit, Compact, Index, Drop, Gc }

// sql/*
/// What SQL needs from the catalog. The coordinator implements it on `Catalog`; a node
/// implements it with `ControlPlane::head`/`job_status` and the lease's recipes and view
/// definitions, so nodes hold no catalog and make no catalog query (UD068; O1, §9.5).
/// `sql/refs.rs` raises `VersionGone{job}`, "job is running", "not a call" (UD036, UD047,
/// US016) and resolves job refs from `table_versions` (LJ057).
pub trait CatalogView: Send + Sync {
    fn head(&self, table: &str, at: Option<&VersionRef>) -> BoxFuture<'_, Result<InputHead>>;
    fn job_status(&self, job: &str) -> BoxFuture<'_, Result<Option<String>>>;
}
pub use fg_protocol::{VersionRef, Params};
pub struct SqlEngine { /* DataFusion SessionContext, Tables, CatalogView, external providers */ }
impl SqlEngine {
    pub fn new(tables: Arc<Tables>, catalog: Arc<dyn CatalogView>, project: &str) -> Self;
    pub async fn sql(&self, query: &str, params: &Params) -> Result<SendableRecordBatchStream>;
    /// A view's SQL over in-memory inputs (set-based views at their end, s4 §3.3).
    pub async fn sql_over(&self, query: &str, inputs: BTreeMap<String, MemTable>) -> Result<SendableRecordBatchStream>;
}
/// `monotone` is false when a query reads one table twice (C4) or has an outer join (C3);
/// an outer join streams only as a plain LEFT JOIN of children on `_parent` = `_id` whose
/// children table is the output of a 1→N op of the parent table in the same job, since only
/// that op sends `RowKind::ParentEnded`, on which a childless parent is emitted (UA057,
/// US070). Children from a writer, a source, an edit or an earlier job, an aggregate, and
/// every other outer join are set-based (C3) (§9.7). `classify` sees SQL only and marks the
/// pair; the planner, which knows the graph, makes it set-based when the children are not
/// such an output.
pub fn classify(sql: &str) -> Result<ViewShape>;                 // S/sql/classify.rs:42
pub enum ViewShape { RowLocal { arms: Vec<Arm>, union: bool, monotone: bool }, SetBased { reason: String } }
pub fn normalized_sql(sql: &str) -> String;                       // rewrite.rs, key of a view; unquoted identifiers folded to lower case
pub fn referenced_tables(sql: &str) -> Result<Vec<String>>;

// system.rs
pub fn register_system(ctx: &SessionContext, catalog: &Catalog, tables: &Tables, fleet: Arc<dyn Fleet>);
/// Each method takes the caller's `Access` (UC058). A job being cancelled shows as
/// `running` in `fg.jobs`; there is no `cancelling` status (UC073, risks-fieldgraph K6).
pub trait Fleet: Send + Sync {
    fn edges(&self, who: &Access) -> RecordBatch;
    fn projects(&self, who: &Access) -> RecordBatch;
    fn nodes(&self, who: &Access) -> RecordBatch;
}

// gc.rs: plans only; every commit goes through the per-table queue
pub const GC_INTERVAL: Duration = Duration::from_secs(3600);   // the hourly timer (UD042-UD044)
/// Retention pass (`fg gc [target]`, hourly): deletes collected jobs' tags first (risks-lance
/// R18), then returns the commits to queue. Spares files named by queued or in-flight parts
/// and by uncommitted node PUTs (`Publisher::live_files`, UD048, LJ061), and every file the
/// current head manifest names (`Head.manifest`, in memory: 0 requests), so a lost catalog
/// row can never make it delete a file the head reads (R8-B2); uses the per-version file
/// list in `table_versions.files` instead of reading manifests (LJ060). Lists each
/// table's `data/` prefix and `blobs/` once per run and deletes files older than
/// `FG_RETENTION` that no version, no head and no live part names (files PUT and never
/// published).
pub async fn collect(tables: &Tables, catalog: &Catalog, project: &str, target: Option<&str>, now: SystemTime) -> Result<(Vec<CommitBatch>, Collected)>;
/// The `p.gc()` report, returned as that dict (`__init__.pyi:236-238`).
pub struct Collected { pub jobs_collected: u64, pub jobs_forgotten: u64, pub versions_removed: u64, pub bytes_removed: u64,
                       pub cache_entries_removed: u64, pub blobs_removed: u64, pub copies_removed: u64,
                       pub workers_removed: u64, pub columns_dropped: u64 }
/// `p.drop(name)`: a table or view (an `Overwrite` with an empty version), `cache:<op>`
/// (a durable tombstone increment, then a `Delete` of every fragment), or a job id (its tags
/// and history, and its `fg.calls`/`fg.errors`/`fg.logs` rows by `DeleteRows::Job` in one cycle of
/// each; user tables get no commit, UD042, LJ036). Refusals (`__init__.pyi:216-227`): a table or view while a
/// current table or view reads it other than as a writer, or a running job reads or writes
/// it; a job id while it is queued or running, or while a current definition or a table's
/// latest version comes from it (UD040-UD045, F5b.21).
pub async fn drop_plan(tables: &Tables, catalog: &Catalog, project: &str, name: &str) -> Result<Vec<CommitBatch>>;

// auth/*: Registry, Grant {Org, Owner, Node{org, hosts, policy}}, Access {Local, Token}, Policy: kept
```

### 2.4 `fg-graph`

```rust
// index.rs
pub struct GraphIndex<'a> { /* spec, maps */ }
impl<'a> GraphIndex<'a> {
    pub fn new(spec: &'a GraphSpec) -> Result<Self>;
    pub fn node(&self, id: &str) -> &NodeSpec;
    pub fn op_of(&self, id: &str) -> Option<&OpSpec>;
    pub fn table_of(&self, id: &str) -> Option<&str>;
    pub fn column_of(&self, id: &str) -> Option<(&str, &str)>;
    pub fn producers(&self, table: &str) -> &[String];
    pub fn inputs(&self, id: &str) -> Vec<Input>;            // (table, column?, stream?) read by a node
    pub fn listed(&self, targets: &[Target]) -> BTreeSet<String>;
    /// Editable tables read by listed nodes, also inside a listed graph: live under
    /// `follow`/`limit=` (C7, kept from `G/index.rs:460`, `:578`).
    pub fn editable_reads(&self, listed: &BTreeSet<String>) -> BTreeSet<String>;
    pub fn shape(&self, id: &str) -> Shape;
    pub fn stored(&self, id: &str) -> bool;                  // design §4 "Which ops store"
}
pub fn loops(index: &GraphIndex) -> Vec<Vec<String>>;        // reused, G/loops.rs:157

// keys.rs
pub struct Identities<'a> { /* index, inputs, memo */ }
impl<'a> Identities<'a> {
    pub fn new(index: &'a GraphIndex<'a>, inputs: &'a Inputs) -> Self;
    /// Call key, "fg-node" / "fg-in-loop" (C/streaming.rs:231). Mixes in the op's tombstone
    /// counter (`Inputs.tombstones`, catalog `counters`), so a dropped cache starts new keys (UD014, UD015).
    pub fn node(&mut self, id: &str) -> Key;
    pub fn table(&mut self, table: &str) -> Key;   // input identity (design §3.5)
    pub fn loop_key(&mut self, members: &[String]) -> Key;
}
pub struct Inputs { pub versions: BTreeMap<String, u64>, pub written_by: BTreeMap<String, Vec<String>>, pub limit: Option<u64>, pub tombstones: BTreeMap<String, u64> }
pub fn derive(key: &Key, part: u32, parts: u32) -> Key;           // E/stages/stream.rs:166
pub fn group_op_key(op_key: &Key, ranks: u32) -> Key;             // P/graph.rs:625
pub fn result_call_key(key_base: &Key) -> Key;                    // E/stages/source.rs:38

// checks.rs
/// Every refusal at planning; the text of each names what to change (coverage §2.5).
pub enum PlanError {
    DuplicateOp { name: String },
    FollowNeedsComplete { node: String, table: String },
    LoopWaits { node: String },
    EditableUnread { table: String },
    ReadTwice { node: String, table: String },
    Stale { steps: Vec<StaleStep>, rows_bound: u64, run: String },
    PolicyRejects { node: String, host: String, reason: String },
    RefreshNotRun { op: String },                                     // UA068
    KeepAndRefresh { op: String },                                    // keep= (UA071)
    KeepNotRun { op: String },
    KeepNotPerRow { op: String },
    KeepNoOtherCode { op: String },
    KeepGroup { op: String },                                         // DDP op
    CostColumn { op: String, table: String, column: String, reason: String }, // UA019
    ViewColumn { view: String, column: String },                      // UA058
    ViewSql { view: String, reason: String },                         // view SQL check at planning, against the job's schema including the columns it computes and its live inputs
    WriterTypes { table: String, column: String, writers: Vec<String> }, // UA047, UD017
    StoreUnseen { uri: String, store_id: String, nodes: Vec<String> },  // UA048, UD063
    WorkerTooBig { worker: String, need: String },                    // UC060
    PackageNotLocked { op: String, package: String },                 // UA090
    EndlessWriterFirst { reader: String, endless: String, finite: String }, // US074
    ExternalUnversioned { table: String, snapshot: String },          // UD073
    ExternalDeletes { table: String },                                // UD072
}
pub struct StaleStep { pub step: String, pub what: String, pub job: Option<String> }
/// `heads` gives each table's schema (`Head.schema`); `limits` the largest node's resources.
pub fn check(index: &GraphIndex, plan: &JobPlan, recorded: &Recorded,
             heads: &BTreeMap<String, SchemaRef>, limits: &Resources) -> Vec<PlanError>;
pub struct Recorded { /* per (table, column): code key of the job that computed it, limited jobs, incomplete jobs */ }

// streaming/live.rs (API kept, G/streaming/live.rs:70-426)
pub struct LiveLog;
impl LiveLog {
    pub fn new(table: &str, budget: &Budget) -> Self;
    pub fn push(&self, msg: &Msg);
    pub fn delete(&self, ids: &StringArray);
    pub fn close(&self);
    pub fn read(&self, from: u64, max_rows: usize) -> Option<RecordBatch>;
    pub async fn wait_beyond(&self, pos: u64) -> bool;
    pub fn changed_since(&self, epoch: u64) -> Changed;
    pub fn order(&self) -> ReadOrder;
    /// Evicts segments a `Committed` notice covers; later reads of them come from the
    /// committed fragments (US010, US073, LT016, LT018, LT032).
    pub fn committed(&self, ranges: &[PosRange], version: u64);
}

// streaming/resume.rs
pub enum Resume { Hit, Continue { from: YieldPoint }, Rewind { to: YieldPoint }, New } // RewindStart deleted (coverage §4.1, no hits): Rewind{first yield}
pub struct PrevCall { pub call_key: Key, pub status: CallStatus, pub cursor: Option<CallCursor>, pub resume: bool }
pub fn resume_rule(prev: Option<&PrevCall>, now_key: &Key, inputs_grew: bool, changed_before: Option<u64>) -> Resume;

// diagram.rs
pub fn describe(spec: &GraphSpec, set_based: &SetBased, view_reads: &ViewReads,
                current: Option<&BTreeSet<String>>) -> Result<Described>;   // G/diagram.rs:754
pub fn merge(jobs: Vec<Described>) -> Described;                          // :888
```

### 2.5 `fg-coordinator`

```rust
// host.rs
pub struct ProjectHost { /* name, store, tables, catalog, committer, coverage, sql, jobs, publisher, id pages */ }
impl ProjectHost {
    /// Opens the catalog, loads coverage, reserves this process's counter blocks (§4.7
    /// "Counters", before the host reports ready), reads every table's head and rebuilds
    /// the catalog rows of versions it lacks (`Publisher::recover` over every table, §5.6
    /// step 4; the one rebuild rule, also §6.6 "partitions"), opens `IdPages` (cluster) and
    /// starts their background refill.
    pub async fn open(project: &str, store_uri: &str, cache_dir: &Path, catalog: Catalog,
                      creds: Option<Credentials>, budget: Budget) -> Result<Arc<Self>>;
    // planning and jobs (plan.rs, jobs.rs)
    pub async fn plan(&self, req: RunRequest) -> Result<Planned>;
    pub async fn finish(&self, job: &str, outcome: JobOutcome) -> Result<()>;
    /// Test mode: a lock file `<catalog dir>/_running/<job>` held by the client process
    /// that runs the job (today `owners_dir`, `own`, `C/host.rs:1155-1171`).
    pub fn own(&self, job: &str) -> Result<OwnerLock>;
    /// On open: for jobs whose owner lock is free and whose status is not final, records the
    /// outcome when every output table holds the job's tag (the end reached Lance), else fails
    /// them with an `fg.errors` row whose `op` is empty (design §3.4 "Waiting"; today
    /// `fail_orphans`, `C/host.rs:1174-1217`; §5.5 step 7).
    pub async fn fail_orphans(&self) -> Result<()>;
    pub fn status(&self, job: &str) -> Result<JobStatus>;
    pub async fn wait(&self, job: &str, timeout: Option<Duration>) -> Result<JobStatus>;
    pub async fn cancel(&self, job: &str) -> Result<()>;
    pub async fn pin(&self, job: &str) -> Result<()>;
    pub fn progress(&self, job: &str) -> Result<serde_json::Value>;
    // publish (publish.rs)
    pub async fn publish(&self, p: Publish, body: Option<RecordBatch>) -> Result<PublishAck>;
    // definitions
    pub async fn declare(&self, spec: &TableSpec) -> Result<()>;   // replies (); typed columns → Maintenance::AddColumns
    pub async fn define_view(&self, name: &str, sql: &str, params: &str, store: bool) -> Result<()>;
    pub async fn open_store(&self, table: &str, uri: &str) -> Result<()>;
    /// Editable append/update/delete, test mode and cluster alike: rows inline, `_pos` from
    /// the in-memory counter (§4.7 "Counters"), `_id`s checked through `__fg_id_idx`,
    /// `write_edit`, then the manifest. Returns the version that holds it. An edit over
    /// 16 MiB arrives as an `Upload` stream to the coordinator (§3.1 "Edits").
    /// An edit that arrives while its table's cycle is in flight waits for the next one,
    /// and every edit waiting then rides that cycle in the order received, one version for
    /// all of them (within one `_id` the later edit wins, 5.3 step 2.3); so edits of one
    /// table are applied, and their `Committed` notices leave, in receive order (backlog
    /// 2(b)), and concurrent editors are not held to one edit per 2 CS (R9-N5: was ≤ 3.3
    /// edits/s at C; now bound by bytes, ≈ one cycle per 2 CS carrying every waiting edit).
    pub async fn edit(&self, table: &str, edit: Edit) -> Result<u64>;
    /// `p.drop`: table, view, `cache:<op>` or job id; queued per table.
    pub async fn drop(&self, name: &str) -> Result<()>;
    /// `del t[col]`: removes the recipe at once, as today (`py/graph/refs.py:273-279`).
    pub async fn delete_recipe(&self, table: &str, column: &str) -> Result<()>;
    /// `p.gc(target)` / `fg gc [TARGET]`: retention now (docs/features/cache.md); the server's
    /// periodic sweep calls it with None. No `now` flag: every call runs at once (R10-N6).
    pub async fn gc(&self, target: Option<&str>) -> Result<Collected>;
    // reads
    pub async fn sql(&self, query: &str, params: &Params,
                     recipes: &[RecipeRow] /* the client's unplanned recipes */) -> Result<SendableRecordBatchStream>;
    /// One request instead of `sql` + `job_graph` + `job_code` (risks-fieldgraph R11).
    pub async fn stored_recipes(&self, table: &str) -> Result<Vec<StoredRecipe>>;
    /// The diagram; rows are sampled by a data node, one query for all boxes
    /// (risks-fieldgraph R8); with no node, by this host in test mode only.
    pub async fn draw(&self, graph: &GraphSpec, rows: usize) -> Result<serde_json::Value>;
    pub async fn graph(&self, job: Option<&str>, rows: usize) -> Result<serde_json::Value>;
    /// Kept for `streaming/__init__.py:66` (`Actor` checks the table kind).
    pub fn table_kind(&self, table: &str) -> Result<TableKind>;
    pub async fn job_graph(&self, job: &str) -> Result<GraphSpec>;
    pub async fn job_code(&self, job: &str) -> Result<CodeRef>;
    pub async fn set_secret(&self, name: &str, value: &str) -> Result<()>;
    /// Also pushes `SecretRevoked{project, name}` to every node holding a lease of the
    /// project; the node drops its sealed copy, and later worker `secret` requests for it
    /// fail as "not set" (`apps/fg/src/lib.rs:197-198`).
    pub async fn remove_secret(&self, name: &str) -> Result<()>;
}
impl ControlPlane for ProjectHost { /* test mode: in process */ }
pub enum JobOutcome { Succeeded, Partial(String), Failed(String), Cancelled }   // kept, C/coordinator.rs:21
pub struct Planned {
    pub plan: JobPlan,
    /// None: nothing uncovered; the job's records go into the next `calls_recent` cycle as
    /// `Maintenance::Records` ∥ its tags (§5.5 step 5).
    pub work: Option<Uncovered>,
}
pub struct Uncovered { pub fragments: BTreeMap<String, Vec<u64>>, pub stages: Vec<String> }
pub struct StoredRecipe { pub column: String, pub recipe: Key, pub node: String, pub call_site: Option<Key>, pub job: String, pub rows: u64 }

// publish.rs (section 5)
pub struct Publisher { /* per table: queue, in-flight Pipe<TableCommit>, id tail, schema history; per job: prefixes, waits */ }
impl Publisher {
    pub fn new(committer: Arc<Committer>, notify: broadcast::Sender<Committed>) -> Self;
    /// Called in key order by the publish stream's `PipeRecv` (§2.1).
    pub fn submit(&self, p: Publish, body: Option<RecordBatch>, fence: &Fence) -> oneshot::Receiver<Result<PublishAck>>;
    /// Coordinator-made commits (edits, index, drop, gc, widen, records): the same queue.
    pub fn submit_batch(&self, batch: CommitBatch) -> oneshot::Receiver<Result<u64>>;
    /// Rewrite groups whose files are PUT: they ride the table's next `Update` cycle and
    /// never start one (§4.2 "Compaction"). The receiver gets the version that took them,
    /// or None when they were dropped at take (planned again).
    pub fn submit_rewrites(&self, table: &str, groups: Vec<RewriteGroup>) -> oneshot::Receiver<Option<u64>>;
    /// Waits until every part of `job` taken so far has committed or been dropped (None ack).
    pub async fn settle(&self, job: &str) -> Result<()>;
    /// Restart (§5.6 step 4): for every table of the project, the versions after the
    /// catalog's last recorded one (risks-lance R11); writes their `table_versions`, `calls`
    /// and `covered` rows, and rebuilds the committed part seqs, committed ranges, call
    /// records, covered rows and failed-row counts of running jobs, and the id tail of
    /// tables with ids by value.
    pub async fn recover(&self, tables: &[String], since: &BTreeMap<String, u64>) -> Result<Recovered>;
    /// Files named by queued, in-flight or uncommitted parts: gc spares them (UD048, LJ061).
    pub fn live_files(&self) -> KeySet;
}
pub struct Recovered {
    /// `fg.publishes` rows (§4.6): (job, generation, table, highest committed `Part.seq`,
    /// committed fragment n as ranges). One integer per row, not the seq sets that R7-B4
    /// removed (§10 "S3").
    pub publishes: Vec<(String, u64, String, u64, Vec<(u32, u32)>)>,
    /// (job, table, producer, committed prefix).
    pub prefixes: Vec<(String, String, String, u64)>,
    pub calls: Vec<CallRecord>, pub covered: Vec<Covered>, pub failed: BTreeMap<String, u64>,
    /// Tables whose id tail was rebuilt, with the rows read (§5.6 step 3).
    pub id_tails: BTreeMap<String, u64>,
}
/// check_generation; an unknown job is refused (§5.6).
pub trait Fence: Send + Sync { fn check(&self, job: &str, generation: u64) -> Result<()>; }

// server.rs, leases.rs, nodes.rs, placement.rs
pub struct ServerOptions { pub store_root: String, pub catalog: String, pub listen: Address,
                           pub state_dir: PathBuf, pub cache_dir: PathBuf }   // kept, C/server.rs:39
pub struct Server;
impl Server {
    pub async fn new(opts: ServerOptions) -> Result<Arc<Server>>;
    pub async fn start(self: &Arc<Self>) -> Result<SocketAddr>;
}
pub fn check_generation(jobs: &Jobs, job: &str, generation: u64) -> Result<()>;  // C/server/leases.rs:790-809, unknown job → Fenced
/// Kept (risks-fieldgraph:914, "GPU placement per device"); it gains the previous holders below.
pub fn plan_placement(nodes: &[NodeEntry], plan: &JobPlan, home_jobs: &HashMap<String, usize>) -> Result<Vec<Placement>>; // placement.rs:362
/// Partition ranges with equal fragment counts per stage set, each node keeping its previous
/// boundaries where counts allow (invariant 51, UC069, UC022); row mode below 2 fragments
/// per node (§5.8). A lease whose `lease_done` arrived is never re-leased (UC019).
pub fn partition_leases(fragments: &[u64], nodes: &[String],
                        previous: &BTreeMap<String, (u32, u32)>, p: u32) -> (SplitMode, BTreeMap<String, (u32, u32)>);
/// Running calls in memory: a later job with the same call key waits for the call's end,
/// then plans again (FRI 16, US017; concurrent first runs).
pub struct RunningCalls { /* call key → watch of the call's end */ }
```

### 2.6 `fg-node`

```rust
// host.rs
pub struct NodeOptions { /* kept, N/node.rs:71: coordinator, mode, host, labels, listen, run_dir,
                            cache_root, python, ca_pem, token, policy, resources, config, worker_idle */ }
pub struct NodeHost;
impl NodeHost { pub async fn run(opts: NodeOptions, ready: oneshot::Sender<SocketAddr>) -> Result<()>; }
pub struct CoordLink { /* Peer, Pipe<PublishLink> per lease, Pipe<Control>, PipeRecv of the node-control stream, committed: broadcast::Sender<Committed> */ }
impl ControlPlane for CoordLink { /* cluster */ }

// execution/runtime.rs
pub struct NodeRuntime { /* tables, sql, pool, budget, config, peers */ }
impl NodeRuntime {
    pub fn new(tables: Arc<Tables>, sql: Arc<SqlEngine>, pool: Arc<dyn WorkerPool>,
               budget: Budget, config: Config) -> Arc<Self>;
    /// Runs this node's stages of one lease until they end, the job is cancelled, or the
    /// generation is moved. Returns after the last publish (lease_done) is acked. A `Lease`
    /// of the same job with a higher generation ends the running one at once with
    /// `LeaseEnd::Moved`: its stages stop, its unacked publishes and spill are dropped (the
    /// coordinator fences them), and the new lease starts from what it names (§5.6).
    pub async fn run(&self, lease: LeaseSpec, body: Body, control: Arc<dyn ControlPlane>) -> Result<LeaseEnd>;
    /// Edge pushes from another node, already released in key order by that pair's
    /// `PipeRecv` (peers.rs calls it).
    pub fn pushed(&self, job: &str, generation: u64, edge: &EdgeId, msg: Msg) -> Result<()>;
    /// `Peers` (§2.2) updates `LeaseSpec.peers` when an adopted node's address changed;
    /// edge pipes redial the new address and resend their unacked batches (§3.1 "Recovery").
    pub fn repoint(&self, peers: Peers);
}
pub struct Ctx {
    pub job: String, pub generation: u64, pub plan: Arc<JobPlan>, pub lease: Arc<LeaseSpec>,
    pub tables: Arc<Tables>, pub sql: Arc<SqlEngine>, pub workers: Arc<dyn WorkerPool>,
    pub control: Arc<dyn ControlPlane>, pub config: Config, pub memory: Budget,
    pub publisher: NodePublisher, pub cells: CellWriters, pub cancelled: watch::Receiver<bool>,
}
/// Kept: `Moved` is how every lease of a re-leased job stops when its new generation
/// arrives (UC014; a DDP group restarts whole, US026).
pub enum LeaseEnd { Done, Cancelled, Moved }

// execution/edge.rs (kept, E/edge.rs:30-157)
pub use fg_protocol::{EdgeId, RowKind as Kind};
pub struct Msg { pub batch: RecordBatch, pub kind: Kind }
pub enum EdgeKind { Stored, Bounded }
pub fn edge(kind: EdgeKind, budget: &Budget) -> (Sender, Receiver);
/// Rows go to the node of the op's stage set whose lease range holds the fragment's
/// partition (row mode: the row's root `_id` partition; cells then go to the fragment's
/// writer) (§4.2 "Who writes", §5.8). The partition of `Id(f)` is `fragment_class(f) mod P`;
/// of `Job{g, n}`, `fragment_class(xxh3(g, n)) mod P`, fixed for the fragment's life in the
/// job (it keeps its writer after it commits and gets a Lance id: the writer keeps the
/// `Job` ref for the rest of the job).
pub fn route(fragment: FragmentRef, ranges: &BTreeMap<String, (u32, u32)>, p: u32) -> &str;
pub fn remote_edge(peer: Peer, id: EdgeId, generation: u64) -> Sender;   // Pipe<EdgePush> behind a Sender
/// Today's rules over messages that arrive in push order (§2.1): generation check (the
/// producer generations named by the consumer's lease and later `Peers`, which name a
/// rebalance's new lease, §5.8; others are dropped); an end marks the range ended and later
/// pushes of that generation are dropped (`E/split.rs:59-95`); rows strictly after the last
/// position passed per producer, resent rows at or before it dropped (`:134-136`,
/// `:255-266`); a re-produced entry replaces the join-index entry (US088). Today's child
/// `_id` set comparison and reader restart are gone: a lost lease re-leases the whole job,
/// so every consumer restarts from committed state (§5.6 step 4), and old children are
/// replaced in the table by `PosRange` (§4.2 "1→N children", US083, UC010). Acks at most
/// once per MiB and on the end message (R8-N5).
pub struct Inbox { /* ... */ }

// execution/worker.rs (kept trait, E/worker.rs:172)
pub trait WorkerPool: Send + Sync {
    fn call_rows(&self, req: RowsRequest) -> BoxFuture<'_, Result<RowsResponse>>;
    fn call_expand(&self, req: RowsRequest) -> BoxFuture<'_, Result<Vec<YieldChunk>>>;
    fn start_source(&self, job: &str, node: &str, op: &str, call_id: &str, seed: u64)
        -> BoxFuture<'_, Result<Box<dyn SourceCall>>>;
    fn start_stream(&self, req: StreamRequest) -> BoxFuture<'_, Result<Box<dyn StreamCall>>>;
    fn fetch_blobs(&self, hashes: &[Key]) -> BoxFuture<'_, Result<()>>;
    /// Kept: CUDA handle release (`N/pool.rs:75`, `py/workers/process.py:391`).
    fn discard(&self, handles: BinaryArray);
}
// Deleted: `call_costs` (costs come in the same `RowsResponse`, risks-fieldgraph:723;
// UA020) and `code_version` (no caller; op keys come from py `op_key`, coverage §4.1).
// RowsRequest, RowsResponse, YieldChunk, StreamFeed, SourceCall, StreamCall, StreamChunk,
// RowError, LogLine: kept (E/worker.rs:13-165)

// execution/stage.rs: one loop for every op
pub struct StageSpec { pub node: String, pub op: Option<Arc<OpSpec>>, pub shape: Shape,
                       pub output: Output, pub inputs: Vec<String> }
pub enum Output { Column { table: String, column: String, stored: bool }, Table(String), Yields(String), None }
pub async fn run_stage(ctx: Arc<Ctx>, spec: StageSpec, input: Receiver, out: Outlets,
                       variant: Box<dyn Variant>) -> Result<StageEnd>;
#[async_trait]
pub trait Variant: Send {
    /// Cells or calls needed for these input rows after coverage and probes.
    async fn misses(&mut self, ctx: &Ctx, rows: &RecordBatch, keys: &[StoredKey]) -> Result<Vec<Unit>>;
    /// Runs one unit on the pool (row batch, 1→N parent, stream call, actor call).
    async fn call(&mut self, ctx: &Ctx, unit: Unit) -> Result<Produced>;
    async fn end(&mut self, ctx: &Ctx, out: &mut Outlets) -> Result<()>;
}
pub struct Unit { pub rows: RecordBatch, pub keys: Vec<StoredKey>, pub kind: UnitKind }
pub enum UnitKind { Rows, Parent, Stream, ActorCall }
pub struct Produced { pub cells: Option<RecordBatch>, pub rows: Option<RecordBatch>, pub errors: Vec<RowError>, pub seconds: f64 }
pub struct Outlets { /* edges to readers, CellWriters entry, LiveLog, NodePublisher */ }
pub struct StageEnd { pub rows_in: u64, pub cached: u64, pub failed: u64, pub waits: Waits }
pub struct Waits { pub starved_s: f64, pub saturated_s: f64, pub blocked_s: f64 }
// Variants: RowOp (row.rs), ExpandOp (expand.rs), StreamOp (stream.rs: Stream, Reduce,
// Value, RowStream, ExpandStream, Source; the one list, also in §6.1), ActorOp (actor.rs), ViewOp (view.rs), OfOp (of.rs), WritersOp (writers.rs)

// execution/cells.rs
pub struct CellWriters { /* per (table, fragment, op) this node writes: rows done (own + pushed `Cells`), cells */ }
impl CellWriters {
    pub fn add(&mut self, table: &str, fragment: FragmentRef, op: &str, cells: RecordBatch);
    /// Files due (§4.2 "When an op file is written"): fragment complete (rows done = the
    /// fragment's rows, counted from own rows and `FragmentEnd` of senders), job end,
    /// cancel, a waiting reader; otherwise, with new cells, at most once per
    /// max(commit_interval, 10 × last write time), for every fragment size. Each is a
    /// whole file with `merged_with_old` for rows not done, in the lease's output types,
    /// through `Pipe<StorePut>` (multipart over 16 MiB); an open multipart upload is never
    /// published. Cache entries do not wait for it.
    pub async fn due(&mut self, store: &Store, now: Instant, end: bool) -> Result<Vec<Part>>;
}

// execution/publish.rs
/// Pending publishes spill to disk within the node's disk budget; past it, writers pause
/// with the reason "publish buffer full" (UD077, US050, UC007, UC031). Memory holds at most
/// 2 × part size.
pub struct NodePublisher { /* Pipe<PublishLink> or ControlPlane, pending per table, next part seq per table, next fragment n per table, spill */ }
impl NodePublisher {
    /// Inline parts wait for the next trigger; op-cache entry parts go on `Interval` and
    /// `SlowRow` whatever their fragment's cell file does (crash bound, §4.3). A
    /// `blobs.lance` part (inline blobs or a node-written pack) is sent at once in a publish
    /// of its own (`Trigger::BlobPack`, R9-B3): other parts will name it (`DependsOn::
    /// BlobPack`), and the coordinator commits it on arrival (§5.3 trigger (d)). A part with
    /// rows that bring `_id` by value gets `Part.ids`; rows of one batch are first deduped
    /// by `_id` (the later of a retry wins; same job, other `_pos` → `DuplicateId`, kept from
    /// `S/tables/handle.rs:377-420`).
    pub fn add(&self, part: Part, inline: Option<RecordBatch>, ids: Option<RecordBatch>);
    pub fn ranges(&self, r: PosRange);
    pub fn call_end(&self, c: CallRecord);
    /// Sends what is pending when a trigger fires; never waits for the ack. `Idle`,
    /// `Cancelled` and `ReaderWaits` set `Publish.now`.
    pub fn trigger(&self, why: Trigger);
    /// "Publish now": sends what is pending with `now` set and returns that publish's ack (US057).
    pub async fn flush(&self) -> Result<PublishAck>;
    /// The last yield of `call` not yet acked, with its rows: resume from memory (risks-
    /// fieldgraph R5; US011, US014, US025, US032, US036, US062).
    pub fn last_pending(&self, call: &str) -> Option<(YieldPoint, RecordBatch)>;
    /// Drops unsent rows of `call` after `pos`; rows already published are withdrawn by a
    /// `PosRange{lo, hi, call}` part in a later publish of the same stream, [lo, hi)
    /// from the first withdrawn position to the end of the call's producer range; its seq is
    /// above theirs on that table, so FIFO order takes it after them, and the coordinator
    /// resolves it at take by `_pos` and `_call`, wherever compaction has moved the rows
    /// (US014, US015, US026, US084; §5.2 step 2, §2.3 `resolve_deletes`).
    pub fn drop_after(&self, call: &str, pos: u64);
    /// The next `FragmentRef::Job{generation, n}` for a fragment this lease starts on `table`.
    /// The producer keeps one open base file per table and closes it by §4.2 "Base files"
    /// (target rows, T, `ReaderWaits`, `Idle`, `Cancelled`, end), sending `FragmentEnd` and
    /// `Trigger::FragmentClosed`; its next rows start n + 1.
    pub fn new_fragment(&self, table: &str) -> FragmentRef;
    pub async fn end(&self, lease_done: bool, error: Option<WireError>) -> Result<()>;   // waits for every ack
}
/// `OrderedPart`, `StreamEnded`, `JobEnd` deleted (coverage §4.1: no case; `When` in
/// `E/commit.rs:107-204` maps to `Interval` and `end`).
pub enum Trigger {
    FragmentClosed, Interval, Cancelled,
    ReaderWaits,   // a committed-only reader waits (req §6c P3)
    Idle,          // input queue empty (P13; US046, US052, LJ044, LJ045)
    SlowRow,       // a row slower than commit_interval: its cache entry goes inline (LT039)
    BlobPack,      // a `blobs.lance` part is ready: sent at once, alone (R9-B3)
}

// execution/resume.rs
pub fn cursor_column(cursor: &CallCursor, covering: &BTreeMap<String, u64>) -> ArrayRef;
/// From `NodePublisher::last_pending`, else `CallPlan.resume` (no request).
pub async fn last_resume(ctx: &Ctx, call: &CallPlan) -> Result<Option<(YieldPoint, RecordBatch)>>;
/// Delete part for rows already published (E/stages/stream/call.rs:332-394): the stage-side
/// helper that calls `NodePublisher::drop_after(call, pos)` and returns the `PosRange` part
/// it queued (one rule, two entry points).
pub async fn drop_after(ctx: &Ctx, table: &str, call: &str, pos: u64) -> Result<Part>;
// execution/actor.rs: the actor's resume point after a re-lease is its last committed call
// log position from `CallPlan.resume` (UC017). A `resume=` actor call is answered only after
// the `Published` ack of the publish carrying its call-log row (FRI 21, req §6d N).
```

### 2.7 `apps/py` (`_native`) and the Python package

`project.py` talks to one object with the same methods in test mode (`Runtime`, `PY/runtime.rs`) and on a cluster (`Client`, `PY/client.rs:30`). Its method set keeps today's names (`PY/client.rs:316-691`):

```python
class Backend:  # implemented by _native.Runtime and _native.Client
    def declare(self, spec_json: str) -> None: ...
    def open_store(self, table: str, uri: str) -> None: ...
    def define_view(self, name: str, sql: str, params: str, store: bool) -> None: ...
    def sync_literal(self, table: str, batch: pa.RecordBatch) -> None: ...
    def append(self, table: str, batch: pa.RecordBatch) -> int: ...
    def update(self, table: str, batch: pa.RecordBatch) -> int: ...
    def delete(self, table: str, ids: list[str]) -> int: ...
    def upload_bundle(self, hash: str, bundle: bytes) -> None: ...  # before submit, skipped when the client's on-disk record per store has the hash (UA091, LJ004)
    def submit(self, request_json: str) -> str: ...                  # the request names the bundle by hash only
    def stored_recipes(self, table: str) -> list[dict]: ...          # one request
    def status(self, job: str) -> dict: ...
    def wait(self, job: str, timeout: float | None) -> dict: ...
    def cancel(self, job: str) -> None: ...
    def pin(self, job: str) -> None: ...
    def progress(self, job: str) -> dict: ...
    def diagram(self, spec_json: str, rows: int) -> str: ...
    def sql(self, query: str, params: list | dict | None, recipes: str) -> pa.RecordBatchReader: ...  # UA082, F5b.23; positional or named (__init__.pyi:240)
    def put_blob(self, path: str) -> str: ...
    def put_blob_bytes(self, data: bytes) -> str: ...
    def blob_path(self, hash: str) -> str: ...
    def table_kind(self, table: str) -> str: ...   # caller: py/streaming/__init__.py:66
    def actor(self, name: str, op_json: str, idle_s: float | None) -> "ActorLink": ...
    def secret(self, name: str) -> str: ...
    def set_secret(self, name: str, value: str) -> None: ...
    def job_graph(self, job: str) -> str: ...
    def job_code(self, job: str) -> str: ...
    def gc(self, target: str | None) -> dict: ...   # UD045, F5b.22; as `ProjectHost::gc(target)` (R10-N6: no `now` flag exists in the API, `__init__.pyi:230`, `PY/client.rs:671`, `PY/runtime.rs:604`); the `Collected` keys
    def drop(self, name: str) -> None: ...          # table, view, job id or cache:<op> (UD041-UD043)
    def delete_recipe(self, table: str, column: str) -> None: ...
    def store_uri(self) -> str: ...                 # callers: tests/conftest.py:242, tests/test_cache.py
    def settle_uploads(self) -> None: ...           # caller: py/streaming/__init__.py:113
    def use_store(self, store: str) -> None: ...    # caller: py/project.py:186
    def register_worker(self, spec_json: str) -> None: ...  # callers: py/project.py:201, :579
# Deleted: table_version, table_uri (no product caller; 7 test uses in tests/test_sql.py and
# tests/test_tables.py move to `p.sql("SELECT ... FROM fg.versions")` and `p._runtime.store_uri`).

class ActorLink:  # PY/actor.rs; client.rs:781-835
    def call(self, method: str, args: bytes) -> "Sent": ...
    def stop(self) -> None: ...
    def flush(self) -> None: ...
    def detach(self) -> None: ...
```

`lib.rs` functions are kept: `hash_bytes`, `referenced_tables`, `normalized_sql`, `type_conflict`, `selects_id` and `cli` (`PY/lib.rs:37-84`). One guarded `_native` entry turns panics into exceptions, with an atexit hook (4b, 4c.10).

**Python package.** The public API is `__init__.pyi`, unchanged. These are the internal module interfaces the rewrite keeps (names from today, `path:line`):

```python
# project.py
def project(name: str, *, store: str | None = None, cluster: str | None = None) -> Project  # :33
class Project:  # :170; methods exactly as the stub: table, view, worker, run, diagram, actor, job, gc, drop, sql, get
class Job:      # :64; wait, cancel, progress, logs, pin; id, status
class Result:   # :45; __iter__, to_arrow, to_pandas, to_pylist

# graph/ops.py
class Batch: ...                # :32, max_items=32, max_cost, cost, max_wait_ms=50
class Op: ...                   # :102
def op(fn, *, name=None, init=None, batch=None, by=None, key="id", stream=(), concurrency=1,
       retries=3, timeout=None, resume=None) -> Op   # :559
def graph(fn) -> Callable       # :589
def secret(name: str) -> Secret # :85

# graph/refs.py: Node, CallNode, ViewNode, OfNode, GraphNode, Column, Value, Table, Writer (:21-332)
# graph/spec.py
def spec(project, targets, *, refresh, keep, limit, follow, name) -> dict   # GraphSpec + RunRequest JSON, :407
# _named_twin (:39), _same_call (:56): an op as a column and inside a graph is one call (W1)

# cache/keys.py
def op_key(op: Op, env: str | None) -> OpKey      # code_hash, packages, reaches; cached on disk by (path, size, mtime)
def value_hash(value) -> str                      # :680
def path_hash(path) -> str                        # :742
def env_packages(env) -> dict[str, str]           # :115
def lock_versions(lock_path) -> dict[str, str]    # :137
def git_state(root) -> tuple[str | None, str | None]  # :772

# tables/codec.py
def encode(values: list, hint=None) -> pa.Array   # :465; `unfit` (:111) raises for an int beyond int64 (:150) or 2**53 beside floats (:427), naming the column (C8)
def decode(array: pa.Array) -> list               # :711
def decode_batch(batch: pa.RecordBatch) -> dict[str, list]  # :792

# workers/worker.py: one loop for a worker process and for test mode
class Worker:
    def __init__(self, link) -> None: ...         # link: _native worker link or in-process queue
    def assign(self, msg: dict) -> None: ...      # Assign: load bundle, build op
    def batch(self, msg: dict, body) -> None: ... # Batch modes Rows, Expand, Costs, Source, Stream; an unfit value is a row error naming the op (C8)
    def read(self, msg: dict) -> None: ...        # Read: next yields of a call
    def discard(self, body) -> None: ...
def main() -> None: ...                           # python -m fieldgraph.workers

# workers/bundle.py: project_root, sources, Bundles (:80), pack (:96), code_ref (:126), load_sites (:230)
# streaming/__init__.py: Actor (:71), Future (:140)
```

---

## 3. Protocol messages

### 3.1 Framing and bounds that apply to every message

- **Frame.** `u32 len ‖ u8 BodyKind ‖ u32 header_len ‖ JSON header ‖ body` (`P/frame.rs:146-160`), kept.
  - The header is `serde_json` of `Message`, tagged `{"type": ...}` (`P/message.rs:77`).
  - The body is one Arrow IPC stream, or a reference into shm (`BodyKind` 0–3, `P/frame.rs:35-46`).
- **Envelope.** Every message on an ordered stream (§2.1) has `env: {pipe: u64, key: u64, from: u64}` in its header.
  - `pipe` names the stream. It is unique per sender process start: the sender draws it at random (64 bits) when it opens the stream, so a restarted sender never reuses an old stream's id.
  - `key` is the sender's sequence number on the stream, from 1, with no gaps, kept across reconnects of the same process.
  - `from` is the sender's lowest unacked key at the time of sending (1 on a fresh stream).
  - The receiver's `PipeRecv` for a pipe id it has not seen starts at `next = from` of the first message; for a known one it sets `next = max(next, from)`. It drops a key below `next` or already held, and releases the rest in key order.
  - **Every ordered stream is acked.** The receiver sends `Ack{pipe, key: released()}` cumulatively: on edge and SQL streams at most once per MiB received (the credit); on every other stream (node control, publishes, uplink, actor calls, uploads) at most once per 100 ms while it released anything. The ack frees the sender's window and its resend set (§2.1 `Window`). No path waits for one: those streams have the floor `CONTROL_FLOOR` = 16 MiB, far above what a done path sends on one stream (< 1 MiB), so the window never blocks there (R5-B5). A publish additionally gets its `Published` reply after commit (5.2 step 9); that reply only resolves the publish's future and ends the node's retention of it (§2.6 `NodePublisher`); the stream ack only means "received in order".
  - **Recovery.** After a reconnect of the same processes, the sender resends its unacked messages with their keys; `PipeRecv` drops what it had. After the *sender* restarts, its streams are new pipes: a restarted node process has a new `Hello.process_start`, the coordinator fences its leases and re-leases their jobs whole (§5.6), and the node deletes its spill at start, so nothing of the old process is resent; a restarted coordinator opens new node-control streams and the node drops its old `PipeRecv`, then resends its unacked publishes on new publish streams in their old order, with their part seqs (the coordinator's dedup is by part seq against Lance, 5.2 step 2, so a part committed before is acked, not committed twice). After the *receiver* restarts, it knows no pipe, so it starts at the `from` of the first message it gets, which is the sender's lowest unacked key: nothing waits for keys the sender has already dropped.
- **Control body (R4-B4).** A control message (`Lease`, `Publish`, `Committed`, `IndexPages`, `Request`/`Reply` with binary arguments) never puts bytes in its JSON header. Its body is one Arrow batch with a single column `b: LargeBinary`, and every binary field of the header is a `BodyIdx` row of it (§2.2): manifests, index sections, tail keys, sealed secrets, page lookups, a part's inline rows (an Arrow IPC stream inside the row), `Part.ids`, `Part.schema`, `Committed.fragments`/`rows`/`schema`/`index_section`. Encoding is raw bytes plus Arrow's 8 B offset per row and ≈ 200 B of schema; no base64 (today `P/graph.rs:710-728`, 1.33×) and no JSON number arrays (today's `manifests`, 3.5×). `fg-protocol` `control.rs`:

  ```rust
  /// The body of a control message.
  pub struct Body { batch: RecordBatch /* one column b: LargeBinary */ }
  impl Body {
      pub fn get(&self, i: BodyIdx) -> Result<&[u8]>;    // an index past the batch is a protocol error
      pub fn builder() -> BodyBuilder;
  }
  pub struct BodyBuilder { /* rows */ }
  impl BodyBuilder {
      pub fn push(&mut self, bytes: impl Into<Bytes>) -> BodyIdx;
      pub fn finish(self) -> Body;
  }
  ```

  Data messages keep a row batch as their body: `Batch`, `Result`, `Rows`, `Yield`, `Push`, `SqlRows`.
- **Size limits.**
  - Any frame is at most `u32::MAX` bytes, about 4 GiB (`P/frame.rs:151`, `:184`).
  - A `Hello` is at most `HELLO_MAX` = 1 MiB (`P/transport/net.rs:216`).
- **Chunks.** A message over 14,336 B on a path link goes as `Chunk{pipe, key, index, count}` frames carrying ≤ 14,336 B each, sent at once over the peer's m = 19 path connections (§2.1 "Path connections" derives m from MSS 1,448); the receiver reassembles by (pipe, key, index) and hands the whole message to `PipeRecv`. A message up to 256 KiB therefore costs ½ round trip after idle: a lease ≤ 256 KiB, a `Committed` with rows, a final publish. A larger message goes as `Chunk` frames over the peer's bulk connections (same reassembly, same ordered stream).
- **Shm.** Bodies of at least `SHM_MIN_BYTES` = 64 KiB go into the shm arena on node ↔ worker links (`P/transport/shm.rs:15`).
- **Blobs on edges (R9-B1).** Blobs up to the 1 MiB push batch limit ("Row batches" below) go before the rows that name them on the same edge stream as `Push{kind: Blobs}` batches of ≤ 1 MiB (K-BLOBEDGE, LJ029, US039); larger blob bytes move by `Fetch`/`Blob` in chunks of at most `BLOB_CHUNK` = 8 MiB (`K/lib.rs:29`). Rows carry the hash either way. Edges are bulk traffic striped over the peer pair's connections (§2.1 `EdgePush`), so a 320 KB blob (LJ029's blob A) costs no round trip of its own: each hop of LJ029 is the push ½ (C 75, D 75), and the job is C U + 750, D U + 490 (req §3b P12). The cut is not 256 KB because nothing on an edge is held to the inline-part size; the edge's window (≥ 1 batch) already admits 1 MiB.
- **Inline publish parts.** An inline part is under 256 KiB (s4 §4.1; the README's target design); larger parts are node PUTs, with no exception. A publish's body (inline parts, `Part.ids`, `Part.schema`, `Part.known`) is at most 4 MiB: `NodePublisher` closes a publish when the next part would pass it and sends the rest in the next publish of the same stream, so three publishes in flight stay under `CONTROL_FLOOR` and no publish waits for a stream `Ack` (R7-N5). `Part.ids` past 4 MiB on its own (a node file of more than ≈ 95,000 rows with given ids) is PUT by the node as a file `_fg/ids/<uuid>.arrow` and named in the part (`Part.ids` then holds the path), read by the coordinator in one ranged GET, +1 CS step on that part only, off every gate path (no gate case publishes that many given ids in one part). A publish over 256 KiB goes on the bulk connections. `Part.ids` bytes: ≈ 44 B per row (a 32-character `_id`, 8 B `_pos`, 2 B file index, offsets), zstd in the IPC stream.
- **Edits (R8-B3).** Client → coordinator `append`/`update` bodies are inline up to 16 MiB in the `Request`'s control body. A larger edit goes as an `Upload` stream from the client to the coordinator (`Pipe<Upload>`, the same link type clients use for file values, chunks ≤ `BLOB_CHUNK`), followed by the `append`/`update` request naming the upload's key. The coordinator streams the chunks, as Arrow IPC batches, into its `write_edit`: it assigns `_pos` from its block, checks the `_id`s batch by batch (§5.2 step 3), and writes the data file through `Pipe<StorePut>` as a multipart upload (16 MiB parts), then commits. No data node and no extra store object is involved. Requests: §9.2.
- **Row batches.** A row batch on an edge or to a worker holds at most `batch_rows` = 1,024 rows and at most 1 MiB, cut at whichever comes first (`K/config.rs`; §8 Q13). For an op with `fg.Batch`, the worker limit is `max_items` (default 32, `py/graph/ops.py:32`). Its bytes count against the node `Budget` (`K/memory.rs`).
- **Python mirror.** The JSON shapes are mirrored in the Python worker loop (`py/workers/worker.py`). That file changes with any message the worker sees.

### 3.2 Messages

"Status" says whether a message is kept (same fields as today), changed, or new against `P/message.rs:76-276`.

| Message | Direction | Fields | Size bound | Carried by | Reply | Status |
|---|---|---|---|---|---|---|
| `Hello` | every connection, both ways | process, role, project, worker, ops, language, resources, transports, host, labels, listen, token, code, **`graphs: Vec<Key>`** (hashes of the `GraphSpec` and code the node has cached, req §3 P6), **`protocol: u32`** (a mismatch gets one `Error` naming both versions; only `update` is then served, UC084, RF-R14), **`process_start: u64`** (random, drawn once when the node process starts: a changed value tells the coordinator the process restarted, §5.6), **`leases: Vec<LeaseReport>`** (§2.2: job, generation, partition range and the held `positions`) on a reconnect of the same process (UC007, UC020-UC024, UC028, UC039, RF-K12) | 1 MiB (a lease's positions are merged ranges, ≈ 60 B each: thousands of leases fit) | none (first frame) | peer's `Hello`, or `Error{seq:0}` | changed |
| `Assign` | node → worker | job, op, op_key, bundle, entry, init, batch, workdir | header only | none (once per process and op) | none | kept |
| `Batch` | node → worker | seq, job, op, node, mode, process, stream, feed; body: input columns without `_id` (`P/frame.rs:89`) | ≤ 1,024 rows or `max_items` | `Pipe<WorkerBatch>` | `Result` or `Error` | kept; the node → node relay of `Batch` is deleted |
| `Result` | worker → node | seq, errors, worker, seconds; body: values | as its `Batch` | reply in `Pipe<WorkerBatch>` | — | kept |
| `Read` | node → worker: yields of call `call`; worker → node: rows of a stream parameter | seq, call, param, pass, from, max_rows | header only | none (one per pull) | `Yield`/`Return`/`Error`, or `Rows`/`Error` | kept; node → node `Read` (`PeerFeed`, `N/node.rs:821`) deleted |
| `Rows` | node → worker | seq, call, param, end; body: rows | ≤ max_rows | reply | — | kept |
| `Yield` | worker → node | seq, call, errors, positions; body: yielded rows | ≤ max_rows | reply | — | kept |
| `Return` | worker → node | seq, call, errors; body: value | one value; files as blobs | reply | — | kept |
| `Fetch` | worker → node, node → node, client → data node | seq, hash, offset, len, **`loc: Option<BlobLoc>`** | header only | `Pipe<BlobFetch>` (node → node) | `Blob` or `Error` | changed (+`loc`) |
| `Blob` | reply to `Fetch` | seq, hash, offset, path; body `bytes` when no path | ≤ 8 MiB | reply | — | kept |
| `Log` | worker → node | job, op, stream, line | one line | none | none | kept |
| `Ack` | receiver → sender of every ordered stream | `pipe`, `key` = `PipeRecv::released()` | header only | the stream's own connections | — | changed: per stream, only the released prefix; edge and SQL credit at most one per MiB received (req §6c), other streams at most one per 100 ms (§3.1 "Envelope") |
| `Lease` | coordinator → node | `env`, `LeaseSpec` (§2.2) | always one whole message: ≤ 256 KiB with the per-field budgets of §2.2 on path chunks, larger on bulk chunks; `GraphSpec` only when `graph_hash` is not cached on the node | node-control stream, `Chunk` frames | none; the node's last `Publish{lease_done}` ends it; a higher generation of the same job replaces it | changed |
| **`Chunk`** | any fg link | `Chunk{pipe, key, index, count}`; body: bytes of one message | ≤ 14,336 B on path connections, ≤ 16 MiB on bulk ones | path or bulk connections | none (the message's own reply) | new |
| **`Shrink`** | coordinator → node | `env`, job, generation, `give: u32` (units) | header only | node-control stream | `Shrunk` | new: rebalance (§5.8, R10-B3) |
| **`Shrunk`** | node → coordinator | `env`, job, generation, units given (fragment ids, or the partition range and `after` `_pos`) | header only | node uplink stream | none | new: rebalance (§5.8) |
| **`SecretRevoked`** | coordinator → node | `env`, project, name | header only | node-control stream | none | new: `fg secret rm` reaches running jobs |
| **`Peers`** | coordinator → node | `env`, `Peers` (§2.2: job, generation, peers) | header only (≤ 16 KB) | node-control stream | none | new: an adopted node's address changed (UC007, UC020), or a rebalance added a producer lease of a stage set (§5.8) |
| `Cancel` | coordinator → node, node → worker | `env` (coordinator → node), job; optional `calls: Vec<String>` (a DDP group or one call, UC014); optional `lease: (generation)` for one lease (§5.6 rejoin) | header only | node-control stream | none | changed |
| `SqlRows` | data node → client | `env`, end; body: one batch | one batch; window in bytes | `Pipe<SqlStream>` | `Ack` | kept |
| `Request` | any (methods in 3.3) | seq, method, args; optional control body | per method | none | `Reply` or `Error` | kept |
| `Reply` | reply to `Request` | seq, value; optional control body | per method | — | — | kept |
| `Release` | shm transport | offset | header only | none | none | kept |
| `Unref` | shm transport | lend | header only | none | none | kept |
| `Discard` | node → worker | body: `handle` column | header + handles | none | none | kept |
| `Error` | reply to anything | seq, kind, message, **`ids: Option<Vec<String>>`** (first 10, for `DuplicateId` and missing ids) | header only | reply | — | changed |
| **`Publish`** | node → coordinator | `env`, `Publish` (§2.2); control body with the inline parts, `ids`, `schema`, `known` | ≤ 64 inline parts and ≤ 4 MiB of body; ≤ 256 KiB on path connections, else bulk | publish stream of the lease (`Pipe<PublishLink>`), resent after reconnect with the same key | `Published` | new; replaces `log`, `committed`, `chunk_done`, `finished`, `record_call`, `produced`, `report_produced` |
| **`Published`** | coordinator → node | `env.key` of the publish it answers, `PublishAck` | header only | reply | — | new |
| **`Push`** | node → node | `env`, job, generation, edge: `EdgeId`, kind: `RowKind`, end: bool, fragment: `Option<FragmentRef>` (the fragment the rows belong to); body: `Msg` rows (`_id`, `_pos`, read columns), cells (`Cells`), or (hash: FixedSizeBinary(32), bytes: LargeBinary) (`Blobs`) | ≤ 1,024 rows and ≤ 1 MiB (Q13) | edge stream of the (edge, generation) (`Pipe<EdgePush>`, window per `EdgeKind`) | cumulative `Ack` | new; replaces `Request push` (`N/node.rs:969`) |
| **`Committed`** | coordinator → node | `env`, `Committed` (§2.2); control body | full: ≤ 256 KiB (fields past their caps are None); header only to the job's other nodes (§2.2) | node-control stream | none | new; replaces `Request edit` with `seq:0` (`C/server/calls.rs:660`) |
| **`Progress`** | node → coordinator | `env`, job, generation, node, `Progress` (+ `edges_down: Vec<EdgeId>`, UC029; + `units_left: u32`, leased units not yet begun, for rebalance §5.8) | header only | node uplink stream (push, once a second; also the liveness signal: no `Progress` from a node holding a lease for `DEAD_PEER` + grace = lost, UC020, RF-K4) | none | new as a push; replaces `Request progress` (`C/server/calls.rs:253`) |
| **`JobDone`** | coordinator → node | `env`, job | header only | node-control stream | none | new; replaces `Request job_done` with `seq:0` (`C/server/leases.rs:763`) |
| **`IndexPages`** | coordinator → node | project, table or cache, `IndexPages` (§2.2); control body | one `page_lookup.lance`, zstd | own stream on the bulk connections | none | new (s4 §6 "pushes each new segment's page lookup") |
| `Heartbeat`, `Commit`, `CallDone` | — | — | — | — | — | deleted (never built: `P/message.rs:199-234`) |

### 3.3 `Request` methods by connection

They are kept unless the table says otherwise. Handlers are cited at today's line. No new CLI flag is added (§6.5).

**Node → coordinator** (`C/server/calls.rs:49-397`):

| Method | Args → reply | Status |
|---|---|---|
| `join` | Hello fields (with `leases` on rejoin) → node id, cert, generation list, and for each reported lease: adopt or `Cancel` (§5.6) (`C/server.rs:681`) | changed |
| `ready` | job, generation → () (`:80`; callers `N/node.rs:756`, `N/node/coordinator.rs:114`) | kept |
| `update` | → version (`:62`) | kept |
| `stores` | → roots the node sees (`:168`) | kept |
| `worker` | hand-started worker registration (`:316`) | kept |
| `store_credentials` | → credentials (`:329`) | kept |
| `project_store` | project → store URI if shared (`:333`; caller `N/node.rs:621`) | kept |
| `check_ticket` | ticket → project (`:353`) | kept |
| `check_peer` | cert → node (`:373`) | kept |
| `fleet` | → nodes and projects (`:394`) | kept |
| `head` | project, table, at: `Option<VersionRef>` → `InputHead` (job refs from memory or `table_versions`, §5.4; the reply carries that version's filtered `pb::Manifest` (≤ 256 KiB), taken from the coordinator's pinned disk copy of every job-ref version (§4.1 "Coordinator disk"); only when the copy is missing (new, empty disk) is it read over CS: one ranged GET of the whole file, size from `table_versions.manifest_size`, through `Pipe<StoreRead>` into the block cache, never Lance's two-step tail read; so the node opens with no manifest GET; for `calls_recent` its pending records in `rows`) | new (K-SQLHEAD, UD034-UD036, LJ054, LJ057). A data node asks only for a job ref it has no `Committed` notice for (§9.4 LJ057) |
| `job_status` | project, job → status | new (UD068, UD070) |
| `secret` | — | deleted: secrets ride the lease (K-R7) |
| `reserve` | — | deleted: edits go client → coordinator (K-EDIT) |
| `edit_commit`, `log`, `committed`, `next_chunk`, `chunk_done`, `produced`, `report_produced`, `finished`, `record_call` | — | deleted: `Publish` carries them (3.2) |
| `find_call`, `latest_call` | — | deleted: the coordinator puts hits and `resume` into `CallPlan` at planning |
| `progress` | — | deleted: now the `Progress` push |

**Coordinator → node** (`N/node/coordinator.rs:178`). These are kept: `probe_stores` (`:238`), `worker_jobs` and `stop_worker` (`:246`). The pushes `job_done` and `edit` are now the messages `JobDone` and `Committed` on the node-control stream.

**Client → coordinator** (`C/server/calls.rs:401-647`). Kept as is:

- `update`, `use_store` (caller `py/project.py:186`), `remove_project`
- `open_store`, `define_view`
- `status`, `wait`, `cancel`, `pin`, `progress` (on the `Control` pipe: redial for 60 s and resend, UC027; a job being cancelled reads as `running`, UC073)
- `data_node`, `call_blob`
- `table_kind`, `register_worker` (callers `py/project.py:201`, `:579`)
- `secret`, `share`, `set_secret`, `remove_secret`
- `job_graph`, `job_code`, `delete_recipe`
- `store_uri`, `stop_worker`
- `worker_cert` (`C/server.rs:706`)

Changed or new:

| Method | Args → reply | Status |
|---|---|---|
| `append`, `update`, `delete` | project, table, rows inline (≤ 16 MiB, else `upload: u64`, the key of the client's `Upload` stream to the coordinator that holds them, §3.1 "Edits") or `_id`s → version | new route (K-EDIT, UA028, UA042, UA044, UA067, US043, US046, US047, UD026-UD032, UC018, LT004, LJ012, LJ044, LJ051, LJ052). The coordinator checks `_id`s via `__fg_id_idx` and its filters (§5.2 step 3), takes `_pos` from its in-memory block (§4.7 "Counters"), writes the data file, then the manifest: ½ + 1 + 1 + ½ = 3 round trips (C 450, D 190), §9.2 |
| `sync_literal` | project, table, rows, hash → version or none | moved from the data node (UD031) |
| `declare` | `TableSpec` (with `index`, `doc`, `store`) → () | changed (UA044, UA051, UA045, UA049, UA050); `set_index` deleted, `index=` rides here and in `RunRequest` |
| `upload_bundle` | hash, bytes → () | new; `submit` carries only the hash (UA091, LJ004) |
| `submit` | `RunRequest` (bundle by hash, call-site pickle inline) → job | changed |
| `stored_recipes` | table → `[(column, recipe, graph node, call-site blob hash, job, rows)]` | new (K-RECIPE, UA065, UA086, UA087) |
| `sql` | query, `params`, the client's unplanned recipes → rows (catalog-only tables; the rest goes to a data node) | changed (UA082, F5b.23) |
| `gc` | `target: Option<String>` → report | changed (UD045, F5b.22, F5e.8) |
| `drop` | name: table, view, job id or `cache:<op>` → () | renamed from `drop_table`, gains the job and cache forms with their refusals (UD041-UD043, F5b.21) |
| `actor_open` | actor → node address, once placement picks the node (a notify, lock per (project, actor)); may carry the first call through the relay | changed (US055, LJ048, RF-R6) |
| `draw`, `graph` | → diagram; rows sampled on a data node, one query for all boxes | changed (K-COORDREAD, UA081, UC077) |
| `table_version`, `table_uri` | — | deleted (no product caller; tests move to `fg.versions`) |

**Client → data node** (`N/node/peers.rs:536`). Kept as is: `sizes`, `storage`, `sample`, `has_blob`, `put_blob`, `settle`, `sql` (streams `SqlRows`), `actor_call`, `actor_stop`, `actor_flush` and `actor_detach`. Deleted: `append`, `update`, `delete`, `sync_literal` (they go to the coordinator).

**Node → node** (`N/node/peers.rs:6`):

- `push` is now the `Push` message.
- `abort` and the `Batch` and `Read` relays (`:306-460`) are deleted. Stages run on their op's node (s4 §3.1), so nothing is relayed.
- DDP actor calls reach rank nodes as `Push` on an edge from the call log.

**Worker → node** (`N/node/worker_link.rs:401`). Kept as is: `put_blob`, `value` and `secret`; the node answers `value` and `secret` from the lease (K-R7), with no coordinator request.

---

## 4. Storage layout

### 4.1 Paths under a store root

| Path | Holds | Writer | Status |
|---|---|---|---|
| `<root>/_fieldgraph.json` | store contract (`S/layout.rs:13-18`, `write_contract` `:667-714`) | first opener | kept: contract 4 (FRI 5); no refusal of old stores (K-OLD) |
| `<root>/_coordinator.json` | owner record: the coordinator that commits this store (`S/layout.rs:22`, `claim_commits` `:616`) | `fg server` | kept |
| `<root>/tables/<t>.lance` | user tables, yields tables (`t.of(T)`), actor call logs (`S/layout.rs:784`) | coordinator commits; nodes PUT data files | changed: op files (4.2) |
| `<root>/tables/<t>.lance/_fg/records/<version>.json` | the `fg.calls`/`fg.covered` records of one commit when they pass 16 KB (4.6) | coordinator, in the cycle's data step | new |
| `<root>/tables/<t>.lance/_fg/idbloom/<segment uuid>.bin` | the `IdFilter` of one `__fg_id_idx` segment (4.2 "Indexes"); gc deletes it with its segment | coordinator, beside the segment's index files | new |
| `<root>/tables/<t>.lance/_fg/ids/<uuid>.arrow` | `Part.ids` of a part whose ids pass 4 MiB (§3.1 "Inline publish parts"); gc deletes it once the part committed or was fenced | node | new |
| `<root>/tables/<t>.lance/data/g<generation>-n<n>-<uuid>.lance` | base file of a fragment a lease created (`FragmentRef::Job`, §2.2); other data files keep `<uuid>.lance` | node or coordinator | new name |
| `<root>/tables/<t>.lance/_transactions/*.txn` | not written: every transaction is inline in its manifest (§2.3 `Committer::commit`, R7-N4) | — | deleted |
| `<root>/cache/<op>.lance` | op cache of `<op>` (`:789`) | same as tables | kept, index rule changed (4.3) |
| `<root>/system/<name>.lance` | `fg.calls`, `fg.errors`, `fg.logs` rows (`:454`; writers `S/system/writer.rs:252`, `:364`, `:395`) | same | kept |
| `<root>/system/calls_recent.lance` | `fg.calls` rows of recent jobs, moved into `fg.calls` off the path (4.6 "calls_recent") | coordinator | new (internal, not a public table) |
| `<root>/blobs.lance` | blob locations: (hash, pack, offset, len, written) (4.4) | coordinator commits; rows from node and coordinator packs | changed: no blob bytes inside |
| `<root>/blobs/<x>/<uuid>.pack` | pack objects: concatenated blob bytes; `<x>` is the first hex digit of the pack's UUID (16 prefixes) | nodes (packs of blobs > 256 KB, files) and the coordinator (one pack per `blobs.lance` cycle of inline blobs) | new (4.4) |
| `<root>/logs/<node>/<seq:020>.fglog` | commit logs (`S/partitions/log.rs:30`) | — | deleted |

Coordinator state directory (`fg server`): `jobs.json` (`C/server.rs:268-274`), `projects.json` (`C/server/fleet.rs:123-150`), `tls/` (`C/server.rs:404`), `version` (`C/server/version.rs:12`), `auth.json` (`S/auth/registry.rs:206`). All kept. `jobs.json` becomes an append-only log, compacted at start (K-R13, risks-fieldgraph R13; UC022, UC071, UC072):

- `JobEntry{project, job, submit_order, generation, request, inputs}`: one line written without fsync when a job is submitted, before its first lease. `request` is the whole `RunRequest` as submitted (its JSON, and its body rows, the call-site pickles, as base64 in this line only; ≤ the submit's own size), `inputs` the (table → version) map planning read; together they are everything re-planning needs, so a restart re-plans every running job, `follow=True` ones included, to the same call keys (5.6, R5-B3). `request_hash` goes: the request itself is stored. An OS crash can lose the line: the job's nodes are then fenced as for an unknown job (5.6), the client's `wait` gets "unknown job", and a rerun computes only what was not committed. One record, so there is no state in which the request is stored but the entry is not, or the reverse;
- `Cancelled{job}`: **fsynced** before `cancel` replies (5.7), so a cancel is never lost (R4-N11);
- `Ended{job, generation}`: the fence entry of an ended job until each of its leases is done (5.6).

Generations are not in `jobs.json`: they come from the catalog `counters` row `generation` (4.7 "Counters"); `JobEntry.generation` is the job's first. The plan is rebuilt from `JobEntry.request` and `inputs` with the coverage loaded from the catalog; partition leases and leased `_pos` ranges are not persisted (rejoin reports them in `LeaseReport`, 5.6). Compaction at start drops the lines of jobs whose catalog status is final (read after the catalog rebuild of 5.6 step 4), so a job whose final status an OS crash lost keeps its `JobEntry` for the re-plan (R8-B2).

Coordinator disk (cluster only):

- `index/<table>/<segment>/<page>`: `__fg_id_idx` pages of tables that take edits or ids by value, pinned outside the LRU, and `index/<table>/<segment>.bloom`, the segment's `IdFilter` (`IdPages`, §2.3; 4.2 "Indexes");
- `deletions/<table>/<fragment>.arrow`: every deletion file the coordinator wrote, pinned (5.3 step 2);
- `manifests/<table>/<version>.manifest`: a copy of each manifest the coordinator commits that a job ref can name (a job's last version of each table it wrote, 5.4 "Job refs"), written from the buffer it PUTs (0 requests), pinned until gc removes that version (LJ057, R7-B6). Size: one manifest per (job, table), ≈ 207 KB per job for a 1B-row table, so 1,000 jobs ≈ 207 MB, under 1% of that table's pinned `__fg_id_idx` pages (≈ 24 GB). A version whose copy is missing (a new, empty disk) is read from the store (one GET of known size) and copied; `refill` brings the copies back in the background;
- `blocks/`: the coordinator's `BlockCache` within `FG_DISK_CACHE` (other index pages, blocks of files it reads for the id check and maintenance).

In test mode the store is local, so none of these copies exist: `IdPages` and the deletion reads open the store's own files, with no copy and no pin (R4-N14).

The catalog location is kept: SQLite next to the store in test mode, Postgres beside the coordinator on a cluster (`C/host.rs:222-233`).

Node disk cache (`FG_DISK_CACHE`, default 64 GiB, `N/node/disk.rs:8`):

- `blobs/<hash>`
- `blocks/<hash of path>.<n>`, 16 MiB blocks of store objects (K-BLOCK); read-ahead fills them (2.1); per-project directories, `disk_cache` tables pinned first (UD059, UC066)
- `graphs/<hash>`: new; the `GraphSpec` and `CodeRef` cached by `graph_hash` (req §3 P6)

These are LRU by mtime, swept every 60 s (`N/node/disk.rs:5-12`).

### 4.2 User tables and their data files

- **Columns.** The system columns are `_id`, `_pos`, `_job`, `_parent`, `_call`, `_cursor` and `_source`, with the types at `S/tables/columns.rs:129-138` (kept). After them come the user columns.
  - Every stored op column `c` adds `__fg_key_<c>` and `__fg_recipe_<c>` (FixedSizeBinary(16), `S/tables/columns.rs:11-17`).
  - `is_internal` (`:61`) hides `__fg_*` from SQL.
- **Fragments (K-FRAG).** A job writes new fragments of at most clamp(rows of the append / (4 × nodes leased), 65,536, the table's target) rows. The target is `FRAGMENT_ROWS` = 2^21, or 2^22 once the head's entries of fragments of at least the target pass 200 KB (`Head.manifest`, measured; Manifest bound below). The clamp uses the job's planned row count when known and the target for sources and `follow=True` jobs. There is no byte cap: readers fetch ranged GETs of ≤ 16 MiB, so file size does not set request size (read-ahead counts blocks of 65,536 rows). Balance is ±1 fragment per node (1B rows on 100 nodes: 4.77 per node; the node with 5 ends ≈ 4.8% after the mean, LJ020 9,150 s → ≈ 9,590 s, within its gate).
- **Base files (R10-B1).** A producer has one open base file per table (`NodePublisher::new_fragment`). It closes it, publishes it as an Append (or an inline part) and starts n + 1, at the first of: the clamp above reached; while it holds rows not yet published, T = max(`commit_interval`, 10 × the last base-file write) after its first unpublished row (the op-file rule below); `ReaderWaits`, `Idle`, `Cancelled`; lease end. So rows reach a version within T + one cycle, as today's sinks flush every `commit_interval` (`docs/features/execution.md:115`), and a node loss loses at most T of a source's rows (FRI 46). A base file is written whole once and never grows; small fragments become full ones by compaction rule 1. Count: ≤ ⌈D / T⌉ + 1 base files per (producer, table) over a run of D seconds, each one PUT (inline parts: 0 node PUTs). Cost forced by FRI 46 and execution.md:115, against fragments that close only when full (which would hide a slow source's rows for up to 32 min at LJ020's 1,093 rows/s per node): the compaction rewrites priced in rule 1.
- **Manifest bound (R4-N4, R10-B1).** A manifest holds the fragment entries, the schema and index section, the cumulative properties (4.6) and the inline transaction (lance-13.0.0 `src/io/commit.rs:403`), which repeats the post-image of every fragment the commit touched. Entry bytes (risks-lance R5 settled, real schema): 348 B with base + 3 op files, 427 B with base + 4, so 79 B per data file and ≈ 111 B for a base file alone (derived from those two; unverified until step 8.7 measures it). Entries are the fragments of at least the target (live rows / target) plus small ones, and small ones come only from producers still appending (Compaction rule 1): ≤ 22 per producer that appends to the table (≤ 7 per class, ≤ 3 classes for base files of ≥ 4,096 rows, and its newest), ≤ 50 per producer of 1-row files, and ≤ 8 in all once its producers' leases end (rule 1 (d)). Other properties: schema and index section ≈ 6 KB; `fg.publishes` (a seq and the committed n ranges per (lease, table), 4.6) and `fg.ranges` ≈ 7 KB at 100 nodes; `fg.calls`/`fg.covered` ≤ 16 KB (past it the sidecar, 4.6).
  - **At rest** (no lease that appends to the table runs; the LJ005 and LJ052 shape). 1B rows: entries (477 + 8) × 427 B = 207 KB; inline transaction ≤ the touched entries ≤ 207 KB; with the properties ≈ 443 KB ≤ 448,880 B = 31 × 14,480 B. So a commit after idle costs at most 4 extra CS round trips (⌈log2(S / 14,480 + 1)⌉ − 1 = 4 for S ≤ 31 × 14,480); a cycle touching ≤ 100 fragments stays ≤ 290 KB, still 4. A `follow=True` job is never at rest (its leases do not end): its small fragments follow rule 1 (a) and (b) only, so each of its producers keeps ≤ 50 (≤ 7 per class over ≤ 7 classes of 1-row files), ≤ 50 × 427 B ≈ 21 KB per producer; a one-row edit (LJ044) adds one small fragment and touches a few. LJ044's tables are small (one row edited, one cell computed; the case gives no size), so its manifests stay under 14,480 B and pay no slow start, as its 825 / 305 assume; the same edit on a 1B-row output table written by a `follow=True` job on 100 nodes pays the "While P producers append" figure below (≤ 7 extra CS after idle, no gate case has that shape; a job on one node: (477 + 8 + 50) × 427 B + properties ≈ 265 KB, ≤ 4 extra, as LJ005).
  - **Op caches and `blobs.lance`** (no `_pos` order to keep, so any small fragments group, rule 1). LJ020's caches (1B entries from 100 producers, base files of ≈ 10,930 entries per 10 s): (477 full + 100 new + 100 being merged + 21) × 111 B = 77 KB; inline transaction ≤ (100 new + 13 group outputs) × 111 B = 13 KB; properties 29 KB; ≈ 119 KB, ≤ 3 extra round trips. Before this rule a running job's cache fragments were never compacted: 100 × 915 intervals = 91,500 fragments, 32-39 MB (R10-B1).
  - **While P producers append to a table in `_pos` order** (the count depends on live rows and P, not on how long the job runs). An LJ020-shaped 1→N output of 1B rows on 100 nodes (base files ≥ 4,096 rows, ≤ 22 small per producer): (477 + 22 × 100) × 427 B = 1.14 MB, inline transaction ≤ (100 new + 100 given op files + 13 group outputs) × 427 B = 91 KB, properties 29 KB: ≈ 1.26 MB, ⌈log2(1,260,000 / 14,480 + 1)⌉ − 1 = 6 extra CS round trips on that table's cycles while they run. No gate case commits after idle to such a table: LJ020's gate is throughput, and a cycle of 1 + 7 CS (1.2 s at C) per 10 s `commit_interval` keeps one cycle per interval. A `follow=True` job on 100 nodes fed by 1-row edits (≤ 50 small per producer, rule 1): (477 + 50 × 100) × 427 B = 2.34 MB, with the transaction and properties ≈ 2.46 MB, ⌈log2(2,460,000 / 14,480 + 1)⌉ − 1 = 7 extra CS while it runs; no gate case has that shape (LJ044's tables are small). When the producers' leases end, rule 1 (d) brings the table back to the at-rest figure within its next cycles.

  The bound is checked on measured bytes. The target doubles to 2^22 when the entries of fragments of at least the target pass 200 KB (small fragments do not count: rule 1 (d) merges them once their producers' leases end).
- **Compaction (R8-B1, R10-B1)** has one mechanism for its four rules, also while a job writes (UD066, K-UD8):
  - **Which fragments.** A fragment is open while a lease reads it (s4 §4.2), or while a running job writes a column of its table and has not covered it (coverage in memory, `Coverage::uncovered`, 0 requests); open fragments are never in a group. Every committed fragment is closed (a base file is written whole once, "Base files"), so a running job's fragments, its op caches' and `fg.calls`/`fg.errors`/`fg.logs` fragments are compactable as soon as they are covered; nothing waits for the job to be final. This is sound because no part names a committed fragment by id or offset once it is covered: op files and `DependsOn::Cells` name it only while it is uncovered (so open), withdrawals and 1→N replacements are `DeleteRows::Pos`, resolved at take by `_pos` wherever the rows are (§2.3), and upsert deletes are looked up at take (§5.2 step 3). The earlier clause "or while the job whose generation made it is not final" is removed: it kept every fragment of a `follow=True` job, an actor or an endless source out of compaction forever (R10-B1). Tests: `test_compaction_skips_fragments_a_running_op_has_not_covered`, `test_a_running_jobs_covered_fragments_are_compacted_and_a_later_withdrawal_still_lands`.
  - **Where the I/O runs.** `compact` plans groups from the held head, reads the old fragments and PUTs the new files through `Pipe<StoreRead>`/`Pipe<StorePut>`, outside the table's commit slot, recording what it read (`ReadFragment`: id, deletion-file id, file paths). Nothing waits on that I/O.
  - **How it commits.** The groups ride the table's next `Update` cycle (`CommitBatch.rewrites`, §2.3): old ids go to `removed_fragment_ids`, new fragments to `new_fragments`, in that cycle's one transaction (lance-table-13.0.0 `manifest_build.rs:798-830`). A group never starts a cycle and is never alone in one, so no edit or part ever waits behind compaction (LJ012, LJ051, LJ052 unchanged). In a `Merge` cycle groups wait for the next `Update`. A table that gets no later cycle keeps its small fragments until one comes: at most the fragments its last cycles made, never more than (live rows / target) + 8 + 22 per producer still appending (rule 1). That next cycle's manifest is already the compacted one: the waiting groups ride it, so its fragment list is at the at-rest figure, and its inline transaction adds only the group outputs and removed ids (≈ 200 × 427 B + 2,200 × 8 B ≈ 103 KB after a 100-producer job, inside the 207 KB of touched entries the bound allows).
  - **Check at take.** A group whose old fragments' head entries differ from what it read, or which a part of the same cycle touches, is dropped and planned again from the new head (Lance replaces fragments by id without checking them, `index_maintenance.rs:732-777`, so this check is what keeps a delete, an upsert delete or a `drop_after` withdrawal from being lost: FRI 2, FRI 14, FRI 33). Test: `test_a_delete_committed_during_a_compaction_read_is_kept`.
  - **Indexes.** fg uses no stable row ids, so a removed fragment's index entries stay in the segments with addresses into a fragment the head no longer has. Every index reader (the `_id` check, `OpCache::probe`, scalar index scans) keeps only hits whose fragment is in the head; this is also how Lance itself scopes a segment (`retain_relevant_indices`, `index_maintenance.rs:517-557`, effective coverage = bitmap ∩ live fragments). Merging a segment drops the entries of fragments no longer in the head (`OldIndexDataFilter::Fragments { to_keep, to_remove }`, lance-13.0.0 `src/index/append.rs:125-240`), so dead entries live until the next tier merge. The new fragments are unindexed; for a table with ids by value their rows enter the id tail at that commit (the coordinator wrote them, so it has their `_id`, `_pos`, `_job`, `_parent` without a read) and an `__fg_id_idx` delta is queued right after, like after any id-bearing cycle (§5.2 step 3). Test: `test_an_append_repeating_an_id_of_a_compacted_fragment_fails_with_duplicate_id`.
  - **Table order (R10-N4).** A group's rows are written in `_pos` order (`order::Permuted`, `docs/features/tables.md` "Compaction"). On a table read in `_pos` order a group is a run of fragments adjacent in `_pos` order: no other head fragment's `_pos` range lies between or overlaps them (the cut rule of tables.md "Compaction"), so a rewritten fragment sorts where its rows were and adds no read chain. Op caches and `blobs.lance` are read by key, not in `_pos` order, so their groups take any closed small fragments.
  - Rules:
  1. **Merge small fragments.** Classes below the target grow by 8: class k (k ≥ 1) holds fragments of [target / 8^k, target / 8^(k−1)) rows. It replaces "every 64 commits" (`COMPACT_AFTER`, `S/tables/handle.rs:62`).
     - (a) 8 closed fragments of one class k ≥ 2 (in one run, on an ordered table) merge into one.
     - (b) Class 1 fragments of one run whose rows sum to at least the target are rewritten as fragments of target rows, plus one fragment of the rows left over.
     - (c) Fragments of at least the target are merged again only by (d).
     - (d) When its producers' leases ended, all its small fragments merge into fragments of target rows plus one remainder; a remainder whose neighbors are fragments of at least the target merges into the smaller neighbor (so a fragment holds < 2 × target rows).
     - Count: per producer still appending, ≤ 7 per class over ≤ 3 classes (its base files hold ≥ 4,096 rows at LJ020's rate; ≤ 7 classes at 1-row files) plus its newest: ≤ 22; after (d), ≤ 8 in the table (Manifest bound above). A producer that never ends (a `follow=True` job, an actor, an endless source) gets no (d): rewriting a full neighbour each time it goes quiet would make one small edit rewrite a 2^21-row fragment and its op files (memory `performance-target-80pct`, "work scales with change"). Its small fragments obey (a) and (b) only: ≤ 7 per class over ≤ 7 classes for 1-row files, ≤ 50 per producer (the "While P producers append" figure below).
     - Rewrites per row: one per class it passes, ≤ 3 for base files of 4,096-32,767 rows (LJ020: 10,930 rows per 10 s per node), +1 for (d). Requests per group: one ranged GET per old data file and one PUT per new file, outside the commit slot. LJ020-shaped 1B-row output with 3 op files per fragment: 91,500 base files → 11,438 class-3 groups (8 × 4 GETs + 4 PUTs = 36 each) + 1,430 class-2 groups (36 each) + 477 outputs from 1,430 class-1 fragments (5,720 GETs + 1,908 PUTs) ≈ 471k requests over the 9,150 s job, ≈ 51/s on the coordinator, and ≈ 3 × the table's bytes read and written by it. Cost forced by FRI 46 and `docs/features/execution.md:115` (rows visible each `commit_interval`, "Base files"); today's code pays the same kind: a fragment per commit and an LSM merge every 64 commits (`docs/features/tables.md` "Compaction"). Off every path.
     - On a table with ids by value the rewritten rows enter the id tail until the next `__fg_id_idx` delta (Indexes below), so the tail holds ≤ 2 cycles of appended and rewritten rows: at LJ020's shape with given random ids ≈ 2 × (1.09M + 3.3M) rows × 55 B ≈ 0.5 GB (was 180 MB with no rewrites counted, 5.2 step 3).
  2. **Op-file merge.** A closed fragment with more than 4 data files gets one group whose new fragment keeps its base file and replaces all its op files with one file holding every op field. Its id changes (it is a new fragment), so index coverage moves as in "Indexes" above.
  3. **Combined writer.** When planning finds that a job would push a table's fragment entries past 200 KB (fragments × entry bytes after the job's d op files), the cells of all the job's ops on fragment f go to one writer (the `route` node of the job's last op stage on that table, via `RowKind::Cells`), which writes one file per fragment for the job. A 16-op table therefore never passes 5 files per fragment (§8 Q14).
  4. **Mostly deleted fragments (R10-N2; kept from `docs/features/cache.md` "Per table" rule 3).** A `gc` run (`p.gc`, `fg gc`, the server's sweep) queues, per table, a group for every closed fragment with a deleted row, as cache.md says; between gc runs, a closed fragment of which at least half the rows are deleted gets one. Each is rewritten alone without its deleted rows (a run of one, as tables.md "Compaction" says: "A run of one fragment is rewritten only to drop its deleted rows"), riding the next `Update` cycle like every group; a fragment whose rows are all deleted is removed with no new file (`removed_fragment_ids` only). So erased cache entries (`gc`, 4.3 "Deletes") and deleted rows leave the store at the next cycle after their delete and version retention, not only when a fragment is merged for size. Requests: its GETs and one PUT per data file, 0 for a fully deleted fragment. Test: `test_gc_rewrites_a_mostly_deleted_cache_fragment_and_its_bytes_leave_the_store`.

  Coverage moves by `Coverage::carry` when the riding cycle commits (UD024); op files move with their fragment (FRI 2). req §6c has no compaction term (it ran after the reply); compactions per appended fragment rise only by rule 1's interval-closed base files (priced there), and the commit request is the riding cycle's own, so compaction adds only its GETs and PUTs.
- **Data files of a fragment.**
  1. A **base file**: the system columns and the columns the rows arrived with (source rows, appended rows). It is written by the producer that made the rows (the node whose stage yields or reads them, which numbers the fragment `Job{generation, n}`), or by the coordinator for an inline part (under the producer's `Job` name) or an edit, and committed in the cycle's `Append` entries.
  2. One **op file per (fragment, op)**: the op's output columns plus their `__fg_key_<c>` and `__fg_recipe_<c>`. It has the same field set on every fragment (s4 §5). For a fragment created in the same cycle, op files go into that fragment's `FileRef` (several files per new fragment, risks-lance R6). For an existing fragment, the cycle's post-image of that fragment adds the file and tombstones the fields it replaces (5.3 step 2). Rows of the fragment that are not done yet keep their stored value (`merged_with_old`, s4 §5).
- **Who writes (W, R7-B2).** This is the one rule; it holds for input fragments and for fragments the job creates alike. One writer per (fragment, op): the node of the op's stage set whose lease range holds the fragment's partition (`route`, §2.6: `fragment_class(f)` for `Id(f)`, `fragment_class(xxh3(g, n))` for `Job{g, n}`). The producer sends every row batch with its fragment's ref, so the column stage on another node computes it and writes the op file under the same ref; no cells go back to the producer and no hop is added (LJ029, S2 and S3 keep their step counts). The coordinator joins the Append and the op file by the ref (§5.2 step 2). In fragment mode every row of f for op X is computed on its writer, which knows f is complete when the producer's `FragmentEnd{fragment, rows}` arrives. In row mode (tables under 2 fragments per node) rows of one fragment are computed on several nodes; they send their cells to the writer as `Cells{fragment}` batches on the edge stream (spilled within the disk budget; if it fills, the writer writes the file with `merged_with_old` for missing rows and continues, so it never deadlocks). Two files for one (fragment, op) cannot both be taken: a re-lease fences every older generation of the job (§5.6), so only the new generation's file commits; within one generation the part seq check drops resends.
- **When an op file is written (one rule for every fragment size, R8-N7).** It is written when the fragment is complete, at job end or cancel, when a reader waits (`ReaderWaits`, a follower), and otherwise, while it has new cells, at most once per T = max(`commit_interval`, 10 × the last write's duration) (`CellWriters::due`). So cells reach a version within T + one cycle, as today's sinks flush every `commit_interval` (docs/features/execution.md:115), and rewrites use ≤ 10% of the writer's store time whatever the fragment size. Count (R8-N7): ≤ ⌈D_f / T⌉ + 1 PUTs per (fragment, op), D_f = the time from the fragment's first cell to its last; 1 PUT in every gate case (each fragment's cells come within one interval). A slow op pays it: a 65,536-row fragment at 1 row/s writes ≤ 6,555 files over 18 h, ≤ 0.1 PUT/s, each ≤ the final file size. A rule writing only when new cells pass 1/8 of the file was considered: it bounds bytes to 9 × the file but delays a slow op's cells by up to 1/8 of the fragment's time (35 h at 2^21 rows and 1 row/s), against the documented flush; rejected. Each write is a whole file with `merged_with_old` for rows not done; an open multipart upload is never published. Op-cache entries do not wait for it (4.3), so a crash repeats at most the rows in flight (`docs/design.md:1336-1342`, `docs/features/execution.md:62-64`).
- **Field ids (R3-B2).** Node files carry no Lance field ids. A node writes each file with the columns of `LeaseSpec.outputs[table]` it has, in stored order, by name (`WireDataFile.columns`). At take the coordinator fills `fields` and `column_indices` from its head schema (with this cycle's new fields) by name, using `lance_file::versions::data_file_columns(version, &file_schema)` (lance-file-13.0.0 `src/versions/mod.rs:215`), not a hand-made zip. This is sound because Lance's v2 reader maps a file's columns only through `DataFile.fields` and `column_indices` and never compares ids stored in the file (lance-13.0.0 `src/dataset/fragment.rs:1457-1465`). The decoder trusts the dataset's types, so a file's column types must equal the stored ones: the node casts each column to its stored type (`schema::cast_unified`) and, when a value does not fit, writes the wider type and sends `Part.schema` (next item). A column the table lacks gets its field id in the cycle's `Merge` (5.3 step 2); nodes need no id and no `AddColumns` before they write. **Struct children (R8-N6):** the coordinator builds the file's Lance schema by walking the file's own Arrow schema in the file's order and giving each field, at every depth, the head's id for the same path (the chain of names from the top-level column); a child whose path the head lacks takes its new id from this cycle's `new_fields`. `data_file_columns` then gets that schema, so `fields` and `column_indices` follow the file's child order, whatever order the head lists the children in, and a newly added child is mapped like any other.
- **Types across commits (R3-B3).** A column's type is the unification of every value it has stored (`docs/features/tables.md:174-180`; `unify`, `S/tables/schema.rs:15`): ints widen to Int64; an int meets a float as Float64; struct fields are the union of both sides. Rules:
  1. **On the node.** Values that fit the stored type are cast to it. Values that need more (an Int64 into an Int32 column, a float into an int column, a struct with a new child) make the file's column `unify(stored, batch)`, and the part carries `Part.schema`. An int beyond 2^53 meeting Float64, and an int beyond Int64, are refused with an error naming the column (C8, `S/tables/schema.rs:218-226`, `py/tables/codec.py:111`, `:150`, `:427`).
  2. **At take.** The coordinator unifies the head schema with every taken part's `Part.schema`. Two cases, by Lance's `Merge` rule (lance-table-13.0.0 `src/transaction/validate.rs:257-357`):
     - **New field ids on new paths: no rewrite.** A column new to the table, and a struct (or list of structs) that gains a child, add fields with new ids (`max_field_id` + 1 onward) on paths the schema did not have. The struct's own id keeps its logical type, which is `"struct"` whatever its children (lance-core-13.0.0 `src/datatypes.rs:353`, `:372`), so `shared_field_binding_changes` (`validate.rs:391-416`) finds no change, and a new id on a new path has no materialization check (`:330-353` checks only paths that existed). The cycle becomes one `Merge` in place of its `Update` (0 extra requests). Fragments without a file for the new id read it as null: `NullReader` for ids missing from every file of a fragment (lance-13.0.0 `src/dataset/fragment.rs:1603-1615`), and the struct's children from several readers are merged (`merge_batches`, `:3434`, lance-arrow `RecordBatchExt::merge`).
     - **A type change: `Maintenance::Widen`.** A column whose existing field changes type (an Int32 column meeting Int64 values, an int column meeting floats, a child of a struct changing type, and a NULL-only `fg.none` column getting its first typed values, `docs/features/tables.md:174-190`) moves its whole top-level column to new field ids. Lance accepts a remapped existing path only when every fragment of the `Merge` materializes the new id (`validate.rs:330-353`), so the widening writes one one-column file per fragment of the table, before the cycle that carries the wider values: for a fragment holding the column, `cast_file` (a ranged GET of the column's pages, cast, PUT: 2 requests when the file is ≤ 16 MiB, else 1 + ⌈S / 16 MiB⌉ GETs and the multipart PUT of §2.1 `StorePut`); for a fragment without it, and for every fragment of an `fg.none` column, one PUT of an all-null file (1 request; its bytes are a few KB of null bitmap and offsets per 2^21 rows). The old ids are tombstoned (-2) in the old files. All files are PUT in parallel through `Pipe<StoreRead>`/`Pipe<StorePut>`; then one `Merge` (the manifest). `Maintenance::Widen` is alone in its cycle (§2.3), and the job's cycle that needs the wider type follows it. The cast reads the column on the coordinator, as compaction and index builds do: a maintenance rewrite, not rows on the data path (redesign.md §4 keeps the coordinator off user rows of jobs; today's `retype.rs` `widen_column` rewrites stored data the same way).
     - **Count, 1B-row table (477 fragments of 2^21 rows).** A column on every fragment: 477 × 2 = 954 requests, then 1 for the commit (the manifest; no txn file). A column on 100 fragments: 100 × 2 + 377 × 1 + 1 = 578. Sequential steps: GETs (1), PUTs (1), manifest (1), so 3 CS round trips plus bytes: an Int32 → Int64 column is 4 GB read and 8 GB written, ≈ 10 s at 10 Gbit/s, bandwidth-bound. It runs once per (column, type step); no gate case widens (§9.6).
  3. **Stragglers.** A part written under an older `schema_version` (its node had not yet seen `Committed.schema`) whose column is narrower than the stored type is cast at take: its file is rewritten with `cast_file` (+1 GET +1 PUT for that part). Nothing is refused for being written at an older version.
  4. **Indexes.** A widened column's old field ids leave the schema, so `retain_relevant_indices` drops its index at the `Merge` (lance-table-13.0.0 `src/transaction/index_maintenance.rs:517-534`); it is not a delta. A full `Maintenance::CreateIndex` of the column is queued right after the widening (one segment over all fragments: reads the column once, PUTs the index files, one commit), off the path. Until it lands, readers scan. A `Merge` that only adds fields withdraws coverage only where a fragment's file changed (`index_maintenance.rs:440-465`).
  5. **Readers.** `Committed.schema` goes to every node holding a lease that writes or reads the table; a reader opening a version uses that version's schema.
  6. **Value kinds (R9-B4, dfcbad3).** UUID, Decimal and Enum columns are Utf8, and tuples and sets are lists; they are told apart only by their `fg.*` field metadata, so Arrow unification does not see them. Today's rule is kept: `align_to_schema` (`S/tables/schema.rs:263-300`) compares `kind_of(new)` with `kind_of(stored)` for every column that holds a value and is not `fg.none` (`NO_VALUES`), and refuses with "column c holds X values but the table stores Y values".
     - On the node, `write_fragment`/`write_cells` run that check against `LeaseSpec.outputs[table]` before writing. A mismatch fails the job with `TypeConflict{table, column}` naming both kinds (as `DuplicateId` fails it, "Ids and upserts"); nothing of that file is published.
     - A first kind for a column that is new or `fg.none` goes in `Part.schema` (its fields carry the metadata).
     - At take the coordinator applies the same check to every taken part's `Part.schema`, in take order, against the head plus the parts taken before it. So two nodes that give one `fg.none` column different first kinds in one cycle, or a straggler written before `Committed.schema`, are refused at the second part (rule 7).
     - Edits run the check in `write_edit` against the head, and the client's `append`/`update` raises.
     - Tests: `tests/test_tables.py:650` `test_values_of_another_kind_than_the_column_holds_fail_the_commit` (kept), and new `test_two_nodes_giving_a_none_column_different_kinds_fail_the_job_naming_both`.
  7. **No unification at take (R10-N3).** When a part's schema does not unify with the head (with this cycle's earlier parts), for example a string column meeting ints (`docs/features/tables.md:183-184`, today `mismatch`, `S/tables/schema.rs:170-177`), or a kind differs (rule 6):
     - that part fails alone with `Error{kind: "TypeConflict", table, column}` naming both types or kinds;
     - its publish's ack carries the error, and its version for that table is None;
     - the job fails with that error, like a `Publish.error` (UC029), after the cycle's other parts commit: the rest of the cycle is built without the part, and later parts of the same (generation, table) queue are dropped with the job;
     - a part that is NULL in every row of the column where the types differ is not a conflict (tables.md:184).
     - Test: `test_a_string_meeting_an_int_column_on_another_node_fails_the_job_and_commits_the_rest_of_the_cycle`.

  Tests: `test_an_int_column_meeting_a_float_on_two_nodes_mid_job_widens_once`, `test_a_struct_field_added_in_a_later_commit_reads_null_before`, `test_widening_a_column_computed_on_only_some_fragments_commits_and_reads` (R6-B1: the column on 1 of 3 fragments; all three read the wider type, the two without it read null), `test_a_widened_column_gets_its_index_rebuilt`.
- **Ids and upserts (R3-B4, R4-B2).** Rows that bring `_id` by value (editable appends, source and writer rows with given ids, 1→N yields with `key="id"`) are checked on the coordinator against every row of the table, with today's rule (`S/tables/handle.rs:377-392`, `docs/features/tables.md:44-53`):
  - an `_id` the table lacks is appended;
  - an `_id` written by the same job at another `_pos`, or yielded by two different 1→N parents, is a `DuplicateId`: the part fails, and the job fails naming the table and the first 10 ids;
  - the same job at the same `_pos` (a retry: a worker restart that re-yields a published row, a resend inside one generation) is a **no-op**: the part's row is dropped (its offset joins the part's own deletion vector, so the file is used as written) and the stored row keeps its downstream cells (FRI 32, R8-N2; today `carry_cells`, `S/tables/handle/cells.rs:405-409`, keeps them for the same case). The first committed value of a retry stands;
  - otherwise (another job) it is an **upsert**: the old row is deleted and the new row appended with the `_pos` it was written with.

  The node sends the ids in `Part.ids` and first dedups within its batch (the later of a retry wins; kept from `S/tables/handle.rs:377-420`). The coordinator's check: §5.2 step 3. Derived `_id`s (cells, `_parent:index`, `_call:index`) are unique by construction and are not checked, so a re-produced child is never a no-op: the next item replaces children explicitly.
- **1→N children on refresh and re-run (R10-B2; invariant 13, UA004, UD023, UC010).** A parent at position P has its children at P ++ [index] (`docs/design.md` "Order": "its parent's position, then index"), so its children are exactly the rows with P ≤ `_pos` < P⁺, P⁺ being P with its last element + 1. A 1→N call whose parent may already have committed children sends `DeleteRows::Pos{lo: P, hi: P⁺, call: None}` in the same part as the first of its new children, which makes that part `PartKind::Update`; a call that ends with no children sends it as a `Delete` part with its call end. Adjacent re-run parents of one part share one range (a cache-hit parent between them breaks the range, its children stay).
  - **When "may already have".** (1) the op is refreshed (`refresh=`); (2) the leased fragment's parents had this op computed before under another input or recipe, which the planner knows from coverage and marks in the lease (`LeaseSpec.replace_children`, the fragments it applies to; refreshed fragments too); (3) the lease is a re-lease or hand-off of the job (`LeaseSpec.rerun`, 5.6): an earlier generation may have committed some children of a call it had not finished; (4) a retry of the call inside one generation (worker restart, `retries=`) after the node published some of its children (`NodePublisher` knows). Otherwise (a first run) nothing is sent.
  - **Resolution** (§2.3 `resolve_deletes`, at take): only head fragments whose `_pos` bounds overlap [P, P⁺) are read (`_pos` only, block cache first), plus parts of lower seq taken in the same cycle (an earlier attempt's published children of the same generation); a fragment whose bounds lie inside the range is deleted whole with no read when the range has no `call` filter (children; a withdrawal's `call` filter needs `_call` read). The part's own new children and later parts are never matched. Rows the part deletes do not count in its `_id` check (5.2 step 3), so children with given ids (`key="id"`) re-produced by the call are not `DuplicateId`.
  - **Versions.** The version that takes the first new children of P is the one that drops all of P's old children, so no version holds old and new children of P together (invariant 13). The kept children's `_pos` are unchanged (UC010); later children of the same call arrive in later versions, as on a first run (streaming, docs/design.md "Order").
  - **Requests.** First run: 0. Otherwise 0 when no head fragment overlaps [P, P⁺) (the bounds are in memory, 5.1), else +1 CS step per cycle (one ranged `_pos` GET per overlapping fragment not in the block cache, all in parallel); a refresh of a whole fragment's parents deletes the old fragments whole, with no read. Bytes: ≈ 40 B per range in `Part.deletes`.
  - **Cases.** UC010 (the node running `scrape` killed after an Interval publish committed 3 of a parent's children): the re-leased call's first new-children part carries the range, so the committed table holds exactly the new children after that cycle, +1 CS on that cycle when the old children's fragment is not in the coordinator's block cache (A +0.2 ms, B +20, C +150, D +20: CS is 20 ms at D). A refresh that yields fewer children leaves none of the old extra ones.
  - Tests: `test_sim_a_1_to_n_call_killed_mid_call_leaves_exactly_its_new_children` (UC010), `test_a_refreshed_1_to_n_op_yielding_fewer_children_keeps_only_the_new_ones`, `test_a_re_lease_after_a_partial_commit_of_children_leaves_no_duplicate`.
- **Editable tables (K-UPDATE, risks-fieldgraph R2).** Appends are base files from the coordinator. An update and a re-append of an `_id` are one `Update` version (deletion file for the old rows and a file of the new rows); a delete is a deletion file. `_id` and `_pos` of an updated row stay. Request counts: §9.2.
- **Indexes** (kept, `S/tables/indexes.rs:26-39`):
  - `__fg_id_idx` once a table has 50k rows. After that, for tables that take ids by value (rows above, editable tables), a delta segment after every cycle that added such rows or rewrote fragments (Compaction above), so the unindexed tail is at most two cycles of rows; for other tables when ≥ 65,536 rows are unindexed. A delta reads the `_id` column of the fragments it covers (from the parts' files the coordinator just took: block cache, else one ranged GET per file). Each delta and each merged segment gets its `IdFilter` (§2.3), PUT beside it (+1 request per delta, beside the path). A delta commit never delays an edit on the gate topologies: it is in flight from 1 CS to 2 CS after the edit it follows, and the next edit of a waiting client reaches the manifest step no earlier than 1 CC + 1 CS after that edit's reply, which is ≥ 2 CS whenever CC ≥ CS (A, B, C and D).
  - `__fg_btree_<c>` for each `index=` column; `__fg_zone_<c>` for every other number, string, boolean or timestamp column (`is_scalar`, `S/tables/indexes.rs:40-45`; `__init__.pyi:134-135`; today `indexes.rs:33-35`), built once the table has `ZONE_ROWS` rows and folded per `ZONE_ROWS` unindexed rows (R8-N9). A column left out of `index=` has its BTREE dropped and gets a zone map (UA049).

  They are built by the coordinator as `Maintenance::CreateIndex` commits through the table's queue, during the job as deltas (K-INDEX); `merge(k)` tiers keep ≤ 8 live segments (risks-lance R14). The newest `IndexPages` of every project a node may serve are pushed at join (UC004, K-IDXJOIN). On a cluster the coordinator keeps the `__fg_id_idx` pages of tables that take edits or ids by value pinned on its disk (≈ 12 B + id bytes per row: 45 GB per 1B rows of 32-character ids; the index it built anyway), each segment's `page_lookup` decoded in memory and every `page_data` file's metadata cached (≈ 18 MB per 1B rows; risks-lance R14 settled: a fully cold lookup is 6 sequential rounds, these make it 0), and each segment's `IdFilter` in memory (10 bits per id: 1.25 GB per 1B ids). The need is logged per table at start and when a table's pinned bytes pass 80% of the free disk or its filters pass 25% of the coordinator's memory budget (no new flag, R3-N6).
  - **Throughput of the id check (R7-B5, R8-N10).** An id the filters reject costs ≈ 0.2 µs of coordinator CPU per segment and no read; only true hits (upserts) and the ≈ 1% false positives read a page. Inputs, stated: the coordinator disk does ≥ 20k random 22.5 KB reads per second (≈ 450 MB/s, any NVMe volume; unverified for a given cloud volume, `fg server` logs the measured read rate at start), and memory holds the filters. LJ020's shape (1B new random ids, 109k ids/s): 109k × ≤ 8 segments × 0.2 µs ≈ 0.18 s of CPU per second on one core, and 1.1k page reads/s (25 MB/s), 18× under the disk input. Upsert-heavy sources (every id already present) read one page per id: their rate is the disk's random-read rate, ≈ 20k ids/s at the stated input, and that is the named bound. The cluster-wide bound for new given ids is the coordinator's ingress of `Part.ids` (≈ 44 B per id): ≈ 2.8M ids/s on 1 Gbit, 28M on 10 Gbit, and the filter CPU (≈ 5M ids/s per core over 8 segments), so 100 nodes at LJ020's per-node rate (1.1k ids/s) use < 5% of it.
- **Yields tables** (`t.of(T)`, a raw yields table) add `__fg_row`, `__fg_index` and `__fg_idval` (`E/stages/yields.rs:14-16`). An actor's call log is the table `<name>` with `method`, `args`, `reply`, `_id`, `_pos`, `_job` and `_call` (design §3.11).

### 4.3 Op caches (`cache/<op>.lance`)

- **Columns** (kept): `__fg_key` FixedSizeBinary(16), `__fg_table`, `__fg_column`, `_id`, `_job`, `value`, and `__fg_index` for 1→N children (`S/cache/store.rs:22`).
- **Index.** `__fg_key_idx` is a BTree with `KEYS_PER_PAGE` = 512 (kept). The coordinator adds a delta segment whenever ≥ 65,536 entries are unindexed and no delta of that cache is in flight, during the job as well as after it, and for a follow job also when it goes idle. `OptimizeOptions::append()` is `num_indices_to_merge: Some(0)` (`lance-index-13.0.0/src/optimize.rs:78-84`), which indexes every fragment unindexed at that moment, so a delta takes everything waiting: a queue that falls behind makes bigger deltas, not more of them, and the cache rate is not capped by the delta size (R3-N8). Tiers keep ≤ 8 live segments (K-INDEX, K-R14). The threshold is unchanged, so delta commits per entry do not rise against req §6c. It replaces `max(10000, indexed/4)` (`S/cache/store.rs:396`, `:461-468`).
- **Entries** are Append parts published on `Trigger::Interval` and `Trigger::SlowRow` (a row slower than `commit_interval` publishes its entry at once), independent of their fragment's op file, so a re-lease after a crash probes the cache, finds every finished row, and a slow or paid op repeats at most the rows in flight (R2-B6).
- **Deletes.** A `refresh=` slice deletes the replaced entries by `__fg_key IN (...)`: the coordinator resolves `DeleteRows::Keys` to deletion files through `__fg_key_idx` and commits a Delete part (K-CACHEDEL; today `S/cache/store.rs`, no tombstone rows).
- **Drop.** `p.drop("cache:<op>")` raises the op's tombstone counter in a durable catalog transaction (4.7 "Counters") and deletes every fragment; keys mixed with the counter start new (UD014, UD015).

### 4.4 `blobs.lance` and packs (R4-B3, R4-N8)

- **Pack objects.** Blob bytes live in plain objects `<root>/blobs/<x>/<uuid>.pack`, concatenated, with no Lance format. `<x>` is the first hex digit of the pack's UUID, so packs spread over 16 prefixes. They are not Lance data files, so no Lance base path is involved (`data_file_dir_for_base`, lance-13.0.0 `src/dataset.rs:2258`, does not apply).
  - A node writes a pack itself for blobs over 256 KB and for files (`put_file`: rename or hard link on a local store), joining blobs of one batch up to `SMALL_PACK` = 32 MB, through `Pipe<StorePut>`, and names it in a `blobs.lance` Append part with its rows (`Part.pack`, `Part.inline` = the rows).
  - Blobs of 256 KB or less ride inline in the publish (a `blobs.lance` part with (hash, bytes) rows). The coordinator writes **one pack per `blobs.lance` commit cycle**, holding every inline blob the cycle took from every publish, and its rows go in that cycle's one Append (req §6c "small blob packs": packs per cycle, not per publish).
  - The two shapes of a `blobs.lance` part are told apart by `Part.pack`: `Some(name)` means the node wrote that pack and `inline` holds location rows (hash, offset, len); `None` means `inline` holds (hash: FixedSizeBinary(32), bytes: LargeBinary) rows for the coordinator's pack. A part never mixes them. Each node-chosen `Part.pack` name is recorded as an alias of the cycle's pack for `DependsOn::BlobPack`.
- **`blobs.lance` rows** (changed): `hash` FixedSizeBinary(32), `pack` Utf8 (the object path), `offset` UInt64, `len` UInt64, `written` Int64. The index is `hash_idx` (BTree). Today's `bytes` blob-v2 column (`S/blobs.rs`) goes.
- **Index upkeep.** `hash_idx` gets a delta whenever ≥ 65,536 rows are unindexed, exactly as an op cache (4.3), during jobs and after; its `IndexPages` are pushed like a cache's. It replaces `BlobStore::index` (`S/blobs.rs:389-431`, UNINDEXED_ROWS 10k, UNINDEXED_PACKS 32).
- **Fragment count.** `blobs.lance` follows the table rules of 4.2: one Append fragment per cycle, compaction at 8 small fragments, fragments up to 2^21 rows (80 B per row). The count does not depend on how often nodes publish: there is at most one cycle in flight per table (5.3 step 7), so the worst case is cycles back to back, one per 2 CS round trips (≈ 40 ms at D, 300 ms at C), i.e. ≤ 90,000 fragments an hour at D. Compaction keeps pace because it is triggered by count, not time: at 8 small fragments a group is read and written outside the slot (one GET per fragment, one PUT: 2 sequential steps, ≈ 40 ms at D) and rides the next cycle (4.2 "Compaction"), so the table holds ≤ 8 small fragments plus the ones being merged and the cycles of 2 steps (≤ 16 at D). Publishes every 10 s from 100 nodes give one cycle per commit_interval under the trigger rule, 360 fragments an hour. Either way the table stays under (live rows / 2^21) + 8 fragments and its manifest under the 4.2 bound (R4-B3: today's per-publish packs would add 36,000 an hour).
- **Locate.** `Blobs::locate(hashes)` answers each hash in this order, all hashes of a batch in one step:
  1. the node's location cache: rows of packs it wrote or read, and the `loc` a producer sends with a blob's hash (`Fetch.loc`, `BlobRange.loc`);
  2. else the `hash_idx` probe (`OpCache::probe` code: page from the disk cache, else one NS read) and the hit row's (pack, offset, len) (one read of that row's block, block cache first);
  3. a hash in an unindexed fragment: one read of that fragment's rows (≤ 65,536 rows ≈ 5 MB, block cache first).

  No `blobs.lance` rows are pushed to nodes (the earlier `Committed.blobs` notice is removed: at 100 nodes it sent up to 25.6 MB of coordinator egress per `blobs.lance` cycle with no bound per second, R6 non-blocking item). Blobs of another node are fetched from that node first (`BlobFetch`), which holds their location, so the lookup above runs only for store reads. So a blob read costs 0 lookup requests when the location is cached or the peer serves it, and at most 2 sequential reads otherwise; `BlobFetch` looks up the next 2 queued batches' blobs in that step, so the lookup overlaps the current batch. Then the bytes: one ranged GET per run of blobs of one pack ≤ `BLOB_CHUNK`, through `Pipe<BlobFetch>` (peer first, then store). req §6c "blob reads" gains the term "+ 0–2 lookup reads per batch of uncached locations".
- **Scattered reads (LJ025).** Blobs read in an order other than written land in many packs, each its own GET. Packs spread over 16 prefixes, so the per-prefix cap (≈ 5,500 GET/s on S3-class stores) can apply 16 times: 88k GET/s ≥ the 41k GET/s LJ025 needs at 30 KB, and the case runs at link rate. unverified for every store, S3 included: S3 splits its partitions by sustained load, not at `/` delimiters, so 16 prefixes give 16 × 5,500 GET/s only after S3 has split them, and a cold bucket starts lower (R6 non-blocking item); R2 and GCS likewise. Step 8.7 measures the rate on S3, R2 and GCS over a cold bucket and after 10 minutes of load.
- **Ordering.** A part whose rows name a blob depends on the `blobs.lance` version holding its rows (`DependsOn::BlobPack`, invariant FRI 47); its data PUT runs at receipt, its manifest waits (the one rule of 5.4, K-US1).
- **Dedup.** Before writing, `Blobs::known` probes `hash_idx` (UD052, UD056); a known blob is not written again.
- **gc.** `Blobs::prune` rewrites pack objects whose live share fell under half into new packs; their rows' new locations ride the next `blobs.lance` cycle as rewrite groups; the old objects are deleted after retention (UD050). Dead blobs (no version within retention names them) leave by a Delete part of their rows in the same queue.
- **Blobs named without being written (DES:1658-1664, the "not covered yet" gc race; notes-digest §4i).** A part may name a blob it did not put in its own packs: `Blobs::known` said it exists, or the value came from a cache hit or from a table version gc has since retired. Rule:
  1. The part lists those hashes in `Part.known` (§2.2); the node knows them, since it chose not to write them.
  2. The coordinator keeps a **deleted-hash set** per project: the hashes of every queued, in-flight or committed blob Delete of the last `FG_RETENTION` (garbage only, 32 B each, bounded by what gc removes in one retention window, never by live rows).
  3. At take, a part whose `Part.known` meets a hash of a queued Delete removes that hash from the Delete (the blob is live again; the Delete commits without it). A hash whose Delete already committed fails the part with `Error{kind: "BlobGone", ids}` before any write; the node puts the blob again (it holds the bytes: it hashed them, or the hit's value is read from its disk cache or a peer) and republishes the part with a `DependsOn::BlobPack` (+1 publish and 1 `blobs.lance` cycle, only in this race).
  4. Nodes keep a `known` answer ≤ `FG_RETENTION` / 2, so every answer a part can carry is younger than the deleted-hash set's window.
  5. Edits and the coordinator's own commits check their hashes against the same set at take.
  6. **After a coordinator restart** the set is memory only and starts empty. Queued Deletes were lost with it (gc plans them again), so only committed Deletes matter, and the `blobs.lance` head records them: for `FG_RETENTION` / 2 after the start (the oldest `known` answer a part can carry, rule 4), each `Part.known` hash is probed against the head's `hash_idx` (the `Blobs::known` probe, run by the coordinator), and a hash the head lacks fails the part with `BlobGone` as in rule 3. Requests: + 1 CS per uncached `hash_idx` page, only in that window and only for parts with `known` hashes; none on a gate path (no gate case restarts). Nothing is fsynced or written for the set.
  Tests: `test_a_value_equal_to_a_collected_blob_is_written_again`, `test_gc_keeps_a_blob_a_queued_part_names`, `test_after_a_coordinator_restart_a_part_naming_a_collected_blob_gets_blob_gone`.
- **Size constants.** `SMALL_PACK` 32 MB kept. `READ_BYTES`, `READ_MIN` and the per-process `UPLOAD_BYTES` are deleted: the `BlobFetch` and `StorePut` windows replace them (K-BLOBBUDGET).

### 4.5 Tags

- **Job tags.**
  - The tag name is the job id, on every table the job wrote and every table it read at a version. Today's naming is kept (`S/tables/handle/versions.rs:318-328`); the method is `Tables::tag_put` (§2.3).
  - Output tags: the coordinator PUTs `_refs/tags/<job>.json` itself (`PutMode::Create`), with Lance's own `TagContents{branch: None, version, manifest_size}` (lance-13.0.0 `src/dataset/refs.rs:758`) serialized by serde, so a Lance format change breaks the build, not the stores. It is PUT in parallel with the manifest of the table's last cycle of the job (the one timing rule; req §3 P4; R5-N3), with no HEAD (K-R10, risks-lance R10). The tag names head + 1 (every cycle is one version, 5.3 step 2), known before that manifest PUT, and so is the manifest size. If that manifest fails, the coordinator deletes the tag file and PUTs it again for the version that did commit, before the reply; a tag naming an absent version is never left behind.
  - Input tags are PUT the same way after the reply to the client (req §3 P4).
  - A job id is new, so the PUT never conflicts. If it does, the tag already holds this job's version and is left alone.
- **Other tags** (kept): `fgref.<hex>.<ver>` (version refs, moved with `update`, `refs.rs:268`) and `literal-<hash24>`. `sync_literal` moves the table's `literal-<hash24>` to the new version and deletes every other `literal-*` tag of the table (C6, `S/tables/editable.rs:276`, `untag_literals` `:285-296`).
- **Readers of tags.** Retention keeps tagged versions (`S/cache/gc.rs:314-345`). SQL resolves job refs on the data node from the `Committed` notices it got, else through `head{at: Job}`, which the coordinator answers from memory or the catalog `table_versions` (job, table, version, manifest_size) by the rule of 5.4 "Job refs", never by listing tags (risks-lance R10, LJ057, §9.4); the tag files exist for Lance readers and retention.

### 4.6 Transaction properties

Each Lance transaction the coordinator commits on a table carries these properties, read back on restart (5.6).

`fg.publishes` and `fg.ranges` are cumulative: every transaction on a table carries the full state of every running job that writes the table, including transactions with no part of the job (edits, compaction, index deltas). A restart therefore reads only the newest transaction of each table, however long a `follow=True` job has run. Their size is bounded by running leases (one integer each per table) and by merged intervals (ranges), never by cycles, publishes or rows (R7-B4): `fg.publishes` ≈ 40 B per lease, ≤ 4 KB at 100 nodes; with `fg.ranges` ≤ 6 KB.

| Key | Value | Example |
|---|---|---|
| `fg.publishes` | JSON array of `[job, generation, seq, ns]`: per running lease that has written this table, the highest committed `Part.seq` of that (job, generation) on this table, and the committed fragment n of that generation there as `[lo, hi]` ranges (base files of two producer stages may close out of n order, so this is a set, not a maximum; it is one range when they close in order; 5.2 step 5 needs it after a restart for refs whose base file a rewrite removed, R10-B1). Parts of one (generation, table) are taken in seq order (5.2 step 2), so every seq ≤ it is committed and none above it is; a publish with no part on this table never counts here | `[["job-3f2a9c1b7e01",7,12,[[1,4]]]]` |
| `fg.ranges` | JSON array of `[job, producer, lo, hi]`: per running job, the committed `_pos` intervals of each producer's leased ranges in this table, merged | `[["job-3f2a9c1b7e01","node-m1-1",0,131071]]` |
| `fg.codes` | JSON array of `[job, table, column, code_key, limited]`: only on the first transaction of a (job, table, column); replaces what commit-log entries carried for the catalog rebuild (`docs/features/partitions.md` "Rebuilding the catalog") | `[["job-3f2a9c1b7e01","videos","asr","9c1e…",false]]` |
| `fg.job` | the job id that made this version, or `edit`, `compact`, `index`, `drop`, `gc` (UD076, invariant FRI 37: version → job for every version) | `job-3f2a9c1b7e01` |
| `fg.pending_from` | `calls_recent` only: the first version whose `fg.calls` records are not yet in a fragment, or absent when none is pending | `418` |
| `fg.calls` | JSON array of the call records whose parts this transaction completed, for running jobs (rebuilt into memory on restart, UC021, UD077, US050) | `[["call-…","done",12]]` |
| `fg.covered` | JSON array of the `Covered` rows this transaction completed, for running jobs | `[["videos","asr",17,"…"]]` |
| `fg.records` | set instead of `fg.calls` and `fg.covered` when those two pass 16 KB together: the path of the sidecar object `_fg/records/<version>.json` holding them, PUT in the cycle's data step (with the data files, before the manifest that names it) | `_fg/records/912.json` |

- `fg.built` (`S/partitions/write.rs:185`) is deleted, together with the commit logs.
- `fg.calls`, `fg.covered` and `fg.records` are per commit, not cumulative. The catalog gets the same rows in the catalog transaction of that commit (5.3 step 6), so restart reads them only for versions after the catalog's last recorded one (5.6), and nothing earlier is lost (US037, US050, US051).
- The producer is the node id a range was leased to; ranges come from the project's `_pos` block (4.7 "Counters").
- **calls_recent.** Every job's `fg.calls` rows are appended to `system/calls_recent.lance`, so a commit of them never meets the big `fg.calls` manifest after idle (≈ 160 KB after a 1B-row job: +3 CS, C 900 against 600). A hit-only job writes no rows: its records go into the next `calls_recent` cycle. When that cycle has no rows it is one `Maintenance::Records` commit, an `Append` with no fragments (Lance commits it: `test_commit_verifies_inline_transaction_without_transaction_file`, lance-13.0.0 `src/io/commit.rs:3046-3086`) whose `fg.calls` property holds the records of **every** hit-only job waiting at take; when ordinary `fg.calls` parts wait too, they ride the same cycle as an `Append` with their fragment and the records in its `fg.calls` property. So N concurrent hit-only reruns share one commit instead of queueing N (R7-N3); a rerun waits at most for the cycle in flight, 1 CS. They are in Lance (invariant 39) after one manifest step (5.5 step 5). Such records are **pending** until a later `calls_recent` Append holds them as rows: the coordinator keeps them in memory with the head and hands them to readers as `Committed.rows` / `InputHead.rows` of `calls_recent` (≤ 256 KB: 32 versions of a few rows). The pending set lives only in coordinator memory: each `Records` transaction carries only the records it completes (`fg.calls` is per commit, table above), and no job writes `calls_recent` as an output, so its `fg.publishes`/`fg.ranges` are empty. Its manifest is therefore ≤ 12 KB of fragments plus the inline transaction with that cycle's records (≈ 100 B per listed op; Lance inlines the transaction in the manifest, so they are counted once in that PUT): one job with ≤ 25 listed ops stays under 14,480 B, one TCP restart window, so the step is 1 RTT after idle; several jobs sharing a cycle pay the slow-start term of their sum (+1 RTT per doubling, O9), still under one cycle per job. A larger hit-only job pays the slow-start term of its own size (+1 RTT per doubling, O9); a job whose records pass 16 KB uses the sidecar, which adds the data step (2 RTT on the store), as any commit with data does. When 32 property-only versions are pending, or the pending rows pass 128 KB, maintenance appends them as one fragment (data, then manifest, off the path), and the head drops them. SQL's `fg.calls` reads `fg.calls` ∪ `calls_recent` ∪ the pending records at the versions the catalog names, deduped by `(call, op)`. When `calls_recent` holds 32 fragments, maintenance moves them: one Append to `fg.calls`, then one Delete of exactly the moved fragments of `calls_recent`, each through its table's queue. `calls_recent` keeps ≤ 33 fragments and a manifest ≤ 12 KB. Restart: the newest `calls_recent` manifest carries `fg.pending_from` (the first property-only version not yet in a fragment); the coordinator GETs the ≤ 32 manifests from there to the head and rebuilds the pending records from their `fg.calls` (5.6 step 4).

### 4.7 Catalog schema

Every table is keyed by `project` first. All statements stay valid in SQLite and Postgres (`S/catalog/schema.rs:1`). The columns are today's (`S/catalog/schema.rs:3-34`) unless the status column says otherwise. `catalog/schema.rs` is one list of `CREATE TABLE IF NOT EXISTS` statements, with no migration steps (old data is reimported, K-OLD).

| Table | Columns | Key | Status |
|---|---|---|---|
| `counters` | project, name, value | (project, name) | changed use: the durable counters below |
| `projects` | name, store, created | name | kept |
| `tables` | project, name, kind, created | (project, name) | changed: `next_pos` goes (positions come from the `pos` counter) |
| `table_versions` | project, tbl, seq, lance_version, job, rows, time, columns, **files**, **kind**, **manifest_size** | (project, seq) | changed: a row on every coordinator commit (job, edit with `job` NULL, drop, compaction riding a cycle, index; UD026, UD029, UD037, K-VERSIONS), in that commit's catalog transaction with its `calls` and `covered` rows; `files` lists the data files the version added and removed, for gc (LJ060, K-GC); `manifest_size` is the manifest file's size, known at commit, so an old version is read in one ranged GET with no HEAD (R7-B6); `fg.versions` shows kinds job and edit only (`__init__.pyi:391-393`); job refs resolve from these rows by 5.4 "Job refs". Lost rows are rebuilt from Lance at every restart, for every table (5.6 step 4) |
| `recipes` | project, table_name, column_name, op_key, version, job, defined | (project, table_name, column_name, version) | kept |
| `ops` | project, name, op_key, code_hash, packages, reaches, init, args, defined_in_job, doc, defined | (project, name, op_key) | kept |
| `jobs` | project, id, name, status, submitted, started, finished, git_commit, git_dirty_hash, client_host, targets, pinned, inputs, error, bundle | (project, id) | kept; no new status value: a job being cancelled shows `running` until it ends `cancelled`; a cancel wins over a later `succeeded` (K-K6, RF-K6, UC073) |
| `calls` | project, id, job, op, call_key, tbl, status, rows_out, result_blob, cursor, started, finished, base; indexes `calls_by_key` (project, call_key) and `calls_by_base` (project, base) | (project, id) | kept |
| `workers` | project, name, process, host, env, cpu, gpu, memory, ops, transport, started, alive, status, reason | (project, name, process) | kept |
| `secrets` | project, name, value (sealed) | (project, name) | kept |
| `shares` | project, tbl, reader | (project, tbl, reader) | kept |
| `views` | project, name, sql, params, stored | (project, name) | kept |
| `collected` | project, job, time | (project, job) | kept |
| `limited` | project, job | (project, job) | kept |
| `codes` | project, job, tbl, col, code | (project, job, tbl, col) | kept |
| `identities` | project, job, tbl, col, key | (project, job, tbl, col) | kept: read by planning (`S/catalog/db.rs:892-903`) |
| `stores` | project, uri, store_id | (project, uri) | kept |
| `locations` | project, name, store | (project, name) | kept |
| `job_graphs` | project, job, graph, progress | (project, job) | kept |
| `job_code` | project, job, code | (project, job) | kept |
| `drops` | project, name, dropped | (project, name) | kept |
| `disk_cached` | project, name | (project, name) | kept |
| `kept` | project, name, op_key, keeps | (project, name, op_key) | kept |
| `sources` | project, tbl, name, rank, input, job, state | (project, tbl, rank) | kept |
| `coverage` | project, tbl, consumer, fragment, base, digest, version, spec | (project, tbl, consumer, fragment) | kept; loaded into coordinator memory at open (s1) |
| `declared` | project, worker, op, code | (project, worker, op) | kept: read by planning for hand-started workers (`C/coordinator.rs:1390-1392` via `declared_code`, `S/catalog/db.rs:1835`) |
| `kept_calls` | — | — | deleted (K-OLD): only the legacy-key branch wrote it (`C/coordinator.rs:471`) and only `S/sql/engine.rs:261-285` read it |
| `leases` | project, job, generation, lo, hi, node, status, started, finished | (project, generation) | kept as today (`S/catalog/schema.rs:18`): one row per partition lease, written in the job's catalog transactions off the path (lease, `lease_done` → `done`, rebalance's new lease, hand-off or re-lease → `moved`; §5.6, §5.8); the kept tests read it (`tests/test_partitions.py:27`, `:150-161`, `:194`, `:284`) |
| `logs`, `current_cells` | — | — | not created; no `DROP TABLE` migration: a catalog is always new (README "Old data", K-OLD). The test helper `drop_catalog` lists `logs` in `CATALOG_TABLES` (`tests/test_partitions.py:26-28`, used only on its Postgres branch, `:57`); that list drops `logs` with this plan, a test-helper edit, no feature |

**Counters (R4-B1).** Three kinds of `counters` rows hold values that must never be reissued, even after an OS crash:

| Row (project, name) | Block | Handed out from memory to |
|---|---|---|
| (project, `pos`) | 2^40 positions | `_pos` ranges of leases (`LeaseSpec.positions`) and edits; one sequence per project, so `_pos` is unique per table (invariant 10, notes-digest:130) |
| (`''`, `generation`) | 2^20 generations | every lease generation, server-wide |
| (project, `tombstone:<op>`) | 1 (no block) | the op's tombstone counter; raised only by `p.drop("cache:<op>")` |

Rules:

1. A block is reserved by `Catalog::reserve_block`: one transaction `UPDATE counters SET value = value + size WHERE project = $1 AND name = $2 RETURNING value` (an `INSERT … ON CONFLICT` first time), run **synced**: SQLite `PRAGMA synchronous=FULL` for that transaction, Postgres `SET LOCAL synchronous_commit = on`. It returns only when the new value is durable.
2. The coordinator hands out values only below the durable `value`. It reserves the first block when the project opens (generation: when the server starts), before it reports ready, and the next block when ¾ of the current one is used, in the background, so no path waits for a sync. A block is 2^40 positions: a project that uses 10^9 positions per hour uses ¾ of one in ¾ × 2^40 / 10^9 ≈ 825 hours ≈ 34 days (R5-N2, R6; 94 years was the figure at 10^6 per hour), then reserves the next in the background, one synced transaction off every path. Generations: 2^20 per block, one block per ≈ 786k leases.
3. After any crash the next process starts at the durable `value`: values handed out before the crash are all below it, so none is reused; the rest of the old block is a gap. `_pos` order and the committed-prefix logic accept gaps (today `reserve_positions`, `S/catalog/db.rs:288-299`, is one autocommit `UPDATE` with the same property). Gaps in `_pos` arise only from this, from a re-lease (its leases take fresh ranges for what was not committed, 5.6) and from deleted rows; design §3.3 allows them, since it fixes order and uniqueness, not density (`docs/design.md:282-298`; invariant FRI 10, FRI 11).
4. The tombstone counter is raised in one synced transaction before the cache's Delete is queued (a drop is not on any gate path).

**Sync mode for everything else.** Every other catalog transaction runs without a sync: SQLite WAL with `synchronous=NORMAL`, Postgres `SET LOCAL synchronous_commit = off`. Sound because Lance is the source of truth (R8-B2): an OS crash can lose the catalog's last transactions, and every restart, for every table of every project, compares the table's head with its last `table_versions` row and rebuilds the rows of the newer versions from their properties, which carry every record (4.6; 5.6 step 4). Until that runs, nothing reads the lost rows: the project reports ready only after it. gc also spares every file the head names (§2.3 `collect`), so a row lost for a table no job writes cannot make gc delete a live file. A job whose catalog status is not final at restart is re-planned from its `JobEntry`, whether or not its `Ended` line survived (that line only fences): nothing is uncovered, so it ends again with the status `rows_outcome` gives from its committed `fg.calls`/`fg.errors` rows, and its recipes and identities are written again (4.1: `jobs.json` compaction keeps a job's lines until the catalog holds its final status).

**Reads after a reply (R4-B5).** Catalog transactions that follow a commit run off the reply path (5.3 step 6, 5.5). `Catalog` registers each one as in flight when it begins, before the reply is sent; every catalog read waits for the transactions in flight at its start. A reader after a reply (`FOR VERSION AS OF '<job>'`, `fg.jobs`, `status`) therefore sees what the reply implied, and a reply waits for no catalog write.

---

## 5. The commit path on the coordinator

The code is `coordinator/publish.rs` (queues, waits) over `store/commit.rs` (Lance transactions). Test mode runs the same code in process: `ProjectHost` implements `ControlPlane` and the node runtime calls `publish` directly. s4 §4.2 says "test mode has no coordinator; the runtime calls this group commit"; the in-process `ProjectHost` *is* that group commit, so there is one commit path, not two.

### 5.1 State held in memory (per project)

| State | Key | Bounded by |
|---|---|---|
| `Head{version, manifest, schema, schema_version, dataset, rows}` | table | tables of the project |
| id tail: `_id` → (`_pos`, job, `_parent`, uncommitted part offset or committed row address) of rows with ids by value that `__fg_id_idx` does not cover: parts received and not committed, and committed rows of fragments no segment covers yet (new fragments, rewritten fragments) (5.2 step 3) | table | ≤ 2 cycles of such rows per table (a delta follows every such cycle, 4.2 "Indexes") |
| id filters: `IdFilter` per `__fg_id_idx` segment (`IdPages`) | segment | 10 bits per indexed id (4.2 "Indexes") |
| counter blocks: next value and durable end of `pos`, `generation` (4.7 "Counters") | counter | 3 per project |
| running calls: call key → end watch | call key | running calls (FRI 16) |
| commit queue: per (generation, table), the received parts in `Part.seq` order; the ready ones are the front parts whose `depends_on` is met | table | parts received and not committed |
| in-flight commit: one `Pipe<TableCommit>`, `Count(1)` | table | 1 per table |
| committed prefix: the highest p such that every leased position ≤ p is committed | (job, table, producer) | leased ranges, never rows (s4 §4.3) |
| committed part seq: the highest committed `Part.seq` | (job, generation, table) | running leases × tables they write |
| pending acks: publish stream key → parts not yet committed | (job, generation) | publishes in flight |
| `Job` refs: (generation, n) → Lance id, derived from the base-file names of the head's fragments (`g<g>-n<n>-…`) and kept up to date at each commit; and per (generation, table) the committed n as ranges (from `fg.publishes`, 4.6) | table | fragments in the head (the manifest it is derived from is held anyway) + a few ranges per (lease, table) (one when base files close in order) |
| fragment `_pos` bounds: first and last `_pos` per head fragment, from `FileRef.pos` at take and from the rows of each rewrite group; after a restart or for an outside writer's fragment, read once in the background (two `_pos` rows per fragment, one ranged GET each, `refill`, 5.6 step 5), as readers do (`docs/features/tables.md:36`) | table | fragments in the head (≈ 40 B each) |
| rewrite groups waiting to ride a cycle | table | ≤ 1 planned round of groups per table |
| deleted-hash set (4.4) | project | blobs deleted in the last `FG_RETENTION` |
| coverage | (table, consumer, fragment) | fragments (s1) |

Nothing else is kept per row of a table: the id tail holds only rows not yet indexed; the id filters are bits of the index the coordinator holds on disk anyway, priced in 4.2 "Indexes" (memory note `plan-ahead-for-scale`; s1 "no per-row state in the coordinator"). No state spans tables: each table's versions are final when they commit (5.4).

### 5.2 Receiving a publish

The publish stream of a lease releases publishes in key order (§2.1 `PipeRecv`), so `Publisher::submit` sees them, and each table's part seqs, in that order.

1. **Fence.** `check_generation(job, generation)` (`C/server/leases.rs:790-809`, changed: a job with no entry is refused; today `_ => Ok(())`, `:807`, FRI 34).
   - It accepts a generation of the job's current leases; an ended job's leases until each is done (`Ended` entry, 4.1). After a re-lease every older generation of the job is refused (5.6).
   - A refused publish gets `Error{kind: "Fenced"}`. The node stops that lease's stages.
2. **Order and duplicates (R7-B4).** The identity of a part is (job, generation, table, `Part.seq`) (s4 §4.1).
   - A part with seq ≤ the committed part seq of its (job, generation, table) is dropped: it is in Lance (`fg.publishes`, 4.6). A part whose seq is queued or taken but not committed attaches to the pending ack. If every part was dropped, reply `Published` at once. Nothing is committed twice (s4 §4.5).
   - Otherwise the part joins its (generation, table) queue behind the earlier seqs. Parts of one (generation, table) are taken strictly in seq order: a part is ready only when every earlier part of its queue is taken (same cycle or earlier) and its own `depends_on` is met. So the committed seqs of a (generation, table) are always a prefix, and one integer records them.
   - A publish with no part on a table touches nothing of that table. A part never waits for a message: the earlier seqs were received before it (ordered stream).
   - Cost of FIFO: an independent part waits behind an earlier dependent part of the same lease and table until that dependency is met, at most the dependency's one CS step (5.4). On the gate paths the dependent parts of a table are its last parts (a cursor-bearing yield batch, a call's end record), so no gate case pays it (§9.5).
3. **Duplicate and upsert `_id` (K-DUPID, K-R4, UA006, UA053, UD079, F5d.5; rule of 4.2 "Ids and upserts").** For every part with `Part.ids` (and every editable append, whose rows the coordinator holds):
   1. Each `_id` is looked up in the table's id tail (memory), then per `__fg_id_idx` segment: first that segment's `IdFilter` (memory); only an id the filter may contain is looked up through `IdPages` (segment lookups in memory, pages on the coordinator's disk; a page not yet on disk: one CS read through `Pipe<StoreRead>`, kept). Ids are compared as strings, so there is no false `DuplicateId`. All ids of the part go in one probe, segments in parallel (`OpCache::probe` code).
   2. A segment hit counts only when its fragment is in the head (a rewritten fragment's entries are dead, 4.2 "Compaction"); its rows are then in the tail. For the live hits, `existing_rows` reads `_id`, `_pos`, `_job` and `_parent` of the hit rows: block cache first, else one ranged CS read per fragment with hits, all fragments in parallel.
   3. The rule decides per row (4.2 "Ids and upserts"): append, no-op (same job, same `_pos`), `DuplicateId` (the part fails with `Error{kind: "DuplicateId", ids: first 10}`, before any write; the job fails naming the table and ids), or upsert. An upsert marks the old row for deletion and the part becomes `PartKind::Update`, so the delete and the new row land in one version (FRI 13). The old row's place (committed row: fragment id and offset from the row address; a row of an uncommitted part: its fragment ref and its offset in that part's file, since `Part.ids` is in file row order) is looked up again in the id tail at take (5.3 step 2.3), so a rewrite group that committed in between, whose new fragments' rows entered the tail, moves it. Rows the part itself deletes (`DeleteRows::Pos`, 4.2 "1→N children") are not hits.
   4. The part's ids enter the id tail. They leave it when the `__fg_id_idx` delta covering their fragment commits.

   Cost: on the path, 0 store requests while pages are on disk and hit rows in the block cache (an append of new ids has no hits, and the filters spare its page reads); else +1 CS per uncached page and +1 CS per fragment with uncached hits, both parallel within the step. Throughput (1B-row source with given random 32-character ids, LJ020 shape): ids add ≈ 44 GB on node → coordinator links over the job (≈ 4.8 MB/s over 9,150 s); the tail holds ≤ 2 cycles (≈ 180 MB at 15 s cycles); the pinned index is ≈ 45 GB and its filters 1.25 GB; the probe of a new id costs ≈ 0.2 µs per segment and ≈ 1% of ids read a page (4.2 "Throughput of the id check": 1.1k page reads/s at 109k ids/s, against the stated ≥ 20k/s disk input). A table's next id cycle starts no earlier than the last probe's duration after it, so probe work never queues. Bound: rows the job publishes with given ids, never table size.
4. **Inline blobs.** A part with `table = "blobs.lance"` and inline (hash, bytes) rows: its blobs join the next `blobs.lance` cycle's pack (4.4), under the alias `Part.pack`, so the node can name the pack in `DependsOn::BlobPack` of its other parts before the pack exists.
5. **Fragments of other leases (R7-B2).** A part naming `FragmentRef::Job{g, n}` (an op file or `DependsOn::Cells`; deletes name rows by key, never a fragment) whose n is in the committed ranges of (g, table) but whose base file is no longer in the head names a fragment that was rewritten; that happens only once every running op covered it (4.2 "Compaction"), so a `DependsOn::Cells` on it is met, and an op file for it cannot exist (its writer had covered it). Otherwise, a ref whose fragment is neither in the head nor in an Append taken in the same cycle waits until the Append of (g, n) is taken: that Append comes from the lease of generation g, on any node, and the wait ends at the take of the cycle that takes it (same cycle allowed: appends are built first, 5.3 step 2). The Append is never voided except by a fence of g, which re-leases the whole job (5.6) and so fences the waiting part's own generation too: no part waits forever on a voided Append. A `DeleteRows::Pos` withdrawal needs no link: FIFO (step 2) takes it after the parts it withdraws, and it finds their rows by `_pos` and `_call` in the head or among the cycle's earlier parts.
6. **Inline rows.** Each inline part's rows become one data file, written by the coordinator with `write_fragment` or `write_cells` at the lease's output types (a base file named `g<g>-n<n>-<uuid>.lance` from the part's `FileRef.fragment`). These PUTs start now and run in parallel; the commit awaits them before the manifest (5.3 step 4).
   - An inline cursor-bearing part waits like any dependent part (5.4); its `_cursor` version is filled with the version that met its `DependsOn::Rows`, not the head at receipt, so its data file is PUT only then (K-CURSOR, US016, LJ033; 5.4). Every other inline part's PUT starts at receipt, waiting or not.
   - Inline budget: inline bytes and manifests together use ≤ 20% of the coordinator's link; past it, `PublishAck.budget_full` tells nodes to PUT their inline parts themselves (LT033-LT037).
7. **Known blobs.** `Part.known` is checked against the deleted-hash set at take (4.4 "Blobs named without being written").
8. **Record ranges and calls.** The publish's `ranges` are recorded against their table's parts. Its `calls` and `covered` rows wait until those parts commit.
9. **Pending ack.** The ack is sent once every part of the publish has committed (5.3 step 6). The node keeps the publish until then and resends it after a reconnect of the same processes.

### 5.3 One commit cycle of one table

**When a cycle starts (R3-N3, R4-N3).** At most one cycle is in flight per table (s4 §4.2). When none is in flight and the ready queue is not empty, a cycle starts at once if:

- (a) something waits on the table: an edit, a part's `DependsOn` or `Job` ref (5.2 step 5), a `ReaderWaits` publish (a committed-only reader), or `flush()`;
- (b) a ready part came in a publish with `now` set (`Idle`, `Cancelled`, `ReaderWaits`, `flush`);
- (c) a ready part came in a `lease_done` publish and no other running lease of that job writes the table (the job's last writer of the table is done);
- (d) a ready part of `blobs.lance`: blob rows commit on arrival, since other tables' parts will name them (req §3 P3 (a); R5-N8). The node sends such a part at once in its own publish (`Trigger::BlobPack`, §2.6, R9-B3). One cycle in flight per table bounds the rate (4.4 "Fragment count");

else `commit_interval` after the first part entered the empty queue (K-PACING, LT033-LT036, LJ020). Rewrite groups never start a cycle (4.2 "Compaction"). A client `wait` alone is not a trigger: almost every job has one, and it would make every cycle immediate (D: 50 cycles per second per table, each rewriting the manifest). A table whose last id probe took t (5.2 step 3) waits at least t. Rule (c) also means the last parts of a job meet no cycle in flight: the earlier parts of the same table waited for `commit_interval` and ride the same cycle (LJ016: one cycle carries all three op files, §9.5).

1. **Take.** Take every ready part of the table (5.2 step 2: the front of each (generation, table) queue whose `depends_on` and `Job` refs are met) and every waiting rewrite group of the table unless the cycle is a `Merge`. Check the fence again for each part's (job, generation): a part of a fenced generation is dropped and acked as None in its publish's `PublishAck.versions` (§2.2); its rows are redone by the job's new leases (5.6).
2. **Build the `CommitBatch`** (§2.3):
   1. Fill `fields`/`column_indices` of every node file from the head schema plus this cycle's new fields (4.2 "Field ids"). Give each new fragment its Lance id, max(`max_fragment_id`) + 1 onward in take order, set on the fragment (risks-lance R9; lance-table-13.0.0 `transaction/manifest_build.rs:125-138` assigns only id 0, so the set ids stand); record (g, n) → id in the table's `Job` ref map (5.1). Then resolve every `FragmentRef::Job` of the cycle's other parts through that map.
   2a. Check each rewrite group against the head (`RewriteGroup` doc, §2.3): a group whose old fragments changed since its read, or that a part of this cycle touches (the cycle's deletes are resolved first, so a `DeleteRows::Pos` or upsert delete that hits a group's fragment counts), is dropped and re-planned; the rest go into the transaction's `removed_fragment_ids` and `new_fragments`.
   2. Unify the head schema with each part's `Part.schema` (4.2 "Types"): new fields go to `new_fields`; a type change puts a `Maintenance::Widen` of that column in front of this cycle (alone in its own cycle, 4.2 rule 2) and this cycle is built after it lands, on the widened head; straggler parts are cast at take.
   3. Merge the parts into post-images in this order: appends (new fragments with all their files), deletes (upsert deletes of step 5.2.3, looked up in the id tail now; every `DeleteRows` with `resolve_deletes`: `Pos` reads `_pos` and `_call` of the head fragments whose bounds overlap its range and of the earlier taken parts, `Keys` goes through `__fg_key_idx`, `Source`/`Job` read `_source`/`_job` of the head's fragments; one ranged GET per fragment not in the block cache, all in parallel, +1 CS step only for a cycle that has such a delete), updates, op files. Within one `_id`, an upsert and a delete apply in receive order, the later wins (FRI 33). One post-image per touched fragment: Lance keeps the first of two entries with one id silently (`manifest_build.rs:814-818`), so the coordinator merges first. Its deletion file is the union of the existing one (pinned on the coordinator's disk; else one GET) and the new offsets (LJ052); every deletion file sets `num_deleted_rows` (lance-13.0.0 `src/io/commit.rs:752-767`). An op file that replaces fields tombstones them in the old file (else readers keep the old values, `lance-arrow lib.rs:1293-1299`); `fields_modified` lists every op field added or replaced. Only one generation of a job is live at a time, so one (fragment, op) gets one file per cycle (4.2 W).
   4. Transaction (risks-lance "R8 settled", "Version model"): exactly one per cycle, so one version (§2.3 `CommitBatch`): one Lance `Update` holding the whole cycle; or, when `new_fields` is set, one Lance `Merge` holding the whole cycle, deletion files and new fragments included (the source-backed rule in §2.3: `validate.rs:177-183`, `:204-252`, `manifest_build.rs:1183-1221`). A `Maintenance` batch is alone in its cycle. No reader of the table, inside or outside fieldgraph, sees a partial cycle, and a crash leaves the whole cycle or none of it: a cycle is one manifest put-if-absent (FRI 6, FRI 14: a `drop_after` withdrawal lands with the yields it withdraws). Test: `test_a_cycle_that_adds_a_column_and_deletes_rows_is_one_version` (replaces R5-B4's `test_a_crash_between_the_merge_and_update_of_one_cycle_loses_no_delete`: that state no longer exists).
3. **Properties.** The transaction gets `fg.job`, the cumulative `fg.publishes` and `fg.ranges`, the new `fg.codes`, and the `fg.calls`/`fg.covered` (or `fg.records`) it completes (4.6).
4. **Commit** (`Committer::commit`, one `TableCommit` request):
   1. The data step: the cycle's inline data PUTs (started at receipt, 5.2 step 6) and the records sidecar. `HeadsHandler` was armed with those writes; it awaits them before the manifest PUT (risks-lance R2, R4-N13). 1 sequential step, 0 when the cycle has no data file (a node-written file is PUT before its publish; a rewrite group's files before it rides).
   2. Then the manifest PUT through `HeadsHandler` ∥ the job's output tag when this is its last cycle (4.5). No transaction file is written (§2.3 `Committer::commit`, R7-N4). `HeadsHandler` answers `list_manifest_locations_since` (lance-table-13.0.0 `src/io/commit.rs:970`) from the head in memory; Lance calls it on every attempt (`load_and_sort_new_transactions`, lance-13.0.0 `src/io/commit.rs:1516`, from `commit_transaction` at `:1654`), so the LIST is gone. 1 sequential step, 1 request (+1 for the tag).
   - A cycle is therefore 2 sequential store requests with inline data, 1 without, and 1 request fewer than with a transaction file.
   - With `file_size_bytes` and `physical_rows` always set, `with_skip_auto_cleanup(true)`, `LANCE_USE_VERSION_HINT=0` and the head `Dataset` reused, no other request is made (risks-lance R3; lance-table `io/commit.rs:327-336`, read once, so it is set before any Lance call, §6.7).
5. **Conflict.** On `CommitConflict` (a foreign writer, lance-table `io/commit.rs:983`; matched by error variant, not text), the handler lists once with the default listing, loads the new head, and the cycle is built again on it. Edits, drop, gc, index and compaction all go through this queue (`Publisher::submit_batch`, K-GCQUEUE), so this happens only with an outside writer (UD078).
6. **After the commit.**
   - Record the head from the manifest `commit_transaction` returned after `Ok` (Lance also returns `Ok` when it finds a lost success was ours, lance-13.0.0 `src/io/commit.rs:1807-1825`), never from the handler's own result, which forgets its head on any error (`S/session.rs:333-336`); the handler keeps delegating `propagate_commit_error_after_success` (risks-lance R19). No LIST follows.
   - Advance the committed prefix of each (job, table, producer) from the taken parts' `ranges`, gaps included.
   - Record (job, table) → version for job refs (5.4) and move the head: every committed version is final and readable at once.
   - Push `Committed{table, version, ranges, job, fragments, rows, schema}` on the node-control stream of each node that needs it: full to nodes that follow the table or serve SQL on it and to a loop's live reader, header only to the job's other nodes (covering version for cursors) (§2.2, R8-N1). Edits notify the same way, after their commit (R5-B2, R6-B2: the earlier notice at commit start is removed with everything it needed). Notices of one table leave in commit order, and each node's stream is ordered, so they arrive in commit order (backlog 2(b)).
     - Egress (R10-N8, recomputed): a header-only notice is ≤ 1 KB; a full one is the delta (≤ 427 B per added or changed fragment, the index section when it changed, a few KB) plus rows only for a followed table's edit (≤ 256 KB). LJ020 shape (100 nodes, about 20 tables cycling once per 10 s `commit_interval`, ≈ 100 new fragments per cycle): header-only 100 × 1 KB × 2 cycles/s = 200 KB/s; full notices to nodes serving SQL on a table, ≤ 100 × (100 × 427 B) per cycle = 4.3 MB per cycle, 0.43 MB/s per such table. Back-to-back cycles (one per 2 CS, only while something waits) at D: 25 cycles/s × 100 KB = 2.5 MB/s per table of header-only notices. All under 1% of a 10 Gbit coordinator link, except one shape: back-to-back cycles of a table that 100 producers append to while 100 nodes serve SQL on it, ≤ 25 × 4.3 MB = 107 MB/s ≈ 0.86 Gbit/s (9% of 10 Gbit), no gate case. Back-to-back cycles there take few new fragments each (the parts that arrived during one 40 ms cycle), so 4.3 MB per cycle is an upper bound.
   - Mark ready the waiting parts whose `depends_on` or `Job` refs are now met (5.4). On a table with ids by value, put the rows of the riding rewrite groups' new fragments into the id tail and queue an `__fg_id_idx` delta (4.2 "Compaction").
   - Send `Published` for each publish whose parts have all committed.
   - Begin the commit's catalog transaction: the `table_versions` row (every commit, K-VERSIONS; with the manifest's size) with the `calls` and `covered` rows it completed; call records with `status = Succeeded` are written only now (s4 §4.3). It is registered as in flight before the acks above leave, and COMMITs after them, off every reply path (4.7 "Reads after a reply", R4-B5).
   - Test mode: write progress to `job_graphs.progress` in the same transaction (UC002, K-PROGRESS).
7. **Next.** Start the next cycle by the trigger rule above. The window is `Count(1)` per table; the cycles of different tables run in parallel (req §3 N8, N9: "19 tables in parallel").

### 5.4 Dependent parts and reads across tables

A part waits until all its `depends_on` entries and its `Job` refs (5.2 step 5) are met, and until the earlier parts of its (generation, table) queue are taken (5.2 step 2).

**The dependency rule (one rule for every `DependsOn`, R6-B5).** A waiting part's inline data file is PUT at receipt like every part's (5.2 step 6), except when the file holds a value fixed by the dependency (a `_cursor` version, 5.2 step 6), which is written once the dependency is met. The part is taken into a cycle of its table only when every `depends_on` is met, so its table's manifest lands after the manifests of the versions it depends on. So a dependent table costs one CS step after its dependency's manifest (two for a cursor-bearing part: data, then manifest). This is the reading req §6d H uses; J and L follow it below.

- `BlobPack{pack}` is met when the `blobs.lance` version holding that pack's rows is committed (invariant FRI 47, K-BLOB; K-US1: W = 6, US001, US038, US057).
- `Rows{table, producer, pos}` is met when the committed prefix of `(job, table, producer)` is at least `pos`.
- `Call{call}` is met when the call's record has committed.
- `Cells{table, column, fragments}` is met when those fragments' `column` files are committed (`Job` refs resolved as in 5.2 step 5).
- **Cycles (R9-N6, R10-N5).** A part waits on three things: the earlier seqs of its (generation, table) queue (FIFO), its `depends_on`, and its `Job` refs. Two parts can wait on each other only through rows of an interval: a part holds rows produced over an interval, so in a loop (US045, S5) part P of node 1 can hold a row that read a row of node 2's part R, and R a row that read one of P's, across two publishes, two queues and two tables.
  - **Rule.** When the coordinator marks parts ready (5.3 step 6) and when a part arrives, it follows the unmet waits of each newly blocked part (each has its `depends_on` and at most one FIFO predecessor, so this costs the size of the set). A set S of waiting parts whose every unmet wait names a member of S, whatever its publish, node or table, is taken in one round: each member joins its own table's next cycle, none waits for the others' commits, and a member's inline `_cursor` is filled with the version its dependency's cycle in that round produces (one cycle in flight per table, so the number is known at take). The number of dependent steps of a loop is per round, not constant (K-US7).
  - **Why nothing else can deadlock.** A wait outside such a set names a part produced earlier: FIFO predecessors were added earlier (`Part.seq` is assigned at `NodePublisher::add`); a `Job` ref names an Append whose base file closed before its rows' op file could be written (an op file needs `FragmentEnd`, 4.2 "Who writes"); `DependsOn::Cells` names op files the depending node read before writing; `Rows` names rows read before the depending rows were produced; `BlobPack` names `blobs.lance` parts, which wait on nothing. By induction on production order, every such chain ends at a part that waits on nothing or at a set S above. A part whose producer is lost is fenced with its whole job (5.6), so no wait is on a part that can never come.
  - A wait longer than `commit_interval` × 3 with no progress is still reported as a planning bug in `fg.errors`, never silently held. Test: `test_a_loop_across_two_nodes_and_two_tables_commits_mutually_waiting_parts_in_one_round`.
- **Committed-only readers** hold pushed rows until the `Committed` notice that covers them (LJ063).

The dependent parts are those that carry a `_cursor` (its yields depend on the input rows it read), a `resume=` value, a call's end (the `calls` record), a set-based view's output (it depends on the input positions its run covered), or blob references. The number of dependent steps on a job's path is the longest cursor chain of the graph plus 2 (packs, plain parts), constant per graph, never per batch (s4 §4.3). A node writes a file with `_cursor` values only once it has the covering version for every input position the cursor names, from the `Committed` notices; nothing is guessed or refused.

**Across tables (R7-B1).** A job's outputs, `fg.calls` and op caches are separate Lance tables, and Lance has no atomic commit across tables. fieldgraph does not add one. Each table's versions are final and readable when they commit; the head moves on every commit, and every `Committed` notice goes out after its own commit. Order between tables comes only from `DependsOn`, so a version never shows rows whose inputs are in no version (FRI 6), a `Succeeded` record never commits before its rows (FRI 17, the call-end record is a dependent part), and no committed row names an uncommitted blob (FRI 47). This is the design's rule "Durability is ordered, readers are not" (notes-digest §1c rule 4): a reader of two tables may see A's newer version beside B's older one, and each version it sees is complete. Readers that want one job's tables together name the job.

**Job refs (FRI 3, FRI 37).** `FOR VERSION AS OF '<job>'`, `head{at: Job}` and `t.of(T)` at a job resolve per table:
1. a table the job wrote: the highest version whose `table_versions.job` is the job (its last commit there; the same version its output tag names, 4.5);
2. a table the job read and did not write: its input version from `jobs.inputs`;
3. a running job: the error "job is running" (`sql/refs.rs`, UD036); a job with neither: `VersionGone{job}` or "not a call" as today.

The coordinator keeps (job, table) → version in memory for running and recent jobs and reads `table_versions` otherwise; data nodes keep the map from the notices they got (§9.4 LJ057). Every version names its job in `fg.job` (4.6), and restart rebuilds lost `table_versions` rows from it for every table (5.6 step 4), so the map is exact after any crash (FRI 37). Nothing waits for another table: a reader on table A waits only for A's own commit (LJ044, LJ045 and LJ063 unchanged). Tests: `test_job_ref_resolves_each_table_to_the_jobs_last_version_there` (replaces `test_readers_never_see_a_jobs_outputs_from_two_different_waves`), `test_job_ref_after_a_lost_catalog_row_names_the_rebuilt_version`.

### 5.5 Job end

1. Every node of the job sends its last publish with `lease_done = true` (s4 §4.4). A node that is cancelled sends it too (s4 §4.5).
2. `Publisher::settle(job)` waits until every part of the job has committed, dependent parts included. `fg.calls`, `fg.errors` and `fg.logs` rows are parts of the job like any other, so they are in Lance before the reply (invariant 39). Every part was either committed or dropped with a None ack (5.3 step 1); a dropped part's rows come back under the new generation, so `settle` never waits on a part that cannot commit.
3. Status comes from `rows_outcome` (kept from `C/host.rs:1647`) over the job's failed-row counts: `succeeded`, `partial` or `failed`; `cancelled` after a cancel.
4. **Output tags** (4.5): one per output table, PUT in parallel with the manifest of that table's last cycle of the job (req §3 P4, N9).
5. **A hit-only job** (`Planned.work` is None) puts one record per listed op (`rows_cached` = the hits, design.md:489-490) into the next `calls_recent` cycle, a `Maintenance::Records` shared with every other waiting hit-only job (4.6 "calls_recent", R7-N3), so the records are in Lance before the reply (invariant 39). It has no data file, so it is one step: manifest ∥ output tags (5.3 step 4). Path: submit ½, 1 CS (+ ≤ 1 CS when another `calls_recent` cycle is in flight), `JobDone` ½ = 2 RTT: A 0.4 ms, B 40, C 300, D 75 + 20 + 75 = 170 against 0.8 / 80 / 600 / 280 (with the wait: 3 RTT, C 450 / D 190, still a pass); T_out + T_in + 1 store request on the job (the manifest; no txn file), plus 2 per 32 hit-only jobs when the pending records become a fragment (4.6 "calls_recent"), off the path (K-HIT, §8 Q16). This is req §4 row 2's ½ + 1 + ½ again (R6-B3).
6. **Reply.** The client's `wait` returns, and `JobDone` goes on the job's nodes' control streams (req §3 N10).
7. **Catalog, off the path.** One catalog transaction, begun (registered in flight) before the reply and committed after it: the job status, error and finish time, the progress JSON in `job_graphs.progress`, recipes and identities. Call records, coverage rows and `table_versions` rows are already written per commit (5.3 step 6). It is not synced (4.7) and adds nothing to any path (R4-B5). In test mode the client process holds the catalog: `Runtime`'s drop and the atexit hook of `_native` (4b, 4c.10) wait for every transaction in flight before the process exits, and a process killed in between is repaired at the next open by `fail_orphans` (below).
   - **`fail_orphans` checks Lance first.** For a job whose owner lock is free and whose catalog status is not final, it reads the job's output tags (4.5): when every output table has the job's tag, the job reached its end in Lance, and it is recorded with the status `rows_outcome` gives from its committed `fg.calls`/`fg.errors` rows; otherwise it fails with an `fg.errors` row whose `op` is empty (today `C/host.rs:1174-1217`). A coordinator restart does the same through re-planning (5.6: nothing uncovered, the job ends again).
8. **After the reply,** off the path: input tags (req §3 N11); the last op cache and `hash_idx` deltas (deltas also run during the job, 4.3, 4.4); `index=` and `__fg_id_idx` builds; compaction groups of fragments the job closed (they ride the tables' next cycles, 4.2); `calls_recent` moves (4.6). All go through the tables' queues (K-GCQUEUE).

### 5.6 Fencing, node loss and restart recovery

**Generations.** One counter per server, handed out from the durable `generation` block (4.7 "Counters"), so none is reissued after any crash (today `C/server.rs:270-273`, `:289`). Every lease message gets a new generation. A generation stops being accepted at publish receipt (5.2 step 1) and again at take (5.3 step 1) once its job is re-leased. A job with no entry is refused (`Error{kind: Fenced}`); an ended job keeps its `Ended` entry until every lease of it is done or its node is lost.

**The one recovery path: a whole re-lease (R7-B3).** Every event that loses a lease's in-memory state, or the rows a node had received but not committed, is handled the same way:

| Event | Detected by |
|---|---|
| node lost | its connection drops and it does not come back within the grace, or no `Progress` for `DEAD_PEER` + grace while it holds a lease (UC020, RF-K1, RF-K4); the grace is `FG_REJOIN_GRACE_MS`, default 10,000 ms (`C/server.rs:321-329`) |
| node process restarted | its `Hello.process_start` differs from the one it joined with (§3.2): its inboxes, `LiveLog`, acked edge batches and publish state are gone, so nothing of it is adopted; it deletes its spill at start |
| edge cut past its deadline | `EDGE_GRACE` (60 s, §2.1) on a node↔node edge (UC029): the re-lease places the reader on the producer's node, or the job fails naming both nodes when no placement fits |
| coordinator restart with a lease not reported | the rejoin window ends with a lease of the re-plan unadopted (below) |
| lease stalled (hand-off) | no progress (no committed part and no rise of its `Progress.done + failed`) for `FG_HANDOFF_MS` × 2^min(h, 16) on the lease clock while a node of its stage set is idle and no rebalance serves it (5.8 "Hand-off"); the stalled range goes to the idle node |

The re-lease, in this order:
1. Every generation of the job is fenced at once (its parts at receipt and at take, 5.2 step 1, 5.3 step 1; queued ones are acked None).
2. `partition_leases` places the job again over the live nodes (each node keeping its previous partitions where counts allow, invariant 51), and every lease gets a new generation. A lease whose `lease_done` arrived is not leased again (UC019). The new `Lease` goes on each node's control stream; a node running an older generation of the job ends it with `LeaseEnd::Moved` when the new one arrives (§2.6 `NodeRuntime::run`) and drops its unacked publishes. A DDP group restarts whole (K-DDP, US026, UC014).
3. The new leases compute from committed state: coverage skips committed cells, the op cache holds every finished row (4.3), streaming calls and actors resume from `CallPlan.resume` (their last committed yield per bucket, US005, US030, UC011, UC017). Each new lease takes the old leases' `positions` with their committed prefixes and publishes under the original producer ids (US044, US082); what was leased and not committed is not leased again: the new leases take fresh ranges above the committed prefix, so the leased set stays the committed intervals plus new ranges and the prefix is exact (gaps: 4.7 "Counters" rule 3).
4. Edge streams are per generation (§2.1 "Ordered streams"), so every consumer reads its producers' new streams from the start of what is uncommitted, and every producer pushes to its consumers' new placement: no rewind message exists, and a moved consumer cannot lose rows it had acked (R7-B3's `MovedConsumer` case does not arise).
5. Re-produced rows keep their `_id` and `_pos`; a row the old generation committed is a no-op (4.2 "Ids and upserts"), so its downstream cells stay (FRI 32, FRI 34).

Cost, against invariant FRI 46 ("a slow op's crash repeats only the rows in flight"): op-cache entries are published on `Interval` and `SlowRow` (4.3), so a finished slow row is a cache hit for the new lease, and only rows in flight on the lost (or restarted) node repeat; on the other nodes, the rows in flight and the cells finished since their last publish are computed again, ≤ `commit_interval` of work per node, once per event. A `resume=` or streaming call rewinds to its last committed yield, as UC011 states. What this removes: `Peers.moved`, `MovedProducer`, the inbox rewind, voiding of dependent parts at node loss, `NodePublisher::dropped`, and any need for a durable publish seq. Test: `test_a_node_process_restart_re_leases_its_job_and_loses_no_row`; `test_a_consumer_moved_by_node_loss_gets_every_uncommitted_row`.

**Node rejoin** (the same node process after a network cut, UC007, UC020-UC024, UC028, UC039, RF-K12):

1. The node's `Hello` carries its unchanged `process_start` and lists a `LeaseReport` (job, generation, partition range, held `positions`) per lease it still runs; it resends its unacked publishes from its spill (K-BUFFER), with their keys and part seqs.
2. Per reported lease: if the job runs and its fence accepts the generation, the coordinator adopts it (K-ADOPT, UC022) and, when the node's address changed, sends `Peers` to the job's other nodes. Otherwise it sends `Cancel` for that lease (UC024, UC028, UC039). Two nodes never report overlapping ranges of live generations: a re-lease fences all older ones.
3. A node that comes back after the grace finds its job re-leased: its reported leases are fenced and cancelled.

**Coordinator restart** (s4 §4.5):

1. Reserve new counter blocks (4.7): positions and generations continue above every value handed out before (R4-B1).
2. Load `jobs.json` (K-R13): per job its `JobEntry` (with `request` and `inputs`), cancel flag and `Ended` line. A job with a `Cancelled` line ends `cancelled`. A running job is one with a `JobEntry` and no `Ended`; a job the catalog lists as running but `jobs.json` lacks (the line lost in an OS crash) is unknown: its nodes are fenced and `wait` answers "unknown job" (4.1).
3. Per project: open the catalog; load `coverage` into memory; re-plan each running job, `follow=True` ones included, from `JobEntry.request` at `JobEntry.inputs` (the same versions, so the same call keys). The plan's leases are not handed out yet: they come from step 7.
4. **For every table of the project** (R8-B2; not only tables a running job writes), read only the versions after the catalog's last `table_versions` row for that table (risks-lance R11): one LIST from that version, then one ranged GET of each newer manifest's whole file (its size from the LIST), whose inline transaction (≤ 20 MiB, `MAX_INLINE_TRANSACTION_BYTES`, lance-13.0.0 `src/io/commit.rs:403`) holds the properties, plus the sidecar when `fg.records` is set. Usually 0 versions, after an OS crash a few. All tables in parallel through `Pipe<StoreRead>`: 2 CS steps for the project before it reports ready (C 300 ms, D 40 ms), T LISTs for T tables, beside nothing else (no job runs yet).
   - Write the lost versions' `table_versions` rows (job from `fg.job`, files from the manifests' fragment lists, `manifest_size`), and their `calls`/`covered` rows from `fg.calls`/`fg.covered`/`fg.records` (UC021, UC026, UD077, US050), in one catalog transaction. Then job refs, `fg.versions` and gc see every version (5.4 "Job refs"; §2.3 `collect`).
   - From `fg.publishes` and `fg.ranges` of each table's newest version, rebuild the committed part seqs and the committed prefixes of running jobs; from the newer versions' records, their call records, covered rows and failed-row counts.
   - **Id tail.** For each table that takes ids by value, read `_id`, `_pos`, `_job` and `_parent` of the fragments `__fg_id_idx` does not cover (≤ 2 cycles of rows: one ranged GET per such fragment, in parallel) into the id tail (R3-B4).
   - A head without `fg.publishes` (an outside writer, or no running job) means no running-job state on that table.
   - `calls_recent`: from the head's `fg.pending_from`, GET the ≤ 32 manifests up to the head and rebuild the pending records from their `fg.calls` (4.6), restart only.
5. Open `IdPages` from the local files (decoded lookups and page metadata rebuilt from disk, no store request) and start `refill` in the background; the coordinator reports ready without waiting for it (R4-N6). Until a page is back, a check that needs it reads it through `Pipe<StoreRead>` (+1 CS per uncached page, 5.2 step 3) and keeps it. On a coordinator started on an empty disk, early edits pay that; nothing waits for the whole index. The same `refill` GETs the missing job-ref manifest copies (§4.1 "Coordinator disk" `manifests/`, one GET of known size each, newest first) and the deletion files of editable tables.
6. Lease clocks (the rejoin grace, `Progress` liveness) start when the coordinator is up; time it was down does not count (UC021).
7. Accept joins for the rejoin window (`C/server.rs:400-422`) and handle each as **Node rejoin** above (a node whose `process_start` changed reports nothing). A resent part already committed is acked, not committed again (5.2 step 2). Leased `_pos` ranges are rebuilt per (job, table, producer) as the union of the reported `LeaseReport.positions` and the committed intervals of `fg.ranges` (step 4); the committed prefix follows from them (5.1).
8. **When the rejoin window ends**, per running job (the same rule for `follow=True` jobs): when every lease of the re-plan is covered by an adopted report (UC021, UC022), the job goes on with the adopted leases; else (UC024) it takes the one recovery path above, a whole re-lease. Their records reach the catalog with every commit (US037, US050, US051).
9. `jobs.json` is compacted only now (4.1), and every job whose catalog status is not final is re-planned (4.7 "Sync mode").

**Owner record.** `fg server` claims the store (`_coordinator.json`). A direct writer (`fg gc` without `FG_CLUSTER`, `FG/lib.rs:785`, or test mode) refuses while it is claimed (`check_not_claimed`, `S/layout.rs:626`).

### 5.7 Cancel

1. The `Cancelled{job}` line is appended to `jobs.json` and fsynced before `cancel` replies (R4-N11), so a cancel survives any crash, and a cancel wins over a later `succeeded`. No catalog status value is added: `wait`, `status`, `fg.jobs` and `fg wait` show `running` until the job ends `cancelled` (K-K6, UC073).
2. A job that no node holds (queued, or all its nodes lost) ends `cancelled` at once (UC025, UC033, UC039).
3. `Cancel` goes on each node's control stream (req §6c: n messages, each header only). It never overtakes the job's `Lease` (ordered stream, §2.1).
4. Nodes stop dispatch, write the cells they have, and send their last publish with `now` set. After idle a last publish up to 256 KiB costs ½ round trip in `Chunk` frames; the coordinator's data PUTs of those inline parts and the manifest then pay slow start on CS (LJ040: warm C 600 / D 340; after idle C 1,500-1,800 / D 460-500, §8 Q18).
5. Cancel deadline: nodes that have not sent `lease_done` within 30 s are fenced (their generation is refused) and the job ends without them (LJ040, RF-K3).
6. The coordinator runs 5.5 with status `cancelled`. The next run computes only the rest (s4 §4.5).

### 5.8 Leases are partition ranges

As `docs/features/partitions.md:12-20` says:

- **Fragment mode** (at least 2 fragments per node). Fragment f belongs to partition `fragment_class(f)` mod P, P = `FG_PARTITIONS`, and a split lease is a partition range [lo, hi]. Per stage set, `partition_leases` cuts the partitions into n ranges holding equal fragment counts (it knows which partitions hold fragments), keeping each node's previous boundaries where counts allow (locality, K-LOCAL, invariant 51). Each fragment is then whole on one node of each stage set.
- **Row mode** (fewer than 2 fragments per node). A row belongs to partition `hash(root _id) mod 65536 mod P`, and every leased node reads the table and keeps its rows.
- `fg.calls.partition` is the row's root `_id` partition in both modes; `fg.nodes.leases {lo, hi}` is the partition range (a node running unsplit stages has a home row with lo/hi NULL, `__init__.pyi:413-414`); `FG_PARTITIONS` keeps its meaning.
- A 65,536-row block layout was considered and dropped: 2^21-row fragments would span 3-4 node ranges and most cells would be pushed.
- **Rebalance: a slow node keeps less (R10-B3; `docs/features/partitions.md` "Hand-off"; today's chunk queue gave it by asking).** It applies to a stage set whose input is a table (its rows come from a scan, not an edge). A node of that stage set whose units are all done (fragment mode: its leased fragments; row mode: its partitions' rows) sends its last publish with `lease_done` as usual. When the coordinator receives it and another lease of the same stage set reported ≥ 2 units not yet begun (`Progress.units_left`, once a second):
  1. The coordinator sends `Shrink{job, generation, give}` to that holder (the one with the most units left), `give` = half of them, rounded down.
  2. The holder gives units it has not begun. A row is begun when a worker has started the batch that holds it; batches pushed into the `WorkerBatch` pipe but not yet taken by a worker are withdrawn from the pipe and count as not begun, and rows read but not yet batched are not begun. On a stage set that can be rebalanced, the dispatch batch of a per-row op (the rows the node hands a worker at once, `batch_rows` = 1,024 today, `K/config.rs:22`) holds at most the rows the stage computes in 1 s at its measured rate: the first batch of each worker process holds 1 row, the next ones are sized from the rate measured so far, at least 1. So a slow node never has its whole share begun in one batch. An `fg.Batch` op's model batch is never cut by this rule (memory `batch-where-possible`); only the number of its batches handed out ahead is. It adds only node-to-worker shm messages, no store or network request. Fragment mode: the upper `give` of its unbegun fragments in partition order; row mode: the upper half of its partition range for rows after the `_pos` p of its last begun row (it keeps every partition for rows ≤ p). It stops reading them and answers `Shrunk{job, generation, units}` (the units it gave; none if it had begun them all).
  3. The coordinator sends the idle node a new `Lease` under a new generation for those units (fragment mode: `fragments`; row mode: the partition range with `LeaseSpec.after = p`), and `Peers` to the job's nodes that consume the stage set's output, which name the new producer stream. Nothing is fenced: the two leases' units are disjoint, and no unit computed so far is computed again (the kept test asserts "each row computed once"). In fragment mode the moved fragments' op files are written by the new lease (`route` follows the new range); in row mode cells keep going to each fragment's writer of the generation's start (§4.2 W, `Cells`).
  4. `fg.nodes.leases` and the catalog `leases` rows show the new ranges; neither lease is `moved`.
  - Messages: `Shrink` ½ CN, `Shrunk` ½ NC, `Lease` ½ CN, `Peers` ½ beside; 0 store requests besides the new lease's input reads. The idle node starts 1.5 CN round trips after its `lease_done`: A 0.3 ms, B 30, C 225, D 225. Repeats while units are left, so the slow node ends with about the units it can finish while the others take the rest. `Progress` comes once a second, so the first `Shrink` follows a `lease_done` by up to 1 s plus 1.5 CN round trips; against the kept test's 20 s bound that is small (`tests/test_partitions.py:270-299`: 1,200 rows on three nodes, 50 ms per row on the slow one, so after its first 1-row batch its batches hold ≈ 20 rows; the fast nodes finish their 400 at once; each round waits for a `Progress` (≤ 1 s) and halves the slow node's unbegun rows (≈ 380 → 170 → 65 → 13), so it ends after ≈ 4-5 rounds with ≈ 80-100 rows in ≈ 5 s, fewer than either fast node's ≈ 550, and `took` ≈ 5-6 s; `FG_HANDOFF_MS` = 1,500 does not fire, since the slow lease's `Progress.done` rises every second and the fixture's `FG_COMMIT_INTERVAL_MS` is 200, `tests/conftest.py:355`).
  - Not rebalanced: stage sets fed by edges, sources and `by=` buckets (their placement is by key, not by units).
  - Test (kept): `tests/test_partitions.py::test_a_slow_node_keeps_its_leases_and_takes_a_small_share` (`:270`: the slow node computes fewer rows than each fast one, no lease is `moved`, each row once, < 20 s).
- **Hand-off of a stalled lease (R10-B3; `docs/features/partitions.md:64-70`; today `next_chunk`'s hand-off, `C/server/leases.rs:554-640`, `handoff_after` `:4-12`).**
  - **Stall rule.** A lease is stalled when it has shown no progress for `FG_HANDOFF_MS` (default 30,000) × 2^min(h, 16) since its start or its last progress, progress being a committed part of it or a `Progress` whose `done + failed` rose (`P/control.rs:73-77`, once a second; partitions.md:66-67 "making progress and keeps its node", today shown by a commit log each interval; a base file may close only every T = 10 × its last write, which can exceed `FG_HANDOFF_MS`, so committed parts alone would not show it), h being how often its range has been handed off (per (job, stage set, range), in coordinator memory, as today's `handoffs`), while a node of the same stage set has sent `lease_done` for the job and no rebalance can serve it (the holder answered no `Shrunk` within `FG_HANDOFF_MS`, or gave nothing). Time is the lease clock: a 100 ms tick that pauses while the coordinator is stopped (kept; `test_lease_clocks_pause_while_the_coordinator_is_stopped`, `tests/test_partitions.py:967`). A lease that commits a part each `commit_interval` is never stalled, since `FG_HANDOFF_MS` must exceed `FG_COMMIT_INTERVAL_MS` (partitions.md:67-68); `Server` refuses to start with a smaller value, naming both.
  - **Action.** The one recovery path, a whole re-lease (5.6), with the stalled range placed on the idle node and h + 1 for it; the old lease's catalog row gets status `moved`. So, as partitions.md says, the idle node takes the lease under a new generation, the old holder's commits are refused from then on and its `lease_done` does not count, and each hand-off of a range doubles the time before it can move again.
  - **Fencing scope.** Wider than partitions.md states: every generation of the job is fenced, so the other nodes redo their rows in flight and the cells finished since their last publish (≤ `commit_interval` of work each, once per hand-off), as for a lost node. A fence of only the stalled lease was weighed and rejected: parts waiting on a fenced generation's Appends rely on the whole job being re-leased so that none waits forever (5.2 step 5), and the stalled lease's consumers would need to rewind what they read from it, the inbox rewind that R7-B3 removed.
  - **Count.** n `Lease` messages (½ CN, one step) and the catalog row; 0 store requests beyond the new leases' reads of committed state; redo as above.
  - Tests: kept `test_leases_longer_than_the_hand_off_time_still_end` (`:303`), `test_lease_clocks_pause_while_the_coordinator_is_stopped` (`:967`), `test_sim_a_lost_machine_leases_move_and_rows_commit_once` (`:1451`); new `test_a_stalled_lease_moves_to_an_idle_node_and_its_old_commits_are_refused`, `test_a_range_handed_off_twice_waits_twice_as_long`.

---

## 6. Feature map

Every option and method of `python/fieldgraph/__init__.pyi`, every feature of `docs/features/*.md` and every `fg` command maps to the code that implements it. Names are those of section 2. "py:" means the Python package, and "C:", "N:", "S:", "G:" mean the new crates.

### 6.1 Module functions and op options (`__init__.pyi:33-94`)

| Feature | Implemented by |
|---|---|
| `fg.project(name, store=, cluster=)` | py `project()`; `_native.Runtime` (test mode: C `ProjectHost::open`) or `_native.Client` (cluster: `client_call`) |
| `fg.op(fn)` shapes 1→1, 1→N, N→M, N→1, 1→1 with a stream, 1→N with a stream | py `op`, `spec` (shape from the signature) → `Shape`; N `run_stage` with `RowOp`, `ExpandOp`, `StreamOp` (Stream, Reduce, Value, RowStream, ExpandStream, Source) |
| `name=` | py `Op.name`; G `checks::DuplicateOp`; S op cache path `cache/<op>.lance` |
| `init=` (may hold Values) | py `op_key` (init in the key); N `Assign.init`; `ArgValue::Value` resolved by `Ctx` before `Assign` |
| `batch=fg.Batch(max_items, max_cost, cost, max_wait_ms)` | N `batching.rs` (reused): `Policy`, `Batcher::spawn`, OOM split; `RowOp` sends packed batches through `Pipe<WorkerBatch>` |
| `by=` | `CallPlan.by`; N `StreamOp` buckets (`BY_BUCKETS` 4096), `derive(key, p, parts)`; C `placement` (processes ≥ max(ranks, by)) |
| `key="id"` | py worker loop (`_id` of yielded records); N `ExpandOp`/`StreamOp` row ids (`rows_from_entries`), `Part.ids`; C duplicate and upsert check (5.2 step 3) |
| `stream=(...)` | py `spec` (`ParamSpec.stream`); N `RowOp`/`ExpandOp` stream params via `LiveLog` and `Read`/`Rows` |
| `concurrency=` | py `Worker` (threads per process); unchanged meaning (s4 §3.2) |
| `retries=` | N `run_stage` retries (backoff from `with_retries`); streaming: skip the row after `retries` (design §3.5); actors: attempts per call |
| `timeout=` | py `Worker` per row/batch/call attempt (no Rust per-row timeout exists today); N DDP stall check and actor restarts (`execution/stream.rs`, `actor.rs`); worker window `Count(1)` (UA025) |
| `resume=` | N `resume.rs` (`last_resume`, `cursor_column`, `drop_after`); G `resume_rule`; C `CallPlan.resume` |
| `@fg.graph` (nesting, fused workers, identity) | py `graph`, `GraphNode`; `NodeKind::Graph`; G `GraphIndex::listed`; N `pool` fused slots; G `describe` (`@graph outer › inner`); one call per (row, op) (W1, §9.7) |
| `fg.secret(name)` | py `secret`; `ArgValue::Secret`; C `secrets.rs` seals it into `LeaseSpec.secrets`; N answers the worker `secret` request from the lease, cached per (job, name) (K-R7, UC064) |

### 6.2 `Project` (`__init__.pyi:103-262`)

| Feature | Implemented by |
|---|---|
| `p.table(name)` declared, editable; reopen by name | py `Project.table`; C `ProjectHost::declare`; S `Tables::declare`; typed columns → `Maintenance::AddColumns` (4c.6) |
| `p.table(name, rows)` literal source | py → `sync_literal` → C `sync_literal` (`_id` diff, UD031) → `edit`; tag `literal-<hash24>`, other `literal-*` tags deleted (C6, 4.5) |
| `p.table(name, op(...))`, `t.of(T)`, column assign | py `Writer`/`spec`; `TableSpec.source`; N `run_stage` output to `CellWriters` |
| several writers per table, `_source` | `TableSource::Writers`; N `WritersOp`; S `sql/writers.rs` |
| `store=` URI | C `open_store`, `plan` (`StoreUse`); S `Store::open` per root, `Tables::copy_to`; `locations`/`stores` catalog tables |
| `index=` | rides `declare`/`RunRequest` (no own request, UA049); S `indexes::index_column`, `drop_index` as `Maintenance` commits after the reply |
| `doc=` | `TableSpec.doc` → `fg.tables` (S `system.rs`) |
| `disk_cache=` | `TableSpec.disk_cache`; catalog `disk_cached`; N keeps data files and blobs in `BlockCache` (pinned class) |
| `p.view(name, sql, params=, store=, index=, doc=, disk_cache=)` | py `Project.view`; C `define_view`; S `classify` (C3, C4); N `ViewOp` (row-local over edges; set-based through `sql_over` at the end of its inputs; edits checked against committed rows, C1; diffs with `_pos`, C5) |
| `p.worker(name, ops, env, cpu, gpu, memory, count, hosts)` | `WorkerSpec`; C `placement`; N `processes.rs` (admit, supervise), `env.rs`, `launch.rs`, `image.rs` |
| `p.run(*targets)` | py `spec`; C `ProjectHost::plan` → `Planned`; C `leases` → `Lease`; N `NodeRuntime::run`; test mode: C `own` holds the job, and `fail_orphans` fails a job whose client process exited |
| `follow=True` | `JobPlan.follow`; N `follow.rs` (settle markers, `Committed` notices in commit order); C `Committed` for editable edits; editable tables read live inside graphs too (C7) |
| `refresh=[op]`, `refresh={op: slice}` | `JobPlan.refresh`, `slices`; the lease carries the slice SQL and the leased node evaluates it (K-COORDREAD, UA069, RF-R9); N `run_stage` skips probes; cache Delete part (`DeleteRows::Keys`) for replaced entries |
| `keep=[op]` | C `plan` (`kept_keys`; catalog `kept`, `fg.ops.keeps`) (memory note `keep-approved`); G `PlanError::Keep*` refusals. No legacy keys (K-OLD) |
| `limit=` | `JobPlan.limit`, `cap()`; C `plan` records `limited`; G `checks` (sample upstream rule) |
| `name=` (job name) | `RunRequest.name` → catalog `jobs.name`; actor jobs |
| `p.diagram(*targets)` | C `ProjectHost::draw` → G `describe`; rows sampled by a data node, one query for all boxes (K-COORDREAD) |
| `p.job(id)` | py `Job`; C `status` |
| `p.drop(name)` | C `drop` → S `gc::drop_plan` → `Publisher::submit_batch`; catalog `drops` (table, view, job id, `cache:<op>`); refusals as `__init__.pyi:216-227` (a table or view while a current table or view reads it other than as a writer, or a running job reads or writes it; a job id while it is queued or running, or while a current definition or a table's latest version comes from it) |
| `p.gc(target)` | C `gc(target)` → S `gc::collect` (retention `FG_RETENTION`, hourly `GC_INTERVAL`) → `submit_batch`; returns the `Collected` dict: `jobs_collected`, `jobs_forgotten`, `versions_removed`, `bytes_removed`, `cache_entries_removed`, `blobs_removed`, `copies_removed`, `workers_removed`, `columns_dropped` (`__init__.pyi:236-238`) |
| `p.sql(query, params)` | C/N `sql` → S `SqlEngine::sql` with `CatalogView`; params a positional list or a mapping (`__init__.pyi:240`) as `Params`; cluster: data node `sql` streaming `SqlRows`; point lookups by `_id` too (data files' tails prefetched, §9.3 rule 3) |
| `p.get(ref)` | py `Project.get`; `call_blob` / `value` for a Value, `sql` for a column/table |
| `p.actor(name, op, idle=)` | py `Actor`; C `actor_open`; N `ActorOp` (call log, replay, rewind, catch-up); `_native.ActorLink` (durability window) |

### 6.3 Handles, results and errors (`__init__.pyi:265-370`)

| Feature | Implemented by |
|---|---|
| `Column.__getattr__` (struct field) | py `Column`; `ArgValue::Column{fields}` |
| `Table.__getattr__`, `__getitem__` | py `Table` |
| `Table.__setitem__` (assign a column) | py `Table.__setitem__` → `TableSpec.columns` |
| `Table.__delitem__` | py → C `delete_recipe`, at once, one control round trip off any job path, as today (`py/graph/refs.py:273-279`) |
| `Table.of(T)` | `NodeKind::Of`; N `OfOp` |
| `Table.append`, `update`, `delete` | py → `Backend.append/update/delete` → C `edit` (cluster and test mode; rows inline; K-EDIT) |
| `Table.result` | G `result_call_key`; N `Ctx` value read; `ArgValue::Value` |
| `Value.__getattr__` | py `Value`; field access in `ArgValue::Value` resolution |
| `Op.__call__` | py `Op.__call__` → `CallNode` |
| `Job.id`, `Job.status` (queued, running, succeeded, partial, failed, cancelled) | C `jobs.rs`; catalog `jobs.status`. A cancel in progress reads as `running` (5.7), so the API's status set does not change |
| `Job.wait(timeout)` | C `ProjectHost::wait` (never cancels) |
| `Job.cancel()` | C `cancel` (5.7) |
| `Job.progress()` | C `progress` (in-memory counters from `Progress` pushes) |
| `Job.logs(op=, follow=)` | `fg.logs` via `sql`; follow: poll `fg.logs` with `time > last seen` (rows commit with their parts; UC074) |
| `Job.pin()` | C `pin`; catalog `jobs.pinned`; S `gc` keeps it |
| `Actor.<method>(...)` → `Future` | py `Actor.__getattr__`; `ActorLink.call` → data node `actor_call` |
| `Actor.stop`, `__enter__`, `__exit__` | `ActorLink.stop`, `flush`, `detach` → N `actor_stop`/`actor_flush`/`actor_detach` |
| `Future.result(timeout)` | py `Future` (`streaming/__init__.py`) |
| `Result.__iter__`, `to_arrow`, `to_pandas`, `to_pylist` | py `Result` over the `sql` reader |
| `RecipeConflict` | C `plan` recipe check (`define_recipe` conflict); S `type_conflict` |
| `VersionGone` | C `plan` input versions (today `C/coordinator.rs:905-911`) |
| `PermissionDenied` | C `server.rs` `authenticate`, `readable`; S `auth` |

### 6.4 System tables and columns

| Feature | Implemented by |
|---|---|
| `fg.jobs`, `fg.ops`, `fg.recipes`, `fg.workers` | S `system.rs` over the catalog (today `S/system/catalog_tables.rs`) |
| `fg.versions` | S `system.rs` over `table_versions`, kinds job and edit only (`job` NULL = an edit outside a job, `__init__.pyi:391-393`); maintenance versions are filtered out |
| `fg.tables` | S `system.rs` (today `S/system/definitions.rs:404`) |
| `fg.calls`, `fg.errors`, `fg.logs` | Lance tables under `system/` (`fg.calls` ∪ `calls_recent`, 4.6), Append parts in each publish (N `NodePublisher`) |
| `fg.edges`, `fg.projects`, `fg.nodes` | S `system.rs` + `Fleet` trait implemented by C `nodes.rs` (today `S/system/fleet.rs`) |
| `fg.calls` time split (`wait_s`, `blob_s`, `worker_s`, `transfer_s`, `bytes_in`, `bytes_out`) | N `RowOp` measures around `Pipe<WorkerBatch>`; `Result.seconds` |
| `fg.calls.args` | C `plan` → `set_op_args` (catalog `ops.args`) |
| `fg.calls.partition` | the row's root `_id` partition (`K/partition.rs`), in both lease modes (`docs/features/partitions.md:16-20`; 5.8) |
| `fg.edges` (`starved_s`, `saturated_s`, `blocked_s`, `read`) | N `StageEnd.waits` → `Progress` |
| `fg.nodes.leases {org, project, job, generation, lo, hi}` | C `leases.rs`: a split lease is the partition range lo..hi; a node running unsplit stages has a home row with lo/hi NULL (`__init__.pyi:413-414`; 5.8) |
| `_id`, `_pos`, `_job`, `_parent`, `_call`, `_cursor`, `_source` | S `columns.rs`; `_pos` from the project's `pos` block (4.7) through `LeaseSpec.positions` (jobs) or the coordinator's `edit`; `_cursor` from N `resume::cursor_column` |
| `FOR VERSION AS OF <job id>` / call refs | S `SqlEngine` refs through `CatalogView::head(table, VersionRef::Job)` from `table_versions` (K-R10, LJ057) |

### 6.5 `fg` CLI (`FG/lib.rs:26-235`)

No command or flag is added or removed (R3-N6, R4-N10): the bandwidth comes from the interface speed and the measured rate (§2.1 `PipeBudget`), and the coordinator logs its pinned-disk need (4.2 "Indexes").

| Command | Implemented by |
|---|---|
| `fg --version` | clap `version` attribute (`FG/lib.rs:26`) |
| `fg server --store` (`FG_LISTEN`, `FG_STATE_DIR`, `FG_CATALOG`) | C `Server::new`, `start` |
| `fg node --connect --runtime --policy --memory` | N `NodeHost::run` (`NodeOptions`) |
| `fg node --check` | N `check::missing` (`FG/lib.rs:890-900`), plus the socket and link values of §2.1 "Sockets" |
| `fg worker start --connect`, `fg worker stop` | N hand-started worker (`worker` request), C `stop_worker` |
| `fg project rm` | C `remove_project` |
| `fg secret set` (stdin), `fg secret rm` | C `set_secret`, `remove_secret` (`SecretRevoked` to running leases) |
| `fg sql` (`FG_SQL_FORMAT` table, csv, json) | `client_call sql` or S `SqlEngine` locally |
| `fg gc [target]` | C `gc`; local without `FG_CLUSTER`: S `gc::collect` after `check_not_claimed` |
| `fg graph [JOB] --store --cluster --project --rows` (JOB positional, `FG/lib.rs:96`) | C `graph` → G `describe` |
| `fg wait JOB --timeout --store --cluster --project` | C `wait`; exits 0 succeeded, 1 failed or cancelled, 2 still queued or running after the timeout, 3 partial (`FG/lib.rs:107-110`, `:763-765`) |
| `fg ui --port 7766 --listen 127.0.0.1 --store --cluster --project` | `fg-ui` `serve`, `Backend::{Local, Cluster}` |
| `fg token create --org --node --owner --hosts --policy`, `fg token revoke` | S `auth::Registry` |
| `fg store set ORG --role` (ORG positional, `FG/lib.rs:236`), `fg store unset ORG` | S `auth::sts`, catalog `stores` |
| `fg share <table> --to`, `--revoke` | C `share`; catalog `shares` |
| `fg update VERSION` (required, `FG/lib.rs:165`) | C `version.rs`; K `update.rs` |

### 6.6 `docs/features/*.md`

| Doc and feature | Implemented by |
|---|---|
| auth: no token yet / tokens / TLS / organization boundary / reading other projects / host policies / client-owned stores | C `server.rs` (`authenticate`, tickets, relay), P `tls.rs`, S `auth/*`, C `nodes.rs` (`readable`) |
| batching: queue per op and arguments, window `4 × max_items` or `max_wait_ms`, cost, in flight `count × concurrency` (`docs/features/batching.md:16-17`, `:26-27`; the next batch is prepared, decoded and its blobs fetched, without being sent), OOM halving, results unchanged | N `batching.rs` (reused) |
| cache (retention): `FG_RETENTION`, per table, cache entries and blobs, beside running jobs, records | S `gc.rs`; catalog `collected` |
| execution: stages joined by edges, memory budget floors, no deadlock, live logs and rewinds, workers | N `run_stage`, `edge.rs` (floors: `FLOOR_BATCHES` 4, `K/memory.rs`), G `LiveLog`, `resume.rs` |
| graph (`fg graph`): boxes, titles, markers, cells, edges, labels, `fg.edges` | G `describe`, C `graph` |
| partitions: fragment partitions by `fragment_class`, by-row split of small tables by root `_id` hash, `FG_PARTITIONS` fixed per project | K `partition.rs`; C `leases::partition_leases` (5.8) |
| partitions: partition leases, locality, hand-off (`FG_HANDOFF_MS`), lost node, lease clock | C `leases.rs` (one partition range per node per job instead of `next_chunk` ranges; a slow node's share by rebalance, `Shrink`/`Shrunk`; hand-off of a stalled lease by the stall rule and a whole re-lease with doubling per range; the lease clock kept: §5.8 "Rebalance", "Hand-off") |
| partitions: commit logs, streaming into the home node, tailing a source, reads before commits | replaced: `Publish` (section 5), edges (`Push`), `LiveLog`. The doc is rewritten at the swap |
| partitions: fencing | C `check_generation`, 5.6 |
| partitions: rebuilding the catalog | C `ProjectHost::open` → `Publisher::recover` over every table at every start: the versions after the catalog's last `table_versions` row, from their `fg.job`, `fg.codes`, `fg.calls`/`fg.covered`/`fg.records` and `fg.publishes`/`fg.ranges` properties (4.6, 5.6 step 4; one rule, R8-B2). A catalog lost whole is rebuilt the same way from version 1 of each table |
| partitions: generator calls across machines | N `StreamOp` on its worker's node; edges in and out |
| partitions: coordinator restarts | C 5.6 |
| partitions: simulating machines (`benches/cluster_sim.py`) | runs the new binaries; changed (R6-B3, §9.5 "Bench store per topology"): a `--store local` mode (one tmpfs directory bind-mounted into every simulated machine, a `file://` store) for the A runs, with 0.2 ms added per sequential store step from the trace; the store log in µs instead of whole ms; moto behind netem stays for B, C and D (≈ 40 lines) |
| secrets: resolution on the worker, worker environment (no `FG_*`, none of the cloud credential variables `secrets.md:16-17` names: `AWS_*` credentials and `AWS_PROFILE`, `GOOGLE_APPLICATION_CREDENTIALS` and the others listed), keys hold only the name, storage sealed, never logged, `fg secret rm` reaching running jobs | py `Worker`, N `secret` request, C `secrets.rs`, `SecretRevoked` |
| sql: a query, views (planning, streaming arms, positions, writes by `__fg_hash`, maintenance, deletes, in-job rewinds, writers), system tables in continuous jobs, fleet tables, external tables, `fg sql` | S `SqlEngine`, `classify`, `external.rs`, `system.rs`; N `ViewOp`, `follow.rs` |
| sql: followed set-based views (`docs/features/sql.md:101-109`) | N `ViewOp` in `follow.rs`, `run_followed`'s behaviour kept: waits until each followed table settled once, computes the view, and on every later `Committed` diffs the view against its last result and emits the old rows of changed `_id`s as `RowKind::Deleted` with the full old rows (C2), then the changed rows; a diff too large to hold emits every old row as a delete and every row again |
| tables: rows and cells, table order, upserts by `_id` (4.2 "Ids and upserts"), compaction, indexes, Python values, arrays and tensors, types across commits (4.2 "Types") | S `tables/*`; py `codec.py`, `tensors.py` |
| transport: message trace (`FG_LOG=fgp=trace`) | P `conn.rs` trace (fix the "unix" label for TCP, `P/transport/conn.rs:227-231`) |
| ui: running it, boxes, borders, layout, cards, dots, machines view, job picker, all data, popups, storage view, numbers, estimates, access | `fg-ui` `http.rs`, `page.html` (reused); C `progress`, `graph`; S `sizes` (cached by version) |
| workers: processes, settings, placement, starting and restarting, memory (cgroups, admission, GPUs, buffers, shm), environments (uv, `docker://`), code bundles, transports (shm, Unix, TCP; hand-off by reference; CUDA handles), generator calls and stream params, other languages, failures, updates, blobs | N `processes.rs`, `pool.rs`, `launch.rs`, `env.rs`, `image.rs`, `bundle.rs`; P `arena.rs`, `buffers.rs`, `shareable.rs`; py `Worker`. Test mode: `TransportKind::Direct` goes; workers run in the client over the in-process queue and `fg.workers.transport` shows `inprocess` (`docs/features/workers.md:279` updated at the swap) |

### 6.7 Environment variables (`docs/features/*.md`, `docs/design.md`)

| Variable | Read by |
|---|---|
| `FG_PROJECT`, `FG_TOKEN`, `FG_CLUSTER`, `FG_STORE`, `FG_CA` | apps `fg`, py `project()` |
| `FG_STATE_DIR`, `FG_LISTEN`, `FG_CATALOG`, `FG_PARTITIONS`, `FG_REJOIN_GRACE_MS`, `FG_HANDOFF_MS`, `FG_STORE_PROBE_MS`, `FG_STORE_SESSION_SECONDS` | C `Server` |
| `FG_NODE_DIR`, `FG_NODE_NAME`, `FG_NODE_LISTEN`, `FG_HOST_ID`, `FG_HOST_LABELS`, `FG_CACHE_ROOT`, `FG_DISK_CACHE`, `FG_PYTHON`, `FG_NO_CGROUP`, `FG_DOCKER_SOCKET`, `FG_KUBE_API`, `FG_WORKER_IDLE_MS`, `FG_SHM_DIR` | N `NodeHost` |
| `FG_NODE_SOCKET`, `FG_WORKER_NAME` | py `Worker` |
| `FG_TRANSPORTS`, `FG_LOG` | P `conn.rs`, K `logging.rs` |
| `FG_COMMIT_INTERVAL_MS` | K `Config` (publish interval trigger, cycle pacing 5.3) |
| `FG_RETENTION` | S `gc.rs` |
| `FG_SECRET_KEY_FILE` | C `secrets.rs` |
| `FG_SQL_FORMAT` | apps `fg sql` |
| `FG_ICEBERG_CATALOG`, `FG_ICEBERG_WAREHOUSE` | S `external.rs` |
| `FG_TEST_MODES` | tests only |
| `AWS_ENDPOINT_URL`, `AWS_REGION` | S `credentials.rs` (F5h.2) |
| `FG_WORKER_*`, `FG_HOST_POLICY`, `FG_ARENA_BYTES`, worker DDP variables, `CUDA_VISIBLE_DEVICES` | N `processes.rs`, `launch.rs`; py `Worker` (F5h.3, F5h.4) |
| `LANCE_MEM_POOL_SIZE`, `MIMALLOC_*`/`MALLOC_*` | set by `fg node` for itself (`K/memory.rs:35-41`) and stripped from worker environments, as `FG_*` and cloud credentials are (docs/features/workers.md:343-346, notes-digest §5 "Worker env") |
| `LANCE_INITIAL_UPLOAD_SIZE` (8 MiB), `LANCE_UPLOAD_CONCURRENCY` (k of the store link, 60 at 10 Gbit/s and 150 ms), `LANCE_USE_VERSION_HINT=0` | set by `fg node` and `fg server` at start, before any Lance call (risks-lance R3, R12; §2.1 "Lance's own writers"). `LANCE_USE_VERSION_HINT=0` is also set by the `_native` module init in test mode (local filesystem: `uses_version_hint` is true there, lance-table-13.0.0 `src/io/commit.rs:345-347`), before its first Lance call, unless the user's environment sets it; Lance reads it once into a `OnceLock` (`:327-336`), so it must be set before that read (R6 non-blocking item) |

---

## 7. Reused, rewritten and deleted

### 7.1 Reused as is (copied into `next/`, same relative path unless shown)

| Today | Lines (without tests) | Why it can stay |
|---|---|---|
| `crates/core/src/*` except `error.rs` | 1,091 − 132 | no dependency on the commit log; hash, ids, config, memory budget, partitions. `error.rs` is rewritten (157): it gains `Fenced`, `DuplicateId { table: String, ids: Vec<String> }`, `PublishBufferFull`, `SecretRevoked(String)` and `fn is_transient(&self) -> bool` (connection lost, timed out, 429, 503) |
| `P/frame.rs` | 209 | framing is not on any waiting path |
| `P/transport/arena.rs`, `buffers.rs`, `shm.rs`, `shareable.rs` | 319 + 311 + 79 + 71 | zero-copy node ↔ worker path, kept by req §3 N13 |
| `P/transport/tls.rs`, `liveness.rs` | 213 + 54 | TLS and dead-peer detection (`DEAD_PEER` 10 s) |
| `G/loops.rs`, `G/streaming/cursor.rs` | 314 + 222 | pure graph and cursor code |
| `S/auth/policy.rs`, `S/auth/sts.rs` | 97 + 75 | no storage path |
| `S/cache/keys.rs`, `keyset.rs`, `probe.rs` | 387 + 188 + 32 | correct and tested; nothing in the redesign touches key computation |
| `S/refs.rs` | 53 | blob references in Arrow values |
| `S/sql/functions.rs` | 177 | UDFs |
| `S/catalog/schema.rs` | 35 → 30 | minus `kept_calls`, `tables.next_pos` and the `current_cells` drop (4.7); no migrations |
| `N/bundle.rs`, `budget.rs`, `wait.rs`, `http.rs` | 148 + 183 + 115 + 119 | listed clean by the survey of `crates/node` (no commit-log use) |
| `N/env.rs`, `check.rs`, `batching.rs` | 224 + 81 + 362 | reused with small changes (K-REUSE, K-RF8a): `env.rs` remembers the env check per lock digest (`.fg-ready`, UC050); `check.rs` prints the socket and link values of §2.1; `batching.rs` keeps `count × concurrency` in flight and prepares the next batch without sending it (LT029's 2× withdrawn), and its ENOSPC text names the disk budget (`batching.rs:111-113`, UC078) |
| `E/reorder.rs` | 225 | the reorder buffer of row results (`PipeRecv` is the message-level one, §2.1) |
| `crates/ui/src/page.html` | 1,597 | the page; its routes stay |
| `python/fieldgraph/__init__.pyi`, `cli.py`, `workers/__main__.py` | 471 + 14 + 3 | the API is fixed |
| `crates/deps`, `crates/deps-dylib` | 45 + 5 | used by path from `next/` |

### 7.2 Rewritten (old → new; what is kept)

| Today | New | Kept from today |
|---|---|---|
| `P/message.rs`, `P/control.rs`, `P/graph.rs` | `message.rs`, `control.rs`, `graph.rs` | every kept message and type of 3.2 and 2.2, names and fields |
| `P/transport/conn.rs`, `net.rs`, `peer.rs`, `data.rs` | same names | transports Shm/Unix/Tcp, `Address`, Hello negotiation, relay, seq routing, direct/relay race |
| — | `P/pipe.rs` | new (`Pipe`, `PipeRecv`) |
| `G/index.rs` | `index.rs` | lookups; `editable_reads` inside graphs (C7, `G/index.rs:460`, `:578`) |
| `C/streaming.rs` | G `keys.rs`, `streaming/resume.rs`, C `streaming.rs` | `Identities`, `ranks`, `check`, `plan` |
| `G/streaming/live.rs` | same | `LiveLog` API; the arrival-order fallback for re-read rows goes (s4 §9); `ReadOrder` stays, since `ReadOrder::Arrival` is the read order of a `UNION ALL` of live inputs (`G/streaming/cursor.rs:31-37`), not that fallback |
| `G/diagram.rs` (1,263) | `diagram.rs` (350) | `describe`, `merge`, box and edge types |
| `S/layout.rs`, `S/session.rs`, `S/credentials.rs` | `layout.rs`, `session.rs`, `credentials.rs` | paths, contract, owner claim, shared Lance session and object store, `HeadsHandler` (+ `arm`) |
| `S/tables/handle*.rs`, `order.rs`, `diff.rs`, `changes.rs`, `editable.rs`, `schema.rs`, `columns.rs`, `indexes.rs`, `sizes.rs`, `refs.rs` | `tables/*` | type unification and the cast (`retype.rs` `widen_column` becomes `cast_file`), system columns, indexes, sizes, view references, editable semantics, the duplicate rule (`handle.rs:377-392`), `untag_literals` (C6), diffs with `_pos` (C5) |
| `S/partitions/write.rs` (1,026) | `tables/write.rs`, `commit.rs` | file writers (≈ 250 lines, s4 §9) |
| `S/cache/store.rs`, `gc.rs`, `history.rs` | `cache/store.rs`, `gc.rs` | probe, entries, retention rules |
| `S/coverage.rs` | same | `uncovered`, `record`, `digest` |
| `S/blobs.rs`, `S/disk.rs` | same | hash keys, `known`, the `hash_idx` probe, `BlockWrap`, `Cached`, LRU; packs become plain objects with a location table (4.4) |
| `S/catalog/db.rs`, `records.rs` | same | every kept table and query; `reserve_positions` becomes `reserve_block` |
| `S/sql/*`, `S/system/*` | `sql/*`, `system.rs` | DataFusion setup, refs, classify (C3, C4), rewrite, external providers, `fg.*` |
| `S/auth/registry.rs` | same | tokens, grants, orgs |
| `C/coordinator.rs`, `C/host.rs` | `plan.rs`, `jobs.rs`, `host.rs` | `submit` checks (`kept_keys`, `check_upstream`, recipes, VersionGone), `finish`, `rows_outcome`, `JobOutcome`, `own`, `fail_orphans`, `commit_edit` order (backlog 2(b)) |
| `C/server.rs`, `server/calls.rs`, `leases.rs`, `nodes.rs`, `placement.rs`, `fleet.rs`, `stores.rs`, `actors.rs`, `version.rs` | `server.rs`, `leases.rs`, `nodes.rs`, `placement.rs`, `actors.rs`, `version.rs` | authenticate, tickets, relay, `check_generation`, rejoin grace, node loss, `plan_placement`, `place_serving`, `deal`, fleet rows, store probing, `fg update` |
| `C/secrets.rs`, `C/diagram.rs` | `secrets.rs`; diagram calls in `host.rs` | sealing; `graph`, `draw` |
| `N/node.rs`, `N/node/*.rs` | `host.rs`, `peers.rs`, `processes.rs` | join, identity, credentials, tickets, SQL stream, blob serving, actors, processes, admission, supervise |
| `N/pool.rs` (1,684) | `pool.rs` (450) | dispatch, fused slots, rank placement, OOM split; `busy` becomes the `WorkerBatch` window `Count(n)` |
| `N/launch.rs`, `docker.rs`, `kube.rs`, `image.rs` | same | deployment modes |
| `E/runtime.rs`, `E/edge.rs`, `E/worker.rs`, `E/util.rs` | same names | `Ctx`, wiring rules (`Wiring`, `E/runtime.rs:1262-1414`), `skip_unread` (W2, `:1416`), edges with spill, `WorkerPool` |
| `E/stages/*.rs` (12,056 without the two test files) | `stage.rs`, `row.rs`, `expand.rs`, `stream.rs`, `resume.rs`, `loops.rs`, `follow.rs`, `actor.rs`, `view.rs`, `writers.rs`, `of.rs` | per shape: probes (`table/compute.rs:29-130`), misses and retries (`misses.rs`), expand keys (`expand.rs:278`), buckets and DDP (`stream.rs`), cursors and `continuation` (`stream.rs:966-1055`), loop rows (`loop_rows.rs`), actor session (`actor.rs:654-1148`), view classification and streaming arms (`view.rs:1681`), the view checks of §9.7 |
| `E/commit.rs` (411) | `publish.rs` | the trigger list (`When`) becomes `Trigger` |
| `E/split.rs` (441) | `Inbox` in `edge.rs` | generation check, ended ranges, dropping resent positions (`E/split.rs:59-140`), over the ordered stream |
| `crates/ui/src/lib.rs`, `http.rs` | same | `Backend`, routes |
| `apps/fg/src/lib.rs` | same | every clap command and flag (6.5) |
| `apps/py/src/*.rs` | same names | `_native` functions and classes (2.7) |
| `py/project.py`, `graph/*`, `cache/keys.py`, `tables/*`, `workers/bundle.py`, `streaming/__init__.py` | same | the API objects and key computation; `spec.py` `_named_twin`/`_same_call` (W1); `codec.py` `unfit` (C8) |
| `py/workers/process.py`, `inprocess.py` | `workers/worker.py` | one loop; `InProcessWorker` and `main` become `Worker` over two links |

### 7.3 Deleted (no successor)

| Today | Lines | Why |
|---|---|---|
| `N/commit_log.rs` | 1,058 | publish replaces the commit log (s4 §9) |
| `S/partitions/log.rs` | 346 | log files |
| `S/partitions/write.rs` except the file writers | ≈ 776 (1,026 − ≈ 250) | `prepare` on latest, `after`, rows path (s4 §9) |
| `C/appends.rs` | ≈ 100 | joined append-only commits; the per-table queue does it |
| `C/host.rs` log build: `LogGroup`, `Superseded`, `compact_log`, `build_log`, `append_lane`, `recover_logs`, `build_unbuilt`, `footers` (`:24-891`) | ≈ 860 | no logs; restart reads transaction properties (5.6) |
| `C/server/calls.rs` `log` (`:98-167`), `committed`, `next_chunk`, `chunk_done`, `produced`, `report_produced`, `finished`, `record_call`, `find_call`, `latest_call`, `edit_commit` | ≈ 250 | 3.3 |
| `C/server/leases.rs` chunk queue: `lease_chunked`, `lease_split`, `next_chunk`, `chunk_done`, `Chunks`, `ChunkLease` | ≈ 400 | partition ranges in one lease (5.8) |
| `N/node/leases.rs` chunk loop (`:154-287`) and its reaping of workers at job end | ≈ 200 | one lease message; warm workers kept (s4 §6) |
| `N/node.rs` `RemoteEdits`, `PeerFeed`, `Leasing`, `end_now`, `CoordLink::call_with_body` | ≈ 250 | edges push; publish |
| `E/stages/table.rs` committed reads: `tail`, `follow_edits`, `settle`, `reread`, `follow_system`, `other_writers`, `only_jobs_wrote`, `finish_sinks` | ≈ 900 | rows move on edges; coverage on the coordinator; `follow_edits`' full old rows live on in `follow.rs` (C2) |
| `E/stages/view.rs` committed paths: `input_versions`, `snapshot`, `emit_committed`, `earlier`, `commit`, `emit_changes`, `write_refs` writer path, `catch_up`, `Stager`, the committed `_parent` join | ≈ 1,300 | the live log and the in-job `_id` index (s4 §3.3); `against_committed` (C1) and the followed-view diff are rewritten in `view.rs`/`follow.rs` (§9.7) |
| `E/stages/expand.rs` `InPlace` committed-children scan (`:713-1075`) | ≈ 360 | children arrive on edges; hits come from the probe |
| `E/stages/feed.rs` `Source::Fixed` table reads, `prefix` | ≈ 90 | stream params read the live log or the input version opened from the lease |
| `E/stages/of.rs` sweeps and `drop_other_calls` | ≈ 80 | filters on the edge |
| `E/runtime.rs` `Known`, `latest`, `finished_version`, `wait_done`, 200 ms cancel poll (`:300-310`) | ≈ 150 | `Committed` and `Cancel` on the node-control stream |
| `P/message.rs` `Heartbeat`, `Commit`, `CallDone`; `P/control.rs` `CommitRecord`; `TransportKind::Direct` | ≈ 60 | never sent, or test-only |
| catalog tables `logs`, `leases`, `kept_calls`; column `tables.next_pos` | — | 4.7 |
| `S/blobs.rs` blob-v2 `bytes` column, `UNINDEXED_ROWS`/`UNINDEXED_PACKS`, `take_blobs_by_addresses` (`:735-745`), per-publish packs | ≈ 150 | packs are plain objects with a location table; `hash_idx` deltas like caches (4.4) |
| `py/workers/inprocess.py` duplicated loop | 1,394 | one worker loop (7.2) |
| compatibility code (K-OLD, README "Old data"): contract 5 refusal, `DROP TABLE` migration, `legacy_op_key`/`legacy_key_*`, `RunRequest.keys_v2` and `keys_v2_since` (`C/coordinator.rs:382`, `:425-471`), `kept_calls` reads (`S/sql/engine.rs:261-285`, `S/catalog/db.rs:1185-1200`), `LEGACY_ONLY` (`py/graph/ops.py:278-300`), `Op.__setstate__` old-pickle path, the restart step-back loop | ≈ 350 | old data is reimported; tests `test_a_store_keyed_by_an_earlier_release_computes_nothing` and `test_cells_kept_with_keep_by_an_earlier_release_stay_kept` go with them |
| `MemoryCommitHandler` (planned, never written) | — | `HeadsHandler` is reused (K-R1) |
| `ControlPlane::reserve`, `secret`; node → coordinator `reserve`, `secret`; data node `append`/`update`/`delete`/`sync_literal` routes | ≈ 300 | edits go to the coordinator (K-EDIT); secrets ride the lease (K-R7) |
| `WorkerPool::call_costs`, `code_version`; `Resume::RewindStart`; `Trigger::{OrderedPart, StreamEnded, JobEnd}` | ≈ 80 | coverage §4.1 (no caller or case) |
| `ProjectHost`/`Backend`/request `table_version`, `table_uri` | ≈ 40 | no product caller (`grep` over `python/fieldgraph`, `apps`, `crates`: only `PY/client.rs:611,691`, `PY/runtime.rs:523,630`); 7 test uses move to `fg.versions` |
| `READ_BYTES`, `READ_MIN`, per-process `UPLOAD_BYTES`, `SQL_WINDOW` | ≈ 40 | the `Pipe` windows (K-BLOBBUDGET, K-FIXEDWIN) |

---

## 8. Decided questions

Every question is decided (memory note `owner-wants-features-not-internals`). Each stays listed because something unverified could overturn it, or because other files cite it.

**Q1. Stores written by today's code.** Old data is reimported (README "Old data"), so no refusal, reader or migration exists (K-OLD). The reimport of the rating data is tested on a scratch copy first (memory note `never-delete-rating-data`).

**Q2. Sharing `target/` between the two workspaces.** Shared, with the `fg-next` binary name until the swap; a separate `target/next` would cost one more full dependency build. unverified: whether the dependency metadata hashes match (1.1).

**Q3. How an editable update is stored.** One Lance `Update` version: a deletion file for the old rows and a file of the new rows, keeping `_id` and `_pos` (4.2, `write_edit`); 4 store requests, 3 round trips (9.2). The in-place `DataReplacement` of risks-fieldgraph R2 needs the old field file first (4 round trips), so it is not used.

**Q4. `fg.nodes.leases {lo, hi}`.** Leases are partition ranges (5.8), so the column keeps its documented meaning; no API change.

**Q5. Transactions of one cycle.** One Lance transaction per table per cycle, always: an `Update`, or a `Merge` carrying the whole cycle (deletion files and new fragments included) when the cycle adds fields; a type change is a `Maintenance::Widen` cycle of its own before it (5.3 step 2, §2.3). Parts are merged into post-images in the order appends, deletes, updates, op files; within one `_id`, receive order, the later wins (FRI 33). A post-image may add an op file after a new deletion file on the same fragment (risks-lance R7).

**Q6. Extra I/O inside a Lance commit.** None: with `file_size_bytes` and `physical_rows` always set, `with_skip_auto_cleanup(true)`, `LANCE_USE_VERSION_HINT=0` and the head `Dataset` reused, a commit makes only the manifest PUT; the txn PUT Lance asks for is answered by `BlockWrap` without a request (risks-lance R3; 5.3 step 4; §2.3 `Committer::commit`, R7-N4).

**Q7. Manifest size.** ≤ 448,880 B including the inline transaction and the properties, ≤ 4 extra CS round trips after idle (4.2 "Manifest bound"). `LeaseSpec.inputs` sends only the leased fragments' entries.

**Q8. When a publish is acked.** After its parts commit. The node keeps each publish about one cycle; the coordinator needs no disk queue; restart reads only Lance (5.6). The other option (ack on receipt with a durable queue on the coordinator) adds an fsync per publish.

**Q9. The plan cache on nodes (req §3 P6).** `Hello.graphs` lists the cached `graph_hash` values at join, and the coordinator remembers per node which graphs it has sent since. The hash covers the `GraphSpec` and the code, not the `JobPlan` (`job_id`, `listed`, `fixed` and `refresh` change on every run). No step is added to the path; a `missing` round trip per lease was the other option.

**Q10. Who receives `IndexPages`.** Nodes that held a lease of the project within `idle_after` (5 min, `FG/lib.rs:626-628`), plus the newest `IndexPages` of every project a node may serve, pushed at join (K-IDXJOIN, UC004).

**Q11. `fg.codes` property (4.6).** Kept, so that the catalog rebuild (`docs/features/partitions.md`) works without commit logs; without it every step would read "code behind" after a rebuild.

**Q12. Test mode and s4 §4.2.** The in-process `ProjectHost` is the group commit, reached through `ControlPlane::publish` (section 5): one path.

**Q13. Size of a push batch across nodes.** At most `batch_rows` (1,024) rows and at most 1 MiB, cut at whichever comes first. The window is in bytes (2.1), so the credit window stays filled at any latency whatever the row width; the batch size sets only per-batch overhead (≤ 30 µs, §9.5).

**Q14. Manifest bound for wide tables.** The combined writer (4.2 compaction rule 3) and the op-file merge (rule 2) keep a table at ≤ 5 files per fragment (427 B per entry), and the 2^22 doubling keeps the entries ≤ 207 KB at 1B rows: LJ052 on a 16-op table after idle is C 1,050 / D 270 against 1,050 / 340, LJ005 C 1,200-1,350 against 1,650 (§9.4). Cost: one rewrite of a fragment's op columns (not its base columns) per 4 op files added to it, off the path; the combined writer moves the earlier ops' cells of a fragment to one node.

**Q15. Cells over 256 KB after idle at 150/170/20 (LJ015 D).** No coordinator route for cells (R5-N9: parts over 256 KB through the coordinator were outside the README's target design, "parts under 256 KB inline", and redesign.md §4; removed). LJ015's 1,000 input rows (200 KB) were written by an edit, so they ride the lease (`InputHead.rows`, §9.5 "Rows in the lease") and the input read after idle goes. They fit: this lease's other fields are one plan (≈ 2 KB), one input table, no files, one cache and one producer's positions, ≈ 6 KB together, so 256 − 6 = 250 KB is left for rows (§2.2 "Lease size" gives `InputHead.rows` what is left). When a job's rows do not fit, the lease carries none of them and the node reads them: + 1 NS GET of the input file, + 4 NS round trips of slow start for 200 KB after idle, D 1,190 + 850 = 2,040, a miss that only applies past the 256 KB lease; LJ015's case is under it. The node PUTs the 300 KB cell file itself: one object of 300 KB after idle is ⌈log2(300 / 14.6 + 1)⌉ = 5 NS round trips (9.3). At D: submit 75, lease ½ 75 (chunked), cell PUT 5 × 170 = 850, publish 75, the other tables' data 20, manifests ∥ tag 20, reply 75 = 1,190 against 1,240: pass. At C: 75 + 75 + 5 × 150 + 75 + 150 + 150 + 75 = 1,350 against 1,800. No kernel setting (invariant FRI 45).

**Q16. `fg.calls` rows of a hit-only job (K-HIT).** One `Maintenance::Records` commit to `calls_recent`, shared by every hit-only job waiting at take (R7-N3): no data file, the records in its `fg.calls` property, manifest ∥ tags in one step (5.5 step 5, 4.6): C 300 / D 170 against 600 / 280, A 0.59 ms against 0.8 (§9.5). Readers see the records as `calls_recent`'s pending rows until a later Append holds them (4.6). Skipping the records or writing them to the catalog only would break invariant 39 ("records are in Lance before the job reports its end", notes-digest:159), and the second also UA002 and `tests/test_jobs.py:967`; an Append with rows needs a data step before the manifest, 3 RTT, which leaves no margin at A (R6-B3).

**Q17. Edit request counts against req §6c "O".** Append and delete 2; update 3 (no txn file, R7-N4), the extra one forced by the API (an update replaces stored values: the new rows and the deletion of the old ones are two objects, and Lance has no one-object update). A `__fg_id_idx` page not on the coordinator's disk adds 1 request, counted like req §6c's uncached probe pages, not as a raised cap (§9.6).

**Q18. Cancel on 100 nodes after idle (LJ040, R9-B2).** The final publish (up to 256 KB) goes as `Chunk` frames over the path connections: ½ NC after idle. The CS terms were not priced before (R9-B2): the coordinator PUTs each node's inline part as a data file of up to 256 KiB on CS connections idle since the last cycle (cycles run once per `commit_interval`, past the RTO), +4 round trips (9.3), then the manifest: the cycle's 100 new entries in the list and in the inline transaction ≈ 70 KB + 29 KB of properties on a small table (+2), up to the 448,880 B bound on a 1B-row table (+4).
- Path after idle: ½ cancel + ½ `Cancel` + ½ publish + data (1 + 4) + manifest (1 + e) + ½ reply. C: 75 + 75 + 75 + 750 + 450-750 + 75 = 1,500-1,800. D: 75 + 75 + 75 + 5 × 20 + 3-5 × 20 + 75 = 460-500. Warm: C 600, D 340.
- D passes its allowance (560). C: no mechanism inside the rules removes these terms. One object cannot be split (the manifest is one put-if-absent and object_store 0.14.2 has no conditional multipart, 9.3 rule 2; a data file under 16 MiB is one PUT, and S3 parts are ≥ 5 MiB). Keep-warm traffic and kernel settings are ruled out (risks-network:30-32, FRI 45). The fixes R9-B2 proposed fail: a node PUT of its own cell file before the last publish pays the same +4 on NS (C 150, D 170 per round trip), and writing ≤ 14,480 B slices makes 18 fragments per 256 KiB part (1,800 per cancel, ≈ 625 KB more manifest: +5 instead of +2).
- **Recorded miss at C after idle.** The gate stays the one LJ039 derives (warm allowed 1,050 at C). Gates come from floors, never from this plan's path (9.5), and ≤ 14,480 B slicing was rejected on cost (+5 instead of +2, 1,800 fragments per cancel), not because it cannot be done, so the slow-start rounds are not a design-independent floor. C after idle 1,500-1,800 against 1,050 misses by 1.43-1.71× (under the 2× of the rewrite process, so no forced redesign; memory `rewrite-process`). The same round-trip count gives A 2.0-2.4 ms and B 200-240 ms against 1.4 and 140 (7 round trips, the C allowance in round trips; the RTO floor is 200 ms, so a connection idle for one `commit_interval` is past it at A and B too): misses by the same ratio. Warm: A 0.8, B 80, C 600, D 340, all pass; D after idle 460-500 passes 560. Slicing would not fix it: with ≤ 14,480 B data files the data step is 1 round trip but the manifest's +5 gives ½ × 3 + 1 + 6 + ½ = 9 round trips, C 1,350, still over 1,050, and it adds 1,800 fragments per cancel. So this is recorded as a limit with no fix inside the rules (keep-warm traffic and kernel settings are excluded, risks-network:30-32, FRI 45), the design is kept, and step 8.7 measures it.
- The same CS terms apply to every after-idle done path with a coordinator-written inline file over 14,480 B (9.3): two writers (S2, LJ035) C 750 + 600 = 1,350 / D 510 + 80 = 590 against 1,650 / 980; the trainer's dependent part (S3, two data steps) C 750 + 1,200 = 1,950 / D + 160 (no gate in req §6g); case 3 "1,000 new rows, done" already counts it (9.5).

---

## 9. Decisions closing coverage.md §2-§4, the gates and the known bugs

### 9.1 Where each coverage item is decided

Every gap of coverage §2 and conflict of coverage §3 is closed by a named item above. This table is the index; the cited section holds the signature, field or rule.

| Coverage item | Decided in |
|---|---|
| §2.1 window per RTT, starting window, striping, throttling, deadlines, edge windows, `Ack` timing, unacked on disk, `ActorCall`, client link, `SqlStream`, `StorePut` multipart, read joining, probe/scan through the pipe, socket buffers, ordered delivery; K-WINDOW, K-STRIPE, K-RETRY, K-FIXEDWIN, K-EDGEFLOOR, K-BLOCK, K-BLOBBUDGET | §2.1 (`Window`, `Retry`, `PipeOpts`, `PipeBudget`, `PipeRecv`, ordered streams, links table, connections) |
| §2.2 `Hello`, `Publish.error`, `PublishAck.budget_full`, `DependsOn::{Call, Cells}`, `Committed` fragments and rows, `LeaseSpec` positions/secrets/values/head size, lease ≤ 256 KB in chunks, `Peers`, `Cancel` scope, `Progress` edges down, `CallPlan.resume` per bucket, `RowKind::ParentEnded`, blobs on edges, inline limits; K-LEASE, K-O6, K-R7, K-BLOBEDGE, K-US9 | §2.2, §3.1, §3.2 |
| §2.3 edits, `head`, `job_status`, `stored_recipes`, `declare` reply, `sql` params, `gc` target, `index=`/`doc=`/`store=` in specs, bundle by hash, `actor_open` notify, `drop` forms; K-EDIT, K-SQLHEAD, K-RECIPE, K-ACTOR | §3.3, §2.7 |
| §2.4 `CommitBatch`, `PartKind`, maintenance kinds, one transaction per cycle, `HeadsHandler` + R3, `DeleteRows` variants, `write_edit`, `sync_literal`, `drop_after`, `tag_delete`, `copy_to`, `Head.rows`, `drop_index`, `Coverage` changes, `OpCache` probe and deltas, `Blobs::{known, locate, put_file, prune}`, `BlockCache` pin/ENOSPC/16 MiB, `CatalogView`, `gc` through the queue, `Fleet` access; K-KINDS, K-R1, K-R3, K-R6, K-R8, K-UPDATE, K-R14, K-R15, K-INDEX, K-CACHEDEL, K-GC, K-GCQUEUE, K-O1, K-NODESQL, K-FRAG | §2.3, §4.2-§4.4, §5.3 |
| §2.5 `PlanError` variants, tombstone counter | §2.4, §4.7 "Counters" |
| §2.6 running calls (concurrent first runs, FRI 16), slices on the node, DDP dealing, workers started on lease receipt, sampling on a data node, test-mode progress, `partition_leases` previous holders, liveness by `Progress`, `jobs.json`, duplicate `_id`, cursor fill, pacing, inline budget, deletion-file read, `BlobPack` overlap, loop cycles, voided parts, committed-only readers, hit-only job, tag PUT, rejoin adoption, restart replay, lease clocks, edge cuts, DDP restart, producer ids, cancel deadline, `table_versions` per commit, `fg.job` property, `IndexPages` at join; K-COORDREAD, K-LOCAL, K-R13, K-DUPID, K-R4, K-CURSOR, K-PACING, K-BLOB, K-US1, K-US7, K-HIT, K-R10, K-ADOPT, K-R11, K-DDP, K-K6, K-VERSIONS, K-PROGRESS, K-IDXJOIN, K-UD8, K-DELORDER, K-RF8a | §2.5, §4.1, §4.6, §4.7, §5.1-§5.8, §8 Q10 |
| §2.7 `last_pending`, `drop_after`, withdraw, `flush`, spill, new triggers, `Inbox` rules, `LiveLog::committed`, actor resume, `env.rs`/`batching.rs`/`check.rs` changes, secrets cached; K-BUFFER, K-REUSE | §2.6, §7.1 |
| §2.7 `run_stage` rules (LT020, LT024, LT026, LT028, LT031, UA025) | below, "Stage loop" |
| §2.8 Python package items | below, "Python" |
| §3.1 K-OLD | §2.2 graph types, §2.3 `write_contract`, §4.7, §7.3, §8 Q1 |
| §3.4 K-SMALL | §2.1 (`WorkerBatch` `Count(1)` with `timeout=`), §3.3 (`declare` reply, `index=`, bundle record, `draw`/`graph`), §4.7 (`jobs.status`), §4.2 "Who writes" (LJ016: each op's node writes its own op file), below (UA083, LJ002) |
| §4.1 unused items | §2.4 (`RewindStart`), §2.6 (`Trigger`, `code_version`, `LeaseEnd` kept, `discard` kept), §2.5/§2.7/§3.3 (`table_version`, `table_uri` deleted; `table_kind`, `store_uri`, `settle_uploads`, `ready`, `project_store`, `use_store`, `register_worker` kept with callers), §4.7 (`identities`, `declared` kept with readers; `projects`, `counters` kept) |
| §4.2 replaced items | §7.3 |
| coverage.md:430, :794 (LJ025: no hash → (pack, offset, len) lookup) | §4.4 "Locate", `Blobs::locate` |
| coverage.md:660 (C1–C7 "closed and left out") | §9.7: each is a rule of the rewrite, with its test |

Case IDs of coverage §2-§4 not named next to their item above: LT002, LT011, LT012, LT053, LT054, LT059, LJ022, LJ042, LJ062 → §2.1 (per-RTT window, striping, 16 MiB blocks, blob windows); LT034 → §5.3 pacing; UA001, UA004, UA036, UA037, UC067, UC070, UD023, LJ035, US006, US008, US059 → §5.3 step 2 and `PartKind::Update` (one version per cycle); US075 → §2.6 `drop_after`; UD053 → §5.4 `BlobPack`; US054 → §2.2 `Committed` receivers; LJ006, LJ026, UD038 → §4.5 tag PUT; LJ017, UA068, UA090 → §2.4 `PlanError`; UC003 → §2.3 `write_contract` (contract 4, no refusal); UD011, UD012, UD060 → §6.2 `keep=` without legacy keys, `latest_call` by `calls_by_base`; LJ003 → the node starts the job's workers when the lease arrives, in parallel with the input read (`processes.rs`); US024 → `streaming.rs` deals stored inputs of a DDP op to ranks by `_pos` range at planning. F5b.18 → §2.4 `PlanError`; F5c.8 → §3.3 `actor_stop`/`actor_flush`/`actor_detach` kept. risks-fieldgraph items (coverage's RF-x): RF-R2 → §4.2 editable tables; RF-R4 → §5.2 step 3; RF-R5 → §2.6 `last_pending`; RF-R7 → §2.2 `LeaseSpec.secrets/values`; RF-R8 → §2.5 `draw`; RF-R11 → §3.3 `stored_recipes`; RF-R13 → §4.1 `jobs.json`; RF-K5 → §2.1 store deadline.

**Stage loop** (`execution/stage.rs`, coverage §2.7): prefetch blobs for the queued batches (LT028); spread per-batch Arrow work over cores with `spawn_blocking` (LT024); chunk to ≥ `concurrency` rows, rows in flight = 2 × r × T (LT026); a failed batch of a batched function is bisected down to the failing row (LT031, invariant I9); with `timeout=` the worker window is `Count(1)`, so a hang holds no other row (UA025); `by=` sub-batches are joined up to 1 MiB or 1 ms (LT020).

**Python** (coverage §2.8): `git_state` cached on disk by (path, size, mtime) (UC056); `Job.logs(follow=True)` polls `fg.logs` with `time > last seen` (UC074, RF K8); `Job.wait` prints a stderr summary (F5c.6); the worker loop runs async functions and generators (F5a.2); class ops get `close()` with a 30 s kill and the actor rejection check (F5a.14); table name rules, `store=False` refusal, `now()` only with `store=False` (F5b.6, F5b.8, F5d.9); the codec checks the int range of every value (`unfit`, §9.7 C8) and has kinds for aware time, complex and range; one guarded `_native` entry turns panics into exceptions, with an atexit hook (4b, 4c.10). `Table.__delitem__` calls `delete_recipe` at once (UA083, `py/graph/refs.py:273-279`). `fg.calls` rows ride the cycle of their table like the outputs' parts, not a dependent part, except a call's end record (LJ002).

### 9.2 Edits (K-EDIT, req §5 O10)

Client → coordinator with the rows inline (§3.3). The coordinator takes `_pos` from its in-memory block, checks `_id`s through the id tail, the segments' `IdFilter`s and `__fg_id_idx` pages on its disk (`DuplicateId`, missing ids; 5.2 step 3), PUTs the data file, then the manifest (no txn file, §2.3). Steps: ½ + 1 + 1 + ½ = 3 round trips: C 450 ms, D 75 + 20 + 20 + 75 = 190 ms. Edits of one table commit in the order received (`commit_edit`, `C/host.rs:1077`; `S/tables/changes.rs:46-57`): edits that wait while a cycle is in flight share the next cycle, applied in receive order (§2.5 `ProjectHost::edit`, R9-N5), and their `Committed` notices leave and arrive in that order (§2.1 node-control stream; backlog 2(b)). A lone edit's path is unchanged; a waiting one adds at most the cycle in flight (≤ 2 CS), as before. Store requests per edit, against req §6c "O" (3):

- append: data file, manifest = 2;
- delete: deletion file, manifest = 2 (the existing deletion file is one the coordinator wrote and keeps on its disk; the `_id` page is pinned on its disk, else +1 uncached-page read);
- update: deletion file ∥ data file, then manifest = 3, 3 round trips; a partial update reads the named rows' other columns first (+1 request, +1 CS round trip). 3 is forced by the API (§8 Q17).
- an edit over 16 MiB (R8-B3): the client's `Upload` stream to the coordinator (⌈S / 8 MiB⌉ chunks, not store requests), then a multipart data file of ⌈S / 16 MiB⌉ parts + create + complete, then the manifest: ⌈S / 16 MiB⌉ + 3 store requests; the parts stream while the chunks arrive, so the path is the upload's own transfer time plus 2 CS steps (complete, manifest) and the two ½ trips of the request. A 1 GiB edit at C on 10 Gbit: ≈ 0.9 s of transfer plus ½ + 2 + ½ = 3 RTT (450 ms); no gate case edits more than 16 MiB.
- No edit waits behind compaction (it rides cycles, 4.2) or behind the `__fg_id_idx` delta that follows it (4.2 "Indexes": in flight from 1 CS to 2 CS after the edit, before the next edit's manifest step whenever CC ≥ CS).

Gate times hold: update (LJ051) C 450-600, D 190-210 against 1,200 / 450. Delete (LJ052): §9.4.

### 9.3 After-idle rules (req §5 O9)

A connection idle past its RTO restarts at 10 segments = 14,480 B (MSS 1,448 with timestamps, §2.1 "Path connections"); one object of S bytes then costs ⌈log2(S / 14,480 + 1)⌉ − 1 extra round trips (risks-network:7, latency-jobs X6). Keep-warm traffic is ruled out (risks-network:30-32), and kernel settings by invariant FRI 45.

1. **Fieldgraph messages are split, not kept small.** Any message over 14,336 B goes as `Chunk` frames over the peer's m = 19 path connections: up to 256 KiB in ½ round trip after idle (lease, `Committed` rows, final publish). Bulk bytes ramp within 4 round trips on k_open connections (§2.1).
2. **Manifest ≤ 448,880 B = 31 × 14,480 B at rest** (4.2 "Manifest bound": worst case ≈ 443 KB): at most 4 extra CS round trips; a table that ≈ 100 producers append to in `_pos` order reaches ≈ 1.26 MB (6 extra) while they run, and ≈ 2.46 MB (7 extra) for a `follow=True` job on 100 nodes fed by 1-row edits, on no gate path. The manifest is one put-if-absent; object_store 0.14.2 has no conditional multipart (`object_store-0.14.2/src/lib.rs:2016`), so it cannot be split. The coverage digest is per 65,536-row block (`Coverage::digest`), so a one-row edit re-probes 65,536 keys, not 2^21.
3. **Point lookups on the data node, with file tails prefetched.** Point lookups by `_id` run on a data node like every query (no coordinator route: R5-N9). A cold lookup reads the `_id` page, the data file's tail (Lance reads the last `block_size` bytes first, `read_tail`, lance-file-13.0.0 `src/reader.rs:691-696`) and the data. The page lookup and page metadata come with `IndexPages` (§8 Q10; risks-lance R14 settled: then a page miss is 1 round). The tail round goes too: a data node that serves SQL on a table prefetches each of its data files' last 64 KiB into its block cache in the background, when it starts serving the table (from the manifest it opens) and for each new file named by a `Committed.fragments` notice, through `Pipe<StoreRead>`, within `FG_DISK_CACHE` (1B rows ≈ 477 fragments × ≤ 5 files × 64 KiB ≈ 150 MB, once; then 64 KiB per new file). A cold lookup is then page + data = 2 NS rounds (LJ055, 9.4).
4. Every cell file over 256 KB is a node PUT (§3.1 "Inline publish parts"); LJ015 is met with the rows in the lease (§8 Q15).

### 9.4 The req §6g misses: decision and numbers

Allowed times are req §6g's (gate × 1.2, rounded up to a whole round trip of the case's link). C = 150 ms everywhere, D = 150/170/20.

| Case | Before (req §6g) | Decision | After | Allowed | Verdict |
|---|---|---|---|---|---|
| Cancel on 100 nodes after idle (LJ040) | 1,200 (256 KB final publish, +4 NC RTT) | final publish in `Chunk` frames over the path connections; the coordinator's 256 KiB data PUTs (+4 CS) and the manifest (+2 to +4 CS) priced (§8 Q18, R9-B2) | warm A 0.8 / B 80 / C 600 / D 340; after idle A 2.0-2.4 / B 200-240 / C 1,500-1,800 / D 460-500 | warm 1,050 / 560 (A 1.4, B 140); after idle the same | warm pass; after idle D pass, A, B and C **miss** by 1.43-1.71× (recorded, Q18) |
| 1 row into a 1B-row table after idle (LJ005) | C 2,100 (5 MB manifest, +8 CS RTT) / D 840 | 4.2: manifest ≤ 448,880 B counting the inline transaction and properties, ≤ +4 CS RTT (R4-N4) | C 1,200-1,350 / D 420-590 | 1,650 / 980 | pass |
| Delete on a 1B-row table after idle (LJ052) | C 1,950 / D 390 | gate from the 4-RTT floor with lookup (request ½, `_id` page 1, deletion file 1, manifest 1, reply ½ → gate 800 / 280); deletion files, id pages and id filters pinned on the coordinator; manifest ≤ 448,880 B | warm C 450 / D 190; after idle + 4 CS: C 1,050 / D 270. Every term (R7-N9 re-derived with MSS 1,448): ½ (75) + deletion-file PUT 1 (150; the deletion file is < 14,480 B, no slow start) + manifest 1 + 4 (750) + ½ (75) = 1,050; the `_id` page and the old deletion file are on the coordinator's disk (0); no txn PUT; no compaction or delta ahead of it (4.2) | 1,050 / 340 | pass, C at the allowance. The case states that the id index's page lookup is on the coordinator's disk (latency-jobs.md:1453-1454); the coordinator's disk survives a process or machine restart (§4.1), so the case holds after every restart except onto a new, empty disk. That one is a different case (a replaced coordinator machine), outside LJ052: there the first delete per uncached page pays +1 CS while `refill` runs in the background (5.6 step 5), and no row is wrong |
| Cells over 256 KB after idle (LJ015) | C 1,650 / D 1,530 | the 200 KB of edit-written input rows ride the lease (no input read after idle); the node PUTs the 300 KB cell file (5 NS round trips after idle); no coordinator route (§8 Q15) | C 1,350 / D 1,190 | 1,800 / 1,240 | pass |
| Follow edit after idle (LJ044, a one-row edit) | C 1,800 (14 KB notice cap) | the notice goes after the edit's commit like every `Committed` (no early notice: R5-B2, R6-B2), one 256 KB cap, chunked; idle flush (req §3 P13) | warm and after idle (a one-row edit pays no slow start): C 825 / D 305 (req §6d P) | 1,350 / 500 | pass. Not the gate case: a 256 KB edit after idle adds 4 CS round trips to the edit's data PUT: C 1,425 / D 385; the same slow start applies to the editor's own LJ012 append |
| `FOR VERSION AS OF '<job>'`, cold (LJ057) | C 750-900 / D 830-1,000; with +1 NC for the version D 640 | the data node holds the manifests of the versions it applied from `Committed` notices (`Committed.job`, kept per table for the tables it serves, LRU of 64k entries); for any other job ref it asks `head{at: Job}` and makes no manifest GET of its own (a GET over NS after idle would pay slow start: 207 KB at 1B rows is +3 NS RTT). The coordinator resolves the version by 5.4 "Job refs" and takes the manifest from its pinned disk copy (§4.1 "Coordinator disk" `manifests/`, written from the buffer it PUT, 0 requests), so no store read, no HEAD and no Lance two-step tail read (lance-table-13.0.0 `io/manifest.rs:46-110`) is on the route. The reply carries the filtered `pb::Manifest` (≤ 256 KiB: one path unit, ½ CN after idle, §2.1) | node holds it: C 75 + 150 (NS data) + 75 = 300 / D 75 + 170 + 75 = 320; otherwise: C 75 + 150 (NC `head`) + 150 (NS data) + 75 = 450 / D 75 + 150 + 170 + 75 = 470 (R7-N6: the D terms are NC 150, NS 170; was 490 with a CS read). The same at any manifest size and after idle. Outside the case: a coordinator on a new, empty disk before `refill` restores the copy adds 1 CS GET of known size (`table_versions.manifest_size`) plus its slow start | 600 / 600 | pass (150 ms margin at C, 130 at D) |
| Peer read 2 GB after idle (LJ022) | C 2,900 (k = 45, no ramp) | k = ⌈BW × RTT / 3 MiB⌉, k_open for the ramp (§2.1) | C 2,280 | 2,700 | pass |
| 100 MB SQL result after idle (LJ058) | C 1,050 | k_open data connections (§2.1) | C 675 | 750 | pass |
| Point lookup by `_id`, 1B rows, cold (LJ055) | C 300-600 / D 320-660 (cold: page + file tail + data = 3 NS) | 9.3 rule 3: on the data node; `IndexPages` make the page 1 round, prefetched file tails remove the tail round | cold C 75 + 2 × 150 + 75 = 450 / D 75 + 2 × 170 + 75 = 490; warm page C 300 / D 320 | 600 / 600 | pass |
| One row through 3 ops on 3 nodes (LJ016, O10) | C 1,500 / D 740 | one `Update` per table per cycle; trigger rule (c) puts all three op files in one cycle and keeps an intermediate cycle out of the way (5.3) | C 900 / D 660 (490 with the rows in the lease) | 1,800 / 1,220 | pass |
| Edits (K-EDIT: UD026, LJ012, LJ051, UA067) | node route C 900 / D 660 | 9.2: client → coordinator | C 450 (cold page 600) / D 190 (210) | 750 / 320 (LJ012) | pass |
| 100k scattered 30 KB blobs (LJ025, R4-N8) | 13% of rate (one prefix caps GETs at ≈ 5,500/s; recorded as a store limit, not in req §6g) | packs spread over 16 prefixes (4.4): 88k GET/s ≥ the 41k needed; locations from the cache or ≤ 2 reads per batch, looked up ahead | link rate (≥ 75% of min(op, bandwidth)) | ≥ 75% | pass only under an open assumption (R9-N10): S3, R2 and GCS reach 16 × 5,500 GET/s over the 16 pack prefixes once they have split them; unverified for every store (4.4 "Scattered reads"); step 8.7 measures it over a cold bucket and after 10 minutes of load, and a cold bucket runs below link rate until then |
| Framework CPU on the path at 0.2 ms (§6b) | unmeasured; today ≈ 0.5 s (O1 1.1 s) | per-step budgets and the code each must avoid (§9.5); O1 designed out (§9.5 "O1"); rerun at 2 RTT (5.5 step 5) | first row 0.5 ms, done 0.79 ms, rerun 0.16 ms, hop 0.04 ms | 0.6 / 1.2 / 0.4 / 0.1 ms (allowed − network) | pass if the budgets hold: they are unmeasured, the open risk of §9.5 (R5-N7) |

LJ016 at D, step by step (R3-N5): submit ½ 75, lease ½ 75, input read 1 NS 170, 2 hops ½ each 150, publish ½ 75, data 1 CS 20, manifest ∥ tag 1 CS 20, reply ½ 75 = 660; with the rows in the lease (`InputHead.rows`, no input read) 490. At C: 9 steps = 6 RTT = 900.

### 9.5 Gates at 0.2, 20, 150 ms and 150/170/20

**Prices.** A = 0.2 ms everywhere (½ = 0.1). B = 20 ms (½ = 10). C = 150 ms (½ = 75). D = client↔coordinator 150, node↔coordinator (NC) 150, node↔node 150, node↔store (NS) 170, coordinator↔store (CS) 20.

**Allowed time.** Gate × 1.2, rounded up to a whole round trip of the shortest link on the case's path (README "Gate tolerance"). Whatever passes this reading also passes the looser one (round to 150 ms at D). Gates come from the floors of redesign.md §4 and s4 §7 (minimum round trips the case needs / 0.75), never from this plan's path. The rule multiplies the gate, not the floor: the A boot allowance is 0.8 ms × 1.2 = 0.96 → 1.0 ms.

**Warm** means connections in use within their RTO (as the baseline measured, redesign.md:287-288). **After idle** means every connection idle past its RTO, with the rules of 9.3.

**Rows in the lease.** When the uncovered input rows of a job were written by the coordinator (edits, inline parts) and total ≤ 256 KB, the lease carries them (`InputHead.rows`), so the node makes no input GET. The cache's unindexed-tail keys a node has not yet received ride the lease too (`CacheHead.tail`). Otherwise the node reads the input: 1 NS round trip for a file ≤ 64 KB.

**Bench store per topology (R6-B3).** The gates are measured on `benches/cluster_sim.py` (redesign.md §4 "the simulated cluster"). Its store today is a moto S3 server, a Python WSGI app (`benches/cluster_sim.py:5`, `:426-470`), whose own time per request is ≈ 1-5 ms (unverified: the store log rounds to whole ms, `:.0f`; it changes to µs), more than a whole A round trip. So:

- **A (0.2 ms)** runs with a local store: `cluster_sim.py` gains a `--store local` mode that bind-mounts one tmpfs directory into every simulated machine at the same path and gives fg a `file://` store (object_store 0.14.2 `LocalFileSystem`; Lance on the local filesystem, version hint off, §6.7). The store hop then has no wire, so the bench adds the A store round trip to the measured time: 0.2 ms × the sequential store steps the trace counts on the path (req §6 trace checks). The store's own time t_s per request is in the measured time. From `local.rs`: a PUT is one `maybe_spawn_blocking` hop, a staged file create + write, then `rename` (overwrite) or `hard_link` (create, the put-if-absent of manifests and tags), with fsync off by default (object_store-0.14.2 `src/local.rs:300-440`); a GET is a spawn_blocking `open` + `pread`. On tmpfs that is ≈ 10-30 µs per request; this plan prices t_s = 30 µs (unverified until step 8.7 reads it from the store log in µs).
- **B, C, D** keep moto behind netem (the A mode is not needed there): at B a moto request adds ≈ 1-5 ms to a 20 ms round trip (priced below at 5 ms per sequential store step, unverified), at C and D it is inside the margin of every row. The B verdicts below count as passes only once step 8.7 has measured moto's time per request from the store log in µs (R9-N9); until then they are conditional on ≤ 5 ms per step.

**A margins.** Total at A = network round trips on the path (store steps at 0.2 ms each) + framework CPU (the step budgets below, unmeasured: the open risk, R5-N7) + t_s × sequential store requests. Margin = 1 − total / allowed. "Per hop" is measured from the producer's `Push` send to the consumer `Inbox` release; the worker dispatch after it belongs to the consumer stage and is counted in that case's own row.

| Case (s4 §7, redesign §4) | Gate A / B / C / D | Allowed A / B / C / D | Path warm A / B / C / D | Path after idle C / D | A: network + CPU + store = total (margin) | B with moto | Verdict |
|---|---|---|---|---|---|---|---|
| 1 Boot, first row (1 new row) | 0.8 / 80 / 600 / 627 ms + op/0.75 | 1.0 / 100 / 750 / 900 | 0.2-0.4 / 20-40 / 150-300 / 150-320 | 150-300 / 150-320 (lease chunked; a 1-row file < 14,480 B) | 0.2-0.4 + 0.50 + 0-0.03 = 0.70-0.93 ms (30%-7%) | 20-40 + 50 + 0-5 = 70-95 | pass; the 7% end is CPU-bound (input read on the path). req §6d C's 8-step variant (the cache's page lookup not on the node, +1 NS) cannot occur on this path: the newest `IndexPages` of every project a node may serve are pushed at join and beside each lease (4.2 "Indexes", UC004, K-IDXJOIN), and a lease's `CacheHead.tail` carries the unindexed keys, so a first probe reads at most one page (R9-N3) |
| 1 Boot, done | 1.7 / 173 / 1,300 / 807 | 2.2 / 220 / 1,650 / 980 | 0.8-1.0 / 80-100 / 600-750 / 340-510 | 600-750 / 340-510; on a 1B-row output table (LJ005, +4 CS) 1,200-1,350 / 420-590 | 0.8-1.0 + 0.79 + 0.06-0.09 = 1.65-1.88 ms (25%-15%) | 80-100 + 79 + 10-15 = 169-194 | pass |
| 2 Rerun, nothing new (`Maintenance::Records`, 5.5 step 5) | 0.53 / 53 / 400 / 227 | 0.8 / 80 / 600 / 280 | 0.4 / 40 / 300 / 170 | 300 / 170 (`calls_recent` manifest ≤ 12 KB) | 0.4 + 0.16 + 0.03 = 0.59 ms (26%) | 40 + 16 + 5 = 61 | pass (was 0.6 + 0.19 + 2 t_s ≈ 0.85: a miss once t_s is counted) |
| 3 1,000 new rows, first (input ≤ 64 KB) | 1.1 / 107 / 800 / 853 | 1.4 / 140 / 1,050 / 1,050 | 0.2-0.4 / 20-40 / 150-300 / 150-320 | 150-600 / 150-660 (a node-written 64 KB file: +2 NS) | 0.2-0.4 + 0.50 + 0-0.03 = 0.70-0.93 ms (50%-34%; the first batch is small) | 70-95 | pass |
| 3 1,000 new rows, done (cells ≤ 256 KB) | 2.0 / 200 / 1,500 / 1,033 | 2.4 / 240 / 1,800 / 1,240 | 0.8-1.0 / 80-100 / 600-750 / 340-510 | ≤ 1,650 / ≤ 930 (+2 NS input, +4 CS for the 256 KB cell file) | 0.8-1.0 + 1.02 (0.79 + 0.2 µs × 1,000 rows + one batch 30 µs) + 0.06-0.09 = 1.88-2.11 ms (22%-12%) | 80-100 + 102 + 10-15 = 192-217 | pass |
| 4 Per hop between nodes | 0.13 / 13 / 100 / 100 | 0.2 / 20 / 150 / 150 | 0.1 / 10 / 75 / 75 | 75 / 75 (a batch over 14,480 B is striped over the edge's bulk connections) | 0.1 + 0.04 (encode 20, decode + `PipeRecv` + inbox 20) + 0 = 0.14 ms (30%) | 14 | pass |
| 4 One row, 3 ops, done (LJ016) | path ≤ boot done + 3 hops | A 2.4 ms, B 240 ms, C 1,800, D 1,220 (req §6g) | 1.0-1.2 / 100-120 / 900 / 490-660 (9 steps; one `Update` carries all three op files) | 900 / 660 | 1.0-1.2 + 0.96 + 0.06-0.09 = 2.02-2.25 ms (16%-6%) | 100-120 + 96 + 10-15 = 206-231 | pass; the 6% end is CPU-bound (input read on the path) |
| 5 Steady throughput | ≥ 75% of min(compute, bandwidth) | ≥ 62.5% | no round trip per batch at any topology; window ≥ 2 × rate × L | ramp ≤ 4 RTT with k_open | node ≤ 30 µs per 1,024-row batch + 0.2 µs per row, on cores other than the worker's | pass |
| 6 Speech job | user + 1.0 s (s4 §7 row 6, redesign §4) | user + 1.2 s | U + 0.8 ms / U + 80 / U + 600 / U + 340 | U + 600 / U + 340 (the blob-C commit keeps the CS connections within their RTO; lease and publish chunked) | U + 0.8 + 1.0 + 0.09 ≈ U + 1.9 ms (U + 1.2 s allowed) | U + 80 + 100 + 15 ≈ U + 195 | pass; O1 designed out (below). Blob C's `blobs.lance` part starts a cycle on arrival (5.3 trigger (d)), so its commit lands beside the path (req §6d E: 1,775 < 1,825 ms at C); were it to ride the last publish, the path would be one CS step longer, C U + 750 / D U + 360, still inside U + 1,200 (R5-N8) |
| 7 TTS on one 5090 | < 10 min | not stretched (no round-trip unit) | framework ≈ 2.2 s + model load + GPU time G | same | – | – | pass: framework adds 2.2 s to the floor (latency-jobs LJ032-LJ033), 0.4% of the gate |

**D rounding (R10-N7).** Each D allowance is the gate × 1.2 rounded up to a whole round trip of the shortest link on that case's path (req §6g): 20 ms when a CS step is on the path (boot done 968.4 → 980; rerun 272.4 → 280; 1,000 rows done 1,239.6 → 1,240; LJ016 → 1,220), 150 ms when none is (boot first row 752.4 → 900; 1,000 rows first 1,023.6 → 1,050; per hop 120 → 150). So boot first row allowed 900 beside 1,000 rows first 1,050 is the rule, not a slip.

**Framework CPU per step at A.** Derived from the code paths each step replaces; the µs are budgets the code must fit, checked by step 8.7, and "must avoid" is what code reading shows costs more than the budget.

| Step on the path | Where | Budget µs | The code must avoid |
|---|---|---|---|
| `p.run` → submit bytes | client | 100 (60 on a rerun: the encoded request is memoized on disk by the bundle stat signature) | a Python graph walk when the graph is unchanged; git or uv subprocesses (on-disk record by path, size, mtime, s4 §6); hashing file bytes (stat only); the `GraphSpec` bytes when the coordinator has its hash |
| submit decode + planning | coordinator | 80 (30 on a rerun: plan cache by request hash and input head versions) | catalog SELECTs (recipes, ops, views, coverage, kept: held in memory, updated by the coordinator's own writes); any store request or Lance open; work per fragment (the uncovered set is maintained, §2.3 `Coverage`) |
| catalog transactions (submit, per commit, job end) | coordinator | 0 on the path | they begin before the reply and COMMIT after it, unsynced (4.7 "Reads after a reply") |
| lease encode / decode | both | 30 / 50 | graph bytes (by hash); manifest entries of other nodes' fragments; one encode per node (encode once, patch per-node fields); base64 or JSON arrays (control body, §3.1) |
| open input from manifest bytes | node | 30 | `Dataset::open` with LIST or HEAD (`with_serialized_manifest`); index loads (pages on disk, lookup pushed); the env check subprocess (`.fg-ready`); worker spawn; node catalog queries |
| input decode + probe | node | 120 | decoding pages beyond the probed keys; deletion-vector reads with no hit; Arrow → Python on the node. Entry points allowed on the first-row path (R8-N3): `FileFragment::open` and `FragmentReader::{read_range, read_ranges, take}` (lance-13.0.0 `src/dataset/fragment.rs:1159`, `:3789`, `:3826`, `:3945`) and the BTree page lookup of `OpCache::probe`; never `Dataset::scan`/`Scanner` or a DataFusion `SessionContext` (they build a physical plan per call). `SqlEngine` is used only by SQL and views |
| dispatch to a warm worker | node + worker | 90 | a new shm segment (arena only); row data in JSON; `Assign` work on the receive loop; a polling `acquire` (channel wake) |
| result → cells and cache entries as Arrow IPC parts | node | 60 | per-row Python on the node |
| publish encode / decode, `PipeRecv` release | both | 40 | rows in the JSON header (control body only) |
| `_id` check of a part with `Part.ids` | coordinator | 20 + 1 per id (0 for parts without ids; no gate case gives ids) | a store read for a page on disk; a page read for an id the segment's `IdFilter` rejects; one probe per id instead of per part |
| commit build: inline file, manifest (with the inline transaction) per table, tables in parallel on separate tasks | coordinator | 150 wall (speech: 19 tables on 8 cores ≈ 360) | reopening a `Dataset` or reading a manifest back (`Head.dataset` reused); a HEAD per file (sizes set, R3); the cleanup hook; the version-hint PUT; a LIST (`HeadsHandler`); one lock across tables |
| tag JSON | coordinator | 10, on another core beside the manifest encode | a tag HEAD (K-R10) |
| `JobDone` and client decode | both | 30 | – |

Sums (R4-B5: no catalog term on any path): first row 500 ≤ 600; done 790 ≤ 1,200; LJ016 first row 500 + 2 hops × 90 + done part (cells 60, publish 40, one commit build for `t`, 3 caches and `fg.calls` in parallel 150, reply 30) 280 = 960 ≤ 1,200; speech ≈ 1,000 µs (first row 500, 3 blob publishes beside, end: cells 60, publish 40, 19 commit builds on 8 cores 360, reply 30) against its 1.2 s allowance; rerun 60 + 30 + 40 (a property-only transaction inline in a ≤ 12 KB manifest, no data file; the tag JSON beside it) + 30 = 160 ≤ 400 (2 RTT path, 5.5 step 5); per hop 20 (encode) + 20 (decode, `PipeRecv`, inbox) = 40 ≤ 100, the consumer's 50 µs shm dispatch counted in its stage (as in LJ016's 2 × 90). At B every budget is 100× larger; at C and D CPU is not on the verdict. These budgets are derived from code reading, not measured: each A verdict above holds only if they hold, and that is the plan's open risk at A (R5-N7, risks-lance "R5 settled": "its time is the one part that needs a run"); step 8.7 measures every step and the store's t_s.

**O1.** risks-fieldgraph §11 "O1 settled": today's 1.1 s is the expand stages' `delete_orphans` prologue, 3 sequential catalog queries from node SQL on a lazily opened Postgres pool (`N/execution/stages/expand.rs:126-134`, `:241-255`). Rules: nodes make no catalog queries; their `SqlEngine` takes recipes and view definitions from the lease (`CatalogView` backed by `JobPlan`). The orphan check runs only when the parent table has a Delete or Update version since the child's last check (the coordinator knows it from `table_versions.kind` and marks it in the lease), and then off the path, beside the stage's input loop, publishing its result as a Delete part. The other three candidates were refuted by the same read and stay out by rule (env check by `.fg-ready`, `acquire` on a channel, `Assign` work off the receive loop). The lookup file of every op cache a job probes reaches the node beside the lease (`IndexPages`), never inside a byte budget (O4), and every binary field of a control message is a body row (O6: today's lease is 49 KB for want of that).

**S4.** The gate is "< 10 minutes" with GPU compute as the floor (redesign.md §4). Framework time on the path is ≈ 2.2 s, 0.4% of the gate; the verdict is a pass whenever the floor itself fits the gate, which no design can change.

### 9.6 Requests against req §6c

Task rule: requests only go down against the current caps; where correctness forces one up, the rule is named.

| Change | Count | Rule |
|---|---|---|
| input GET of coordinator-written uncovered rows ≤ 256 KB | −1 per job that has them | down (rows in the lease) |
| tags | 1 PUT instead of HEAD + PUT | down (K-R10) |
| fragments | ≈ 32× fewer per-fragment GETs and PUTs at 1B rows (2^21 rows) | down |
| one transaction per table per cycle | k_t = 1 (was 1 + kinds + field sets) | down (risks-lance R8 settled) |
| a cycle that adds fields (`Merge` instead of `Update`), deletes and updates included | 0 extra: one `Merge` carries the whole cycle (§2.3; the earlier "+2 for a `Merge` with deletes" is gone, R5-B4) | – |
| a struct gaining a child | 0 extra (a new id on a new path, read as null in older fragments; was a re-id of the whole subtree with a cast per file) | down |
| widening a column (4.2 "Types" rule 2, `Maintenance::Widen`) | for a table of F fragments, F_c of which hold the column: 2 × F_c (GET of the column, PUT of the cast file; files ≤ 16 MiB) + (F − F_c) PUTs of an all-null file + 1 (the manifest); then one full index build of the column if it had one; +2 per straggler part; 0 when no type changes. 1B rows, column everywhere: 955; on 100 of 477 fragments: 578 | up: "types across commits" (`docs/features/tables.md:174-190`), Lance's decoder, which trusts the dataset type, and Lance's `Merge` rule that a remapped path is materialized in every fragment (`validate.rs:330-353`, R5-B1, R6-B1; the earlier "+2 per committed file" missed the all-null files). Once per (column, type step), off every gate path; no gate case widens |
| `Part.ids` | 0 requests; ≈ 44 B per row with ids by value on the node → coordinator link | – (bytes, not requests) |
| `_id` check | +1 CS per uncached `__fg_id_idx` page an id's `IdFilter` admits (true hits and ≈ 1% of new ids), +1 CS per fragment with uncached hits; 0 on the edit path (pages pinned) | down against the page-per-id probe (R7-B5); counted like req §6c's "distinct uncached pages" of probes |
| `__fg_id_idx` deltas for tables with ids by value | one delta per cycle that added such rows or rewrote fragments (manifest + segment files + 1 `IdFilter` PUT), after the cycle | up: the id tail must stay bounded by rows, not fragments (R4-B2); the filter PUT: the id check's disk bound (R7-B5); the delta after a rewrite: duplicate checks after compaction (R8-B1, FRI 7) |
| `IdFilter` GETs | 1 per segment at a coordinator start on an empty disk, background | up: the id check's disk bound; restart only |
| compaction commits | 0: groups ride an ordinary `Update` cycle (4.2); was 1 `Rewrite` commit (txn + manifest) per group | down (R8-B1) |
| restart rebuild over every table | 1 LIST per table + 1 GET per version the catalog lacks, at restart only | up: Lance is the source of truth for the catalog, and lost rows must not let gc delete live files (R8-B2) |
| old manifest for a job ref (`head{at: Job}`) | 0: the coordinator's pinned disk copy (written from the PUT buffer); 1 GET of known size only on a new, empty disk (was HEAD + 2 GETs at worst, and a node GET on a map hit) | down (R7-B6) |
| edits over 16 MiB | ⌈S / 16 MiB⌉ + 3 (multipart data file, manifest) | – (new route, R8-B3; the client's upload chunks are messages) |
| `Part.ids` over 4 MiB | +1 node PUT and +1 coordinator GET per such part | up: the 4 MiB publish cap that keeps every publish under `CONTROL_FLOOR` (R7-N5); no gate case |
| known-blob race | +1 publish and 1 `blobs.lance` cycle per part that names a blob gc deleted meanwhile; 0 otherwise | up only in that race: DES:1658-1664, a release blocker |
| restart: id tail rebuild | +1 GET per fragment not covered by `__fg_id_idx` (≤ 2 cycles of rows), restart only | up: duplicate checks after a restart (R3-B4) |
| blob location lookup | 0 when cached; ≤ 2 reads per batch otherwise (was ≈ 3 store steps per batch: `lookup` `S/blobs.rs:447-483`, `take_blobs_by_addresses` `:735-745`) | down |
| small blob packs | 1 pack and 1 Append per `blobs.lance` cycle (was 1 per publish) | down |
| stream `Ack`s on control, publish, uplink, actor and upload streams | ≤ 1 header-only frame per 100 ms per stream while it carries traffic (§3.1 "Envelope"); no path waits for one (`CONTROL_FLOOR`) | messages, not requests; needed for resend after reconnect (R3-B1 recovery) |
| file-tail prefetch on data nodes serving SQL (9.3 rule 3) | + 1 GET of 64 KiB per data file of a served table, once per node, then per new file; off every path | up: LJ055 at D (3 → 2 NS rounds, 660 → 490 against 600); replaces the coordinator `lookup` route |
| `PublishAck` None | 0 requests: a field of an existing message | – |
| whole re-lease for every lost lease (5.6) | 0 extra requests per event beyond the new leases' own reads of committed state; ≤ `commit_interval` of work redone per node | – (replaces `Peers.moved`, the inbox rewind and dependent-part voiding, R7-B3) |
| `Committed` header-only to cursor holders | 0 requests; ≤ 1 KB per node and commit instead of ≤ 256 KiB | down in bytes (R8-N1) |
| `blobs.lance` `hash_idx` deltas | 1 per ≥ 65,536 unindexed rows (was per 10k rows or 32 packs, `S/blobs.rs:389-431`) | down |
| records sidecar | +1 PUT in the data step (same step) when a commit's records pass 16 KB; +1 GET per such version at restart | up: the manifest byte bound (4.2, R4-N4) |
| hit-only rerun | +1 on the path (one `Maintenance::Records` manifest, shared by every hit-only job waiting at take), + 2 per 32 hit-only jobs off the path (the pending records become one fragment) ≈ +1.06 (was +2.1) | up from req §4 row 2's tags only: invariant 39; down from +2.1 |
| `calls_recent` merge into `fg.calls` | one Append + one Delete per 32 recent appends, off the path | up: the rerun gate after idle (4.6) |
| restart: `calls_recent` pending records | ≤ 32 manifest GETs, restart only | up: the pending records must survive a restart (invariant 39) |
| transaction file (R7-N4) | not written: −1 request per commit of every table (speech job 88 → 66: 3 `blobs.lance` cycles + 19 table commits), −1 sequential step for a commit with no data file | down |
| editable update | 3 (deletion file ∥ data file, manifest) | equal to req §6c "O" (3); append and delete 2, down from 3 |
| op-file merge (4.2 compaction rule 2) | one group per fragment that passes 4 data files: its GETs and 1 PUT, riding a cycle, off the path | up: the manifest byte bound |
| base files closed at T (4.2 "Base files") and compaction rule 1 of a running job's fragments | ≤ ⌈D / T⌉ + 1 base-file PUTs per (producer, table), and one op-file PUT per (base file, op) of the job's ops on that table (a closed fragment's op file is written once it is complete, 4.2 "When an op file is written"); each row rewritten ≤ 3 times by rule 1 at LJ020's rate: ≈ 471k GETs and PUTs over LJ020's 9,150 s (≈ 51/s, coordinator, off the path) | up: FRI 46 and `docs/features/execution.md:115` (rows visible each `commit_interval`; a lost node loses ≤ T of a source's rows) and the manifest bound for `follow=True`, actor and endless-source jobs (R10-B1); today's code also writes a fragment per commit and merges every 64 commits |
| `DeleteRows::Pos` (withdrawals, 1→N children, R10-B2) | 0 on a first run and when no head fragment's `_pos` bounds overlap; else +1 CS step on that cycle (one ranged `_pos` GET per overlapping fragment not in the block cache, parallel; a withdrawal also reads `_call`); a fragment wholly inside a range without `call`: 0 | up only on refresh, re-lease and retry: invariant 13 (exactly the new children, one version) and UC010; withdrawals were node offsets before (0 coordinator reads) and could land on rows a compaction had moved |
| fragment `_pos` bounds after a restart | 1 ranged GET per head fragment, background (`refill`), restart only | up: `DeleteRows::Pos` resolution without per-fragment state in the manifest |
| rebalance (5.8) | 0 store requests; `Shrink`, `Shrunk`, `Lease`, `Peers` messages | – (keeps the documented slow-node share without the chunk queue's `next_chunk`/`chunk_done` pair per chunk) |
| hand-off of a stalled lease (5.8) | 0 store requests beyond the new leases' reads; n `Lease` messages; ≤ `commit_interval` of work redone per node, once per hand-off | – (the documented `FG_HANDOFF_MS` feature, one recovery path) |
| edits waiting on a table share one cycle (R9-N5) | ≤ 1 manifest per cycle instead of 1 per edit | down |
| `Committed.index_section` (R9-N7) | 0 `head` requests after an index commit (was 1 NC per node holding the table) | down |
| gc and mostly deleted fragments (4.2 compaction rule 4) | its GETs and 1 PUT per data file of each such fragment, riding a cycle; 0 for a fully deleted fragment | – (kept from `docs/features/cache.md` "Per table" rule 3) |
| cells pushed to their writer (row mode only, and the combined writer) | + push batches on that edge | up: one writer per op file and the manifest bound |
| op-file rewrites while cells come (4.2 "When an op file is written") | ≤ ⌈D_f / T⌉ + 1 PUTs per (fragment, op), T = max(`commit_interval`, 10 × last write time), ≤ 10% of the writer's store time; 1 PUT when the fragment's cells come within one `commit_interval` (every gate case) | counted (R8-N7); req §6c's "2 PUTs per fragment" holds for fragments finished within one interval |
| counter blocks | one synced catalog transaction per 2^40 positions or 2^20 generations, off the path | catalog, not a store request |
| `Chunk` frames, path connections, `PipeRecv` | 0 (frames of one message) | – |

Lance's scan scheduler (risks-lance R13, "partly settled; root queue not traced"): no count above relies on Lance merging reads across `submit_request` calls; every read count assumes merging within one request at most (R3-N7). R8-N4 asks for the root queue to be read; it is left unread on purpose: every count here is an upper bound that holds whatever the scheduler merges, and `Pipe<StoreRead>` read-ahead fills the block cache before Lance asks, so a merge could only lower LJ056 and P18, never raise a count (unverified: how much lower; step 8.7 counts them from the store log).

### 9.7 Known bugs: each fix is a rule of the rewrite (R4-B6, R2-B7)

The rewrite replaces the files that hold these fixes, so each fix is a rule here, with the code that implements it today and the test that keeps it (tests from `~/fieldgraph-handoff/correctness-backlog.md:8-14` and coverage §1.8).

| Bug | Rule in the rewrite | Today's code | Test |
|---|---|---|---|
| dfcbad3: a commit of another value kind than the column holds (a str after UUIDs, another enum's members, lists after tuples) kept the first metadata, and reads failed or changed types | 4.2 "Types" rule 6: the node checks `fg.*` kinds against `LeaseSpec.outputs` before writing, a first kind for a new or `fg.none` column rides `Part.schema`, the coordinator checks every taken part's kind in take order (two nodes giving one `fg.none` column different kinds fail at the second), edits check in `write_edit`; `TypeConflict{table, column}` naming both kinds | `align_to_schema`, `kind_of`, `NO_VALUES` (`S/tables/schema.rs:263-300`, git dfcbad3) | `tests/test_tables.py:650` `test_values_of_another_kind_than_the_column_holds_fail_the_commit` (kept); new `test_two_nodes_giving_a_none_column_different_kinds_fail_the_job_naming_both` |
| notes-digest §4 "Part: codec": common types native (3f06cfa), a union of members that only pickle together declares no type (35c1b82), the pickle fallback for the rest | rules of `py/tables/codec.py` (rewritten at 550 lines from 804, §1.3), kept with their tests: common Python types map to native Arrow types; a union annotation whose members only pickle together gives no type hint, so the rows decide; anything else pickles. The node and coordinator see only the codec's Arrow output and `fg.*` metadata, which rule 6 checks. The fourth codec item, a spurious `{type: dict}` in every `extra` map (notes-digest §4, C:109), is unverified: no commit names it (`git log --grep=extra`); it lives in the reused codec, so the rewrite neither fixes nor breaks it, and the no-release rule keeps it open until a test settles it | `py/tables/codec.py` (git 3f06cfa, 35c1b82) | `tests/test_tables.py::test_common_types_are_stored_natively_and_come_back_as_they_were`, `test_unknown_objects_and_mixed_columns_still_pickle`, `test_annotations_declare_the_schema_of_a_first_row` (kept) |
| C1: edits to a listed editable table did not reach a stored view | `ViewOp` checks edited rows against the view's committed rows by row hash and `_pos` (`against_committed`) | `E/stages/view.rs:1947`, hash + `_pos` `:1983` | `tests/test_sql.py::test_edits_to_a_listed_editable_table_reach_a_stored_view` |
| C2: follow deletes lost rows of a view whose `_id` is an expression | follow deletes carry the full old rows; the followed view diffs and deletes by them (`follow.rs`) | `E/stages/table.rs:1389` `follow_edits`, full old rows `:1410-1423`; `view.rs:1915` | `tests/test_streaming.py::test_follow_job_deletes_reach_a_view_whose_id_is_an_expression` |
| C3: a LEFT JOIN on `_parent` dropped parents without children | `classify` marks outer joins `monotone: false` (no diff between runs); within a job a plain LEFT JOIN on `_parent` streams only when the children are the same job's 1→N output of the parent table, and emits each childless parent on `RowKind::ParentEnded` (UA057, US070); children from a writer, a source, an edit or an earlier job, an aggregate, and every other outer join are set-based (the test's shape, `tests/test_sql.py:800-809`, is the streaming one) | `S/sql/classify.rs:426`, `:430` | `tests/test_sql.py::test_a_left_join_on_parent_keeps_parents_without_children` |
| C4: a self-join was maintained as monotone | a query that reads one table twice is `monotone: false`, maintained from version diffs | `S/sql/classify.rs:376-381` | `tests/test_sql.py::test_a_self_join_is_maintained_from_version_diffs` |
| C5: reordered rows did not reach a view | diffs and row hashes include `_pos` | `S/tables/diff.rs:95`; `E/stages/view.rs:618-620` | `tests/test_sql.py::test_reordered_rows_reach_a_view` |
| C6: switching a literal back left the wrong version tagged | `sync_literal` moves `literal-<hash24>` and deletes every other `literal-*` tag of the table (4.5) | `S/tables/editable.rs:276`, `untag_literals` `:285-296` | `tests/test_tables.py::test_literal_rows_switched_back_are_the_table` |
| C7: editable tables inside a graph read by a continuous job were not live | `GraphIndex::editable_reads` includes editable tables read inside listed graphs; they are live under `follow`/`limit=` | `C/coordinator.rs:556-558`; `G/index.rs:578`, `:460` | `tests/test_graph.py::test_editable_tables_inside_a_graph_that_a_continuous_job_reads_are_read_live`, `tests/test_streaming.py::test_follow_job_reads_an_unlisted_editable_table_live` |
| C8: ints that did not fit their column were silently changed | the codec raises for an int beyond int64, or beyond 2^53 beside floats, naming the column; the node refuses an int beyond 2^53 into Float64 (4.2 "Types") | `py/tables/codec.py:111` `unfit`, `:150`, `:427`; `py/workers/inprocess.py:535-541`; `S/tables/schema.rs:218-226` | `tests/test_tables.py::test_ints_that_do_not_fit_their_column_are_clear_errors` |
| W1: an op inside a graph ran twice per row | an op used as a column and inside a graph is one call (`_named_twin`, `_same_call`); the fused slot calls each member once per row; the probe key is per (row, op) | `py/graph/spec.py:39` `_named_twin`, `:56` `_same_call` | `tests/test_graph.py::test_an_op_as_a_column_and_inside_a_graph_runs_once_per_row`, `::test_an_op_inside_a_graph_runs_once_per_row` |
| W2: an unstored view read through SQL was computed twice | an unstored view is one `ViewOp` stage whose output is an edge read by all its readers; `skip_unread` keeps unread stages from running | `E/runtime.rs:1416` `skip_unread` | `tests/test_sql.py::test_a_store_false_view_read_through_sql_is_computed_once` |
| backlog 2(b): concurrent edits recorded out of commit order, so an edit's rows never got cells | edits of one table commit one at a time in receive order, and their `Committed` notices travel on the ordered node-control stream (§2.1, 9.2) | `C/host.rs:1077` `commit_edit`; `S/tables/changes.rs:46-57` | `tests/test_streaming.py::test_follow_job_never_shows_a_row_appended_while_it_settles_without_its_cells`, new `test_two_edit_notices_sent_reversed_reach_the_follower_in_commit_order` |
| view `_id` uniqueness | a view whose rows repeat an `_id` is refused naming it (`check_unique`, only when `may_repeat_ids`, `E/stages/view.rs:2004-2007`). Today it queries the view over its inputs at their committed versions (`:2010-2030`); a running view in the rewrite reads no committed versions of inputs written in the job (s4 step 4), so the check runs the same grouped query over what the view stage itself computed from: the ended live log of each input written in the job (`LiveLog`, the same rows the set-based pass reads), and the leased committed version of each input not written in it. A `follow=True` view runs it after each pass, over the same state, before it publishes that pass's rows (R5-N10) | `E/stages/view.rs:2010` | kept unit tests of `view.rs`; new `test_a_streaming_view_with_a_repeated_id_from_two_arms_fails_naming_it` |
| view checks at planning, view over a column computed in the same job or a live input (CB:25, notes-digest:455) | `checks::ViewSql` runs at planning against the job's schema including the columns it computes (`heads` + `TableSpec.columns`) and live inputs; a view over an input that is live, not written yet or gaining a column is checked when it runs | `E/stages/view.rs:275-277` | kept |
| empty stored view | a stored view with no rows is created empty, with its schema | `E/stages/view.rs:1886` `create_empty` | kept |
| capped inputs of a view | a view whose inputs a `limit=` caps, or that reads system tables, is recomputed, never diffed (a diff's rows are not the first rows a cap keeps) | `E/stages/view.rs:1416-1418` | kept |
| follow on a table before its first commit | a follow delete against version 0 takes back no rows (there are none) | `E/stages/table.rs:1411-1412` | kept |
| 4c.2: `store=False` view columns unreadable by another view | a `store=False` view is a graph node with an edge to each reading view; readers read the edge, never the store | — (new rule) | `tests/test_sql.py::test_a_store_false_view_read_through_sql_is_computed_once` |
| 4c.4: follow reads a row appended after start while `fg.jobs.inputs` records the start version | `fg.jobs.inputs` records, per table, the version of the first read, and each `Committed` a follow job consumes adds its version | — (new rule) | new `test_follow_job_inputs_name_every_version_it_read` |
| 4c.6: `Any`/`ndarray`/`Tensor` columns only once rows exist | `declare` types such a column from the op's annotation (`codec.py` kinds) before any row, as `Maintenance::AddColumns` | `py/tables/codec.py` kinds | kept |
| 4c.17: identifier case changes a view's key | `normalized_sql` folds unquoted identifiers to lower case before hashing (`sql/rewrite.rs`) | `S/sql/rewrite.rs` | kept |
| 4c.18-19, CB:177, CB:233-272, backlog 5a (45 of 85 rows lost): reads out of `_pos` order (upserts, `by=`, writer unions) | readers of a table with several producers read up to the lowest uncommitted range start across producers (from `Committed.ranges`) and merge by `_pos`; backlog #17's tailing rule becomes "every unread row is past the last position read *and* below that low-water mark" | `S/tables/order.rs` | kept |
| FRI 21: an actor `resume=` reply committed before its Future resolved | the node replies to the actor call only after the `Published` ack of the publish carrying its call-log row (req §6d N) | `E/stages/actor.rs:654-1148` | kept |
| FRI 2, 32: `carry_cells` | compaction carries op files with their fragment, and `Coverage::carry` moves coverage rows to the new fragment ids; a retry (same job, same `_pos`) is a no-op, so the stored row keeps its cells (4.2 "Ids and upserts", R8-N2) | `S/tables/handle.rs` `carry_cells`; `S/tables/handle/cells.rs:405-409` | kept; new `test_a_retried_row_keeps_its_downstream_cells` |
| gc race: a commit names a blob gc erases (DES:1658-1664, notes-digest §4i) | `Part.known` and the deleted-hash set (4.4 "Blobs named without being written") | — (documented as not covered) | new `test_a_value_equal_to_a_collected_blob_is_written_again`, `test_gc_keeps_a_blob_a_queued_part_names` |
| lost catalog rows after an OS crash (R8-B2) | restart rebuilds every table's missing `table_versions` rows from Lance; gc spares every file the head names (4.7 "Sync mode", 5.6 step 4) | — (new rule) | new `test_after_a_lost_catalog_transaction_restart_rebuilds_table_versions_of_an_edited_table_and_gc_keeps_its_files` |
| compaction lost a concurrent delete / dropped `_id` coverage (R8-B1) | groups checked at take, rows of new fragments in the id tail, dead index hits ignored (4.2 "Compaction") | — (new rule) | new `test_a_delete_committed_during_a_compaction_read_is_kept`, `test_an_append_repeating_an_id_of_a_compacted_fragment_fails_with_duplicate_id` |
| a restarted node's publishes taken as duplicates (R7-B3) | a changed `Hello.process_start` re-leases the job whole; part seqs belong to a generation (5.6) | — (new rule) | new `test_a_node_process_restart_re_leases_its_job_and_loses_no_row` |
| FRI 34: `check_generation` accepted an unknown job | a job with no entry is fenced (5.6) | `C/server/leases.rs:807` | new `test_a_publish_for_an_unknown_job_is_fenced` |
| files PUT and never published (crash, fence) | `gc::collect` lists each table's `data/` prefix and `blobs/` once per run and deletes files older than `FG_RETENTION` named by no version, no head and no live part (`Publisher::live_files`) | — (new rule) | new `test_gc_removes_files_no_version_names` |
| invariant 10: `_pos` reused after a crash (R4-B1) | positions and generations come from durable counter blocks (4.7) | `S/catalog/db.rs:288-299` (one autocommit `UPDATE`) | new `test_positions_after_a_coordinator_crash_are_never_reused` |
| duplicate `_id` across nodes (R3-B4) | the coordinator checks `Part.ids` against the id tail and `__fg_id_idx` (5.2 step 3) | `S/tables/handle.rs:377-392` | new `test_a_duplicate_id_from_two_nodes_fails_the_job`, `test_an_id_from_another_job_upserts` |

New tests for this plan's ordering and recovery rules (R3-B1, R5-B2, R5-B3, R7-B1 to R7-B4): `test_a_striped_edge_whose_end_arrives_first_loses_no_rows`, `test_a_bounded_edge_across_nodes_is_striped`, `test_a_part_of_a_fenced_generation_is_acked_none_and_redone_by_the_new_lease`, `test_a_coordinator_restart_replans_a_follow_job_from_jobs_json`, `test_a_coordinator_restart_with_one_node_missing_releases_the_job_whole`, `test_a_withdrawal_publish_that_overtakes_its_append_lands_after_it`, `test_two_edit_notices_sent_reversed_reach_the_follower_in_commit_order`, `test_an_op_file_for_a_fragment_made_on_another_node_waits_for_its_append`, `test_blob_only_publishes_leave_fg_publishes_one_integer_per_lease`, `test_a_consumer_moved_by_node_loss_gets_every_uncommitted_row`, `test_job_ref_resolves_each_table_to_the_jobs_last_version_there`, `test_concurrent_hit_only_reruns_share_one_records_commit`, `test_a_streaming_call_rewinds_to_its_last_committed_yield_after_a_re_lease`; for blobs: `test_blob_reads_are_coalesced_and_read_ahead`, `test_a_blob_written_on_another_node_is_located_without_a_scan`; for commits: `test_an_op_file_replaced_in_one_update_reads_the_new_values`, `test_upsert_then_delete_of_one_id_in_one_cycle_leaves_it_deleted`.

### 9.8 Notes on other files

- object_store cites are 0.14.2 (`Cargo.toml:38`, `Cargo.lock:4809`; `PutMultipartOptions` has no `mode`, `object_store-0.14.2/src/lib.rs:2016`); 0.13.2 is DataFusion's copy (`Cargo.toml:40`).
- `docs/features/tables.md:16, :57` change at the swap to "compaction when 8 small fragments" and "fragments up to 2^21 rows (2^22 for tables whose fragment entries pass 200 KB)"; `docs/features/partitions.md` "commit logs" sections and `docs/features/workers.md:279` are rewritten at the swap.
- Correct cites: `E/commit.rs:98-103` (sink write), `N/commit_log.rs:168-185` (budget wait); `C/coordinator.rs:1160-1174` counts coverage entries, and a table with empty coverage sends today's node to the catalog (`table.rs:675-680`), one of the O1 candidates the rewrite removes.
- Memory note `rewrite-process` rule 4 (requests only go down) is applied by 9.6.
- LJ016 today is 42 requests, 6.3 s, 13 steps; LJ014 D 171.0 s; LJ049 D 150.9 s; "< 64 small" is now "< 8 small"; latency-jobs.md:686's 90 connections and req §6f's k = 45 are both replaced by §2.1's k = 60 (10 Gbit/s, 150 ms, 3 MiB usable). k sizes one BDP of socket buffer; the window stays 2 × BDP of bytes in flight across the pipe.
- `next/.cargo/config.toml` holds only `[build] target-dir = "../target"`; it inherits the root config (Cargo merges parent configs), so mold flags are not doubled.
- README "Which file wins" puts this file above the case files; stale content there (`Merge` waves, `cancelling`, 65,536-row fragments, the 256 KB + `reserve` edit limit in UA042 and UD026, 14 KB notices, per-publish blob packs, `next_pos`) is replaced by this file: s4:124, :247, usecases-api:113, usecases-cluster:1222, :1261, usecases-storage:1167, latency-jobs §16-§17, LJ026 W2b.

---

## 10. Changelog

Entries before the 2026-11-25 reviews 3-4 pass cite the section numbers of their time; "§11" there is the decisions section that this pass folded into the body (mapping table at the end).

- 2026-11-25, first version: sections 1-8.
- 2026-11-25, completeness pass, from coverage.md §2-§4, risks-*.md and the owner decisions in README:
  - §2.1 Pipe: per-RTT window, starting window, `PipeOpts.stripe` (k = ⌈rate × rtt / 4 MiB⌉), path connections, throttle halving, `Retry.deadline`, one retry layer (lower layers 0), edge windows per `EdgeKind` with `PipeBudget`, new `Control` and `ActorCall` links, `SqlStream` in bytes, multipart `StorePut`, 16 MiB blocks, socket buffers.
  - §2.2: `Publish.error`; `PartKind` = Append, DataReplacement, Delete, Update (no Merge); `FileRef.files`; coordinator-assigned fragment ids; `FragmentDeletes.fragment: FragmentRef`; `DependsOn::{Call, Cells}`; `PublishAck.budget_full`; `Committed.fragments/rows`; `LeaseSpec` positions per producer, secrets, values; lease ≤ 14 KB with `LeaseMore`; `InputHead` manifest size and index section; `ControlPlane` without `reserve`/`secret`, with `head`/`job_status`; legacy keys and `keys_v2` deleted; `CallPlan.resume` per bucket.
  - §2.3: contract 4 kept (no contract 5); `Head` holds the dataset and row count; tag PUT/delete; `DeleteRows` variants; coordinator `write_edit`; `sync_literal`; `CommitBatch` with Append, Delete, Update, DataReplacement per field set, `Maintenance`; `HeadsHandler` reused instead of `MemoryCommitHandler`; `FRAGMENT_ROWS` 2^21; `drop_index`; coverage changes; `OpCache` deltas with `Some(0)`; `Blobs::{put_file, known, prune}`; `BlockCache::pin`; `CatalogView`; gc and drop return commits for the queue.
  - §2.4: 16 new `PlanError` variants; tombstone counter; `RewindStart` deleted; `LiveLog::committed`.
  - §2.5: `ProjectHost::{edit, lookup, drop, gc(target), sql(params, recipes), stored_recipes}`; `reserve`, `table_version`, `table_uri`, `secret` deleted; `Publisher::{submit_batch, recover(since), live_files}`; `fragment_leases` with previous holders; `RunningCalls`.
  - §2.6: `LeaseEnd` and `discard` kept with reasons; `Kind::ParentEnded`; `Inbox` rules; `repoint`; `call_costs` and `code_version` deleted; `NodePublisher::{flush, last_pending, drop_after}` and spill; `Trigger` = FragmentClosed, Interval, Cancelled, ReaderWaits, Idle, SlowRow.
  - §2.7 and §3.3: edits, `lookup`, `sync_literal` go client → coordinator; `upload_bundle`, `stored_recipes`, `sql` params, `gc` target, `drop` forms, `declare` reply, `actor_open` notify; node `head`, `job_status`; `reserve`, `secret`, `table_version`, `table_uri`, `set_index` deleted; kept items cite their callers.
  - §3.1-§3.2: blobs ≤ 256 KB on edges; path messages ≤ 14 KB; `Hello.protocol`, `Hello.leases`; `LeaseMore`, `Peers`; `Cancel` scope; `Progress.edges_down` and liveness; "+`plans`" typo fixed.
  - §4: fragment size rule; no per-cycle Merge; editable update in place; index deltas during the job and pages at join; cache deletes by key; blob budgets deleted, 16 prefixes; tag files PUT by the coordinator, job refs from `table_versions`; `fg.job`, `fg.calls`, `fg.covered` properties; `table_versions` per commit with `files`; no `cancelling` status; `kept_calls` and every `DROP TABLE` deleted; `jobs.json` append-only.
  - §5: duplicate `_id` check; cursor fill after its wait; inline budget; pacing; transaction order Append, Delete, Update, DataReplacement, Maintenance; deletion-file union; `BlobPack` overlap; loop cycles; hit-only job left as req §6d A (Q16); tag PUT; node loss by liveness, DDP restart, producer ids, `Peers`; node rejoin per fragment set; restart reads only versions after the catalog (no step-back loop); cancel without a status, deadline, fence.
  - §6-§8: feature rows updated; env vars added; `env.rs`, `check.rs`, `batching.rs` marked changed; deletions listed; Q1, Q3, Q5, Q6, Q7 closed, Q10 extended; Q14 (wide-table manifests), Q15 (LJ015 D), Q16 (hit-only `fg.calls`), Q17 (edit request counts), Q18 (final publish after idle) added as open questions with numbers.
  - §9 (new): index of coverage items; edit and O10 decisions; after-idle rules (O9); the §6g misses with numbers; requests that went down and the ones left open.
  - Big-fragment consequences stated: cell files of fragments over 65,536 rows streamed as multipart and published once per fragment; compaction triggered by 64 small fragments; 32× probe work per edit on a big fragment.
  - §1: budgets recounted (§1.4 table).
- 2026-11-25, review pass (review-1.md, review-2.md). New §11 holds every decision; in-place edits remove each contradiction the reviews quote. Read again before finishing: risks-lance.md and risks-fieldgraph.md (second reads, 05:29) and risks-network.md N1-N4 (05:09); what they settled is used below. Each claim was checked against source first.
  - **R1-B1** (0.2 / 20 ms gates): §11.1 shows every gate of redesign.md §4 and s4 §7 at A, B, C and D, warm and after idle, plus a CPU budget per path step at A with what each step must avoid; catalog writes off the path and without fsync. Claim corrected: the A boot allowance is gate × 1.2 = 0.8 × 1.2 → 1.0 ms, not 0.8 ms (review-1 multiplied the 0.6 ms floor). Also folded in: R5 settled (manifest build ≈ 10^5 operations at 541 fragments, one `Update` keys by id).
  - **R1-B2** (recorded misses): LJ040, LJ044, LJ015 D, LJ022, LJ058, case H, LJ005, LJ052 and Q14 all pass with named fixes and numbers (§11.2, §11.3, §9.4): path messages split into `Chunk` frames over 18 path connections; k_open connections for the ramp; coordinator route for cells ≤ 4 MiB; manifest ≤ 219 KB on measured bytes; LJ052's gate re-derived from its 4-RTT floor (800 / 280 → allowed 1,050 / 340) with id pages pinned on the coordinator. O1 designed out from its settled cause (§11.4); S4 stated as a pass on the framework's share.
  - **R1-B3, R2-B2** (questions for the owner): Q13-Q18 decided with numbers (§8, §11.4, §11.5); no "open", "owner may" or "recorded limit" remains in §8, §9 or req §6g.
  - **R1-B4, R2-B8** (risks a read settles): settled by the risks agent's second reads; this file uses R8 (one `Update` per table per cycle: §5.3, §11.7, LJ016 900 / 620), R5 (348 B per entry), R14 (cold lookup 6 rounds: lookup and page metadata cached on the coordinator), R16 (partial manifests safe), R17 (compaction avoids fragments of large index segments; op-file merge by `Update` instead of `Rewrite`), R19 (head from the returned manifest), tag `TagContents`, risks-network N1-N3 and risks-fieldgraph O1, O4, O6.
  - **R1-B5** (contradictions): kernel settings withdrawn (F3, F4, Q15 (b)); commit steps are data ∥ txn ∥ tags, then manifest, tags written with Lance's type; latency-jobs §16-§17, s4 and usecase verdicts marked superseded (§11.12 R2-N7); fragment-size consequences restated (read-ahead counts 65,536-row blocks; LJ056's GET count follows ⌈R / fragment rows⌉); index page sizes both right per index (R14); lease slow-start arithmetic moot (the lease is striped).
  - **R1-B6** (lease ≤ 14 KB unsupported): bound is now 256 KB with a byte budget per field, striped (§11.2, §2.2, §3.1).
  - **R1-B7** (store reconnect): confirmed; `pool_idle_timeout` 24 h on every client and in Lance's storage options, one `Dataset` per prefix kept open (§11.2). Cite corrected in my own draft: reqwest is 0.13.5 (`Cargo.lock:5975`), review-1's `:302` cite is right. Provider-side idle close stays a step 8.7 measurement with a stated fix.
  - **R1-B8** (features): by-row split of small tables, `fg.nodes.leases {lo, hi}`, `fg.calls.partition` and `FG_PARTITIONS` keep their documented meaning: whole-fragment partitions `fragment_class(f) mod P`, row mode below 2 fragments per node, leases are partition ranges with equal fragment counts (§11.3 R; a 65,536-row block layout was considered and dropped because 2^21-row fragments would then span 3-4 node ranges and most cells would be pushed); `del t[col]` immediate; `fg secret rm` reaches running jobs (`SecretRevoked`); followed views emit deletes (`follow.rs`); batching `count × concurrency`; `p.gc` keys; `fg wait` exit codes; CLI §6.5; `p.sql` positional params; `p.drop` rules; worker env (§11.8). Claim corrected: the followed-view behaviour is at `docs/features/sql.md:101-109`, not `:89-98`.
  - **R1-B9** (data loss): one writer per (fragment, op) with routing by fragment and `Cells`/`FragmentEnd` (§11.3 W); a re-lease conflict compares generations, which are global; the duplicate-publish check keeps a committed prefix plus the set above it (§11.7, §4.6, §5.2).
  - **R1-B10** (compile): types moved to fg-protocol and defined (§11.9); `Work` renamed `Unit`/`Uncovered`; `Maintenance::AddColumns`; `error.rs` kinds (fg-core no longer fully reused); `set_index` deleted; carriers for `Chunk`, `SecretRevoked`, `Cells`, `FragmentEnd` in §3.2.
  - **R1-B11** (restart, fencing, readers): records written per commit with `table_versions`; unknown jobs fenced, `Ended` entries; generation blocks fsynced; rejoin tie by generation; one grace value; one version per table per cycle and `cycle_end` waves across tables, with tests (§11.6, §11.7).
  - **R2-B1** (gates missed or open): as R1-B1 and R1-B2.
  - **R2-B3** (hit-only rerun): option (a), `fg.calls` Append, +3 requests forced by invariant 39 (§11.5, req §6c row A). Found while checking it: after a 1B-row job `fg.calls`'s own manifest (≈ 160 KB) would cost +3 CS round trips after idle (C 900 against 600); fixed by appending to the internal `calls/recent` table, merged off the path (§11.5).
  - **R2-B4** (`del t[col]`): §9.1 sentence replaced; `delete_recipe` kept immediate.
  - **R2-B5** (striping cap): "k ≤ 64" deleted; k = ⌈BW × RTT / 3 MiB⌉, 217 at the owner's target; `RLIMIT_NOFILE` raised, no kernel setting.
  - **R2-B6** (crash bound with 2^21 fragments): cache entries publish on their own triggers; big-fragment files rewritten at most once per max(`commit_interval`, 10 × write time) and on `ReaderWaits`; per-block coverage digest; balance by 65,536-row blocks (§11.3).
  - **R2-B7** (known bugs): §11.11 gives one rule per coverage §1.8 bug.
  - Non-blocking: R1-N1 (0.14.2 cites), N2, N3 (gate derivation and rounding), N4 (head re-record), N5, N6, N7, N8 (restart reads), N9 (test transport), N10 (docs), N11 (credential vars), N12 (`set_index`, `declare` reply, `cancelling`, edits are `Update`, clamp, edit `_pos`), N14 (FRI 21, union writer order 5a, `carry_cells`, gc of unpublished files: one rule each in §11.11), N13 (lines: §1.4 prose fixed: Rust `tables/*` is 2,300, `coverage.rs` 300; new per-part table, total 36,634), N15, N16, N17 (§11.12); R2-N1 (one LJ052 route), N2 (coordinator lookups kept as a bounded exception), N3 (no socket buffer setting), N4, N4b (k, `LANCE_UPLOAD_CONCURRENCY` 60, `LANCE_INITIAL_UPLOAD_SIZE` 8 MiB), N5 (`.cargo/config.toml`), N6 (lease fields), N7 (README order already covers it), N8 (Q17 decided: update 4 forced by the API, uncached page counted like probe pages and 0 on the edit path). Rejoin grace and edge grace given separate names.
  - Coordinator's checklist of the final risk files, all folded in: one `Update` per table per cycle and the (2 + m) depth dropped (§5.3, req §6c k_t, §6d F); the cross-table reader rule with a defined wave (§11.7); `pool_idle_timeout` always passed through `object_params`, also for stores without credentials (§11.2); cold `__fg_id_idx` lookup 6 rounds, lookups decoded and page metadata warm on the coordinator, restart rebuilds them from local files, op-cache page lookups on bulk connections beside the lease (§11.2, §11.3); compaction avoids fragments of big index segments (§11.3 F); 348 B per entry, ≈ 194 KB at 541 fragments and ≈ 213 KB worst case under F (§11.3); O1, O2, O4, O6 causes (§11.4); `TagContents` and head from the returned manifest (§11.7); no `SO_RCVBUF`/`SO_SNDBUF`, object_store 0.14.2 (§2.1, §11.2).
  - Requests (§11.10): down for rows in the lease, tags, fragments and restart reads; up only where a named rule forces it (invariant 39, the update API, one writer per cell file, the manifest bound).
- 2026-11-25, reviews 3 and 4 (review-3.md, review-4.md). The file is now one spec: §11 and every later decision are folded into the body sections, each rule stated once, and the superseded text is deleted (one transaction per entry in §2.2, §2.3, §4.2, §5.3; `DataReplacement` sequences; `AddColumns` before the first wave; `reserve_positions`/`next_pos`; `GenBlock`; per-publish blob packs; the catalog on the reply path). Every claim was checked against the cited source before acting; where a claim was wrong, that is said.
  - **R3-B1** (no order across connections): right; today's `Inbox` drops batches after an end and resent rows at or before the last passed (`E/split.rs:68-70`, `:82-87`, `:131-135`). Fixed with one mechanism: every framed pipe is ordered. `Envelope{pipe, key}` on every message, `PipeRecv` releases in key order, `Ack` carries only the released prefix (§2.1, §3.1); the ordered streams are listed (node control, one publish stream per lease, one edge stream per (edge, generation), uplink, SQL, actor, upload). That removes all four failure modes: an end never overtakes its rows, a withdrawal never arrives before its Append (plus an implicit link: a `Base`/`CallAfter` part is never taken before the earlier parts of its lease on that table, 5.2 step 5), `Committed` notices of one table arrive in commit order, and `Cancel`/`Peers` never overtake their `Lease`. The review's `DependsOn::Seq` and `Committed.prev_version` are not needed (no patch stacking). `PipeRecv` needs no spill: held bytes are bounded by the sender's window. Tests in §9.7. Budget +95 (protocol +60, coordinator +15, node +20).
  - **R3-B2** (field ids): right that the plan gave none. Settled by reading the v2 open path: the reader maps columns only through `DataFile.fields` and `column_indices` (lance-13.0.0 `src/dataset/fragment.rs:1457-1465`), so the review's cheapest option holds. Nodes write files without ids, the coordinator fills `fields`/`column_indices` at take with `lance_file::versions::data_file_columns` (lance-file-13.0.0 `src/versions/mod.rs:215`), and a cycle that adds fields is one `Merge` instead of an `Update` (0 extra requests); `AddColumns` before the first wave is gone (no extra boot step). Because the decoder trusts dataset types, the lease carries each output's stored schema (`LeaseSpec.outputs: OutputHead`) and nodes cast to it (§4.2 "Field ids").
  - **R3-B3** (types across commits): right. Defined in §4.2 "Types": detection on the node (`Part.schema` when values need a wider type), unification at take, widening as new field ids + `cast_file` of every committed file of the column in the same `Merge`, stragglers cast per part, `Committed.schema` to readers, index deltas after; struct children added later are a widening and read null before. Requests: +2 per committed file of a widened column, named in §9.6. Tests in §4.2.
  - **R3-B4** (no ids to check): right. `Part.ids` carries (file, `_id`, `_pos`, `_parent`) in file row order; the check, the upsert rule, its cost, the 1B-row throughput line (≈ 44 GB of ids, ≈ 180 MB tail, 45 GB pinned index, self-paced probe cycles) and the restart rebuild are in §5.2 step 3 and §5.6 step 4.
  - **R3-N1, R4-N1** (stale one-transaction-per-entry text): right; deleted. `CommitBatch` → one `Update`, or `Merge` (+ `Update` when it deletes); `commit()` returns one version per transaction; the tag version is head + `transactions()` (§2.3, §5.3). §11.9's "`transactions()` counts `AddColumns`" is gone with `AddColumns` before the first wave; `AddColumns` remains only for declare-time typed columns, alone in its cycle.
  - **R3-N2** (`PublishLink` deadline during a coordinator outage): right. `PublishLink` has no deadline; the spill fills, then writers pause with "publish buffer full" (§2.1 `Retry` rules).
  - **R3-N3, R4-N3** (pacing never applies; final cycle behind an in-flight one): right. Trigger rule in §5.3: a client `wait` is not a trigger; `now` publishes, waiters and the job's last writer of a table are. LJ016 C 900 holds because the earlier op files wait for the last one and ride one cycle (§9.4); the in-flight term the review counts (C 1,050) does not arise. Throughput and speech "done" paths: the same rule applies; req §6d F states the term for a `commit_interval` that fires between (≤ 2 CS round trips, passes).
  - **R3-N4, R4-N2** (k_open per peer or per node): k_open is a per-node total, shared over peers by bandwidth share; one peer alone gets all of it (§2.1). LJ022 and LJ058 are single-peer cases, so their numbers stand.
  - **R3-N5** (LJ016 D): right; 620 was wrong. D 660, or 490 with the rows in the lease, against 1,220 (§9.4, with the derivation).
  - **R3-N6, R4-N10** (`--bandwidth`, `--check` flags): right that neither exists (`apps/fg/src/lib.rs:40-64`). Both dropped instead of added: BW from `/sys/class/net/<if>/speed`, then the measured rate (`PipeBudget`); the pinned-disk need is logged (§4.2 "Indexes"). §6.5 states no flag is added.
  - **R3-N7** (R13): stated in §9.6 that no count relies on Lance merging reads across requests.
  - **R3-N8** (index deltas): right; §4.3 says a delta takes every unindexed fragment (`Some(0)`, `lance-index-13.0.0/src/optimize.rs:78-84`), so deltas grow when the queue lags and the cache rate is not capped at 65,536 per commit.
  - **R4-B1** (`_pos` and counters across a crash): right for all three paths. Positions, generations and tombstones come from durable counter blocks in the catalog: a synced `UPDATE … RETURNING` reserves 2^40 positions per project or 2^20 generations, at open and at ¾ use, off every path; values are handed out only below the durable end, so a crash leaves a gap, never a reuse (§4.7 "Counters"). `tables.next_pos` and `jobs.json` `GenBlock` are deleted. The review's first option (rebuild from `fg.ranges` high-water marks) was not taken: it adds a property and a restart scan for what one synced row gives.
  - **R4-B2** (id check carrier and bound): right on both. `Part.ids` (as R3-B4); the tail is bounded by rows (a `__fg_id_idx` delta after every cycle with ids by value, so ≤ 2 cycles), and `index_ids` states both thresholds (50k to create, then per cycle for id tables, 65,536 for others) (§2.3, §4.2). Its CS requests are in §9.6.
  - **R4-B3** (blob lookup, index upkeep, pack count): right. `blobs.lance` becomes a plain location table (hash, pack, offset, len, written) over plain pack objects under 16 prefixes; `hash_idx` gets deltas like an op cache; one pack per `blobs.lance` cycle; `blobs.lance` compacts by the table rules; `Blobs::locate` answers from the location cache (fed by `Committed.blobs`) or with ≤ 2 reads per batch, looked up ahead (§4.4, §2.3). Lookup term added to req §6c and §6e. Requests go down against today (≈ 3 store steps per batch, `S/blobs.rs:447-483`, `:735-745`).
  - **R4-B4** (binary fields in JSON): right; today's base64 is at `P/graph.rs:710-728`. One control body (`b: LargeBinary`), every binary field a `BodyIdx`; the 256 KB lease budget is recounted in raw bytes (§2.2 "Lease size", §3.1).
  - **R4-B5** (rerun misses 0.2 ms): the arithmetic is right; the claim that the catalog write "must precede the reply, or `FOR VERSION AS OF` and restart replay break" is wrong for restart (replay reads Lance, which is ahead of the catalog by design) and fixed for reads: catalog transactions begin before the reply and COMMIT after it, and catalog reads wait for transactions in flight (§4.7 "Reads after a reply"). No path has a catalog term: rerun 190 ≤ 200 µs, done 790, LJ016 960, speech ≈ 1,000 (§9.5).
  - **R4-B6** (C1-C7 left out): right. §9.7 gives one rule, the current code and the test for C1-C8, W1, W2, backlog 2(b) and the other known bugs; coverage.md:660 now points there.
  - **R4-N4** (manifest bound): right. The bound now counts the inline transaction (post-images of touched fragments) and the properties; records over 16 KB go to a sidecar. ≤ 452 KB → ≤ 4 extra CS round trips; LJ005 C 1,200-1,350 / D 420-590 against 1,650 / 980; LJ052 C 1,050 at the allowance / D 270 against 340 (§4.2, §9.4).
  - **R4-N5** (`calls/recent` missing in §4.1): added as `system/calls_recent.lance` (§4.1, §4.6).
  - **R4-N6** (pinned pages delay boot): right. The coordinator reports ready without waiting; pages refill in the background, and a check that needs a missing page reads it once (+1 CS) (§5.6 step 5). Test mode on a local store opens the store's own index files with no copy or pin.
  - **R4-N7** (provider idle close): not settleable by source (it is the provider's behaviour); it stays a step-8.7 measurement with the stated cost (+2 round trips per store link once after such an idle) (§2.1 "Store connections stay pooled").
  - **R4-N8** (16 blob prefixes): right that Lance resolves data files through `data_file_dir_for_base` (lance-13.0.0 `src/dataset.rs:2258`). Packs are no longer Lance data files, so no base path is needed. LJ025 is added to §9.4 and req §6g: 16 prefixes give 88k GET/s ≥ 41k needed (unverified for R2 and GCS).
  - **R4-N9** (Lance upload buffers): right that fg cannot meter them; each Lance write task reserves 480 MiB from `Budget` up front, at most 2 per process (§2.1).
  - **R4-N11** (cancel durability): right. `Cancelled` lines are fsynced before `cancel` replies (§4.1, §5.7).
  - **R4-N12** (req §6f cite): right; req §6f now says 0.14.2.
  - **R4-N13** (commit-handler wiring): `Committer::commit(batch, writes)` arms `HeadsHandler` with the cycle's inline writes, awaited before the manifest PUT (§2.3).
  - **R4-N14** (pages in test mode and on a cold coordinator): test mode reads the store's index files directly; a cold coordinator reads missing pages on demand and refills in the background (§4.1, §5.6).
  - Budgets recounted (§1.4): +530 lines over the reviews 1-2 version (protocol +110, store +170, coordinator +165, node +85), total 37,190; each part's total checked equal to the sum of its §1.2 rows.
  - Final self-review additions (folded into the body, not overrides):
    - Ordered-stream recovery (§3.1 "Envelope"): pipe ids are random per sender process start, each message carries `from` (lowest unacked key), the receiver sets `next = max(next, from)`, and every ordered stream is acked cumulatively (control, publish, uplink, actor and upload streams at most once per 100 ms). Without this a restarted coordinator would wait for key 1 that a node had already dropped.
    - Edge streams are per (edge, generation), not per peer pair: one key sequence per pair would let a full `Bounded` edge stall a `Stored` edge on the same pair, which can deadlock (`docs/features/execution.md` promises none). The pair's connections and budget stay shared.
    - Test-mode job end (§5.5 step 7): `Runtime` drop and the atexit hook drain catalog transactions in flight; `fail_orphans` reads the job's output tags before failing a job, so a process killed after `wait` returned does not turn a finished job into a failed one.
    - The edit-notice rule (notice at commit start; on a failed commit a corrected notice and the dependent parts voided with a rewind) is now stated once, in §5.3 step 6.
    - `blobs.lance` parts: `Part.pack` tells the two `inline` shapes apart (§4.4). The fragment count is re-derived for back-to-back cycles (§4.4 "Fragment count").
    - §9.6 names the `Committed.blobs` fan-out and the stream acks (messages, not store requests).
    - `_pos` from one counter per project (R4-B1): tests in `tests/` assert row order (`ORDER BY _pos`) and never exact `_pos` values (grep of `tests/*.py`); `__init__.pyi:418` and `docs/features/tables.md:21-36` define `_pos` as order only, so gaps and project-wide numbering are API-neutral. Two slips of the earlier pass corrected there: core is 1,116 (not 1,120) and the reviews 1-2 coordinator was 3,830 (not 3,800).
  - Other files: redesign-requests.md (§6c rows for ids, widening, the `Merge` cycle, blob lookup and packs; §6d F's in-flight term; §6f cite and ordered streams; §6g LJ016 D and LJ025; §11 cites renumbered), coverage.md (C1-C7 now covered by §9.7; the blob lookup gap closed by §4.4; §11 cites renumbered) and risks-*.md (§11 cites renumbered).
- 2026-11-25, reviews 5 and 6 (`plan/review-5.md`, `plan/review-6.md`). Each claim was checked against the cited code; where a mechanism could be removed instead of specified, it was removed.
  - **R5-B1 / R6-B1 (widening refused by Lance): agreed.** `merge_schema_valid` refuses a new id on an existing path unless every fragment has a file for it (lance validate.rs:330-353), and `retain_relevant_indices` drops an index whose field ids left the schema (index_maintenance.rs:517-534). Two designs were counted: never changing field ids (casts at read on every scan, a reader-side type map in every query path: more code on every read) or following Lance's rule. Chosen: `Maintenance::Widen` (§2.3, §4.2 "Types" rule 2), a cycle of its own before the one that needs it, one file per fragment (cast GET + PUT where the column exists, an all-null PUT where it does not), `preserves_nullability` false, then a full `CreateIndex` of the column when it had an index (rule 4). 1B rows, 477 fragments: 954 + 2 requests, 3 CS steps, about 10 s for an Int32 → Int64 column; 579 when the column is on 100 fragments. It is rare (a type change), so the cheaper always-on design is the one with no read-side map. Partly wrong in the reviews: a struct's new child is not a widening. A struct's logical type is "struct" whatever its children (lance-core datatypes.rs:353, :372), a new id on a new path has no check (validate.rs:257-357), and missing ids read as null through `NullReader` (fragment.rs:1603-1615): 0 extra requests, no re-id. Tests `test_widening_a_column_computed_on_only_some_fragments_commits_and_reads`, `test_a_widened_column_gets_its_index_rebuilt`.
  - **R5-B2 / R6-B2 (edit notice at commit start under-specified): agreed; removed, not specified.** Every `Committed` goes after its commit (§5.3 step 6). Gone with it: `DependsOn::Version`, the rewind notice, an aborted `Committed`, and the publish.rs correction code. LJ044 (a one-row edit) is C 825 / D 305 against 1,350 / 500: pass. The 256 KB variant is 1,425 / 385, not the gate case. Voiding at re-lease is `PublishAck.versions: Vec<Option<u64>>` (None: dropped; the node redoes the part through `NodePublisher::dropped`) plus `Peers.moved: Vec<MovedProducer>` for readers, whose `Inbox` resets that producer's position (§2.2, §5.6). 0 extra requests.
  - **R5-B3 (restart cannot re-plan): agreed.** `JobEntry{project, job, submit_order, generation, request, inputs}` is one unsynced `jobs.json` line at submit; the plan is rebuilt from the stored `RunRequest` and input versions (§4.1). Today `JobEntry` holds the whole `JobPlan` in memory only (server.rs:126-150). Leased `_pos` ranges come back from the nodes' `Hello.leases: Vec<LeaseReport>`; when any running job has a lease no node reports, that job is re-leased whole from its committed coverage (§5.6 restart steps 2, 3, 7, 8). `follow=True` jobs follow the same rule: their request names the source tables, and the head they last met is in the catalog. `request_hash` removed (the request itself is stored).
  - **R5-B4 (two-transaction cycle not atomic): agreed; made one version.** Lance's `Merge` keeps every fragment and its `physical_rows` (validate.rs:204-252), and deletion-file changes alone are not rewrites (:177-183); the build takes fragments as given (manifest_build.rs:1183-1221). So a cycle that adds fields is one `Merge` carrying its deletes and new fragments, `preserves_nullability` true (§2.3). `Committer::transactions`, the second transaction and its restart rule are deleted. Test `test_a_cycle_that_adds_a_column_and_deletes_rows_is_one_version`. The review's claim that "Merge must not change deletion files" was wrong for Lance 13.
  - **R5-B5 (Ack rule unimplementable): agreed on the contradiction.** A framed pipe frees its window on the stream `Ack`, never on `Published` (§2.1 `Window`). No done path waits for an ack. Control streams get `Bytes{floor: CONTROL_FLOOR (16 MiB), cap: MAX}` (§2.1), so the "ack at once when the window would block" clause is gone (§3.1). The review's proposed `env.blocked` flag is not needed: with the floor, the receiver never has to ack early, and reading never pauses.
  - **R5-N1 / R6-B4 (Bounded edges not striped): agreed.** Every cross-node `EdgePush` is on bulk connections and striped (§2.1 links table). `PipeRecv` already restores order. Bounded vs Stored stays only in the window floor (runtime.rs:719-727).
  - **R5-N2 / R6 counter arithmetic: agreed.** ¾ × 2^40 / 10^9 per hour ≈ 825 h ≈ 34 days, not 94 years (§4.7 rule 2). The rule stands: the block is refilled long before it runs out.
  - **R5-N3 (tag timing stated twice): agreed.** One rule: each output tag is PUT beside the manifest of the table's last cycle and names head + 1 (§4.5, §5.5 step 4).
  - **R5-N4 (`preserves_nullability`): agreed.** True for an add-fields `Merge`, false for `Widen` (§2.3).
  - **R5-N5 (`fields_modified` is one list per `Update`): agreed.** It applies to every updated fragment, so a cycle lists the union of its op field sets; indexes over those fields lose coverage of all updated fragments and the next delta takes them (§2.3 caveat). No extra request.
  - **R5-N6 (risks-lance R3 item 7 cite): conclusion right, reason corrected** in risks-lance: `build_config_for_attempt` (lance io/commit.rs:1440-1470) reads lineage for any `Update` whose new fragments lack writer-placed lineage, and `load_spilled_row_lineage` (rowids.rs:142-160) does no I/O when nothing is spilled. §8 Q6's count stands.
  - **R5-N7 (A verdicts rest on unmeasured CPU budgets): agreed, stated as the open risk.** Budgets re-summed (first row 500, done 790, rerun 160, hop 40 µs), each verdict says "pass if the budgets hold", and step 8.7 measures each step (§9.5 "Sums").
  - **R5-N8 (blob C's cycle on the speech path): agreed.** Trigger (d): a `blobs.lance` part starts its cycle on arrival (§5.3), so the speech row stands.
  - **R5-N9 (two coordinator routes need owner sign-off): agreed; both removed.** No cell route through the coordinator (only parts under 256 KiB inline, as redesign.md and the README allow; §3.1). LJ015 passes by carrying the edit-written input rows in the lease: C 1,350 / D 1,190 against 1,800 / 1,240. No coordinator `_id` lookup: `ProjectHost::lookup`, the Backend and client `lookup` and the §3.3 row are deleted. The data node prefetches each data file's 64 KiB tail (`read_tail`, lance-file reader.rs:691-696; about 150 MB once at 1B rows), so LJ055 cold is page + data: C 450 / D 490 against 600 (§9.3 rule 3).
  - **R5-N10 (view `_id` uniqueness): agreed.** `check_unique` (view.rs:2010-2030) and `may_repeat_ids` (:2004-2007) are kept: ended jobs check against the live log and leased versions, follow views once per pass (§9.7 row), with new tests.
  - **R6-B3 (A verdicts not shown): agreed.** The A bench store is a local tmpfs `file://` store plus 0.2 ms per store step from the trace, with its own time t_s ≈ 30 µs per request (local.rs:300-440); moto behind netem stays for B, C and D (§9.5 "Bench store per topology"; `cluster_sim --store local`, §6.6). The rerun was the one case without margin: invariant 39 needs its records in Lance, and an `Append` with rows is 3 steps. It is now a property-only `Maintenance::Records` on `calls_recent` (an `Append` of no fragments, which Lance commits: io/commit.rs:3046-3086), so txn ∥ manifest ∥ tags is 1 step, 2 RTT: A 0.59 ms (26% margin), C 300, D 170. The pending records ride `Committed.rows` and `InputHead.rows` until they become a fragment every 32 versions or 128 KB, so readers see them (§4.6). A margins 6-30% (§9.5 table).
  - **R6-B5 (wave rule contradiction): agreed.** One rule (§5.4): a dependent part's data file is PUT at receipt unless it carries `_cursor` (whose value is the version that met the dependency); its manifest ∥ txn waits for the dependency's manifest. req §6d H, J, L updated.
  - **R6 stale counts in redesign-requests.md: agreed.** Fixed §4 rows 2 and 4, the speech N8/N9 split, §6b CPU, §6c k_t, widening, schema additions, rerun, sidecar, §6d A, C, F (13-step derivation removed), G, H, J, L, P, §3 P2, P7, O9, O10 and "Commit", §6g rows.
  - **R6 `LANCE_USE_VERSION_HINT=0` in test mode: agreed.** Lance reads it once through a `OnceLock` (lance-table io/commit.rs:327-336), so the `_native` init sets it before any Lance call (§6.7; risks-lance R2).
  - **R6 LJ057 at D cold: decided.** The data node maps (job, table) → version from the `Committed` notices it got; a miss asks `head`, whose reply carries that version's manifest entries, so no manifest GET follows. Map hit C 450 / D 490; miss C 600 / D 490; allowed 600: pass (§9.4).
  - **R6 `Committed.blobs` fan-out: removed.** Locations come from the producer's `loc` and the peer that wrote the pack (§4.4); `Committed.blobs` is deleted, so there is no fan-out to bound.
  - **R6 16 blob prefixes: agreed.** Marked unverified for S3 too (S3 splits partitions by load, not at `/`) (§4.4; req §6g LJ025).
  - **Other changes from this pass.** The txn file goes beside the manifest through `BlockWrap`, as today's `Cached::put_opts` already does (crates/store/src/disk.rs:729-745; readers take the inline copy, lance dataset.rs:1294): every commit is data, then manifest ∥ txn, and one with no data file is 1 step (the same 2 steps as data ∥ txn, then manifest, where data exists; −1 step for commits without a data file, such as the rerun's records; no new mechanism). `Hello.rtt` removed (unused). Budgets recounted (§1.4): +105 lines (protocol +20, store −20, coordinator +70, node +45, apps −10), total 37,295; each crate's total equals the sum of its §1.2 rows.
  - Other files: redesign-requests.md (above, plus its changelog), risks-lance.md (R2 version hint, R3 item 7, the "R8 settled" plan change), coverage.md (§2.6 "§5.4" gap, a consistency note), latency-jobs.md (one supersession paragraph after §0 naming the changed mechanisms and the LJ015, LJ044, LJ055, LJ057 and rerun verdicts). Not editable under this task (this file wins): usecases-streaming.md US084's rewind notice, usecases-storage.md UD006's re-id.
  - **Requests that went up, and the rule that forces each.** (1) `Widen` PUTs an all-null file on every fragment that lacks the column: forced by Lance's rule that a new field id on an existing path is materialized in every fragment (validate.rs:330-353); it runs only on a type change, before the cycle, so no gate case includes it. (2) The data-file tail prefetch, one 64 KiB GET per data file a SQL node serves: forced by removing the coordinator lookup route (R5-N9: it needed owner sign-off); it runs off the path, once per file, and LJ055 still passes (C 450 / D 490 ≤ 600). (3) The hit-only rerun's `Records` commit, +2 on the job (down from the previous pass's +3, but above the 0 of a rerun with no records; plus 3 per 32 jobs off the path): forced by invariant 39 (records in Lance before the job reports its end); the rerun still passes at 300 / 170 (≤ 600 / 280) and A 0.59 ms (≤ 0.8). Every other count in this pass is equal or lower.
  - **Checked after the advisor pass.** The `Records` manifest stays one TCP window: each transaction carries only its own job's records (pending set in memory), ≤ 12 KB of fragments plus ≈ 100 B per op, so ≤ 25 ops is 1 RTT after idle (§4.6). LJ015's 200 KB of rows fit its lease (≈ 6 KB of other fields), with the cost stated for rows that do not fit (§8 Q15).
- 2026-11-25, reviews 7 and 8 (`plan/review-7.md`, `plan/review-8.md`). Four rounds found 19, 10, 8 and 9 blocking issues, mostly in one area: order across nodes and tables, ids of new fragments, publish bookkeeping, recovery, compaction against the queue and the `_id` index. Following "no patch stacking", each mechanism the 9 issues touch was replaced by a simpler one first, then the remaining items were fixed. Every claim below was checked in the cited source; nothing was run.
  - **Mechanisms and the simpler design chosen** (each now stated once; the superseded text is deleted):
    - **S1. Waves and `cycle_end` → per-table versions (R7-B1).** Removed: the wave, `cycle_end`, "heads move only to `cycle_end` versions", the restart roll-forward of interrupted waves, `test_readers_never_see_a_jobs_outputs_from_two_different_waves`. Every version is final when it commits; cross-table order comes only from `DependsOn` (FRI 6, 17, 47; notes-digest §1c rule 4 "Durability is ordered, readers are not"); job refs resolve per table (§5.4 "Job refs", FRI 3, FRI 37). Gates: readers wait only for their own table, so LJ044 (C 825 / D 305), LJ045 and LJ063 keep their numbers; R7-B1's "reader waits up to `commit_interval` for a sibling" cannot happen.
    - **S2. Fragment ids → `FragmentRef::Job{generation, n}` named by the producer (R7-B2).** Removed: `FragmentRef::{New, Base(path)}`, the per-job path → id map, the same-lease link of §5.2 step 5, and "A fragment's owner". The producer numbers its fragments per (generation, table) and puts (g, n) in the base file name, so the coordinator derives (g, n) → Lance id from the head it holds (no new state, rebuilt by construction after a restart). `RowKind::Cells`/`FragmentEnd`, `route`, `FragmentDeletes`, `DependsOn::Cells` and `CellWriters` all take a `FragmentRef`; one "Who writes" rule covers new and old fragments (§4.2 W), with no push-back hop, so LJ029, S2 and S3 keep their step counts. A part naming an Append of another lease waits for its take (§5.2 step 5). Considered and rejected: Lance ids chosen by producers from a durable per-table counter block. Lance fragment ids are a u32 high-water mark (`max_fragment_id: Option<u32>`, lance-table-13.0.0 `format/manifest.rs:78`, `:421-449`), and Lance itself gives max + 1 to an outside writer's or a test-mode fragment with id 0 (`manifest_build.rs:125-138`), which could take an id inside a block handed to a lease; avoiding that needs a counter row per table and its reservation on the path of a new table's first lease. (g, n) needs neither.
    - **S3. Publish bookkeeping → one committed seq per (lease, table), FIFO (R7-B4).** Removed: `Publish.seq`, "prefix + seqs above" in `fg.publishes`, §5.1 and `Recovered.seqs`. `Part.seq` counts per (job, generation, table); parts of one (generation, table) are taken in seq order, so committed is always a prefix; a blob-only publish touches no other table. `fg.publishes` is ≤ 4 KB at 100 nodes (was "≤ 12 KB", which R7-B4 showed false). Cost: an independent part may wait behind an earlier dependent part of its lease and table for one dependency step; no gate case has that order (§5.2 step 2).
    - **S4. Recovery → one path, a whole re-lease (R7-B3).** Removed: `Peers.moved`, `MovedProducer`, the `Inbox` rewind, voiding of dependent parts at node loss, `NodePublisher::dropped`, the redo-on-None rule, adoption after a node process restart, and the need for a durable publish seq. Node loss, a node process restart (new `Hello.process_start`), an edge cut, and a coordinator restart with a lease unreported all fence every generation of the job and re-lease it from committed state (§5.6). Edge streams are per generation, so a moved consumer reads its producers' new streams from the start of what is uncommitted: the `MovedConsumer` case cannot arise. Cost: ≤ `commit_interval` of work per node, once per event; FRI 46 holds because op-cache entries are published on `Interval`/`SlowRow`; `resume=` calls rewind to their last committed yield (UC011). Requests: 0 extra.
    - **S5. Compaction → groups ride the next `Update` cycle (R8-B1).** Removed: `Maintenance::Rewrite`, compaction's own commit (txn + manifest per group), "R17 settled: a `Rewrite` remaps every touched segment whole". The rewrite I/O runs outside the slot; groups carry what they read and are checked at take (Lance replaces fragments by id without a check, `index_maintenance.rs:732-777`); old ids go to the `Update`'s `removed_fragment_ids` (`manifest_build.rs:798-830`). No edit or part waits behind compaction: LJ012 C 450 / D 190, LJ051 and LJ052 unchanged (R8-B1's in-slot alternative, 1,050 against 750, is avoided). New fragments' rows enter the id tail and a delta follows; dead index hits are ignored (effective coverage, `index_maintenance.rs:517-557`); tier merges drop dead entries (lance-13.0.0 `index/append.rs:125-240`, which answers R8-B1's open question).
    - **S6. Id check → a membership filter per `__fg_id_idx` segment (R7-B5, R8-N10).** A blocked Bloom filter (10 bits per id, ≈ 1% false positives) built with each delta and merged segment, PUT beside it, held in coordinator memory (§2.3 `IdFilter`, §4.2 "Throughput of the id check"). LJ020's 1B random ids: 1.1k page reads/s (25 MB/s) instead of ≈ 1.7 GB/s; the disk input is stated (≥ 20k random 22.5 KB reads/s, logged at start); the named bounds are the disk's random-read rate for upsert-heavy sources and the coordinator's `Part.ids` ingress (≈ 2.8M ids/s on 1 Gbit) for new ids. Considered: spreading the check over nodes by `_id` hash: it adds a verdict round, per-node index pages and NS requests per page (≈ 75k GETs/s at LJ020), against the "requests only go down" rule. lance-index's own `bloomfilter.rs` was read and not used: it is zoned per fragment (`scalar/bloomfilter.rs:48-66`), so a membership test would scan every zone.
    - **S7. Old manifests → a pinned copy on the coordinator's disk (R7-B6).** The coordinator keeps a copy of each manifest a job ref can name, written from the buffer it PUT (0 requests; ≈ 207 KB per job for a 1B-row table, under 1% of that table's pinned id pages). Removed: the HEAD, Lance's two-step tail read and every store read on the job-ref route, and the node's own manifest GET (which pays NS slow start after idle). `table_versions.manifest_size` is kept for the one store read left, on a new, empty disk (one GET of known size). LJ057 C 450 / D 470 at any manifest size and after idle, against 600 / 600 (§9.4).
    - **S8. Catalog loss → Lance is the only truth (R8-B2).** Restart rebuilds lost `table_versions`/`calls`/`covered` rows for every table, not only tables of running jobs (2 CS steps before ready, 1 LIST per table); gc spares every file the head names (0 requests); `jobs.json` compaction keeps a job's lines until its final status is in the catalog. The §6.6, §2.5 and §5.6 descriptions now state one rule. No fsync is added: the rebuild makes the lost rows recoverable, so no write's loss breaks gc or `FOR VERSION AS OF`.
    - **S9. `LeaseMore` → deleted (R8-B3.1).** A lease is always one message; over 256 KiB it goes on bulk chunks (½ + ½ RTT for 1 MiB at C after idle); no gate lease passes 256 KiB (LJ015 ≈ 206 KB).
    - **S10. Large edits → client `Upload` stream to the coordinator (R8-B3.2).** One route: the coordinator streams the rows into a multipart data file while checking ids; ⌈S / 16 MiB⌉ + 3 store requests (§3.1 "Edits", §9.2). No data node, no extra object.
    - **S11. Transaction file → not written (R7-N4).** Lance's switch is test-only (lance-13.0.0 `dataset.rs:4151-4155`), so `BlockWrap` answers the inline-sized `_transactions/*.txn` PUT and its cleanup delete with Ok and sends nothing. Every reader, the conflict path included, takes the inline copy first (`dataset.rs:1293-1310`; `io/commit.rs:281`, `:334-356`); the other non-test uses only list or clean the name (`dataset/files.rs:92`, `dataset/cleanup.rs:672`). Recount: −1 request per commit of every table; speech 88 → 66; edits 3/3/4 → 2/2/3; hit-only rerun +2 → +1 on the path; widen 956 → 955; LJ016 and every "manifest ∥ txn" step now one request.
  - **R7-B1** (waves undefined): agreed; S1.
  - **R7-B2** (no cross-node fragment identity): agreed; S2.
  - **R7-B3** (moved consumer, restarted node seq): agreed; S4. Both proposed fixes (a `MovedConsumer` message, or durable seqs) are avoided rather than added.
  - **R7-B4** (prefix stalls on blob-only publishes): agreed; S3, the reviewer's first fix in its simplest form.
  - **R7-B5** (one disk caps the id check): agreed; S6.
  - **R7-B6** (LJ057 two-step manifest read, no size): agreed; S7.
  - **R7-N1** (node HEAD before open): agreed; nodes install `HeadsHandler` and call `know_size` (`S/session.rs:96`, answered by `named`, `:178`) before every open (§2.2 `InputHead`, §2.3 `Tables::open`).
  - **R7-N2** (`InputHead.manifest` format, index section, `Committed.fragments`): agreed; a filtered `pb::Manifest`, the index-section bytes seeded into the block cache as the file's tail range, and `pb::ManifestDelta` applied by id (§2.2).
  - **R7-N3** (hit-only reruns serialize): agreed; one `Records` commit carries every waiting job's records and may share a cycle with `fg.calls` parts (§4.6, §5.5 step 5); a rerun waits ≤ 1 CS (C 450 / D 190 worst, against 600 / 280).
  - **R7-N4** (skip the txn PUT): agreed; S11.
  - **R7-N5** (publish past `CONTROL_FLOOR`): agreed; a publish body is ≤ 4 MiB, larger `Part.ids` go as a node-PUT file (§3.1).
  - **R7-N6** (LJ057 D terms): agreed; the terms are NC 150 and NS 170; with S7 the route has no CS read: 75 + 150 + 170 + 75 = 470 (§9.4).
  - **R7-N7** (stale 65,536-row figures in redesign-requests): agreed; recomputed there for 2^21-row fragments (req §4 row 5, §6c "Throughput", §6e row 1, the k divisor), and req §6c counts now carry no txn PUT.
  - **R7-N8** (A verdicts conditional on CPU): agreed; it stays the named open risk of §9.5, and R8-N3's entry-point rule turns two budgets into code rules.
  - **R7-N9** (LJ052 C no margin): agreed; re-derived term by term after N10 (§9.4): still 1,050 at the allowance, with no uncounted round trip, and the one condition (pinned files on the coordinator's disk) stated.
  - **R7-N10** (MSS 1,448): agreed; this host has `tcp_timestamps` = 1 (`/proc/sys/net/ipv4/tcp_timestamps`), so MSS 1,448, restart window 14,480 B, chunk payload 14,336 B, m = 19, path messages ≤ 256 KiB in one unit; k_open 810 / 2,936; the manifest bound 31 × 14,480 = 448,880 B (§2.1, §3.1, §9.3). No verdict changes.
  - **R8-B1** (compaction and the id index, rewrite concurrency): agreed on both halves; S5.
  - **R8-B2** (lost catalog rows, gc, job refs): agreed; S8.
  - **R8-B3** (`LeaseMore` untyped; edits over 16 MiB): agreed; S9, S10.
  - **R8-N1** (`Committed` fan-out): agreed; full notices only to nodes that open the version, header only to the job's other nodes; egress bound stated (§2.2).
  - **R8-N2** (FRI 32 retry): agreed with a simpler rule than proposed: a same-job, same-`_pos` row is a no-op whatever its values (the first committed value of a retry stands, as `carry_cells` keeps today, `S/tables/handle/cells.rs:405-409`), so no value comparison is needed (§4.2 "Ids and upserts").
  - **R8-N3** (first-row entry points): agreed; `FileFragment::open` and `FragmentReader::{read_range, read_ranges, take}` only, never `Scanner` or a `SessionContext` (§9.5).
  - **R8-N4** (R13 unread): not read, on purpose: every count is an upper bound whatever the scheduler merges (§9.6, last paragraph). Recorded as the reason.
  - **R8-N5** (edge ack at end): agreed; the receiver acks on the end message (§2.1 `EdgePush`, §2.6 `Inbox`).
  - **R8-N6** (struct child order): agreed; ids by path in the file's child order (§4.2 "Field ids").
  - **R8-N7** (op-file rewrite amplification, stale req counts): agreed that it was uncounted; now one write rule for every fragment size (the separate ≤ 65,536-row rule is gone), counted as ≤ ⌈D_f / T⌉ + 1 PUTs per (fragment, op) at ≤ 10% of store time, 1 in every gate case (§4.2, §9.6). A bytes-bounded rule (write at +1/8 new cells) was rejected: it would delay a slow op's cells by hours against the documented `commit_interval` flush (docs/features/execution.md:115). req counts recomputed (R7-N7).
  - **R8-N8** (`floor` > `cap`): agreed; the cap wins (§2.1 `Window`).
  - **R8-N9** (zone maps): agreed; every other scalar column has a zone map, as the stub and today's code say (§4.2 "Indexes").
  - **R8-N10** (18% probe headroom): agreed; S6 gives 18× headroom on the stated disk input.
  - **Invariant pass** (`invariants.md`, `plan/notes-digest.md` §1d FRI 1-53 and §4 bugs, read in full for this pass; gaps found and fixed):
    - DES:1658-1664 (notes-digest §4i), the documented gc race in which a commit names a blob gc erases: it had no rule here and blocks a release (memory note `no-release-with-known-bugs`). Fixed by `Part.known` and the deleted-hash set (§4.4).
    - FRI 11 (`_pos` gaps only where design §3.3 allows): the sources of gaps are now listed (4.7 "Counters" rule 3).
    - FRI 32 (R8-N2) and FRI 46 (whole re-lease): stated with their costs (§4.2, §5.6).
    - FRI 3 and FRI 37 under per-table job refs: one rule and two tests (§5.4).
    - FRI 2 and 33 under compaction: the take check (§4.2).
    - The other FRI rows and the backlog C1-C8, W1-W2 were checked against the changed sections and keep their rules (§9.7).
  - **Requests.** Down: every commit −1 (no txn file); compaction commits 0; the id check's page reads ≈ −99% for new ids; the job-ref route has no store read (was HEAD + 2 GETs at worst). Up, each named in §9.6 with its rule: 1 `IdFilter` PUT per delta, and GETs at a start on an empty disk (the disk bound); 1 LIST per table at restart (R8-B2); `Part.ids` files over 4 MiB (R7-N5); the known-blob retry (DES:1658). Every gate of §9.4 and §9.5 keeps its verdict: none of the "up" items is on a gate path, and the gate paths each lose the txn request.
  - **Lines.** −25 (§1.4): protocol −20, store +75, coordinator −65, node −15.
  - **After the advisor pass.** (1) Compaction never takes a fragment made by a job that is not final, so every `FragmentRef::Job` stays resolvable from base-file names (§4.2 "Which fragments"). (2) LJ052's condition is the case's own (page lookup on the coordinator's disk, latency-jobs.md:1453-1454); a new, empty disk is outside it. (3) LJ057: the split ranged read was dropped, since new dials after a long idle (risks-network.md:139-153) could cost +2 CS; the coordinator answers from a pinned manifest copy instead (S7). (4) The deleted-hash set after a coordinator restart: a probe of `Part.known` against the `blobs.lance` head for `FG_RETENTION` / 2 (§4.4 rule 6). (5) The op-file write rule keeps its time bound (R8-N7). (6) Lance inlines transactions up to 20 MiB (`io/commit.rs:403`), far above fg's, so the txn PUT is never needed.
  - Other files: `redesign-requests.md` (stale fragment figures, txn PUT removal, speech 66, edit counts, the LJ057 row, MSS), `plan/coverage.md` (the `Peers.moved` and `Base(path)` mentions), `plan/risks-lance.md` (R17's compaction mechanism, the txn file), each with a line in its own changelog where it has one.
- 2026-11-25, reviews 9 and 10 (`plan/review-9.md`, `plan/review-10.md`). Every claim was checked in the cited source; nothing was run. Following "no patch stacking", the two mechanisms already patched in earlier rounds that the blocking items touch (fragment ids and their refs, compaction) were simplified first: committed rows are named by key, never by fragment id or offset, so a compaction can take any covered fragment, and one rule closes base files.
  - **R10-B1 (base files, compaction of running jobs): right.** Decided: a producer closes its base file at the clamp, at T = max(`commit_interval`, 10 × last write) while it holds unpublished rows, at `ReaderWaits`/`Idle`/`Cancelled` and at lease end (§4.2 "Base files", `NodePublisher::new_fragment`). The clause "open while the job that made it is not final" is deleted (§4.2 "Which fragments"); its reason (every `Job` ref resolvable from base-file names) is met another way: op files and `DependsOn::Cells` name a fragment only while it is uncovered, hence open; withdrawals and 1→N replacements are `DeleteRows::Pos`, resolved at take by `_pos` (§2.3); upsert deletes are looked up at take (§5.2 step 3); a ref to a committed n whose base file left the head means "rewritten after every running op covered it" (§5.2 step 5, `fg.publishes` now carries the committed n as ranges, since two producer stages of one lease may close base files of one table out of n order, §4.6). The reviewer's two fixes were weighed: a (g, n) → id forwarding map fixes names but not offsets (a rewrite moves rows), and after a restart with an adopted lease (K-ADOPT) it would have to be durable, while base-file names are lost by rewrites; coordinator-named cache fragments would be a second naming path. Rule 1 now grows small fragments by classes of 8 within runs adjacent in `_pos` order (R10-N4), with an end-of-run merge (d). Bound recomputed (§4.2 "Manifest bound"): at rest 443 KB ≤ 448,880 B (≤ 4 extra, unchanged for LJ005 and LJ052; LJ044's small tables stay under 14,480 B); LJ020's caches ≈ 119 KB (was 91,500 fragments, 32-39 MB); a table that ≈ 100 producers append to in `_pos` order, including a 24 h `follow=True` job, ≈ 1.26 MB (+6) only while they run, on no gate path; the count depends on live rows and producers, not on run length. Requests up, forced by FRI 46 and execution.md:115: ≤ ⌈D / T⌉ + 1 base-file PUTs per (producer, table) and ≈ 3 rewrites per row (≈ 471k coordinator GETs and PUTs over LJ020, ≈ 51/s, off the path); the id tail of given-id tables grows to ≈ 0.5 GB at LJ020's shape (§4.2 rule 1). Tests: `test_compaction_skips_fragments_a_running_op_has_not_covered` (replaces `test_compaction_skips_fragments_a_running_job_made`), `test_a_running_jobs_covered_fragments_are_compacted_and_a_later_withdrawal_still_lands`.
  - **R10-B2 (1→N children): right.** `DeleteRows::Pos{lo: P, hi: P⁺}` (a child's `_pos` is P ++ [index]) rides the part with a call's first new children, which becomes an `Update`, or a `Delete` with a childless call's end (§4.2 "1→N children"). It is sent only on refresh, re-run fragments (`LeaseSpec.replace_children`), re-leases (`LeaseSpec.rerun`) and in-generation retries; resolved over head fragments whose `_pos` bounds overlap (bounds in coordinator memory, §5.1) plus earlier parts of the cycle, never the part's own rows; rows it deletes are not `_id` hits. Holding children until the call ends was rejected: it breaks streaming visibility of children (docs/design.md "Order"). Requests: 0 on a first run and with no overlap, else +1 CS on that cycle; UC010 A +0.2, B +20, C +150, D +20 ms. The same variant replaces `CallAfter` for `drop_after`, so one coordinator resolver serves both (US014, US015). Tests: UC010's, `test_a_refreshed_1_to_n_op_yielding_fewer_children_keeps_only_the_new_ones`, `test_a_re_lease_after_a_partial_commit_of_children_leaves_no_duplicate`.
  - **R10-B3 (`FG_HANDOFF_MS`): right, and wider than stated.** Besides the stall rule, partitions.md's chunk queue gave a slow node a small share, which `tests/test_partitions.py:270` asserts (each row once, no lease `moved`, < 20 s); one range per node broke it. Decided (§5.8): rebalance (`Shrink`/`Shrunk`, unbegun units move to an idle node under a new lease, nothing fenced, 1.5 CN round trips, 0 store requests), and the hand-off of a stalled lease (no committed part and no rise of `Progress.done + failed` for `FG_HANDOFF_MS` × 2^min(h, 16) on the paused-while-down lease clock while a node is idle and no rebalance serves it) by the whole re-lease with the range on the idle node, `moved` in the catalog, doubling per range; §5.6 event row added. Fencing scope is wider than partitions.md (every generation of the job; others redo ≤ `commit_interval`); a single-lease fence was rejected because §5.2 step 5 relies on the whole-job fence and consumers would need the removed inbox rewind. Tests kept by name (`:270`, `:303`, `:967`, `:1451`) plus two new.
  - **R9-B1: right.** Blobs up to the 1 MiB push batch limit ride `Push{Blobs}` (§3.1, §2.1 `EdgePush`); LJ029 C U + 750, D U + 490, hop 75.
  - **R9-B2: right.** LJ040 after idle priced with CS terms: C 1,500-1,800, D 460-500 (§8 Q18). D passes 560. At C no mechanism within the rules removes the slow start of one 256 KiB object and of the manifest; the review's fixes were checked and fail (a node PUT pays it on NS; ≤ 14,480 B slices make 1,800 fragments, +5). A first draft re-derived the C gate from the after-idle path; that was withdrawn, since gates come from floors, not from this plan's path (§9.5), and slicing was rejected on cost, not as impossible. Recorded as a miss after idle at A, B and C by 1.43-1.71× (A 2.0-2.4 ms, B 200-240, C 1,500-1,800 against 1.4 / 140 / 1,050), a limit with no fix inside the rules (slicing still gives 9 round trips, C 1,350); warm and D pass. S2 and S3 after idle recomputed in Q18.
  - **R9-B3: right.** `Trigger::BlobPack`: a `blobs.lance` part goes at once in its own publish (§2.6, §5.3 (d)); req §6c P_blob counts it; such a publish is < 256 KiB, far under the 4 MiB body cap.
  - **R9-B4: right.** §4.2 "Types" rule 6 (node check against `LeaseSpec.outputs`, first kinds in `Part.schema`, take-side check in take order, edits in `write_edit`, `TypeConflict` naming both kinds; `align_to_schema` at `S/tables/schema.rs:263-300`) and §9.7 rows with `tests/test_tables.py:650` and a new two-node test. The other notes-digest §4 "Part: codec" items were checked: 3f06cfa and 35c1b82 are codec rules kept with their tests; the `extra` map item (C:109) is unverified and recorded open.
  - **R9-N1: right.** req §6d F 23 → 18; §6d A + 2 → + 1; cancel X × 3 → X × 2 (9 store, 12 total) in §4 and §6c; widening 956 → 955 (578 on 100 fragments); speech messages ≈ 10 in §3 and §6c.
  - **R9-N2: right.** One cap and one size: `StoreRead` 5,500 GET/s per prefix (`StorePut` 3,500 PUT/s), 256 KiB scan requests. P18 window 1,430 / 1,621, held to 825 in flight at C by the cap, still ≈ 1.44 GB/s, so 6.85 s holds; P10's page burst adds 0.18 s: LJ014 C 630 / 1,080, D 670 / 860, all passes (req §3b, §6g).
  - **R9-N3: right.** §9.5 boot first row: the 8-step variant cannot occur on the path (`IndexPages` at join and beside the lease, `CacheHead.tail`).
  - **R9-N4: right.** coverage.md statuses re-taken against this file (its "Consistency pass after reviews 9 and 10").
  - **R9-N5: right.** Edits waiting on a table share the next cycle in receive order (§2.5 `ProjectHost::edit`, §9.2); a lone edit's path is unchanged.
  - **R9-N6 / R10-N5: right.** §5.4 "Cycles": mutually waiting sets across publishes, nodes and tables are found and taken in one round; the argument that every other wait names a part produced earlier is stated, with a test.
  - **R9-N7: right.** `Committed` carries the changed index section, so no `head` request on receipt or at the next query (§2.2).
  - **R9-N8: right.** The §10 mapping now cites "When an op file is written"; §9.3 rule 2 says ≈ 443 KB like §4.2.
  - **R9-N9, R9-N10: right.** B verdicts are conditional on step 8.7 measuring moto's time per request (§9.5); LJ025 is a pass only under the open prefix-splitting assumption, stated in its §9.4 row.
  - **R9-N11: right.** The R13 rationale is stated where R13 is listed (`plan/risks-lance.md` status table) as well as §9.6.
  - **R10-N1: right.** redesign-requests.md swept: O9 (m = 19, 256 KiB, 448,880 B), O6 (lease ≤ 256 KiB in path chunks), §6d A + 1, widening 955, §6b bytes and many-rows rows, the LJ040, LJ029, LJ005 and LJ014 rows.
  - **R10-N2: right.** Compaction rule 4: a gc run rewrites every closed fragment with a deleted row, as `docs/features/cache.md` "Per table" rule 3 says, and between runs a fragment at least half deleted is rewritten; fully deleted fragments are removed with no file.
  - **R10-N3: right.** §4.2 "Types" rule 7: a part that does not unify fails alone with `TypeConflict`, its ack carries the error, the rest of the cycle commits, the job fails; test added.
  - **R10-N4: right.** §4.2 "Table order": groups are runs adjacent in `_pos` order on tables read in order; caches and `blobs.lance` group any small fragments.
  - **R10-N6: wrong as stated.** No `now` flag exists: `Project.gc(target=None)` (`__init__.pyi:230`), `PY/client.rs:671` and `PY/runtime.rs:604` take only a target, and docs/features/cache.md has no `--now`. The plan's `ProjectHost::gc(target, now)` was the odd one; it now takes only `target`, and `Backend.gc` matches it.
  - **R10-N7: right.** §9.5 "D rounding" names the rule next to the D allowances.
  - **R10-N8: right.** `Committed` egress recomputed (§5.3 step 6): ≤ 1% of a 10 Gbit link at LJ020's shape; the worst shape (back-to-back cycles of a table 100 producers append to while 100 nodes serve SQL on it) ≤ 0.86 Gbit/s, no gate case.
  - **After the advisor pass.** (1) Rule 1 (d) stays at lease end only: running it on quiescence would rewrite a full neighbour for each quiet edit, against "work scales with change". So a producer that never ends keeps ≤ 50 small fragments (classes (a), (b)); the bound gains the `follow=True` shape (≈ 2.46 MB on 100 nodes, 7 extra, no gate case), and LJ044's figure is restated for its small tables. (2) `Part.deletes` is `Vec<PosRange>`, a serde type in fg-protocol; the store wraps it as `DeleteRows::Pos`, and `FragmentDeletes` moved to §2.3, so fg-protocol needs no Arrow type and no dependency on fg-store. (3) Two producer stages of one lease may write one table, so base files can close out of n order: the committed n are kept as ranges (`fg.publishes` `[job, generation, seq, ns]`), not a maximum. (4) Rebalance: a row is begun once a worker starts its batch; unstarted batches are withdrawn from the `WorkerBatch` pipe; per-row ops' dispatch batches on rebalanced stage sets start at 1 row and then hold ≤ 1 s of work (an `fg.Batch` model batch is never cut); the stall rule counts a rising `Progress.done + failed` as progress, as partitions.md:66-67 counts a commit log, so a slow lease that works is never handed off even when its base files close only every T. Checked against `tests/test_partitions.py:270-299` and `tests/conftest.py:355`: ≈ 4-5 halvings, the slow node ≈ 80-100 rows, ≈ 5-6 s, no `moved` row. (5) The whole-fragment shortcut of `resolve_deletes` applies only to ranges without `call`. (6) LJ040 C after idle recorded as a miss instead of a re-derived gate.
  - **Contradictions found by the coverage pass, fixed.** The catalog `leases` table is kept (the kept tests read it, `tests/test_partitions.py:27`, `:150-161`, `:284`; it was listed "not created"); `PartKind::Delete` carries `PosRange`, not offsets; `write_edit` has no transaction PUT; `Recovered.publishes` matches `fg.publishes`; `tag_move` also moves `literal-*`; dropping a job deletes its `fg.*` rows (UD042); `PlanError` case ids (UA068, UA071, UA058, UA047, UA090, US074, UD073, UD072); a plain LEFT JOIN on `_parent` streams with `RowKind::ParentEnded` only when the children are the same job's 1→N output of the parent table, every other outer join is set-based (UA057, US070, C3, `tests/test_sql.py:800-809`); `Inbox` lost the child-set restart and accepts rebalance generations; the disk cache pauses at the budget and fails on a real ENOSPC, envs go under 10% free (UC078); FRI 2 (not 25) for compaction; the hit-only job uses `Maintenance::Records`; `Kind::` → `RowKind::`; the RF cite of `plan_placement`. Also fixed: one `StreamOp` list; `ReadOrder` kept with its reason (`Arrival` is the `UNION ALL` order); memory variables stripped from workers; C8 checks every value; `Overwrite`/UD043; `drop_after`'s two entry points; the retry wording; `Reap::Plain`; `DropColumns` cite; the `logs` entry of the test helper's `CATALOG_TABLES`. Kept on purpose: "contract 4" (README "Old data", K-OLD: no refusal of old stores). Left open and listed in coverage.md: `FragKey::Path` has no lease field for external files (UD072).
  - **Lines.** +500 (§1.4): protocol +30, store +150, coordinator +220, node +100; all 37,770.
  - **Other files.** `redesign-requests.md` (N1 sweep, P10, P12, P18, §6c publish count, §6g rows), `plan/latency-jobs.md` (LJ020, LJ029, LJ040 notes), `plan/usecases-cluster.md` (UC010 counts), the "≤ 541 fragments / ≈ 179 KB" and "X × 3" figures in `plan/latency-*.md` and `plan/usecases-*.md` (now ≤ 485 at rest, ≤ 448,880 B, X × 2), `plan/risks-lance.md` (R13 row; the 541 CPU figures marked as upper bounds), `plan/coverage.md` (statuses).

**Where the old §11 went** (for cites in other files):

| Old | Now |
|---|---|
| §11.1 gates, CPU budgets, catalog sync mode | §9.5; §4.7 "Sync mode", "Reads after a reply" |
| §11.2 connections, lease size, LJ040/LJ044/LJ015, store reconnect, sockets, Lance writers, kernel settings | §2.1 "Connections per peer"; §2.2 "Lease size"; §9.4; §8 Q15 |
| §11.3 F fragments and manifest bound | §4.2 "Fragments", "Manifest bound", "Compaction" |
| §11.3 R leases as partition ranges | §5.8 |
| §11.3 W one writer per (fragment, op) | §4.2 "Who writes (W)" |
| §11.3 crash promise, big-fragment cell files, per-block digest | §4.3 "Entries"; §4.2 "When an op file is written"; §2.3 `Coverage::digest` |
| §11.3 LJ052 gate and route | §9.4; §4.2 "Indexes" |
| §11.4 O1, S4, Q13 | §9.5 "O1", "S4"; §8 Q13 |
| §11.5 hit-only rerun, `calls/recent` | §5.5 step 5; §4.6 "calls_recent" |
| §11.6 records per commit, unknown jobs, generations, rejoin, grace | §5.3 step 6; §5.6; §4.7 "Counters" |
| §11.7 duplicate publish, one version per cycle, order, across tables, duplicate `_id`, head after error, tags | §5.2 steps 2-3; §5.3 step 2, step 6; §5.4 "Across tables"; §4.2 "Ids and upserts"; §4.5 |
| §11.8 public features kept | §6.2-§6.6 |
| §11.9 types that compile, error kinds | §2.2-§2.6; §7.1 (`error.rs`) |
| §11.10 requests against req §6c | §9.6 |
| §11.11 known bugs | §9.7 |
| §11.12 smaller fixes | §9.8, and the rule's own section |
