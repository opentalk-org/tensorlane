# Runtime architecture

This chapter describes how the Fieldgraph runtime works today: which crate does what, which processes run in local and cluster mode, how a job travels from `fg run` to committed data, and how transport, storage, resources and observability are built. It is written for contributors and for users who want to know what happens under `fg run`. It describes the code at branch `fieldgraph` (f58b4edf); where the design documents in `docs/` ask for more than the code does, the gap is listed in [Designed but not implemented](#designed-but-not-implemented). Language syntax is in [language.md](language.md), cache semantics in [caching.md](caching.md), and cluster operation in [cluster.md](cluster.md).

## Crate map

The workspace is a set of Rust crates under `crates/` plus the Python package under `python/fieldgraph`. Line counts are non-test source lines (`find crates/<c>/src -name '*.rs' -not -path '*/tests/*' | xargs cat | wc -l`); most files stay under a 400-line budget (see [development.md](development.md)).

| Crate | Lines | Responsibility | Main modules |
| --- | ---: | --- | --- |
| `fg-model` | 3,524 | Pure data layouts shared by every role: ids, keys, positions, FGP frames, link messages, RPCs, catalog rows, Value-Edge commit ops, runtime config. No I/O. | `ids`, `frame`, `wire`, `lease`, `part`, `rpc`, `record`, `fleet`, `edge`, `formats`, `config` |
| `fg-logic` | 3,123 | Pure rules: graph IR, op/cell/recipe/link keys, refusals, shape plans, `_pos` order rules, commit closure, fence cascade, loops, follow refusals, Value-Edge planning helpers. | `ir`, `keys`, `refuse`, `shape`, `order`, `commit`, `fence`, `chain`, `loops`, `follow`, `value_edge` |
| `fg-lane` | 13,348 | `.tlane`/`.trun`/`.tvar` lexer, parser, checker, formatter, LSP, Python AST walker for op keys, and lowering to the IR. | `parser`, `check*`, `lower*`, `pyast*`, `plan`, `lsp*` |
| `fg-link` | 1,659 | Transport: links with credit-controlled ordered streams over in-memory, unix (inline or memfd arena) and TCP+TLS carriers. | `stream`, `carrier_mem`, `carrier_unix`, `carrier_tcp`, `relay` |
| `fg-store` | 6,714 | Storage I/O: object store wrapper, disk cache, single Lance v2.2 files, blob packs, `_commits/` log and the Value-Edge catalog, store lease, snapshots, SQL providers, auth, sealing. | `objstore`, `local`, `diskcache`, `lance_write`, `lancefile`, `store`, `commit`, `lease`, `fleet`, `compact`, `sql`, `auth`, `seal` |
| `fg-coordinator` | 16,013 | Coordinator role: control RPCs, planning, leases, placement, publish intake, commit rounds, fencing, jobs, edits, SQL serving and system tables, GC. | `jobs`, `facts`, `leases`, `placement`, `intake`, `round`, `pipeline`, `stage`, `fence`, `catalog`, `metrics`, `sys_tbl`, `sql_srv` |
| `fg-node` | 18,960 | Node role: node server, data endpoint, lease engine and drivers, batching, worker process table, environments, budgets, publisher and upload window. | `host`, `serve`, `engine`, `calls`, `cell`/`column`, `expand`/`parents`, `range`/`chain`, `actor`, `batcher`, `flight`, `slots`, `procs`, `budget`, `env`/`env_uv`, `publish`, `upload`, `sink`, `feed`, `inbox` |
| `fg-embed` | 2,434 | Local mode (coordinator and node in one process), store configuration, the shared `Client`, `.lane` run/plan helpers used by the CLI and Python. | `lib`, `config`, `client`, `lane*`, `py_deps` |
| `fg-py` | 2,213 | The `fieldgraph._native` extension: local `Runtime`, cluster `Client`, the worker's link, the native row loop, actor handles, blob reads. | `runtime`, `rows`, `actor`, `blobs`, `lane` |
| `fg` | 3,007 | The `fg` binary: client commands, `fg cluster server`, `fg cluster node`, TLS, projects, SSH nodes, export. | `main`, `cli`, `lane*`, `server`, `projects`, `tls`, `ssh`, `fleet`, `views` |
| `fg-deps` | 43 | Re-exports third-party crates. | `lib` |
| `fg-deps-dylib` | 5 | Links `fg-deps` as one Rust dylib for debug builds (outside the workspace members). | `lib` |
| `fg-testkit` | 332 | Test helpers: fault-injecting object store, fake clock. | `lib` |

The Python worker is `python/fieldgraph/worker.py` (291 lines) and `worker_call.py` (302 lines), with helpers in `calls.py`, `link.py`, `blob.py` and `codec.py`.

```text
┌───────────────────────────────────────────────────────────┐
│ fg (CLI binary)                fg-py (_native extension)  │  entry points
├───────────────────────────────────────────────────────────┤
│ fg-embed: local mode, Client, .lane run helpers           │  wiring
├─────────────────────────────┬─────────────────────────────┤
│ fg-coordinator              │ fg-node                     │  roles
├───────────────┬─────────────┴─────────┬───────────────────┤
│ fg-store      │ fg-link               │ fg-lane           │  storage, transport, language
├───────────────┴───────────────────────┴───────────────────┤
│ fg-logic: pure rules                                      │
├───────────────────────────────────────────────────────────┤
│ fg-model: pure layouts          fg-deps, fg-deps-dylib    │
└───────────────────────────────────────────────────────────┘
```

Each crate depends only on crates in lower layers, with two exceptions to "everything below": `fg-link` uses only `fg-model`, and the roles do not use `fg-lane`. `fg-coordinator` and `fg-node` do not depend on each other; they meet only through `fg-model` messages over `fg-link`. `fg-embed` wires both into one process.

Code: `Cargo.toml`, `crates/*/Cargo.toml`, `crates/*/src/lib.rs`

## Processes and roles

| Role | What it is | Holds durable state? |
| --- | --- | --- |
| Client | `fg` CLI or Python `fieldgraph`. Lowers `.tlane`/`.trun`, seeds `.tvar` sources, sends RPCs on `rpc/<n>` streams, reads results. | No |
| Coordinator | `fg_coordinator::Coordinator`. Plans jobs, grants leases, sequences commits, serves SQL and system tables. Never runs user Python. | Owns the catalog |
| Node | `fg_node::Node`. Runs leases: reads inputs, drives worker calls, writes data files, publishes parts. Serves a data endpoint for live edges, blobs and actors. | No authoritative state |
| Worker | `python -m fieldgraph.worker`, one OS process per worker slot, child of a node. Runs user functions, generators, classes and actor methods. | No |
| Object store | Local directory or `s3://` URL. Holds data files, blob packs, the `_commits/` log, catalog snapshots, the store marker and the store lease. | Yes |
| Catalog | A SQLite file opened by the coordinator (and the in-memory state derived from it). | Yes, mirrored by `_commits/` and snapshots |

### Local mode

Without a cluster, the client process hosts a coordinator and one node in-process. This is what `fg run --store ...`, `fg sql`, and `fieldgraph.project(name)` without `cluster=` use.

```text
┌─ process A: first opener, holds the lock on host.lock ────────────────┐
│                                                                       │
│   client ◄──Mem──► Coordinator ◄──Mem──► Node "embed-0"               │
│                         ▲                  │   data endpoint:         │
│        fg-<hash>.sock   │                  │   node-0.sock (memfd)    │
│        (memfd carrier)  │                  │   live edges, blobs,     │
│                         │                  │   actor calls            │
└─────────────────────────┼──────────────────┼──────────────────────────┘
                          │                  │ w<n>.sock, one per worker (memfd)
┌─ process B ─────────────┴──┐       ┌───────▼────────────────────┐
│ client (later opener)      │       │ Python worker processes    │
└────────────────────────────┘       └────────────────────────────┘

 Coordinator and node read and write the store directly:
 <store>/groups/, edges/, blobs/, _commits/ and <store>/_catalog/catalog.sqlite.
 host.lock holds the path of fg-<hash>.sock; sockets live in $TMPDIR or /tmp/fg-<uid>/.
```

How a process opens a store:

1. `Config::at(location)` accepts a bare path, `file://` or `s3://` URL; any other scheme is refused. A local store keeps its catalog at `<store>/_catalog/catalog.sqlite`; an S3 store keeps it under `$XDG_CACHE_HOME/fieldgraph/<hash of URL and *ENDPOINT* variables>/` with a range disk cache beside it. Without `--store`, the CLI and `fieldgraph.project(name)` use `~/.fieldgraph/<project>`, and the Python factory appends the project to `~/.fieldgraph/projects` unless `FG_NO_REGISTRY=1`.
2. If the catalog file does not exist yet, it is restored from `_catalog/snapshot.sqlite.zst` when present, and the `_commits/` log is replayed (see [Catalog snapshots and recovery](#catalog-snapshots-and-recovery)).
3. The opener creates `<catalog dir>/host.lock` and tries a non-blocking exclusive file lock on it. The winner becomes the host: it starts the coordinator, one node (`embed-0`), binds a unix socket `$TMPDIR/fg-<hash>.sock` (or `/tmp/fg-<uid>/` when `$TMPDIR` is longer than 64 bytes) and writes that path into `host.lock`.
4. A loser reads the socket path from `host.lock` and dials it, retrying every 20 ms for up to 10 s.
5. `Rpc::Open` claims the store root: the marker `_fieldgraph.json` (`{"layout": 5, "project": ...}`) is created by conditional PUT; a root holds exactly one project.

The host's own client, coordinator and node talk over in-memory links (messages pass by value). Other processes and workers use unix sockets with memfd arenas. When the host exits, it signals each dialer (`bye`), waits up to 10 s for their streams to go idle, then aborts its tasks; a dialer whose link is lost reconnects and may become the next host. The new host's coordinator marks every job still `queued` or `running` as `failed` ("coordinator restarted").

Read-only openers (`fg plan`, `fg status`, `fg explain`, `fg table trace`, the view commands such as `fg cluster top`, and the language server) dial an active host if `host.lock` names one that answers; otherwise they open a coordinator with zero nodes, without taking the lock.

Local mode does not take the store lease `_coordinator.lock` and never uploads catalog snapshots; only `fg cluster server` does both.

Code: `crates/fg-embed/src/lib.rs`, `crates/fg-embed/src/config.rs`, `crates/fg-link/src/carrier_unix.rs`, `crates/fg-store/src/lease.rs`

### Cluster mode

```text
  clients (fg, Python)                      nodes (fg cluster node / join)
        │ TCP+TLS :7700                           │ TCP+TLS :7701
        │ first stream project/<name>             │ "projects" + one link per project
┌───────▼─────────────────────────────────────────▼───────────┐
│ fg cluster server                                           │
│  cluster coordinator (tokens, stores, projects)   <store>   │
│  one coordinator per project          <store>/<project>     │
│  store lease _coordinator.lock, snapshots every 60 s        │
└──────────────┬──────────────────────────────────────────────┘
               │ catalog snapshots, _commits/
               ▼
       ┌──────────────┐
       │ object store │◄──── data files, blob packs ─────┐
       └──────────────┘                                  │
                                         ┌───────────────┴─────────┐
  client ── TCP+TLS actor/ ────────────► │ node host               │
  other nodes ── TCP+TLS edge/ ────────► │  one Node per project   │
                                         │  data port (CA cert)    │
                                         │  workers (unix, memfd)  │
                                         └─────────────────────────┘
```

`fg cluster server --store URI`:

- binds `FG_LISTEN` (default `0.0.0.0:7700`) for clients and the next port for nodes; with port 0 both are free ports;
- loads or creates a CA and server certificate in `~/.fieldgraph/server` and a persistent coordinator id in `~/.fieldgraph/server/coordinator-id`;
- takes the store lease `_coordinator.lock` (`--force-takeover` replaces a live one), replays `_commits/` and writes an epoch fence;
- opens one coordinator for the cluster itself (tokens, stores, project rows) and one per project, each over its own root (`<store>/<project>` or `<store>/_org/<org>/<project>`) with its own catalog;
- snapshots every catalog every `--snapshot-interval` (default 60 s) and once more on SIGTERM or Ctrl-C, then deletes the lease;
- exits if the lease heartbeat fails.

A node (`fg cluster node --connect ADDR` or `fg cluster node join fg-join:<token>@<addr>/<pin>`) opens a `projects` stream, receives its identity (IP, CA-issued certificate, store root) and one project name per open project. For each project it builds a `Node` with its own directory under `~/.cache/fieldgraph/node/<project>`, binds a TCP+TLS data port, and dials `project/<key>` on the node port. Placement only uses nodes that report the coordinator's exact version.

Clients authenticate with a token (`FG_TOKEN`) or a CA-issued client certificate; node-to-node data links trust the cluster CA (`FG_CA`, else `~/.fieldgraph/ca.pem`). In cluster mode the node hides `AWS_*`, `AZURE_*`, `GOOGLE_*`, `FG_STORE`, `FG_TOKEN` and `FG_SEAL_KEY` from workers; in local mode workers inherit the client's environment. Details of tokens, secrets and SSH nodes are in [cluster.md](cluster.md).

Code: `crates/fg/src/server.rs`, `crates/fg/src/projects.rs`, `crates/fg/src/tls.rs`, `crates/fg-coordinator/src/preflight.rs`, `crates/fg-node/src/env.rs`

## Life of a job

```text
 fg run x.trun::target          (client)
   │ lower .tlane/.trun/.tvar → GraphSpec IR (op keys, edge hashes)
   │ seed .tvar sources (Append rpc), bundle Python sources if needed
   ▼
 Rpc::Run(Submit{ir, options, workers, meta})            (coordinator)
   │ plan: decode IR, resolve heads = input versions, recipes, schemas, refusals
   │ targets: one per output table; settled targets need no lease
   │ preflight: secrets, worker capacity, env dirs
   │ leases: new generation, file-id grant, LeaseState, placement
   ▼
 lease/<gen> stream ──────────────────────────────────►  (node)
   │ feed: committed fragments at V, then live edges
   │ drivers: Cell / Expand / Range / Buckets / views / writers / actor
   │ worker calls on call/<n> streams ───────────────►  (workers)
   │ publisher: write groups/edges/blobs, then publish/<gen>/<table> parts
   ▼
 commit round (interval, Now, OutboxFull, JobEnd)        (coordinator)
   │ closure → validate → stage → PUT _commits/<seq>.cbor → SQLite tx
   │ ack (seq, refilled ids) → notices to nodes and readers
   ▼
 lease Ended → job End / Fail / Cancel
   │ fg.jobs row, fg.edges counters, refs/heads/<branch> or refs/failed/<job>
   ▼
 job state: succeeded | partial | failed | cancelled
```

### Lowering and submission

`fg run file.trun::target` resolves the target to a `run` block or table list, lowers the project to a `GraphSpec` (the canonical IR in `fg_logic::ir`), and prunes it to what the targets reach. Op keys are computed client side from the reached Python source (normalized, across files), constants and init arguments, and package versions from `uv.lock` or PEP 723 headers; placement and batching options never enter them (see [caching.md](caching.md)). `.tvar` sources are written first with `Append` RPCs. When the client is remote, or an op needs a per-file PEP 723 environment, the Python sources are bundled as a tar and sent with the run. The `Submit` also carries `fg.toml`/`.trun` worker definitions and a pruned snapshot of the `.tlane`, `.trun` and `.tvar` text that ran (stored in `fg.jobs`). The CLI then waits on the job and exits non-zero unless it ends `succeeded`.

Code: `crates/fg-embed/src/lane.rs`, `crates/fg-lane/src/lower.rs`, `crates/fg-lane/src/pyast_deps.rs`, `crates/fg/src/lane.rs`

### Planning and input versions

`facts::plan` decodes the IR and collects every table name it reads or writes. For each it resolves the current head version (or a pinned `table@version`), the recipes on record and the schema. These heads are the job's fixed input versions: every lease reads committed rows "at V" and only sees later rows through live edges. Then it applies refusals (`fg_logic::refuse`), shape checks (`fg_logic::shape`), loop components, and `keep=`/`refresh=` overlays. Planning reads catalog facts only, never row data, except a prefetch of fragments that lack coverage.

`Shared::targets` groups the selected names by output table: one target per table, loop members folded into one. Job ids, generation ids, round numbers and table ids come from persisted counters reserved in blocks of 1,024 per process, so a restarted coordinator skips the rest of its block (`job-1`, then `job-1025` after a restart).

Code: `crates/fg-coordinator/src/facts.rs`, `crates/fg-coordinator/src/jobs.rs`, `crates/fg-coordinator/src/blocks.rs`

### Coverage and cache probes

Work is skipped at three levels:

| Level | Where | What it checks |
| --- | --- | --- |
| Target settled | coordinator, `Shared::settled` | Every live fragment of the output table has coverage of each `(column, recipe key)`; a settled target gets no lease. |
| Fragment covered | coordinator fills `LeaseState.coverage` and Value-Edge `supergroup_done` bits; node `Column` skips | A covered fragment is not read for that column. |
| Cell hit | node, `Column` / `Hits` | The cell key (op key, constants, hashes of the argument values read) is found in a cache run; the stored value is reused without a worker call. |

1→N parents are reused per parent call key (`reuse.rs`), chains per link key (`fg_logic::chain`). Recipes, coverage, file lists and table heads live in the coordinator's in-memory `SessionMem` and are rebuilt from the `sources` table when a catalog is opened. Observed on this build: a second run in the same process reused cached cells (`fg.calls.rows_cached = 6` for a 1→1 op and no call for its 1→N parent), while a second `fg run` from a new process recomputed every row of a 1→1 pipeline and failed a 1→N pipeline with `_id d1/0 written twice` (see [known-issues.md](known-issues.md)). The cause is that lost in-memory state: on reopen only source fragments are rebuilt, so neither reuse check can succeed (see [caching.md](caching.md#current-status)).

Code: `crates/fg-coordinator/src/jobs.rs`, `crates/fg-coordinator/src/control.rs`, `crates/fg-node/src/stages.rs`, `crates/fg-node/src/column.rs`, `crates/fg-node/src/reuse.rs`

### Leases, generations and fencing

A lease is the unit of work a node runs: one output table (plus loop siblings), a serialized `LeaseIr`, the input heads and Lance versions, `LeaseState` (files, coverage, recipes, cache runs, `_id` runs, chain starts, secrets), a file-id range, a `Region` (fragment share, rank, session), options, live inputs, worker environment and TTL. Each lease gets a fresh generation id (`GenId`); every message from a lease carries it.

- Preflight runs before the first grant: every secret the graph uses must open with the cluster key, each worker definition must fit some node (otherwise fail, warn or wait), and an absolute worker `env` directory must exist.
- Placement picks, for each lease, the node with the fewest leases among those that match version, `hosts=` labels and CPU/GPU/memory needs. `count=N` ranks become N leases; a lease over many fragments can be cut across idle nodes, and when a node frees up the coordinator asks the largest lease to give half its region away (`Steal`/`Stolen`).
- The coordinator opens `lease/<gen>` on the node's link and sends `Lease`; the node answers with `Ended{last, outcome}` and the coordinator may send `Fence`, `Followers`, `Steal`, `Push` and other leases' `Ended`.
- Fencing stops a generation. `Why::Cancel` (job stop or failure) fences the job's generations; `Why::Lost` (node silent longer than the lease TTL, or a `Gone` failure) fences the generation, every generation that read its uncommitted rows (the fence cascade in `fg_logic::fence`), and schedules a relet under a new generation after the round in flight ends. Parts from a fenced generation are refused.

| Setting | Local mode | Cluster mode |
| --- | --- | --- |
| Node beat (`Welcome.beat_ms`) | 200 ms | min(commit interval, 5 s) |
| Lease TTL (node silence before fencing) | 15 s | 3 × beat (15 s by default) |
| Coordinator pending window (`OutboxFull` trigger) | 64 MiB | 64 MiB |
| Lease deadline on the node (`FG_LEASE_DEADLINE`) | 120 s | 120 s |

The lease deadline fails a lease that has waited on its upload window for longer than the deadline, which means the coordinator stopped acknowledging.

Code: `crates/fg-coordinator/src/leases.rs`, `crates/fg-coordinator/src/placement.rs`, `crates/fg-coordinator/src/groups.rs`, `crates/fg-coordinator/src/fence.rs`, `crates/fg-coordinator/src/preflight.rs`, `crates/fg-model/src/lease.rs`

### Stages and drivers

The node's engine (`Node::run_replying`) builds drivers for the lease, a feed, a sink and one publisher per written table, then loops: deliver feed events to the drivers that read them, call each driver's `round` on the commit tick, `finish` drivers whose inputs ended, and publish.

| Driver | Runs | Module |
| --- | --- | --- |
| `Cell` | 1→1 computed columns (one `Column` stage per op) | `cell.rs`, `column.rs` |
| `Expand` | 1→N generators, chunked per parent | `expand.rs`, `parents.rs` |
| `Range` | sources and `stream(...)` calls as chains of links | `range.rs`, `chain.rs`, `rewind.rs` |
| `Buckets` | `stream(..., by=...)`, 256 hash buckets over the workers | `bucket.rs`, `lazy_bucket.rs` |
| ranks | `count=N` rank groups | `ranks.rs` |
| loop | co-located generator loops in one worker (`__fg_loop__`) | `loop_run.rs` |
| views | stored SQL views, row-local and equi-join incremental views, tier-1 `WHERE`/`UNION ALL` forwarding | `drivers.rs`, `view_inc.rs`, `view_tier1.rs` |
| writers | copies and multi-writer tables | `writer.rs` |
| actor | actor sessions (separate path in the engine) | `actor.rs` |
| compaction | `SystemOp::Compact` leases | `engine.rs`, `storage.rs` |

Data path through a 1→1 stage:

```text
 committed fragments at V (Lance reads)      live rows (edge/<w>/<t>/<gen>)
              │                                         │ spool: 64 MiB per input, then disk
              └─────────────► feed (8 events ahead) ◄───┘
                                   │
                                   ▼
                       Cell driver → Column stage
          ┌────────────────────────┼──────────────────────────┐
          ▼                        ▼                          ▼
   fragment covered          cell key hit                  miss
     (skip read)          (reuse stored value)              │
                                   │            pack rows into calls (dynamic size)
                                   │            Limit (concurrency, AIMD on OOM)
                                   │            pressure gate (RSS / disk / ingest)
                                   │            Slots → call/<n> → worker
                                   │                        │ OOM: halve; error: bisect, retry
                                   └──────────┬─────────────┘
                                              ▼
                               ordered release (8 × in-flight)
                                              ▼
              Sink: Publisher.write → edges/<edge>/<group>.lance  (upload window 128 MiB)
                    route rows to downstream drivers and live followers
                                              ▼
                       publish/<gen>/<table> part on the commit tick
```

Code: `crates/fg-node/src/engine.rs`, `crates/fg-node/src/calls.rs`, `crates/fg-node/src/feed.rs`, `crates/fg-node/src/sink.rs`

### Worker calls

Each op runs in worker slots. A slot holds one worker process and admits a few calls at a time: `concurrency × 2` for a 1→1 stage (`× 1` with a per-row timeout), `concurrency × 4` for streams, views and 1→N calls; the worker serves each call stream as an asyncio task. Slot counts come from the `.trun` worker definition (`count=`); otherwise a 1→1 stage sizes itself from the node budget and profile (see [Resources](#resources)), and a 1→N op uses `min(available_parallelism, 4)` workers.

A call is a `call/<n>` stream on the worker's link: optional `Init` messages (class construction), a `Call` with the op entry, call key, per-call `TMPDIR` and streams, then argument batches. The worker replies with `Batch`, `Yield`, `Checkpoint`, `Return`, `Stats` or `Error` messages and closes the stream. Plain row ops run in the native row loop (`_native.call_rows`): it seeds each row from its cell key, captures a failing row's error as a `__fg_error` entry, sends finished rows every 25 ms, and hands back the rest of the call when one row runs past 200 ms, so the node can call those rows elsewhere. Sync generator functions with streams run on threads so a blocking read does not stall the worker's event loop.

The node removes each call's temporary directory when the call ends, whether or not Python cleaned up, and captures worker stdout and stderr lines (up to 64 KiB each) into `fg.logs`; the last 20 stderr lines are attached to worker-death errors.

Code: `crates/fg-node/src/slots.rs`, `crates/fg-node/src/tmpdir.rs`, `crates/fg-py/src/rows.rs`, `python/fieldgraph/worker.py`, `python/fieldgraph/worker_call.py`

### Batching, retries and concurrency

| Mechanism | Behaviour |
| --- | --- |
| Static batching | `batch(max_items=, max_cost=, cost=)` packs rows in cost order into calls of at most `max_items` rows and `max_cost` total cost. `wait=` is parsed but not used. |
| Dynamic batching | Without `batch`, rows per call start at 1 and double while a call takes under 25 ms (bounded by how many rows fit 64 MiB of input and by 65,536), and halve when a call takes over 200 ms. |
| Concurrency limit | Starts at `slots × concurrency × 2` calls (× 1 with a per-row timeout), halves on OOM, grows by one per success. These are calls the node keeps in flight; the Python worker still runs them one at a time, because the op's `concurrency` never reaches the worker ([known-issues.md](known-issues.md)). |
| OOM | A `MemoryError`, a message containing "CUDA out of memory", or a worker killed by the memory watcher. A multi-row call is split in half and the row target is capped; a single row is retried. |
| Errors | A multi-row call that fails as a whole is split in half (always on OOM; on other faults when the call cannot hand rows back). Rows that raised are retried until `retries` attempts (default 3) with exponential backoff (100 ms doubling, capped at 10 s); rows still failing are recorded in `fg.errors`. |
| Timeouts | `timeout=` makes an overrun a `TimeoutError`; the call is abandoned and its rows retried one by one. |

An op without `tune` settings gets 3 attempts, no timeout and concurrency 1.

Code: `crates/fg-node/src/batcher.rs`, `crates/fg-node/src/flight.rs`, `crates/fg-logic/src/ir.rs`

### Ordering and `_pos`

Every stored row has `_id` (identity) and `_pos` (order), a list of `i64` compared lexicographically. A 1→1 cell has no position of its own; it sits at its row's address. A 1→N child is `parent ++ [i]`; a stateful call's rows are `[block, k, i]` for link `k`; a `by=` bucket's yields are prefixed by the position of the last row read; a copy or multi-writer row is `[rank] ++ source`. Calls run concurrently, but `Ordered` releases results in input order with at most 8 × in-flight calls outstanding. Live edges from several writers are merged by `_pos`, using `Advanced` marks to know when a position is final.

Code: `crates/fg-logic/src/order.rs`, `crates/fg-node/src/flight.rs`, `crates/fg-node/src/inbox.rs`, `crates/fg-node/src/live.rs`

### Backpressure, memory budgets and spill

Every hop is bounded:

- Link credit bounds bytes in flight per stream and per link (see [Transport](#transport)); a receiver that does not read stops its sender.
- The feed reads at most 8 events ahead of the drivers; channels between engine parts hold 64 messages.
- Live input edges spool up to 64 MiB in memory per input table, then append to `live-<table>.spill` in the lease's temporary directory and are read back in order.
- The upload window (128 MiB per node) is taken by bytes from the moment a file is written until the coordinator acknowledges the part that carries it. A full window forces a publish (`Round::Now`) and blocks writers.
- The pressure gate pauses new worker calls while worker RSS exceeds 80% of the node budget, temporary disk use exceeds 80% of the free space at start, or the upload window is more than 80% full.
- Cache hits are read with a 64 MiB budget; actor sessions on the client allow 64 unanswered calls and 64 MiB of retained arguments.

Code: `crates/fg-link/src/lib.rs`, `crates/fg-node/src/feed.rs`, `crates/fg-node/src/inbox.rs`, `crates/fg-node/src/upload.rs`, `crates/fg-node/src/budget.rs`

### Publication and commit rounds

A lease's publisher writes immutable objects first, then publishes references. Rows accumulate in open fragments held in the upload window and are sealed on each publish; a sealed fragment is written as one Lance file `groups/<group>.lance`, a cell run as `edges/<edge>/<group>.lance`, blobs into packs. A `Part` on `publish/<gen>/<table>` (preceded by `Ids`, the sorted `_id` hashes) lists data files, cell files, blob packs, voids, errors, chain/link/parent/value records, edge counters, the files it read live (`deps`) and those still uploading (`pending`), with a per-stream `seq` and a `Round` hint.

```text
 node publishers                        coordinator
 ───────────────                        ───────────
 Part seq=n ──► intake: per (gen, table) stream, in seq order;
                fenced gens refused, gaps refused, resends answered
                    │
   rounds() wakes on: commit interval tick (10 s, a quarter
   interval after the nodes' tick) | Round::Now | pending ≥ 64 MiB | job end
                    │
                    ▼
           closure: largest prefix of each stream whose live deps
           are committed or in this round (fg_logic::commit)
                    │
           validate: _id merge-join (no duplicate _id), types,
           widen / recast plans, tombstone checks
                    │
           stage: per-table version advance + Value-Edge CommitOps
                    │
           land: PUT _commits/<seq:012>.cbor (create-only)
                    │
           record: one SQLite transaction (+ in-memory heads/coverage)
                    │
 Ack{seq, ids} ◄── acks per stream (cumulative), refilled file ids,
 Notice       ◄── notices of new heads to subscribed nodes and readers
```

Rounds on the same table pipeline up to two deep (manifest PUTs overlap under ordered tickets). A validation failure fails the job; a transient failure refuses the parts (`Refused`), and the node repacks and resends them. Jobs publish incrementally: there is no whole-job transaction, so a failed or cancelled job can leave committed data behind.

Code: `crates/fg-node/src/publish.rs`, `crates/fg-node/src/packs.rs`, `crates/fg-coordinator/src/intake.rs`, `crates/fg-coordinator/src/round.rs`, `crates/fg-coordinator/src/pipeline.rs`, `crates/fg-coordinator/src/stage.rs`, `crates/fg-coordinator/src/validate.rs`

### Job end and refs

When the last lease of a job ends and its parts are committed, the job ends with counts per op. The terminal state is `failed` if an op has failures and nothing done or cached, `partial` if any op has failures, else `succeeded`; `cancelled` and `failed` also come from `Cancel` and `Fail` events. The coordinator then writes the `fg.jobs` row and `fg.edges` counters and records a ref through the commit log: `refs/heads/<branch>` (default `main`) for a succeeded job, `refs/failed/<job>` otherwise, and `refs/tags/<tag>` for `--tag` (which also pins the job). A job whose targets were all settled succeeds at submission without leases; it records a branch ref only when `--branch` was given.

Code: `crates/fg-coordinator/src/fence.rs`, `crates/fg-coordinator/src/control.rs`, `crates/fg-store/src/lease.rs`

## Streaming, actors and loops

- **Stream inputs.** `stream(t.col)` gives an op an iterator over the rows of `t` in `_pos` order. It runs as a `Range` driver: a chain of links, each link the work between two checkpoints. A link's key is derived from the op key, the previous link's state digest (its checkpoint blob hash) and an input digest over the rows and ends it read.
- **Checkpoints and resume.** A generator or class that yields a value of its declared resume type sends a `Checkpoint`; the node stores it in a blob pack and records a `LinkRecord`. On rerun, the coordinator finds the first link whose key no longer matches (an edit, an append, a changed op) and the node replays the kept links' rows and restarts the call from that link's checkpoint (`From(j)`), or reuses the whole chain (`Hit`). Rows of the dropped links are voided. Python stack frames are never serialized; replay can run user code again.
- **Follow mode.** `--follow` keeps leases open: the feed watches commit notices for its input tables and delivers new committed rows; when idle with new input it runs a round and publishes. The refusals in `fg_logic::follow` reject work that can never complete over endless input (live-live joins, windows, `LIMIT`).
- **Live edges.** When one lease reads a table another lease of the same job writes, the writer pushes rows to the reader's node data endpoint on `edge/<writer gen>/<table>/<reader gen>` streams (credit 8 MiB), and the reader sees them before they commit. The coordinator tells writers their followers (`Followers`) and readers when writers end.
- **1→N chunked expansion.** A generator's children are sent in chunks while the parent call runs; the node fills fragments of at most 65,536 rows or 8 MiB per chunk run and publishes `ParentRecord{Partial(n)}` progress, then `Done(n)` when the parent finishes. A parent is reusable as a cache entry only when done; a rerun voids children above the new count.
- **Actors.** An actor session opens one call stream per rank on the node that hosts it; clients send `ActorCall`s over `actor/<name>/<n>/<ticket>` streams directly to that node's data endpoint (unix socket locally, TCP+TLS in a cluster). Calls run in order; each is retried up to `retries` attempts in the worker. The session's calls are recorded as a chain, so a restarted actor can resume from its last checkpoint.
- **Feedback loops.** A strongly connected component of read edges is a loop component: selecting one member runs the whole component as one stage set and one chain, keyed on its members and external inputs. When every member is a fresh, stateless Python generator in the same environment, `loop_run` runs them cooperatively inside one worker process.

Code: `crates/fg-node/src/range.rs`, `crates/fg-node/src/chain.rs`, `crates/fg-node/src/rewind.rs`, `crates/fg-node/src/expand.rs`, `crates/fg-node/src/parents.rs`, `crates/fg-node/src/actor.rs`, `crates/fg-node/src/loop_run.rs`, `crates/fg-node/src/merge.rs`, `crates/fg-logic/src/chain.rs`, `crates/fg-logic/src/loops.rs`, `crates/fg-coordinator/src/resume.rs`

## Failure handling and cancellation

| Event | What happens |
| --- | --- |
| User exception in a row | Retried per policy; then an `fg.errors` row; the job ends `partial` (or `failed` if nothing succeeded). |
| Worker OOM or killed by the memory watcher | Split and retry (see above); the concurrency limit halves. |
| Worker dies otherwise | The call fails as lost and is retried on a respawned worker; the slot is marked down if the worker cannot start. |
| Call timeout | `TimeoutError`; rows retried singly. |
| Validation failure in a round (duplicate `_id`, incompatible types) | The job fails with `validation: ...`. |
| Transient store or commit error | Parts refused with `Transient`; the node resends. Object-store calls retry with backoff from 100 ms to 5 s for 15 s; after an outage each call gets one 5 s attempt until the store answers. |
| Node silent for a lease TTL, or link lost | Its generations are fenced as lost, dependents cascade, and leases are relet to other nodes. |
| Coordinator stops acknowledging | The lease fails after `FG_LEASE_DEADLINE` (120 s). |
| Host process exits (local mode) | Its jobs fail ("coordinator restarted") when the next host opens the store. |
| Store lease lost (cluster) | `fg cluster server` exits. |

Cancellation (`Rpc::Cancel`, `fg job cancel`, `Job.cancel()`) and job failure both call `stop`: every generation of the job is fenced with `Why::Cancel`, the node's lease task returns when it receives the `Fence`, and dropping the lease drops its call streams, slots and per-call directories. Workers with calls in flight are killed rather than returned to the pool (unverified: read from `Worker`'s `Drop`, not observed). Committed parts stay committed.

Worker processes are started with `setsid`, `PR_SET_PDEATHSIG=SIGKILL` and `oom_score_adj=1000`, and watched through a pidfd. Stopping a worker sends SIGTERM to its process group, then SIGKILL after 2 s.

Code: `crates/fg-coordinator/src/fence.rs`, `crates/fg-node/src/host.rs`, `crates/fg-node/src/procs.rs`, `crates/fg-node/src/flight.rs`, `crates/fg-store/src/objstore.rs`

## Transport

A `Link` carries many named, ordered, exactly-once streams over one carrier. Stream ids carry the opener's side in the low bit; each direction numbers its data, close and failure by `seq`, and the reader delivers them once in order. A sender takes credit for each message's bytes from its stream and from its link; the reader grants it back when the application drops the received message.

| Credit | Bytes |
| --- | --- |
| `call/` stream (worker calls) | 4 MiB |
| `edge/` stream (live rows) | 8 MiB |
| `rpc/` stream | 64 MiB + 4 MiB |
| other streams | 64 MiB |
| whole link | 256 MiB |

A message larger than its stream credit takes all of it.

**FGP frames.** A frame is a 21-byte head (kind `u8`, stream `u64`, seq or credit `u64`, payload length `u32`, little-endian) and a payload. Kinds: 1 `Open` (payload: stream name), 2 `Data` inline, 3 `Data` arena ref (offset `u64`, length `u64`), 4 `Credit`, 5 `Close`, 6 `Fail` (reason), 7 `Release` (arena offset freed). A message body is a `u32` length, JSON meta, zero padding to 64 bytes, then the Arrow IPC stream of its batch, so a 64-byte-aligned buffer decodes without copying.

| Carrier | Used for | Notes |
| --- | --- | --- |
| `Mem` | client, coordinator and node inside one process | Messages pass by value, never encoded; supports test fault injection. |
| `Memfd` (unix socket + shared memory) | workers, local dialers, local node data endpoint | Each side writes bodies into its own 256 MiB memfd arena and sends `Ref`s; the peer maps it read-only and decodes in place, then sends `Release`. A full arena blocks the writer. |
| `Unix` (inline) | fallback | Used per direction when `memfd_create` is refused. |
| `Tcp` (TLS) | cluster clients, nodes, node data ports | 32 TLS connections per link, frames cut into 1 MiB chunks with a 12-byte header (seq, length) and dealt round-robin, reassembled in order. `TCP_NODELAY`, `TCP_NOTSENT_LOWAT` 1 MiB, 4 MiB socket buffers. The hello carries the token, a nonce and the stripe index; all stripes must arrive within 10 s with the same identity. |

TCP keepalive settings:

| Profile | Idle / interval / probes | `TCP_USER_TIMEOUT` |
| --- | --- | --- |
| Loopback | 2 s / 2 s / 4 | 10 s |
| Remote | 10 s / 5 s / 4 | 30 s |

Every product dial and listener passes the remote profile; the loopback profile is only selected in tests.

Stream names in use:

| Stream | Between | Carries |
| --- | --- | --- |
| `rpc/<n>` | client → coordinator | one `Rpc`, request rows; `Reply`, rows, `End` |
| `project/<key>`, `projects` | client or node → `fg cluster server` | routing to a project coordinator; project list |
| `node` | node → coordinator | `Hello`, `Welcome`, `Beat`, `Drain`, `Scale`, `Gc` |
| `notice` | node or client → coordinator | `Subscribe`; commit `Notice`s |
| `lease/<gen>` | coordinator → node | `Lease`; `Fence`, `Followers`, `Steal`, `Push`; `Ended`, `Stolen` |
| `publish/<gen>/<table>` | node → coordinator | `Ids`, `Part`, `Landed`; `Ack`, `Refused` |
| `edge/<writer>/<table>/<follower>` | node → node | live `Rows`, `Void`, `Mark` |
| `call/<n>` | node → worker | `Init`, `Call`, batches; replies |
| `blob/<n>` | client → coordinator or node | `BlobGet` with a byte range |
| `actor/<name>/<n>/<ticket>` | client → node | `ActorCall`s in order |

`fg_link::relay` (a coordinator relay for clients that cannot reach a node) exists but nothing calls it.

Code: `crates/fg-link/src/lib.rs`, `crates/fg-link/src/stream.rs`, `crates/fg-link/src/carrier_unix.rs`, `crates/fg-link/src/carrier_tcp.rs`, `crates/fg-model/src/frame.rs`, `crates/fg-model/src/wire.rs`

## Storage

### Object store

`fg_store::objstore::Store` wraps an `object_store` backend under one root. `Store::connect` reads `AWS_*`, `GOOGLE_*` and `AZURE_*` variables; S3-compatible endpoints such as R2 work through the S3 builder (3 retries, 2 s connect timeout). The runtime's store opener accepts only local paths, `file://` and `s3://`, so GCS and Azure URLs are refused by `fg` and `fieldgraph.project` even though the wrapper could build them.

- Payloads up to 32 MiB use one PUT; larger ones a multipart upload in 16 MiB parts sent concurrently.
- A 128 MiB byte window bounds concurrent PUT payloads per store handle.
- Transient errors retry with backoff (100 ms, capped at 5 s, 15 s deadline). After a failed outage the store is marked lost and each call gets a single 5 s attempt until one succeeds.
- For S3 stores a node-local `DiskCache` (`FG_DISK_CACHE`, default 10 GiB) keeps byte ranges and whole files; written `groups/`, `edges/` and `blobs/` objects are teed into it.

Code: `crates/fg-store/src/objstore.rs`, `crates/fg-store/src/local.rs`, `crates/fg-store/src/diskcache.rs`

### Layout

Observed after a small local run, plus the prefixes the code writes:

```text
<store>/
├── _fieldgraph.json                 {"layout": 5, "project": "<name>"}
├── _coordinator.lock                store lease (fg cluster server only)
├── _commits/<seq:012>.cbor          commit log, one object per commit
├── _catalog/
│   ├── catalog.sqlite (+ -wal, -shm) local stores only
│   ├── host.lock                    local-mode host socket path
│   └── snapshot.sqlite.zst          catalog snapshot (fg cluster server)
├── groups/<group>.lance             row fragments (source rows, 1→N children, copies, system rows)
├── edges/<edge>/<group>.lance       computed cell runs for one column over one group
├── blobs/<id & 0xff:02x>/<id:016x>.pack   blob packs with an index in the tail
├── blobs/<hash>.blob                blobs over 4 MiB
├── deletions/<hash>.roaring         deletion bitmaps over 4 KiB
└── runs/<run>.parquet               run snapshots over 4 KiB (.cbor when a pin spills one)
```

Each `.lance` object is a single Lance v2.2 file, not a Lance dataset directory. A group key is derived from the table id and file id (`Key::derive(Group, [table, file])`), so groups are immutable but not content-addressed; edges are keyed by the column's edge hash (from `canon_fn` and the inputs, see [caching.md](caching.md)) and the group. Files carry key-map tails (`FGLM`) that map `_id` hashes or cell keys to rows. `fg.calls`, `fg.logs` and `fg.errors` are system tables stored as groups like any other table. Data rows carry `_id`, `_pos`, `_parent` and `__fg_*` internal columns; SQL hides system columns from `*` (see [sql.md](sql.md)).

Blob values up to 64 KiB stay inline in their column. Larger blobs go into packs of up to 64 MiB written by the node publisher (individual entries up to 4 MiB); a blob over 4 MiB is a standalone `.blob` object. Workers read blobs lazily through a `Path`-like object: from the local `blobs/` directory with `pread` when the store is local (`FG_PACK_DIR`), otherwise through ranged `BlobGet` requests with 256 KiB read-ahead doubling to 2 MiB.

Code: `crates/fg-model/src/edge.rs`, `crates/fg-node/src/storage.rs`, `crates/fg-node/src/blobs.rs`, `crates/fg-store/src/store.rs`, `crates/fg-store/src/lance_write.rs`, `python/fieldgraph/blob.py`

### The catalog

The catalog is one SQLite database (WAL, `synchronous=NORMAL`, one connection, 10 s busy timeout) holding two schemas:

- the Value-Edge tables changed only by commit ops: `sources` (groups per source table with deletion bitmaps), `supergroup_done` (done bits per 256 groups), `refs`, `tags`, `fn_keep`, `pack_redirect`, `tombstones`, `cache_pins`, `edge_hits`, `runs`, `commit_meta` (last seq, epoch) and others;
- the metadata tables: `jobs`, `ops`, `chains`, `links`, `values`, `packs`, `nodes`, `workers`, `tokens`, `secrets`, `stores`, `edges`, `projects`, `counters`, `meta`.

Table definitions, heads, versions, file lists, recipes and coverage are held in memory (`SessionMem`) and rebuilt from `sources` when the catalog opens; after a reopen `fg.tables` and `fg.versions` show synthesized values (kind `editable`, version 1). `fg-model` ships a Postgres version of the metadata schema, but no code opens a Postgres catalog.

Code: `crates/fg-coordinator/src/catalog.rs`, `crates/fg-coordinator/src/catalog_put.rs`, `crates/fg-coordinator/src/frag_cache.rs`, `crates/fg-store/src/schema.sql`, `crates/fg-model/src/sql/`

### The commit log

Every catalog change that must survive is a `CommitRecord{seq, epoch, timestamp, ops}` encoded as CBOR at `_commits/<seq:012>.cbor`. The writer stages the record under the commit lock (validating CAS and tombstones, spilling large deletion bitmaps), PUTs it with create-only semantics, then applies it in one SQLite transaction. If the object already exists the commit fails as "fenced". Ops include `AppendSource`, `DeleteRows`, `CompactSource`, `SetSupergroupDone`, `RecordRun`, `Tombstone`, `SetRef`, `DeleteRef` and `EpochFence`. Opening a catalog for takeover replays every `_commits/` object above the local `last_commit_seq` and writes an `EpochFence` at the next seq.

Code: `crates/fg-store/src/commit.rs`, `crates/fg-store/src/lance_write.rs`, `crates/fg-store/src/compact.rs`, `crates/fg-model/src/edge.rs`

### Coordinator lease on the store

`fg cluster server` owns its store through `_coordinator.lock`, a JSON object with `coordinator_id`, `host`, `addr`, `pid`, `started_at`, `renewed_at` and `ttl_s` (30). It is taken by conditional create, or by conditional replace when the holder's lease has expired, is the same coordinator id, or `--force-takeover` is given; a live foreign lease is refused with the holder's identity. A heartbeat task checks every second and renews every 10 s by a conditional PUT at the version it last wrote; a lost race marks the lease lost, and the holder also stops when 25 s (TTL − 5 s margin) pass without a renewal. Stores without conditional replace (the local file system) read the lock back before overwriting. A clean shutdown deletes the lock if this holder still owns it.

Code: `crates/fg-store/src/lease.rs`, `crates/fg/src/server.rs`

### Catalog snapshots and recovery

`StoreCatalog::snapshot_sqlite` runs `VACUUM INTO` a temporary file while holding the commit lock, compresses it with zstd level 1 on a blocking thread, PUTs `_catalog/snapshot.sqlite.zst`, and deletes `_commits/` objects below the snapshot's seq. It skips the upload when nothing changed. Only `fg cluster server` calls it (every `--snapshot-interval`, and on clean shutdown); in local mode `_commits/` is never truncated.

Recovery happens when a process opens a catalog path that does not exist: it downloads and unpacks the snapshot (if any), opens it, replays newer `_commits/`, and writes an `EpochFence`. Because metadata tables are not in the commit log, a host that restores without a snapshot recovers sources, refs and other Value-Edge state but not job history (unverified: read from the code, not exercised).

Code: `crates/fg-store/src/fleet.rs`, `crates/fg-coordinator/src/catalog.rs`, `crates/fg/src/server.rs`

### Maintenance

After a round advances a table, if at least 8 of its live fragments hold fewer than 8,192 rows each and no open lease writes cells into them, the coordinator leases a compaction (`SystemOp::Compact`) of those fragments to a node, which rewrites them and publishes the result like any part. Garbage collection runs only when requested (`fg store gc`, `drop cache`, dollar-priced cache GC); it honours `FG_RETENTION` (default 7 days), pinned jobs, heads read by running leases and a lease-TTL grace. Details are in [caching.md](caching.md).

Code: `crates/fg-coordinator/src/system.rs`, `crates/fg-coordinator/src/gc.rs`, `crates/fg-coordinator/src/admin.rs`, `crates/fg-store/src/cache_gc.rs`

## Resources

**Limits.** At start a node reads `/proc/meminfo`, available parallelism and its cgroups. For cgroup v2 and v1 it walks from the process's cgroup up to the root and takes the tightest `cpu.max` (or `cpu.cfs_quota_us / cpu.cfs_period_us`) as fractional CPUs and the tightest `memory.max` (or `memory.limit_in_bytes`) as memory. If no cgroup is writable it prints `INFO no writable cgroup: ram= is enforced by watching worker process trees`. Usage and throttling counters are not read.

**GPUs.** The GPU count is the number of entries in `/proc/driver/nvidia/gpus`, cut to the valid prefix of `CUDA_VISIBLE_DEVICES` (stopping at the first empty or negative entry). A worker is a GPU worker when its definition asks for `gpu`/`vram`, its profile is `gpu`, or it is an implicit worker on a GPU node.

**Worker sizing.** When no worker definition lists an op, a 1→1 stage takes its slot count and per-process memory from the node's limits and the profile (`fg.op(profile=)`, default `gpu` on GPU nodes, else `cpu`); a defined worker with `cpu <= 1` and no GPU still gets the thread variables:

| Profile | Processes | Memory per process | Threads per process |
| --- | --- | --- | --- |
| `io` | min(2 × CPUs, 128) | min(2 GiB, budget / processes) | floor(CPUs / processes), at least 1 |
| `cpu` | CPUs | min(4 GiB, budget / processes) | same |
| `gpu` | GPUs (refused on a node with no GPU) | budget / processes | same |

The thread count is exported as `OMP_NUM_THREADS`, `MKL_NUM_THREADS`, `OPENBLAS_NUM_THREADS`, `NUMEXPR_NUM_THREADS` and `RAYON_NUM_THREADS`. When a node runs more worker processes than its `io` count, idle ones are stopped, oldest first.

**Memory watcher.** Every 250 ms the node sums the RSS of each worker's process tree. A worker over its own `memory=` limit is killed, and while the total exceeds the node budget the largest workers are killed; either kill is reported as OOM and enters the split-and-retry path. The same tick feeds the pressure gate, and every second it reaps zombie descendants.

**Idle timeouts.** A pooled idle worker is stopped after 60 s (`FG_WORKER_IDLE_MS`); GPU workers after `FG_GPU_WORKER_IDLE_MS`, default min(general, 15 s), so VRAM is freed between models.

**Environments.** A worker definition with `env = "<dir>"` gets its own virtualenv: the node runs `uv sync --no-config --frozen --no-install-project --no-python-downloads [--offline] [--python <client python>] --project <dir>` into `<node dir>/envs/<hash of uv.lock>`, then links the client's `fieldgraph` package (and its dependencies) into it, or installs `blake3 pyarrow numpy` when the Python minor version differs. Without `env`, workers use the client's Python: `sys.executable` from Python, or for the CLI `FG_PYTHON`, then `$VIRTUAL_ENV/bin/python3`, then the nearest `.venv/bin/python3` or `python/.venv/bin/python3` above the working directory or the `fg` binary, then `python3`. `docker://` environments are refused.

Code: `crates/fg-node/src/budget.rs`, `crates/fg-node/src/gpu.rs`, `crates/fg-node/src/host.rs`, `crates/fg-node/src/procs.rs`, `crates/fg-node/src/env.rs`, `crates/fg-node/src/env_uv.rs`, `crates/fg-embed/src/config.rs`

## Observability

| Source | Written by | Content |
| --- | --- | --- |
| `fg.calls` | node publishers (system table, committed with the job's rounds) | One row per worker call: op, op and call keys, attempt, start/finish, status, rows in/out/cached, worker and transfer seconds, peak RAM/VRAM. |
| `fg.logs` | node, from captured worker stdout/stderr | job, op, worker, process, time, stream, line. |
| `fg.errors` | node and coordinator | Row failures with type, message and traceback; job failures as `JobFailed`. |
| `fg.edges` | coordinator at job end, from node `EdgeTime` counters | Per job edge: upstream, downstream, op, label (`1→1`, `1→N`, `sql`, `stream`), rows in, queued, read, starved, saturated and blocked seconds. |
| `fg.nodes`, `fg.workers` | coordinator, from `Hello` and `Beat` | Node capacity and version; worker processes, host, transport (`memfd` or `tcp+tls`), status. |
| `fg.jobs`, `fg.ops`, `fg.refs`, `fg.values` | coordinator | Job records with `.tlane`/`.trun`/`.tvar` snapshots, op definitions, refs, N→1 values. |

The coordinator keeps a meter per job and op: committed counts sampled at most every 5 s for 15 minutes, giving 5- and 15-minute rates, an ETA from the 5-minute rate and known totals, and `STALL DETECTED` when an active op has not committed for 60 s. `fg status <job>` prints the job state and this progress table; `fg cluster top` counts `fg.workers` rows by status (refreshing every 2 s on a terminal); `fg cluster nodes`, `fg job errors` and `fg job graph` are fixed queries over the system tables (see [cli.md](cli.md) and [sql.md](sql.md)).

Node beats carry worker states and session RSS, but the CPU, GPU and per-lease row and queue fields are sent as zero. `fg.workers` rows are not cleared when a local host process exits, so `fg cluster top` can count workers that no longer exist.

Code: `crates/fg-node/src/records.rs`, `crates/fg-node/src/tmpdir.rs`, `crates/fg-coordinator/src/metrics.rs`, `crates/fg-coordinator/src/sys_tbl.rs`, `crates/fg-coordinator/src/edges.rs`, `crates/fg/src/views.rs`

## Designed but not implemented

These requirements appear in `docs/architecture.md`, `docs/design.md` or `docs/value-edge-model.md`; the code does not implement them:

- Catalog snapshots as `_catalog/snapshots/<seq>.sqlite.zst` with `_catalog/head.json` advanced by conditional write, online backup in 64-page steps, `PRAGMA quick_check` before opening, snapshots by commit count, and restore when the local catalog is older than the snapshot. The code keeps one `snapshot.sqlite.zst`, made with `VACUUM INTO` under the commit lock, restored only when no local file exists.
- Catalog snapshots and store lease in local mode.
- `FG_CATALOG` to select another catalog, and a Postgres catalog.
- Docker and k3s packaging of nodes: the repository has no image or manifest, `fg cluster node --runtime` is accepted and ignored, and `docker://` worker environments are refused with a hint to run `fg cluster node` inside the image. `fg cluster node --memory` is also accepted and never applied.
- A join token carrying an encrypted secret-key bootstrap (join URIs are `fg-join:<token>@<addr>/<pin>`).
- The coordinator relay for clients that cannot reach a node (`fg_link::relay` has no caller).
- Distinguishing loopback from remote TCP keepalive in production.
- Reading cgroup usage and throttling.
- CUDA IPC device-ref routing between workers (`gpu::Pins` is compiled only for tests).
- `batch(wait=)` (`max_wait_ms` is never read by the node).
- Background GC on an interval.
- The size-based fragment rules of `docs/architecture.md` §6 (64 MiB / 65,536 / 2,097,152-row flush targets, 2–4 M-row compaction targets, 32 MiB blob packs): fragments are sealed at each publish and packs fill to 64 MiB.
- From the Value-Edge model: content-addressed groups, composed `masks/`, `stats/`, write-time `.epack`s, `index/<canon_fn>/` and `_id` LSM indexes, group compaction and sparse pack repacking, and removing table/recipe/coverage state from the catalog (it moved to process memory instead). The functions for several of these exist in `fg-store` (`write_mask`, `write_supergroup_stats`, `compact_source_groups`, `repack_sparse_*`, `write_id_lsm`) but nothing outside tests reaches them.
- Read-only FUSE access to blobs (`fuser` is only a feature-gated dependency).

Code: `docs/architecture.md`, `docs/design.md`, `docs/value-edge-model.md`
