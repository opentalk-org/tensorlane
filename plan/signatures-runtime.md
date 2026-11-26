# Signatures of the runtime parts of the rewrite (2026-11-25)

This file lists the full signature of every planned struct, enum, trait, function and method
in `fg-coordinator`, `fg-node`, `fg-ui`, `apps/fg`, `apps/py` (`_native`) and the Python
package `next/python/fieldgraph/`. A coder writes the bodies from it without inventing an
interface. It follows `plan/README.md`. Nothing was run to write it.

`plan/spec.md` §6-§9 point here for their types ("Types (signatures:
`plan/signatures-runtime.md`)"). Types of fg-core, fg-protocol, fg-graph and fg-store come from
`plan/signatures-base.md` and `plan/signatures-store.md`, and are named here by full path.

## How to read it

- **Sources.** These are `plan/interfaces.md` §1.2-§1.3 (files and budgets), §2.5-§2.7 (given
  signatures), §3 (messages, `Request` methods), §5 (commit path), §6 (feature map), §7
  (reused/rewritten/deleted), §8-§9; `plan/open-fixes.md`; `plan/spec.md`;
  `python/fieldgraph/__init__.pyi`; and today's code for every item marked kept.
- **Precedence.** `plan/spec.md` wins over this file, and this file over every other source.
  Where sources disagreed, the decision is folded into the item's own text.
- **One section per file**, in the row order of interfaces.md §1.2 (coordinator, node, ui, apps/fg,
  apps/py) and §1.3 (Python). Each section gives the file's budget and origin, then a code
  block. Every item has exactly one `///` (Rust) or `#` (Python) line before it, which says:
  - what the item does, with its inputs and outputs;
  - its errors, and when they happen;
  - the plan rule it implements;
  - the requests it makes (count, message or method, link);
  - its estimated line count `[est N]`.
- **Markers.**
  - "new:" means the signature is not in interfaces.md and was defined here.
  - "kept: path:line" means the signature is copied from today's code.
  - No marker means the signature is copied exactly from interfaces.md.
  - The code blocks hold the form to use. The cross-part decisions below are the forms several
    parts share.
- **Parts.** The parts were written in parallel and then reconciled against each other:
  - A is the coordinator.
  - B is the top-level node files.
  - C is the node execution core: mod, runtime, edge, reorder, util, worker, stage, row, expand,
    publish, cells.
  - D is the node execution variants: stream, resume, loops, follow, actor, view, writers, of.
  - E is ui, apps/fg and apps/py.
  - F is the Python package.

  C's `publish.rs` and `cells.rs` come after D's files to keep the §1.2 order. The per-part
  "Needs" and "Per-file sums" lists are at the end of this file.
- **Line estimates** count code without tests, as the budgets do (interfaces §1.2). A file more
  than 20% off its budget carries a `FLAG:` line with the reason.

## Cross-part decisions

Forms shared by several parts (all also in `plan/spec.md`). A coder follows these forms.

1. **`Variant` trait** (`fg_node::execution::stage`, part C; spec §7 "Types").
   - Shape: `#[async_trait] pub trait Variant: Send + Sync`.
   - `misses(&self, ..)`, `call(&self, ..)` and `take(&self, ctx: &Ctx, input: &str, msg: &Msg) ->
     Result<Option<Vec<Unit>>>` all take `&self` (default for `take`: `Ok(None)`).
   - `hits(&self, ctx, rows, probe: &Probe) -> Result<Produced>` has a default.
   - `end(&mut self, ctx: &Ctx, out: &Outlets) -> Result<()>`.
   - Receivers are `&self` because units run concurrently. Every variant in part D says which
     of its fields sit behind a lock or an atomic.
   - `Produced` gains `entries: Option<RecordBatch>`.
2. **`Outlets`** is `Clone`. Every method takes `&self` with no `ctx`: `write`, `send`, `cells`,
   `deletes` and `end(self)`. The reader edges end when the last clone drops. Variants that emit
   over time (sources, N→M calls, actors, followers) hold their own clone.
3. **`NodePublisher::drop_after(&self, call: &str, pos: u64) -> Option<Part>`**. The
   stage helper is `resume::drop_after(.., out) -> Result<Option<Part>>`.
4. **`ControlPlane`** (spec 3.32): `committed() -> broadcast::Receiver<Notice>` with
   `Notice = Arc<(Committed, Option<Body>)>`; `head(..) -> BoxFuture<Result<(InputHead, Body)>>`;
   `publish(p, inline: Vec<Option<RecordBatch>>, body: Body)`; `progress(job, generation, op, p)`
   cumulative, the latest replaces.
5. **`NodeRuntime`** (part C).
   - `new(tables, sql, pool, budget, config, dial: Arc<dyn Dial>)` takes six arguments. The
     `Dial` trait is in part C and is implemented for `NodeHost` in `peers.rs`, part B.
   - `run(lease, body, graph, control, to)`; the graph comes from `NodeHost::graph_for`.
   - `pushed(&self, job: &str, generation: u64, edge: &EdgeId, from: &str, msg: Option<Msg>) ->
     Result<bool>`. `None` is the end message; `true` means an `Ack` is due.
   - It also has `shrink`, `units_left`, `edges_down` and `add_blobs`, and the field `actors`.
6. **`Msg`** lives in `fg_protocol` (signatures-base: fg-graph `LiveLog::push(&Msg)` needs it),
   with `fragment: Option<FragmentRef>`. `execution/edge.rs` re-exports it.
7. **`ProjectHost`** (part A).
   - `call(method, args: &RawValue, body)` is the one dispatch of project methods; `server.rs`
     calls it for client connections and `_native` calls it in test mode (spec 8.0).
   - `declare(&self, spec) -> Result<Declared>` with `fg_protocol::control::Declared`.
   - `open_store(&self, table: &str, uri: &str) -> Result<Option<String>>` returns the store
     root.
   - `plan(&self, req, body: Option<RecordBatch>)`: the body carries the call-site pickles in
     both modes, so test mode does not call `put_blob_bytes` first.
   - `table_kind(&self, table) -> Option<String>` is sync. It returns "editable", "op_output",
     "view", "of" or "actor".
   - `call_result(&self, key_base) -> Result<Option<Vec<u8>>>`.
   - `close(&self) -> Result<()>` drains catalog transactions in flight. It is called on
     `Runtime` drop, by the atexit hook and by local `fg gc`.
   - Test mode: `Runtime::new` opens the `Catalog`, then calls `ProjectHost::open`, which opens
     the store itself.
8. **Python `Backend`** (one `_native` class; `_native.Runtime(...)` and `_native.Client(...)`
   return it, spec 8.0):
   - `put_blobs(paths, hashes: list[str | None]) -> list[str]` (spec 5.59); `put_blob` is
     gone, `put_blob_bytes` kept; `BundleMissing`, `SEED` and `HANDLES` exported.
   - `declare(spec_json) -> tuple[str | None, bool]`.
   - `open_store(table, uri) -> str | None`.
   - `submit(request_json, call_sites: bytes) -> str`.
   - `table_kind(table) -> str | None` and `secret(name) -> str | None`.
   - `call_result(key_base) -> bytes | None`.
   - `actor(name, op_json, idle_s, handle, bundle, send) -> ActorLink` (spec 9.5).
   - `ActorLink.call(method, args: bytes, hash: str) -> ActorReply`, where `ActorReply.result()`
     returns `("value" | "raised", reader)`. The `Sent` class of interfaces §2.7 is gone.
9. **Seal key** (spec 6.47). The coordinator makes a 32-byte sealing key per node at `join` and
   returns it in the join reply; the node keeps it in memory and unseals with
   `fg_core::seal::unseal`. Test mode: `_native` draws one key per process and passes it to
   `lease_local(planned, seal_key)`.
10. **`RowStream`**. Outside a loop it is `RowOp::with_stream`; inside a loop
    (`plan.loop_of(node)` is set) it is `StreamOp`.

---

## Part A: `next/crates/coordinator` (fg-coordinator)

Sources: `plan/spec.md` §1, §3 (3.7-3.12, 3.17, 3.20, 3.30-3.37), §5 (5.44, 5.49-5.53, 5.59),
§6 (all), §13; `plan/dedup.md` items H5, H10, C1, C3, C5, C8, C11, C16, D1, D10 (as spec now
states them); `plan/interfaces.md` §2.5 (:1502-1642, the first form of these signatures);
`plan/signatures-base.md`, `plan/signatures-store.md` for the types named; today's
`crates/coordinator/src/*`. spec.md wins over every other file (README "Which file wins"); where
the signatures of fg-protocol or fg-store differ from spec, the spec form is used here and the
difference is listed in "Needs from other files (part A)".

Path prefixes used below: `C/` = today's `crates/coordinator/src/`. Every fg-core, fg-protocol,
fg-graph and fg-store path is written in full.

Lease model used in every file below (spec 6.26): a lease is one node's share of one job, every
stage set of the job placed on that node, under one generation from the server-wide counter
(5.53). Per job the coordinator keeps in memory a `LeaseRecord` per generation, the route table
(`Vec<LeaseRoute>` of running leases) and the fence state of each generation (the publisher's
`JobPub`, 6.5). Nothing of a lease is durable. One fence path, `Publisher::fence` (6.27 steps
1-2), serves cancel, re-lease and hand-off; re-lease then plans from committed state like a
restart (6.27 step 3, 6.32 step 4) and leases whole (step 4).

Common imports assumed in every file (not counted): `std::{collections::*, sync::{Arc, Mutex},
ops::Range, path::{Path, PathBuf}, time::{Duration, Instant}}`, `tokio::sync::{broadcast, watch,
oneshot, Notify}`, `futures::future::BoxFuture`, `arrow_array::RecordBatch`, `bytes::Bytes`,
`fg_core::{Error, Result, Key}`, `serde::{Serialize, Deserialize}`, `serde_json::Value`, and
`Statement`, the AST type that `fg_store`'s one `parse` returns (signatures-store.md:2026).

---

### `next/crates/coordinator/src/lib.rs`
Budget 20 (spec §6 "Files"), from `C/lib.rs`. Modules and re-exports; the external callers are
`crates/ui/src/lib.rs:70` and `apps/fg/src/lib.rs:400` (`graph`), `apps/fg/src/lib.rs:534`
(`Server`, `ServerOptions`), `:826`, `:843` (`secrets::SecretStore`), `:875` (`known_stores`),
`apps/py/src/runtime.rs:11` (`ProjectHost`, `JobOutcome`).

```rust
/// kept: C/lib.rs:1-5. Crate docs and `#![recursion_limit = "256"]`. [est 4]
#![recursion_limit = "256"]
/// new: one line per module; `secrets` stays public as today (C/lib.rs:11). [est 13]
mod actors; mod host; mod jobs; mod leases; mod nodes; mod placement; mod plan; mod publish;
mod server; mod streaming; mod version; pub mod secrets;
/// new: the public surface (types other crates name). [est 3]
pub use host::{ProjectHost, StoredRecipe, CounterBlock, graph, draw};
pub use jobs::{JobOutcome, JobStatus, OwnerLock, job_progress_json}; pub use plan::{Planned, Uncovered, RunningCalls};
pub use publish::{Publisher, Recovered, FenceWhy}; pub use server::{Server, ServerOptions}; pub use nodes::known_stores;
pub use leases::partition_leases;
```

Sum: 20 lines vs budget 20 (0%).

---

### `next/crates/coordinator/src/host.rs`
Budget 315 (spec §6 "Files"), from `C/host.rs` (1,676) and `C/diagram.rs` (515; interfaces.md:2757
sends the diagram calls here). `ProjectHost`: one project's store, catalog, tables, heads, SQL;
the one dispatch of project-scoped client methods (`call`, spec 8.0, dedup D1); edits, `drop`,
`stored_recipes`, definitions, blob and bundle routes, `blob_rows` (5.59), `head` for job refs,
`ControlPlane` in test mode, the diagram glue.

```rust
/// One project on the coordinator (or in the client process in test mode); one commit path (spec §1 "Commit path"). [est 26]
pub struct ProjectHost {
    pub name: String,
    pub store: Arc<fg_store::layout::Store>,
    pub tables: Arc<fg_store::tables::Tables>,
    pub catalog: fg_store::catalog::Catalog,
    pub committer: Arc<fg_store::commit::Committer>,
    pub coverage: Arc<Mutex<fg_store::coverage::Coverage>>,
    pub sql: Arc<fg_store::sql::SqlEngine>,
    pub blobs: Arc<fg_store::blobs::Blobs>,
    pub jobs: Arc<crate::jobs::JobRecords>,
    pub publisher: Arc<crate::publish::Publisher>,
    pub id_pages: Option<Arc<fg_store::disk::IdPages>>,       // cluster only (spec 5.2)
    pub running_calls: crate::plan::RunningCalls,
    pub positions: CounterBlock,                                // (project, "pos"), 2^40 per block (spec 5.53)
    pub generations: Option<CounterBlock>,                      // test mode only: ("", "generation"), 2^20; the cluster's is Server.generations (5.53)
    pub partitions: u32,                                        // P, loaded once at open (spec 6.30); every lease carries it
    pub notify: broadcast::Sender<fg_protocol::control::Notice>,  // capacity 1,024; the Publisher sends; Server routes (`route_committed`); test mode: `ControlPlane::committed` subscribes (spec 3.32)
    pub revoked: broadcast::Sender<String>,                     // secret names removed; Server pushes `SecretRevoked` (6.47)
    pub pages: broadcast::Sender<(String /* table or cache:<op> */, fg_protocol::control::IndexPages, Bytes /* lookup */)>,  // new segments; Server pushes `IndexPages`
    pub test_mode: bool,
    pub catalog_url: String,                                    // kept C/host.rs:124 (`Catalog::url`, Needs): test mode's `_running` dir
    kinds: std::sync::RwLock<HashMap<String, String>>,          // table → catalog kind ("editable", "op_output", "view", "of", "actor"; C/coordinator.rs:705-716), loaded at open, updated by declare/plan
    txns: tokio::sync::Mutex<tokio::task::JoinSet<Result<()>>>, // catalog transactions begun and not yet committed (spec 6.14, 6.23); `close` drains them
    gc_lock: tokio::sync::Mutex<()>,                            // kept C/host.rs:132: retention runs never overlap
}

/// new: a durable counter block (spec 5.53): values handed out only below the durable end; the next block reserved in the background at 3/4 used. [est 8]
pub struct CounterBlock {
    catalog: fg_store::catalog::Catalog,
    project: String,                       // "" for generation
    name: String,                          // "pos" | "generation"
    size: u64,                             // 2^40 | 2^20
    state: Mutex<(u64 /* next */, u64 /* durable end */, Option<Range<u64>> /* next block, reserved ahead */)>,
    refill: Mutex<Option<tokio::task::JoinHandle<Result<Range<u64>>>>>,
}

impl CounterBlock {
    /// new: reserves the first block (`Catalog::reserve_block`) before the host or server reports ready (5.53). Errors: Catalog. Requests: 1 synced catalog txn. [est 8]
    pub async fn open(catalog: fg_store::catalog::Catalog, project: &str, name: &str, size: u64) -> Result<Self>;
    /// new: n consecutive values; starts the background reserve at 3/4 used; waits only if a block is exhausted before its successor is durable. Requests: none on the path. [est 20]
    pub async fn take(&self, n: u64) -> Result<Range<u64>>;
}

/// The definition-time row of a stored recipe, one per column (spec §6 "Types"). [est 3]
pub struct StoredRecipe { pub column: String, pub recipe: Key, pub node: String, pub call_site: Option<Key>, pub job: String, pub rows: u64 }

impl ProjectHost {
    /// Takes the catalog the caller opened (`Catalog::open(url)`, signatures-store.md:1644) and opens the store itself (`Store::open`; test mode `check_not_claimed`, 6.2) and `Blobs::new(store, None)` (the coordinator fetches no blobs from peers); loads coverage and table kinds; reserves the `pos` block (and in test mode the `generation` block) before ready (5.53); loads P once by `Catalog::partitions(project, None)` (the stored value, 1024 when none; `Server::project_in` stores `FG_PARTITIONS` first when it creates the project, 6.30); `Publisher::new(committer, notify, deps)` then `Publisher::recover` over every table (6.33) and the lost catalog rows written; opens IdPages and starts `refill`, ready without waiting (6.32 step 5). Errors: Storage, Catalog, Definition (stored P invalid). Requests: 1 synced catalog txn per counter, then 6.33's 2 CS steps and one LIST per table, all tables in parallel. [est 34]
    pub async fn open(project: &str, store_uri: &str, cache_dir: &Path, catalog: fg_store::catalog::Catalog,
                      creds: Option<fg_store::credentials::Credentials>, budget: fg_core::memory::Budget) -> Result<Arc<Self>>;
    /// new (spec 8.0, dedup D1): the one dispatch of the project-scoped client methods, called by `Server::client_call` on a cluster and in process by `_native` in test mode. Arms (each one or two lines, typed args read by the fg-protocol argument helper, dedup C1): `open_store`, `define_view`, `status`, `wait`, `pin`, `progress`, `call_blob`, `table_kind`, `register_worker`, `secret`, `set_secret`, `remove_secret`, `job_graph`, `job_code`, `delete_recipe`, `store_uri`, `append`/`update`/`delete` (rows in `body`; `Server` first joins an `upload` stream into the body, 3.28), `sync_literal`, `declare`, `upload_bundle`, `stored_recipes`, `sql` (catalog-only, 8.2), `gc` (args `target: Option<String>`, `retention: Option<String>`, read by the argument helper as JSON fields; `gc(target, fg_store::gc::retention(retention)?)`, spec 3.33, 5.55), `drop`, `draw`, `graph`. Methods that need the server (`submit`, `cancel`, `use_store`, `remove_project`, `share`, `stop_worker`, `worker_cert`, `data_node`, `actor_open`, `fg update`) stay in `Server::client_call`; test mode's `_native` serves `submit`/`cancel` itself. Errors: per handler; unknown method → `Error{kind: Protocol}` "method removed". Requests: per handler. [est 45]
    pub async fn call(self: &Arc<Self>, method: &str, args: &serde_json::value::RawValue, body: Option<fg_protocol::control::Body>)
        -> Result<(Value, Option<fg_protocol::control::Body>)>;
    /// new (spec 6.23, 8.3): waits for every catalog transaction in flight (`txns`) and stops the counter refills; called by `_native` `Runtime` drop, its atexit hook and local `fg gc`. Idempotent. Errors: Catalog (first failed transaction). Requests: none beyond the transactions already begun. [est 8]
    pub async fn close(&self) -> Result<()>;
    /// kept: C/host.rs:893. This host as the test-mode `ControlPlane`. Requests: none. [est 3]
    pub fn control(self: &Arc<Self>) -> Arc<dyn fg_protocol::control::ControlPlane>;
    /// `TableSpec` → `Tables::declare`; typed columns → `Maintenance::AddColumns` via `Publisher::submit_batch`; `index=` → index batches; `store=` → `Maintenance::Move` (5.66). Returns `fg_protocol::control::Declared{kind: None /* editable */ | Some("op" | "view"), disk_cache}` (spec 3.31, 3.33 `declare`; kept from C/host.rs:904-922). Errors: Definition, TypeConflict. Requests: 1 manifest (+1 per index). [est 16]
    pub async fn declare(&self, spec: &fg_protocol::graph::TableSpec) -> Result<fg_protocol::control::Declared>;
    /// kept: C/host.rs:1045. Records the view in catalog `views`; `store` false is computed per job and its readers read its edge (spec case 4c.2). Errors: Definition. Requests: 1 catalog txn. [est 8]
    pub async fn define_view(&self, name: &str, sql: &str, params: &str, store: bool) -> Result<()>;
    /// kept: C/host.rs:928 (`-> Option<Arc<Store>>`), changed: returns the root string. Attaches `uri` through `Tables`, checks its store_id against catalog `stores`, records a new one, and records `table` → that store in the same catalog txn; returns the root, None for the project's own store. Errors: Storage, Definition (another store at that path). Requests: 1 catalog read (+1 txn) + the store's `_fieldgraph.json` GET. [est 13]
    pub async fn open_store(&self, table: &str, uri: &str) -> Result<Option<String>>;
    /// Editable append/update/delete (spec 6.17): `_pos` from `positions`, id check (5.21, 6.7), `write_edit`, then the manifest, through `Publisher::submit_edit`; returns the version. Errors: DuplicateId, NotFound (missing ids). Edits waiting on a cycle share the next one in receive order (6.17). Requests: ½ + 1 + 1 + ½ RTT. [est 12]
    pub async fn edit(&self, table: &str, edit: fg_store::tables::write::Edit) -> Result<u64>;
    /// Moved from the data node (spec 3.33 `sync_literal`): the diff, its parts through `Publisher::submit_parts`, the `literal-<hash24>` tag move (5.44). Errors: Definition. Requests: 2 CS (+1 tag). [est 12]
    pub async fn sync_literal(&self, table: &str, rows: RecordBatch, hash: Key) -> Result<Option<u64>>;
    /// new (spec 3.33 node `blob_rows`, 5.59): the `blobs.lance` location rows of one pack a data node wrote for a client upload, as one `blobs.lance` Append part (`Part.pack` = pack, `Part.inline` = rows) through `Publisher::submit_parts` (trigger 6.10 (d)); returns after the commit. Errors: Storage. Requests: data 1 + manifest 1 CS. [est 8]
    pub async fn blob_rows(&self, pack: &str, rows: RecordBatch) -> Result<u64>;
    /// `p.drop`: `fg_store::gc::drop_plan` then each `CommitBatch` through `Publisher::submit_batch`; job ids also delete tags. Errors: refusals of `__init__.pyi:216-227`. Requests: 1 cycle per touched table. [est 12]
    pub async fn drop(&self, name: &str) -> Result<()>;
    /// `del t[col]` at once (`py/graph/refs.py:273-279`): catalog recipe row removed; `Maintenance::DropColumns` once unused (UD049). Errors: NotFound. Requests: 1 catalog txn (+1 manifest). [est 10]
    pub async fn delete_recipe(&self, table: &str, column: &str) -> Result<()>;
    /// `p.gc(target)` (spec 5.55, 5.60): `fg_store::gc::collect(tables, catalog, project, target, retention, now, live: &Collect{live_files: Publisher::live_files(), live_versions})` under `gc_lock`; `retention` is the window the caller parsed (the `call` arm `gc`: `fg_store::gc::retention(args.retention)`, None → 7 days; local `fg gc`: the same over its own `FG_RETENTION`; `retain`: its own value) (`live_versions`: live leases' `InputHead.version`, running jobs' `jobs.inputs`, cursors of running calls, from memory), runs at once, each returned batch (kind `Gc`) via `submit_batch`. Errors: Storage. Requests: one LIST per table prefix + deletes. [est 14]
    pub async fn gc(&self, target: Option<&str>, retention: std::time::Duration) -> Result<fg_store::gc::Collected>;
    /// kept: C/host.rs:333-345. Parses the process's own `FG_RETENTION` once (`fg_store::gc::retention(std::env::var("FG_RETENTION").ok().as_deref())?`, as `C/host.rs:336`; a bad value is the returned error) and spawns the hourly `gc(None, retention)` (`fg_store::gc::GC_INTERVAL`). Requests: as `gc`. [est 8]
    pub fn retain(self: &Arc<Self>) -> Result<tokio::task::JoinHandle<()>>;
    /// Catalog-only SQL on the coordinator with the client's unplanned recipes (spec 3.33 `sql`, 8.2): the query is parsed once (`fg_store::sql::engine::parse`, 5.47); when `referenced_tables(&stmt)` are all catalog tables (`fg.*`) it runs here, else the reply names a data node. Errors: Sql. Requests: none to store for `fg.*`. [est 8]
    pub async fn sql(&self, query: &str, params: &fg_protocol::Params, recipes: &[fg_store::catalog::RecipeRow])
        -> Result<datafusion::physical_plan::SendableRecordBatchStream>;
    /// One request (spec 3.33 `stored_recipes`): catalog `recipes` ⋈ `job_graphs` ⋈ `calls`. Errors: NotFound. Requests: catalog reads only. [est 14]
    pub async fn stored_recipes(&self, table: &str) -> Result<Vec<StoredRecipe>>;
    /// `draw`: `fg_graph::diagram::describe` of `graph`; each box's `status` "current" / "data behind" (`Coverage::uncovered` non-empty) / "code behind" (in `PlanError::Stale`) from memory, O(nodes + edges) (4.7); rows sampled by `sample` (test mode by this host, cluster by a data node, one query for all boxes, spec 3.33 `draw`). Errors: Definition. Requests: 1 query. [est 7]
    pub async fn draw(&self, graph: &fg_protocol::graph::GraphSpec, rows: usize) -> Result<Value>;
    /// `graph`: the free fn `graph(&self.catalog, &self.name, &self.sql, job, rows)`. Requests: catalog reads + 1 sample query. [est 3]
    pub async fn graph(&self, job: Option<&str>, rows: usize) -> Result<Value>;
    /// Kept for `streaming/__init__.py:66`: the catalog kind string from `kinds` ("editable", "op_output", "view", "of", "actor"; spec §5 `TableKind`); None for an unknown table; sync because `kinds` is in memory. Requests: none. [est 4]
    pub fn table_kind(&self, table: &str) -> Option<String>;
    /// kept: C/host.rs:1519. The job's `GraphSpec` from catalog `job_graphs`. Errors: NotFound. [est 6]
    pub async fn job_graph(&self, job: &str) -> Result<fg_protocol::graph::GraphSpec>;
    /// kept: C/host.rs:1529. The job's `CodeRef` from catalog `job_code`. Errors: NotFound. [est 6]
    pub async fn job_code(&self, job: &str) -> Result<fg_protocol::graph::CodeRef>;
    /// kept: C/host.rs:1482, via `secrets::SecretStore::set`. Errors: Definition. Requests: 1 catalog txn. [est 5]
    pub async fn set_secret(&self, name: &str, value: &str) -> Result<()>;
    /// kept: C/host.rs:1495 + sends `name` on `revoked`, which `Server` turns into `SecretRevoked{project, name}` to every node holding a lease of the project. Errors: NotFound. [est 8]
    pub async fn remove_secret(&self, name: &str) -> Result<()>;
    /// kept: C/host.rs:1476. Client `secret` method (Backend.secret). Errors: Catalog. [est 4]
    pub async fn secret(&self, name: &str) -> Result<Option<String>>;
    /// kept: C/host.rs:1472 and C/server/calls.rs:316-323. Records a worker in `fg.workers`; with `code` (the process's `Hello.code`, spec 3.33, 7.27) first `CatalogTx::declare_code(project, w.name, code)`, in the same catalog txn. Requests: 1 catalog txn. [est 6]
    pub async fn register_worker(&self, w: &fg_store::catalog::WorkerRow, code: Option<&BTreeMap<String, String>>) -> Result<()>;
    /// changed from C/host.rs:1411 (test mode `put_blobs`, spec 8.0, 5.59): `Blobs::put_file` per path (a `known` hash adds no part), then `blob_rows` per pack; returns the hashes in path order. Requests: 1 PUT per pack + 1 cycle. [est 8]
    pub async fn put_blobs(&self, paths: &[PathBuf]) -> Result<Vec<String>>;
    /// kept: C/host.rs:1416. `put_blob` for bytes: `Blobs::put_pack` of one blob. [est 5]
    pub async fn put_blob_bytes(&self, bytes: Vec<u8>) -> Result<String>;
    /// kept: C/host.rs:1422 (test mode): `Blobs::path`. Errors: NotFound. [est 4]
    pub async fn blob_path(&self, hash: &str) -> Result<PathBuf>;
    /// kept: C/host.rs:1453. The result blob of the latest call with this key base (`Catalog::latest_call`). [est 6]
    pub async fn call_blob(&self, key_base: &str) -> Result<Option<String>>;
    /// kept: C/host.rs:1445. The bytes of `call_blob`. [est 5]
    pub async fn call_result(&self, key_base: &str) -> Result<Option<Vec<u8>>>;
    /// new (UA091, LJ004): stores a code bundle as a blob by its hash; `submit` names it. Errors: Definition (hash mismatch). Requests: 1 PUT + 1 cycle. [est 7]
    pub async fn upload_bundle(&self, hash: &str, bundle: Bytes) -> Result<()>;
    /// `store_uri` request and `Backend.store_uri`. [est 2]
    pub fn store_uri(&self) -> &str;
    /// Head at a version or job ref (spec 6.19): `VersionRef::Job` per table → the job's last version there from memory (`Publisher::job_version`, running and recent jobs), else the catalog `jobs.outputs`, else `jobs.inputs` (a table the job only read), "job is running" while it runs, else `VersionGone{job}` or "not a call"; `VersionRef::Call` per 6.43; `Version`/`Tag` from catalog `table_versions`; the manifest from the pinned copy (5.2), else one ranged GET; `calls_recent` adds its pending rows (5.50). Test mode: `InputHead.manifest` None = the shared head (3.36, dedup H10). Errors: NotFound, VersionGone, "job is running". Requests: 0, or 1 CS GET when the copy is missing. [est 24]
    pub async fn head(&self, table: &str, at: Option<&fg_protocol::VersionRef>) -> Result<(fg_protocol::control::InputHead, fg_protocol::control::Body)>;
}

/// The test-mode control plane: the node runtime calls the commit path in process (spec 3.32; one commit path, spec §1). [est 3]
impl fg_protocol::control::ControlPlane for ProjectHost {
    /// `Publisher::submit(p, inline, body)` with the batches as they are (no IPC encode in test mode, 3.32, dedup H10); the fence is the publisher's own `JobPub` (6.5). Errors: Fenced, DuplicateId, TypeConflict, BlobGone. Requests: none (in process). [est 5]
    fn publish(&self, p: fg_protocol::control::Publish, inline: Vec<Option<RecordBatch>>, body: fg_protocol::control::Body) -> BoxFuture<'_, Result<fg_protocol::control::PublishAck>>;
    /// `JobRecords::record_progress(job, generation, op, p)`: the latest cumulative value replaces the earlier one (3.32, dedup C3). Requests: none. [est 3]
    fn progress(&self, job: &str, generation: u64, op: &str, p: fg_protocol::control::Progress);
    /// `self.notify.subscribe()` (3.32 `Notice`). [est 2]
    fn committed(&self) -> broadcast::Receiver<fg_protocol::control::Notice>;
    /// `ProjectHost::head`. [est 4]
    fn head(&self, table: &str, at: Option<&fg_protocol::VersionRef>) -> BoxFuture<'_, Result<(fg_protocol::control::InputHead, fg_protocol::control::Body)>>;
    /// Catalog `jobs.status`, or "running" while a `JobRecord` is open. [est 5]
    fn job_status(&self, job: &str) -> BoxFuture<'_, Result<Option<String>>>;
    /// The job's cancel watch from `JobRecords` (a closed receiver reading true for an unknown job). [est 3]
    fn is_cancelled(&self, job: &str) -> watch::Receiver<bool>;
}

/// kept: C/diagram.rs:31, + `project` (signatures-store's `Catalog` getters take it). `fg graph` / `fg ui`: definitions (`job` None) or what `job` ran, via `fg_graph::diagram::{describe, merge}`; used by `crates/ui/src/lib.rs:70`, `apps/fg/src/lib.rs:400`. Requests: catalog reads + 1 sample query. [est 22]
pub async fn graph(catalog: &fg_store::catalog::Catalog, project: &str, sql: &fg_store::sql::SqlEngine, job: Option<&str>, rows: usize) -> Result<Value>;
/// kept: C/diagram.rs:63. Diagram of a `GraphSpec` not yet run. [est 5]
pub async fn draw(sql: &fg_store::sql::SqlEngine, graph: &fg_protocol::graph::GraphSpec, rows: usize) -> Result<Value>;
/// kept: C/diagram.rs:74, + `project`. Last run per node from catalog `job_graphs` (statuses and progress). [est 12]
async fn runs(catalog: &fg_store::catalog::Catalog, project: &str) -> Result<BTreeMap<String, Value>>;
/// kept: C/diagram.rs:227, + `project`. Every recorded job's graph merged (`fg_graph::diagram::merge`), minus dropped names (C/diagram.rs:131-160). [est 18]
async fn history(catalog: &fg_store::catalog::Catalog, project: &str) -> Result<fg_graph::diagram::Described>;
/// kept: C/diagram.rs:336 (with `cells` :423, `short_dtype` :465 folded in). One query for all boxes' sample rows (risks-fieldgraph R8). [est 24]
async fn sample(d: &mut fg_graph::diagram::Described, sql: &fg_store::sql::SqlEngine, rows: usize);
```

Sum: 506 lines vs budget 315 (+61%; `register_worker`'s `declare_code`, spec 7.27, 3).
FLAG: four groups have no share of the 315: `call` (45, the client dispatch moved here from
`server.rs` by spec 8.0, which shrinks `client_call`); the diagram glue of `C/diagram.rs` (81:
`graph`, `draw`, `runs`, `history`, `sample`; fg-graph holds no catalog, so it cannot go there);
the blob, bundle and literal routes (`put_blobs`, `put_blob_bytes`, `blob_path`, `call_*`,
`upload_bundle`, `sync_literal`, `blob_rows`: 60; spec 3.33, 5.59, 8.0); `CounterBlock` (37,
used here and by `Server` for generations). Without them host.rs is 280, under budget.

---

### `next/crates/coordinator/src/plan.rs`
Budget 600 (spec §6 "Files"), from `C/coordinator.rs` (2,173). `submit`: keep, stale-code check,
recipes, input and output heads, running calls, `JobPlan`; combined-writer choice, orphan-check
mark, rows in the lease; − legacy keys, − slice evaluation (moved to the node). The same
planning runs again from committed state for a re-lease and after a restart (`replan`, 6.27
step 3, 6.32 step 4). Also builds every `LeaseSpec` (cluster and test mode), since only the
project knows heads, coverage and caches. Planning errors are `fg_graph::checks::PlanError`.

```rust
/// What planning returns (spec §6 "Types"; `hits`: rows served from cache per op, for `fg.jobs` and `CallRecord.rows_cached`, 6.41). [est 6]
pub struct Planned {
    pub plan: fg_protocol::graph::JobPlan,
    /// None: nothing uncovered; the job's records go into the next `calls_recent` cycle (6.22).
    pub work: Option<Uncovered>,
    /// op → rows_cached.
    pub hits: BTreeMap<String, u64>,
}
/// Uncovered fragments per input table (Lance ids only, 5.36) and the stages that must run (spec §6 "Types"). [est 2]
pub struct Uncovered { pub fragments: BTreeMap<String, Vec<u64>>, pub stages: Vec<String> }

/// Running calls in memory (spec 6.4): a later job with the same call key waits for the call's end, then plans again. [est 4]
pub struct RunningCalls { calls: Mutex<HashMap<Key /* call key */, watch::Sender<bool /* ended */>>> }
impl RunningCalls {
    /// new: claims every key not running; returns the end watch of the first key already running, else None (all claimed). Requests: none. [est 12]
    pub fn claim(&self, keys: &[Key]) -> Option<watch::Receiver<bool>>;
    /// new: marks the calls of an ended job ended and wakes waiters. A re-lease keeps the claim (same job, same call keys, 6.27 step 3). [est 6]
    pub fn end(&self, keys: &[Key]);
}

/// new: what leases.rs decides for one lease; `ProjectHost::lease_spec` fills the rest of the `LeaseSpec`. [est 10]
pub(crate) struct LeaseShape {
    pub generation: u64,
    pub sets: Vec<fg_protocol::control::LeasedSet>,      // every stage set of the job on this node (6.26)
    pub routes: Vec<fg_protocol::control::LeaseRoute>,   // the job's whole route table, this lease included (7.8)
    pub positions: BTreeMap<String, Vec<fg_protocol::control::LeasedRange>>,  // per output table, producer ids kept across re-leases (6.27 step 3)
    pub placement: Vec<fg_protocol::control::Placement>,
    pub rerun: bool,                                     // an earlier generation of this job ran (5.19, 6.27 step 3)
    pub send_graph: bool,                                // false when the node's `Hello.graphs` or an earlier lease had `graph_hash` (6.37)
    pub seal_key: [u8; 32],                              // the node's join `seal_key` (6.47); test mode: the key `lease_local` is given
}

/// kept: C/coordinator.rs:194. Where the code of a stored column came from (stale-code check). [est 8]
enum Stored { Same, Changed { job: String, code: Key }, Unknown }

impl ProjectHost {
    /// `submit` (C/coordinator.rs:547), one path for both modes (cross-part decision 7): the body holds the submit's `RunRequest.blobs` rows (call-site pickles, 3.37), each stored as a blob first (`put_blob_bytes`, known hashes skipped); then `plan_at(req, None)`; a stored view whose call key has a `Succeeded` call row naming a kept version v is a hit committed as `Maintenance::Restore(v)` through `submit_batch` (6.41, no lease); claims running calls (6.4); records job (with `jobs.inputs`, 6.43), recipes, ops, identities, job_graph, job_code in one unsynced txn (5.54). Errors: PlanError (as Error::Planning text), VersionGone, BundleMissing (2.1). Requests: catalog reads; 0 store (heads in memory). [est 22]
    pub async fn plan(&self, req: fg_protocol::graph::RunRequest, body: Option<RecordBatch>) -> Result<Planned>;
    /// new (6.27 step 3, 6.32 step 4): the same planning again from committed state: `plan_at(req, Some(inputs))` with the job's `jobs.json` `inputs` (same call keys), current coverage, op caches and `CallPlan.resume` (recomputed, 3.37); records nothing; the caller sets `LeaseShape.rerun`. Errors: as `plan`. Requests: catalog reads only. [est 8]
    pub(crate) async fn replan(&self, req: &fg_protocol::graph::RunRequest, inputs: &BTreeMap<String, Value>) -> Result<Planned>;
    /// new: the planning both share (C/coordinator.rs:547-1000): index, keep=, stale-code check, recipes, heads (current, or the pinned `inputs`), external reads, streaming plan, call hits and resume points, uncovered set, `hits`, `JobPlan.declared` from `declared(graph)` (spec 7.27). Errors: as `plan`. [est 48]
    async fn plan_at(&self, req: &fg_protocol::graph::RunRequest, inputs: Option<&BTreeMap<String, Value>>) -> Result<(Planned, crate::streaming::StreamingPlan)>;
    /// Builds one node's `LeaseSpec` and its control body (spec 3.31 `LeaseSpec`): `sets`, `routes`, `partitions` = `self.partitions` (6.30), positions, inputs (filtered manifests of the leased fragments, 6.36), outputs, files, caches with tail keys, coverage, rows in the lease (6.35), credentials, secrets (each name the job's ops read unsealed with the coordinator key and sealed again under `shape.seal_key` with `fg_core::seal::{unseal, seal}`, 6.47), values, blobs; `graph` and `bundle` only when `send_graph` (6.37); `replace_children`; `Placement.start` via `placement::mark_start` (6.39). Errors: Storage. Rule: sizes 3.30. Requests: none (heads in memory). [est 50]
    pub(crate) async fn lease_spec(&self, plan: &fg_protocol::graph::JobPlan, shape: LeaseShape)
        -> Result<(fg_protocol::control::LeaseSpec, fg_protocol::control::Body)>;
    /// new: test mode's one home lease of the whole job: one `LeasedSet` per stage set in `SplitMode::Home` holding [0, P − 1], one route, positions from `positions`, a generation from `generations` registered by `Publisher::lease(job, g, the job's output tables, positions)` before the spec is returned; `InputHead.manifest` None = the shared head (3.36, dedup H10); secrets sealed under `seal_key`, which `_native` `Runtime` draws once per process (random 32 bytes) and gives its in-process node runtime as a cluster node gets it from `join` (6.47: one path for secrets); the graph always sent (6.37 does not apply). Errors: as `lease_spec`. [est 14]
    pub async fn lease_local(&self, planned: &Planned, seal_key: &[u8; 32]) -> Result<(fg_protocol::control::LeaseSpec, fg_protocol::control::Body)>;
    /// kept: C/coordinator.rs:327 minus the legacy branch (:382, :425-471 deleted, spec 3.37). `keep=`: per op the kept op key from catalog `kept`; errors as `PlanError::Keep*` in the order of spec 4.10 (`KeepGroup` new, before `KeepNotPerRow`); fg-graph's `check` raises none of them. [est 43]
    async fn kept_keys(&self, req: &mut fg_protocol::graph::RunRequest) -> Result<BTreeMap<String, Key>>;
    /// kept: C/coordinator.rs:494. The op key recorded for a stored op name. [est 22]
    async fn stored_op_key(&self, index: &fg_graph::index::GraphIndex<'_>, name: &str) -> Result<Option<Key>>;
    /// kept: C/coordinator.rs:1420. Stale-code check: a stored column whose code changed upstream → `PlanError::Stale{steps, run}`, each `StaleStep.rows` filled from held `Head.rows` (spec 4.11; no store request). Requests: catalog `codes`, `identities`. [est 90]
    async fn check_upstream(&self, index: &fg_graph::index::GraphIndex<'_>, plan: &fg_protocol::graph::JobPlan,
                            heads: &BTreeMap<String, fg_store::tables::Head>) -> Result<()>;
    /// kept: C/coordinator.rs:1765. [est 14]
    fn stored_code(writers: &[fg_store::catalog::Writer]) -> Stored;
    /// kept: C/coordinator.rs:1790. [est 20]
    async fn current_code(&self, index: &fg_graph::index::GraphIndex<'_>, table: &str, column: &str) -> Result<Option<Key>>;
    /// kept: C/coordinator.rs:1390-1410. Per op of `graph`, the code version its workers' processes declared last (catalog `declared`, connected or not); two versions for one op → `Error::Planning("op <op>: its workers declare different code versions ..")`. `plan_at` puts the map in `JobPlan.declared` (spec 7.27). [est 14]
    async fn declared(&self, graph: &fg_protocol::graph::GraphSpec) -> Result<BTreeMap<String, String>>;
    /// kept: C/coordinator.rs:1818. Editable tables re-read live (C7 via `GraphIndex::editable_reads`). [est 18]
    async fn reopened_editable_reads(&self, index: &fg_graph::index::GraphIndex<'_>, listed: &BTreeSet<String>) -> Result<BTreeSet<String>>;
    /// Pinned external snapshots → `Inputs.versions` under the SQL name and `jobs.inputs`; unpinned in a stored view → `PlanError::ExternalUnversioned` (1 metadata request on the refusal path only). Rule: spec 6.38. [est 20]
    async fn external_inputs(&self, index: &fg_graph::index::GraphIndex<'_>, versions: &mut BTreeMap<String, u64>) -> Result<()>;
    /// Heads of every table the plan reads or writes: current heads from `Tables` memory, or with `inputs` the pinned versions (`Tables::open` at that version, its manifest copy, 5.2). Requests: 0 after open for current heads; pinned: 0, or 1 CS GET per missing copy. [est 12]
    async fn read_heads(&self, tables: &BTreeSet<String>, inputs: Option<&BTreeMap<String, Value>>) -> Result<BTreeMap<String, fg_store::tables::Head>>;
    /// `Coverage::uncovered` per (input table, consumer) at the planned versions; None when every listed cell is covered (hit-only, 6.22); O(uncovered) (5.36). [est 22]
    fn uncovered(&self, index: &fg_graph::index::GraphIndex<'_>, plan: &fg_protocol::graph::JobPlan,
                 heads: &BTreeMap<String, fg_store::tables::Head>) -> Option<Uncovered>;
    /// Combined-writer choice: which op of a (table, fragment) writes the combined op file (spec §6 "Files": plan.rs). [est 14]
    fn combined_writers(&self, index: &fg_graph::index::GraphIndex<'_>, plan: &mut fg_protocol::graph::JobPlan);
    /// Per 1→N op, the fragments whose parents may already have committed children (`LeaseSpec.replace_children`, 5.19). [est 12]
    fn replace_children(&self, plan: &fg_protocol::graph::JobPlan, heads: &BTreeMap<String, fg_store::tables::Head>) -> BTreeMap<String, Vec<u64>>;
    /// new: `LeaseSpec.orphans` (spec 7.2): each 1→N child table whose parent has a Delete or Update `table_versions` row above the parent version in `jobs.inputs` of the last job that wrote the child. Errors: catalog errors. Requests: 1 catalog read per 1→N op (local SQLite). [est 14]
    async fn orphans(&self, plan: &fg_protocol::graph::JobPlan) -> Result<BTreeSet<String>>;
    /// The job's records in one unsynced txn (5.54): `jobs` (status running, `inputs` JSON values, 6.43), `recipes`, `ops`, `identities`, `job_graphs`, `job_code`, `codes`. Requests: 1 catalog txn, off the path. [est 24]
    async fn record_plan(&self, plan: &fg_protocol::graph::JobPlan, sp: &crate::streaming::StreamingPlan) -> Result<()>;
    /// One `InputHead` (3.31): version, filtered `pb::Manifest` of `fragments` (None in test mode: the shared head, 3.36), `manifest_size`, `index_section`, inline rows (6.35). [est 20]
    fn input_head(&self, head: &fg_store::tables::Head, fragments: Option<&[u64]>, body: &mut fg_protocol::control::BodyBuilder) -> Result<fg_protocol::control::InputHead>;
    /// One `CacheHead`: version, unindexed fragments, tail keys not sent before (≤ 48 KB). [est 14]
    fn cache_head(&self, op: &str, body: &mut fg_protocol::control::BodyBuilder) -> Result<fg_protocol::control::CacheHead>;
    /// The uncovered rows the coordinator itself wrote (edits, inline parts) when ≤ 256 KB in total: `InputHead.rows` (6.35). [est 14]
    fn rows_in_lease(&self, table: &str, fragments: &[u64]) -> Option<Bytes>;
}

/// kept: C/coordinator.rs:98 (6.38), changed: takes the AST the planner parsed once (`fg_store::sql::engine::parse`, 5.47) and walks `referenced_tables` with `parse_external`. External tables a view's SQL reads, with its `FOR VERSION AS OF` snapshot. [est 18]
fn external_reads(stmt: &Statement) -> Result<Vec<(String, Option<u64>)>>;
/// kept: C/coordinator.rs:118. [est 6]
fn target_name(t: &fg_protocol::graph::Target) -> String;
/// kept: C/coordinator.rs:127. [est 6]
fn step_name(index: &fg_graph::index::GraphIndex<'_>, id: &str) -> String;
/// kept: C/coordinator.rs:136. [est 10]
fn kind_of(node: &fg_protocol::graph::NodeSpec) -> String;
/// kept: C/coordinator.rs:148. A listed editable table is a refusal (`PlanError::EditableUnread` and kin). [est 20]
fn check_editable_targets(index: &fg_graph::index::GraphIndex<'_>, req: &fg_protocol::graph::RunRequest) -> Result<()>;
/// kept: C/coordinator.rs:178. [est 14]
fn defined_recipes(index: &fg_graph::index::GraphIndex<'_>, listed: &BTreeSet<String>) -> BTreeMap<String, String>;
/// kept: C/coordinator.rs:209. [est 5]
fn anonymous_name(op: &str, base: &str) -> String;
/// kept: C/coordinator.rs:216. One zeroed `Progress` per listed op (fg ui counters). [est 12]
fn counted(index: &fg_graph::index::GraphIndex<'_>, listed: &BTreeSet<String>) -> BTreeMap<String, fg_protocol::control::Progress>;
/// kept: C/coordinator.rs:230. [est 6]
fn runs_op(index: &fg_graph::index::GraphIndex<'_>, listed: &BTreeSet<String>, op: &str) -> bool;
/// kept: C/coordinator.rs:237. [est 20]
fn recipe_op_key(index: &fg_graph::index::GraphIndex<'_>, node: &fg_protocol::graph::NodeSpec, keys: &BTreeMap<String, Key>) -> Option<Key>;
```

Sum: 680 lines vs budget 600 (+13%; 2026-11-25: `KeepGroup` in `kept_keys` +3, spec 4.10; the part A table's 691, + 3 = 694, also counts the orphan mark). Within 20%: the lease builder (`LeaseShape`, `lease_spec`,
`lease_local`, `input_head`, `cache_head`, `rows_in_lease`: 122) has no share of the 600; without
it 555.

---

### `next/crates/coordinator/src/streaming.rs`
Budget 250 (spec §6 "Files"), from `C/streaming.rs` (736). `CallPlan`s, DDP ranks, loop plans,
call hits, resume points. Call keys (`Identities`) and the planning refusals (`check`) moved to
fg-graph (`keys.rs` from `C/streaming.rs:117-300`, `checks.rs` from `C/streaming.rs:509`, spec
fg-graph file rows), so they are referenced, not defined.

```rust
/// kept: C/streaming.rs:10. What planning adds for streaming calls and loops. [est 8]
pub(crate) struct StreamingPlan {
    pub calls: BTreeMap<String, fg_protocol::graph::CallPlan>,
    pub loops: Vec<fg_protocol::graph::LoopPlan>,
    /// (table, column or "" for its rows, identity, code_key) of what the listed nodes write.
    pub identities: Vec<(String, String, Key, Key)>,
}

/// kept: C/streaming.rs:621, keys from `fg_graph::keys::Identities`. Call keys, DDP group sizes, loops as one node. Errors: Planning. Requests: none. [est 60]
pub(crate) fn plan(index: &fg_graph::index::GraphIndex<'_>, inputs: &fg_graph::keys::Inputs,
                   listed: &BTreeSet<String>, live_tables: &BTreeSet<String>) -> Result<StreamingPlan>;
/// kept: C/streaming.rs:33. `count` of the worker serving an op (1 on the default worker). [est 10]
fn worker_count(index: &fg_graph::index::GraphIndex<'_>, op: &str) -> u32;
/// kept: C/streaming.rs:46. DDP group size of a node (UC014, US026). [est 14]
pub(crate) fn ranks(index: &fg_graph::index::GraphIndex<'_>, node: &fg_protocol::graph::NodeSpec) -> u32;
/// kept: C/streaming.rs:62. [est 8]
pub(crate) fn code_key(index: &fg_graph::index::GraphIndex<'_>, node: &fg_protocol::graph::NodeSpec) -> Key;
/// kept: C/streaming.rs:70. [est 34]
fn definition(h: &mut fg_core::hash::Hasher, index: &fg_graph::index::GraphIndex<'_>, node: &fg_protocol::graph::NodeSpec, ranks: Option<u32>);
/// kept: C/streaming.rs:726. The op key in `fg.ops`, with the DDP group size (`fg_graph::keys::group_op_key`). [est 12]
pub(crate) fn recorded_op_key(index: &fg_graph::index::GraphIndex<'_>, op: &str, op_key: Key) -> Key;
/// Loop plans of the listed SCCs (`fg_graph::loops::loops`), each with its loop key. [est 20]
fn loop_plans(index: &fg_graph::index::GraphIndex<'_>, listed: &BTreeSet<String>, ids: &mut fg_graph::keys::Identities<'_>) -> Vec<fg_protocol::graph::LoopPlan>;

impl ProjectHost {
    /// Call hits at planning: `Catalog::find_call` per call key in one pass; a hit goes into its `CallPlan`, and `CallPlan.hits` lists the `by=` buckets whose key hit (3.37; nodes hold no catalog). Requests: catalog reads. [est 22]
    pub(crate) async fn call_hits(&self, calls: &mut BTreeMap<String, fg_protocol::graph::CallPlan>) -> Result<()>;
    /// `CallPlan.resume` per bucket from committed state (`Catalog::latest_call` by `calls_by_base`, the yields table's last committed yield per bucket); recomputed on every re-lease and restart (`replan`, 3.37, 6.46); `Resume::New` over a `PrevCall` with committed yields sets `CallPlan.replaces` (6.42). Requests: catalog reads; 0 store (heads in memory). [est 32]
    pub(crate) async fn resume_points(&self, calls: &mut BTreeMap<String, fg_protocol::graph::CallPlan>) -> Result<()>;
}
```

Sum: 8+60+10+14+8+34+12+20+22+32 = 220 lines vs budget 250 (−12%).

---

### `next/crates/coordinator/src/jobs.rs`
Budget 340 (spec §6 "Files"), from `C/host.rs:1155-1380`, `:1647` and `C/coordinator.rs:1675-1980`.
Job records, finish, status, wait, cancel, progress, pin; hit-only `fg.calls` records;
`fail_orphans` reads output tags first (6.23); the one progress JSON (dedup D10).

```rust
/// kept: C/coordinator.rs:21. How a job ended. [est 8]
#[derive(Clone, Debug)]
pub enum JobOutcome { Succeeded, Partial(String), Failed(String), Cancelled }

/// new: the reply of `status` and `wait` (`Backend.status` dict); `status` is one of queued, running, succeeded, partial, failed, cancelled (a cancel in progress reads running, 6.25 step 1, 5.48). [est 5]
#[derive(Clone, Debug, Serialize)]
pub struct JobStatus { pub status: String, pub error: Option<String> }

/// new: test mode's lock file `<catalog dir>/_running/<job>` held while this process runs the job (today `owned`, C/host.rs:130). [est 4]
pub struct OwnerLock { file: std::fs::File, path: PathBuf }
/// new: drop unlocks and removes the file (C/host.rs:1283-1287). [est 5]
impl Drop for OwnerLock { fn drop(&mut self); }

/// new: the project's running jobs in memory. [est 6]
pub struct JobRecords {
    running: Mutex<HashMap<String, Arc<JobRecord>>>,
    owners: Option<PathBuf>,                    // `<catalog dir>/_running` in test mode (C/host.rs:1155)
}
/// new: one running job (replaces `Running`, C/coordinator.rs:43). [est 15]
pub struct JobRecord {
    pub plan: Arc<fg_protocol::graph::JobPlan>,
    pub outputs: BTreeSet<String>,
    pub inputs: BTreeMap<String, Value>,        // `jobs.inputs` JSON values (6.43); follow jobs add each consumed version
    pub call_keys: Vec<Key>,                    // RunningCalls entries ended at finish
    pub hit_only: bool,
    pub started: i64,                           // submit time (the `progress` reply, dedup C16)
    progress: Mutex<BTreeMap<(u64 /* generation */, String /* op */), fg_protocol::control::Progress>>,  // latest cumulative per (lease, op) (3.32)
    pub ends: watch::Sender<Option<JobStatus>>,
    pub cancelled: watch::Sender<bool>,         // `ControlPlane::is_cancelled` (test mode) and `wait`
}

impl JobRecords {
    /// new. [est 4]
    pub fn new(owners: Option<PathBuf>) -> Self;
    /// new: registers a planned job (before its first lease). [est 10]
    pub fn start(&self, plan: Arc<fg_protocol::graph::JobPlan>, outputs: BTreeSet<String>, inputs: BTreeMap<String, Value>, call_keys: Vec<Key>, hit_only: bool) -> Arc<JobRecord>;
    /// new. [est 3]
    pub fn get(&self, job: &str) -> Option<Arc<JobRecord>>;
    /// new (3.32, dedup C3): the latest cumulative `Progress` of one op in one lease replaces the earlier one; the node sends cumulative totals once a second, so nothing is summed over time here. [est 6]
    pub fn record_progress(&self, job: &str, generation: u64, op: &str, p: fg_protocol::control::Progress);
    /// new: per op, the sum over the job's leases of their latest values. [est 8]
    pub fn totals(&self, job: &str) -> BTreeMap<String, fg_protocol::control::Progress>;
    /// new. [est 3]
    fn remove(&self, job: &str) -> Option<Arc<JobRecord>>;
}

impl ProjectHost {
    /// Job end (6.21, 6.23): `Publisher::settle`, failed counts and per-table last versions (`Publisher::end_job`), `rows_outcome`; output tags were PUT with each table's last cycle, or by `settle` alone (5.44); `JobDone` is the Server's; one unsynced txn (status, error, finished, progress JSON, recipes, identities, and `jobs.outputs` = table → the job's last version there, 5.51) begun before `ends` fires (5.52); ends RunningCalls, drops the owner lock. Errors: Catalog, Storage. Requests: 0 on the path (txn after the reply). [est 42]
    pub async fn finish(&self, job: &str, outcome: JobOutcome) -> Result<()>;
    /// kept: C/host.rs:1162. Test mode lock file; the caller (`apps/py/src/runtime.rs:107`) holds the lock until `finish` returns, then drops it. Errors: Io (lock held). [est 10]
    pub fn own(&self, job: &str) -> Result<OwnerLock>;
    /// kept: C/host.rs:1174 + spec 6.23 (test mode only; the owner lock exists only there): owner lock free and status not final → every output table holds the job's tag ? `rows_outcome` from committed `fg.calls`/`fg.errors` : `failed` with an `fg.errors` row whose op is empty. Requests: 1 tag read per output table. [est 34]
    pub async fn fail_orphans(&self) -> Result<()>;
    /// `JobRecord` in memory → "running"; else the catalog `jobs` row (async: a job not in memory needs the catalog). Errors: PermissionDenied "not in project" (C/host.rs:1321). [est 10]
    pub async fn status(&self, job: &str) -> Result<JobStatus>;
    /// kept: C/host.rs:1331. Waits on `ends` (or polls the catalog for a job of another process, 100 ms); `timeout` → current status; after a restart a job failed by 6.32 step 3 returns that status. [est 24]
    pub async fn wait(&self, job: &str, timeout: Option<Duration>) -> Result<JobStatus>;
    /// Project side of cancel (6.25 steps 1, 3): sets `cancelled`; a job with no record whose catalog status is not final is written `cancelled`; an ended job is left alone. The `jobs.json` line and the `Cancel` pushes are `Server::cancel`. Requests: 0-1 catalog txn. [est 18]
    pub async fn cancel(&self, job: &str) -> Result<()>;
    /// kept: C/coordinator.rs:1976. Catalog `jobs.pinned`. [est 5]
    pub async fn pin(&self, job: &str) -> Result<()>;
    /// kept: C/host.rs:1376, changed (dedup C16, D10): `job_progress_json` of the job's catalog row with the live `JobRecords::totals` while it runs; the reply carries `status`, `started`, `finished` and the per-op counters, so `Job.progress` is one request. Errors: NotFound. Requests: 0-1 catalog read. [est 8]
    pub async fn progress(&self, job: &str) -> Result<Value>;
    /// kept: C/host.rs:1220. A coordinator-made `fg.errors` row as a part of the job (`Publisher::submit_parts` on `system/errors.lance`). [est 14]
    pub(crate) async fn record_error(&self, job: &str, error_type: &str, message: &str);
    /// Hit-only job (6.22): one record per listed op (`rows_cached` = hits) via `Publisher::submit_records`, shared with every waiting hit-only job, ∥ its output tags (5.44). Requests: 1 CS (+≤ 1 behind a cycle in flight). [est 16]
    pub(crate) async fn finish_hit_only(&self, job: &str) -> Result<()>;
    /// Input tags after the reply (5.44, 6.24), on every input table, other projects' included, through `Tables::tag_put`, in parallel. Requests: T_in PUTs, off the path. [est 10]
    async fn tag_inputs(&self, job: &str, inputs: &BTreeMap<String, Value>);
    /// changed from C/coordinator.rs:1884 (6.40): `"<op>: <n> rows failed; first: <error_type>: <message>"`, one line per op, from `Publisher` memory (`JobPub.first_errors`, `failed`), no catalog read. Requests: none. [est 10]
    fn first_error(&self, job: &str) -> Option<String>;
}

/// new (dedup D10, spec §6 "Types"): the one progress JSON, used by `ProjectHost::progress`, `fg_ui` (`Local`/`Cluster`) and `fg graph`: `{status, error, started, finished, ops: {op: {done, failed, cached, ...}}}` from a catalog `jobs` row and, while the job runs, its live per-op totals (which replace the row's stored progress). [est 14]
pub fn job_progress_json(row: &fg_store::catalog::JobRow, live: Option<&BTreeMap<String, fg_protocol::control::Progress>>) -> Value;
/// kept: C/host.rs:1647. succeeded / partial / failed from per-op counters (6.21). [est 26]
fn rows_outcome(progress: &BTreeMap<String, fg_protocol::control::Progress>, first: &str) -> JobOutcome;
```

Sum: 318 lines vs budget 340 (−6%).

---

### `next/crates/coordinator/src/publish.rs`
Budget 805 (spec §6 "Files"), new; replaces `C/appends.rs`, `C/host.rs:24-891`,
`C/server/calls.rs:98-167`. The commit path of spec 6.5-6.25 over `fg_store::commit::Committer`,
and the fence (6.5, 6.27 steps 1-2): the publisher's `JobPub` holds each generation and its
fence state (spec §6 "Types", dedup C8), so a publish takes one lock and no other fence exists.

State map (spec 6.1 → field):

| 6.1 state | Where |
|---|---|
| commit queue per (generation, table), seq order | `TableState.queues[generation]: LeaseQueue.parts` |
| at most one cycle in flight per table (6.10) | `TableState.in_flight` (no pipe: `run_cycle` calls `Committer::commit`, links table, dedup C11) |
| committed part seq per (generation, table) | `LeaseQueue.committed_seq` (memory only, 5.49) |
| `Job` refs (g, n) → Lance id, committed n ranges | `TableState.refs: JobRefs` (6.8) |
| first and last `_pos` per head fragment | `TableState.bounds: PosBounds` |
| id tail | `TableState.id_tail: IdTail` |
| schema history (`schema_version` → stored schema, to cast parts written under an older one, 5.13-5.15) | `TableState.schemas: SchemaHistory` |
| committed prefix per (job, table, producer); leased ranges | `JobPub.prefixes` |
| each generation of a job and its fence state | `JobPub.leases` |
| pending acks | `State.acks: PendingAck` |
| unmet waits across publishes and tables (6.15-6.16) | `State.waits: WaitIndex` |
| rewrite groups waiting | `TableState.rewrites` |
| edits sharing a cycle (6.17) | `TableState.edits` |
| deleted-hash set (5.55) | `State.deleted` |
| `calls_recent` pending records (5.50) | `TableState.pending` (that table only) |

```rust
/// The project's commit path: per-table queues, one cycle in flight per table, and the fence (spec §6 "Types"). [est 10]
pub struct Publisher {
    committer: Arc<fg_store::commit::Committer>,
    notify: broadcast::Sender<fg_protocol::control::Notice>,   // 3.32: one notice type for every sender and receiver
    deps: PublishDeps,
    state: Mutex<State>,
    me: std::sync::Weak<Publisher>,             // cycles run as spawned tasks
}
/// new: what the commit path needs besides the committer and the notice channel. [est 10]
pub struct PublishDeps {
    pub project: String,
    pub store: Arc<fg_store::layout::Store>,
    pub tables: Arc<fg_store::tables::Tables>,
    pub catalog: fg_store::catalog::Catalog,
    pub coverage: Arc<Mutex<fg_store::coverage::Coverage>>,
    pub blobs: Arc<fg_store::blobs::Blobs>,
    pub id_pages: Option<Arc<fg_store::disk::IdPages>>,
    pub config: fg_core::config::Config,        // commit_interval (FG_COMMIT_INTERVAL_MS)
    pub link_bytes_per_s: u64,                  // inline budget = 20% of this (6.9)
}
/// new: why generations are fenced (6.27 step 1); maps to the catalog `leases.status` the fence writes (5.51): `Relet` and `Handoff` → moved, `Cancel` → cancelled. [est 2]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FenceWhy { Relet, Handoff, Cancel }
/// new: all mutable state under one lock; no I/O is done while it is held. [est 10]
struct State {
    tables: HashMap<String, TableState>,
    jobs: HashMap<String, JobPub>,
    acks: HashMap<u64, PendingAck>,
    next_ack: u64,
    waits: WaitIndex,
    deleted: fg_store::cache::keyset::KeySet,   // hashes gc deleted or is deleting (5.55)
    inline_bytes: u64,                          // inline bytes in flight (budget_full when > 20% of the link per second, 6.9)
}
/// new: one table's queue, cycle and per-table memory (6.1). [est 22]
struct TableState {
    queues: BTreeMap<u64 /* generation */, LeaseQueue>,   // a generation names one lease of one job (6.26)
    edits: VecDeque<EditWait>,
    batches: VecDeque<BatchWait>,               // coordinator-made commits (index, drop, gc, widen, records): alone in their cycle
    rewrites: Vec<RewriteWait>,
    in_flight: bool,                            // one cycle per table (6.10); `run_cycle` calls `Committer::commit` directly
    first_at: Option<Instant>,                  // first part entered the empty queue (commit_interval pacing)
    wake: Wake,
    id_tail: IdTail,
    schemas: SchemaHistory,
    refs: JobRefs,
    bounds: PosBounds,
    last_probe: Duration,                       // the next id cycle waits at least this (6.7, 6.10)
    pending: Vec<fg_protocol::control::CallRecord>,   // calls_recent only: pending records (5.50)
    pending_from: Option<u64>,                  // calls_recent only: fg.pending_from
    pack: Vec<(Key, Bytes)>,                    // blobs.lance only: inline blobs for this cycle's pack (5.37)
    pack_aliases: BTreeMap<String /* Part.pack */, u64 /* ack */>,
    blocked_since: Option<Instant>,             // for the 3 × commit_interval report (6.16)
}
/// new: per (generation, table): queue in seq order and what is taken and committed (6.6). Memory only: a restarted coordinator fences every old generation (5.49, 6.32). [est 5]
struct LeaseQueue {
    parts: VecDeque<QueuedPart>,                // seq order; front parts are taken first
    committed_seq: u64,                         // highest committed Part.seq
    taken_seq: u64,                             // highest seq taken into a cycle (committed or in flight)
}
/// new: one received part until it commits or is dropped. [est 16]
struct QueuedPart {
    ack: u64,                                   // key into State.acks
    index: usize,                               // position in its publish (PublishAck.versions)
    part: fg_protocol::control::Part,
    inline: Option<RecordBatch>,
    ids: Option<RecordBatch>,                   // Part.ids decoded (inline, or the `_fg/ids` file read in one ranged GET)
    schema: Option<arrow_schema::SchemaRef>,    // Part.schema decoded
    known: Vec<Key>,                            // Part.known decoded, checked at take
    put: Option<tokio::task::JoinHandle<Result<fg_protocol::control::FileRef>>>,  // inline data PUT started at receipt (cursor parts: when met)
    upserts: Vec<Upsert>,                       // old rows this part replaces (part becomes Update)
    waits: Vec<WaitKey>,                        // unmet waits; empty = ready once its FIFO front
    now: bool, lease_done: bool,
    received: Instant,
}
/// new: what a waiting part waits on (6.6, 6.8, 6.15: FIFO predecessor, depends_on, Job refs). [est 10]
#[derive(Clone, PartialEq, Eq, Hash)]
enum WaitKey {
    Seq(PartRef),                                                   // FIFO predecessor not yet taken
    BlobPack { pack: String },
    Rows { job: String, table: String, producer: String, pos: u64 },
    Call { call: String },
    Cells { table: String, column: String, fragment: fg_protocol::control::FragmentRef },
    Append { table: String, generation: u64, n: u32 },              // a Job{g, n} ref whose Append is not taken (6.8)
}
/// new: the identity of a part: (generation, table, seq) (3.31 `Publish`). [est 3]
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct PartRef { table: String, generation: u64, seq: u64 }
/// new: reverse index of unmet waits, so marking ready and the cycle-set search cost the set's size (6.16). [est 5]
struct WaitIndex { by_key: HashMap<WaitKey, BTreeSet<PartRef>>, by_part: HashMap<PartRef, Vec<WaitKey>> }
/// new: one publish's ack until all its parts committed or were dropped (6.6, 6.9). [est 12]
struct PendingAck {
    job: String, generation: u64,
    versions: Vec<Option<u64>>,
    left: usize,                                // parts neither committed nor dropped
    dropped: bool,                              // a part was dropped by the drain: calls, covered, ranges never apply (6.27 step 2)
    calls: Vec<fg_protocol::control::CallRecord>,
    covered: Vec<fg_protocol::control::Covered>,
    ranges: Vec<fg_protocol::control::ProducerRange>,
    error: Option<fg_protocol::control::WireError>,   // lease-level failure: job fails after these parts commit
    tx: Option<oneshot::Sender<Result<fg_protocol::control::PublishAck>>>,
}
/// new: the fence state of one generation (6.5, 6.26): `Running` accepts publishes; `Done` after its `lease_done` publish; `Fenced` after `fence`. Only `Running` passes `check_generation`. [est 2]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum GenState { Running, Done, Fenced }
/// new: per running job: the fence, prefixes for `fg.ranges`, settle, Call deps, job refs (spec §6 "Types", dedup C8). [est 14]
struct JobPub {
    leases: BTreeMap<u64 /* generation */, (GenState, BTreeSet<String> /* output tables it writes */)>,  // registered by `lease`; 5.44 last-cycle rule
    prefixes: BTreeMap<(String /* table */, String /* producer */), Prefix>,
    calls_done: HashSet<String>,                // committed call records (DependsOn::Call)
    versions: BTreeMap<String /* table */, u64>,// (job, table) → its last version (6.19)
    tagged: BTreeSet<String /* table */>,       // tables whose output tag went with a last cycle (5.44)
    failed: BTreeMap<String /* op */, u64>,
    first_errors: BTreeMap<String /* op */, fg_protocol::control::FirstError>,  // first per (job, op) from `Publish.first_errors` (6.40)
    codes_sent: BTreeSet<(String, String)>,     // (table, column) whose fg.codes went out (5.49)
    open: usize,                                // parts queued or in flight
    settled: Arc<Notify>,                       // woken when `open` reaches 0 and when a fenced generation's last queued part leaves
    error: Option<fg_protocol::control::WireError>,
}
/// new: leased ranges and committed intervals of one producer; prefix = highest p with every leased position ≤ p committed (6.1). [est 5]
struct Prefix { leased: Vec<Range<u64>>, committed: Vec<Range<u64>>, prefix: u64 }
/// new: `_id` → row of the id tail (6.1). [est 4]
struct IdTail { rows: HashMap<String, TailRow>, uncovered: BTreeSet<u64> /* committed fragments no segment covers */ }
/// new. [est 6]
struct TailRow { pos: u64, job: String, parent: Option<String>, place: RowPlace }
/// new: where the old row is; looked up again at take (6.7). [est 4]
#[derive(Clone, Copy)]
enum RowPlace { Uncommitted { fragment: fg_protocol::control::FragmentRef, offset: u32 }, Committed { address: u64 } }
/// new. [est 3]
struct Upsert { id: String, old: RowPlace }
/// new: stored schema per `schema_version` (the version of each schema change). [est 4]
struct SchemaHistory { versions: BTreeMap<u64, arrow_schema::SchemaRef> }
/// new (6.8): (g, n) → Lance id from base-file names `g<g>-n<n>-<uuid>.lance` of the head's new fragments (`Committer::job_refs`), and per generation the committed n as merged ranges (a ref whose n is committed but whose file left the head was rewritten: met); cleared for a generation when its job ends. [est 5]
struct JobRefs { ids: HashMap<(u64, u32), u64>, committed: HashMap<u64 /* generation */, Vec<(u32, u32)>> }
/// new: first and last `_pos` per head fragment; `unknown` are read once by `refill_bounds` (6.1). [est 4]
struct PosBounds { by_fragment: BTreeMap<u64, (Vec<i64>, Vec<i64>)>, unknown: BTreeSet<u64> }
/// new: start-at-once triggers (a)-(e) of 6.10. [est 6]
#[derive(Default)]
struct Wake { waiting: bool, now: bool, last_writer: bool, blobs: bool, groups_due: bool }
/// new. [est 6]
struct EditWait { edit: fg_store::tables::write::Edit, positions: Range<u64>, upserts: Vec<Upsert>, tx: oneshot::Sender<Result<u64>> }
/// new. [est 3]
struct BatchWait { batch: fg_store::commit::CommitBatch, tx: oneshot::Sender<Result<u64>> }
/// new: rewrite groups and when they became ready (trigger 6.10 (e)). [est 3]
struct RewriteWait { groups: Vec<fg_store::commit::RewriteGroup>, ready: Instant, tx: oneshot::Sender<Option<u64>> }
/// new: what one cycle took (for after-commit bookkeeping). [est 11]
struct Cycle {
    table: String,
    kind: fg_store::catalog::VersionKind,        // 5.49 `fg.kind`, from what the cycle took (spec §5 `VersionKind`)
    jobs: Vec<String>,                           // jobs whose parts it took, in take order (`CommitBatch.jobs`, `fg.jobs`)
    last_of: Vec<String>,                        // jobs whose last cycle of this table it is: their output tags go ∥ the manifest (5.44, 6.11)
    parts: Vec<QueuedPart>,
    edits: Vec<EditWait>,
    batch: Option<BatchWait>,
    rewrites: Vec<RewriteWait>,
    blob_hashes: HashSet<Key>,      // `blobs.lance` cycle: rows repeating an earlier hash of the cycle are dropped at take (5.59)
    started: Instant,
}

/// Restart state rebuilt from Lance (spec §6 "Types", 6.33). No part seqs: a restarted coordinator fences every old generation (5.49). [est 8]
pub struct Recovered {
    /// (job, table, producer, committed prefix) from the newest `fg.ranges` of each table.
    pub prefixes: Vec<(String, String, String, u64)>,
    /// (job, table, the newest version naming the job in `fg.jobs`): the lost `jobs.outputs` entries.
    pub outputs: Vec<(String, String, u64)>,
    pub calls: Vec<fg_protocol::control::CallRecord>, pub covered: Vec<fg_protocol::control::Covered>, pub failed: BTreeMap<String, u64>,
    /// Tables whose id tail was rebuilt, with the rows read.
    pub id_tails: BTreeMap<String, u64>,
}

/// new: what `finish` needs of a job after `settle`. [est 4]
pub struct JobTotals { pub failed: BTreeMap<String, u64>, pub versions: BTreeMap<String, u64>, pub error: Option<fg_protocol::control::WireError> }

impl Publisher {
    /// Builds an empty publisher; tables appear on first use (spec §6 "Types"). [est 8]
    pub fn new(committer: Arc<fg_store::commit::Committer>, notify: broadcast::Sender<fg_protocol::control::Notice>, deps: PublishDeps) -> Arc<Self>;
    /// new (6.5): the fence. Ok only when the job has a `JobPub` holding the generation as `Running`; else `Error::Fenced` (unknown job, ended and forgotten job, fenced or done generation). A generation below this process's first block is refused by the same lookup: only `lease` registers generations, `lease` only gets this process's, and `JobPub` is memory only, so no separate lower-bound comparison exists. Requests: none. [est 7]
    pub fn check_generation(&self, job: &str, generation: u64) -> Result<()>;
    /// Called in key order by the publish stream's `PipeRecv` (cluster: `Server::on_publish` decodes each `Part.inline` row of `body` into its batch first; test mode passes the batches as they are, 3.32). Steps: seq dedup per (generation, table) first (6.6): a resent publish (6.29) whose parts are all queued, taken or committed is answered from its existing `PendingAck` (or at once with the committed versions), even when its generation is now `Done`; then `check_generation` (refused → the reply is `Error{kind: Fenced}`, 6.5); `Part.ids`, `schema`, `known` decoded from `body`; id check (6.7); inline PUTs started (6.9); waits (6.15); enqueue; wake (6.10). `p.lease_done` marks the generation `Done` after its parts are queued, `p.first_errors` and `p.error` are kept in `JobPub`. Errors (in the receiver): Fenced, DuplicateId{table, ids}, Protocol (bad BodyIdx). Requests: 0 store while id pages and hit rows are cached, else +1 CS per page / fragment in parallel; inline PUTs start now. [est 55]
    pub fn submit(&self, p: fg_protocol::control::Publish, inline: Vec<Option<RecordBatch>>, body: fg_protocol::control::Body) -> oneshot::Receiver<Result<fg_protocol::control::PublishAck>>;
    /// Coordinator-made commits (index, drop, gc, widen, declare, restore, move): the same queue, alone in their cycle (6.13). Requests: 1 cycle. [est 8]
    pub fn submit_batch(&self, batch: fg_store::commit::CommitBatch) -> oneshot::Receiver<Result<u64>>;
    /// Rewrite groups whose files are PUT (5.23): they ride the table's next `Update` cycle; a group no cycle took within `commit_interval` of `ready` starts a cycle of groups alone (`VersionKind::Compact`, trigger 6.10 (e)); None when dropped at take (5.24). [est 6]
    pub fn submit_rewrites(&self, table: &str, groups: Vec<fg_store::commit::RewriteGroup>) -> oneshot::Receiver<Option<u64>>;
    /// new: an editable edit (6.17): id check for appends and updates (missing ids → NotFound naming them), `write_edit` PUT at receipt, waits for the next cycle with every other waiting edit (receive order; later wins per `_id`). Errors: DuplicateId, NotFound. Requests: data ∥, then manifest. [est 22]
    pub fn submit_edit(&self, table: &str, edit: fg_store::tables::write::Edit, positions: Range<u64>) -> oneshot::Receiver<Result<u64>>;
    /// new: coordinator-written parts (`sync_literal`, coordinator `fg.errors` rows, `blob_rows` of a client upload, 5.59): queued like an edit; a `blobs.lance` part starts a cycle at once (6.10 (d)). [est 8]
    pub fn submit_parts(&self, table: &str, job: Option<&str>, parts: Vec<(fg_protocol::control::Part, Option<RecordBatch>)>) -> oneshot::Receiver<Result<u64>>;
    /// new (6.22, 5.50): hit-only records join the next `calls_recent` cycle: one `Maintenance::Records` commit for every waiting job, the records in `CommitBatch.records.calls`, or riding that cycle's Append when parts wait. Requests: 1 manifest. [est 10]
    pub fn submit_records(&self, records: Vec<fg_protocol::control::CallRecord>) -> oneshot::Receiver<Result<u64>>;
    /// Job end (6.21): waits until every part of `job` committed or was dropped (acked None). Then, for each table the job wrote whose output tag no last cycle carried (`JobPub.tagged`; its remaining parts were dropped, or its `lease_done` publishes held no part of it), PUTs the tag alone for the job's last version there (5.44, +1 CS, before the reply). Requests: 0, or 1 tag PUT per such table in parallel. [est 14]
    pub async fn settle(&self, job: &str) -> Result<()>;
    /// Restart rebuild (6.33): per table `Tables::versions_since(table, since[table])` → `(VersionRow, Option<Records>, properties)` per newer version plus the base manifest (one LIST, one ranged GET per newer manifest, the `fg.records` sidecars); writes the lost `table_versions`, `calls`, `covered` rows and the lost `jobs.outputs` entries (newest version naming the job in `fg.jobs`) in one transaction; rebuilds committed prefixes from the newest `fg.ranges`, call records, covered rows and failed counts from the newer versions, the id tail of ids-by-value tables from unindexed fragments, `calls_recent` pending records (5.50, from `fg.pending_from`). A head without `fg.ranges` has no running-job state. Empty catalog (6.44): reads from version 1, fills `codes`/`limited` from `fg.codes`, LISTs `_refs/tags/` and PUTs missing tags, walks every root in `stores` and `_fieldgraph.json`. Requests: 2 CS steps, all tables in parallel; empty catalog + 1 LIST and 1 PUT per missing tag. [est 55]
    pub async fn recover(&self, tables: &[String], since: &BTreeMap<String, u64>) -> Result<Recovered>;
    /// Files named by queued, in-flight or uncommitted parts: gc spares them (5.55). [est 10]
    pub fn live_files(&self) -> fg_store::cache::keyset::KeySet;
    /// new (6.5, 6.26): registers a generation as `Running` with the output tables it writes and its leased `_pos` ranges per (table, producer) (for prefixes and `fg.ranges`); the first call for a job creates its `JobPub`. Requests: none. [est 10]
    pub fn lease(&self, job: &str, generation: u64, writes: &BTreeSet<String>, positions: &BTreeMap<String, Vec<fg_protocol::control::LeasedRange>>);
    /// new: the job's leased ranges per output table with their committed prefixes, producer ids kept (the positions of a re-lease or restart plan, 6.27 step 3). Requests: none. [est 8]
    pub fn ranges(&self, job: &str) -> BTreeMap<String, Vec<fg_protocol::control::LeasedRange>>;
    /// new (6.27 steps 1-2; the one fence path for cancel, re-lease and hand-off): marks `generations` `Fenced`, so their publishes are refused at receipt (6.5); queued parts of them stay and commit by the usual rules; then `drain`. `why` is logged; the caller writes the catalog `leases` status it maps to. Requests: none. [est 10]
    pub fn fence(&self, job: &str, generations: &[u64], why: FenceWhy);
    /// new (6.27 step 2): resolves when no part of a fenced generation of `job` is queued (at most two cycles per table). Distinct from `settle`, which waits for every part of the job. Requests: none. [est 8]
    pub async fn settled(&self, job: &str);
    /// new: the job's last version per table (6.19, from memory). [est 4]
    pub fn job_version(&self, job: &str, table: &str) -> Option<u64>;
    /// new: forgets the job after `finish` (its `JobPub` and its generations' `JobRefs` entries) and returns its totals; later publishes of it are refused (6.5, 6.21). [est 8]
    pub fn end_job(&self, job: &str) -> JobTotals;
    /// new: hashes gc is deleting enter the deleted-hash set (5.55). [est 4]
    pub fn deleting(&self, hashes: &[Key]);
    /// new: `calls_recent` pending rows for `Committed.rows` / `InputHead.rows` (5.50). [est 6]
    pub fn pending_records(&self) -> Option<Bytes>;
    /// 6.7: id tail, then per segment `IdFilter`, then `IdPages`; `existing_rows` for live hits; append / no-op / DuplicateId / upsert (5.18); ids enter the tail. Errors: DuplicateId{table, ids: first 10}. [est 45]
    async fn check_ids(&self, table: &str, job: &str, ids: &RecordBatch) -> Result<Vec<Upsert>>;
    /// 6.9: one data file per inline part (`write_fragment` / `write_cells`, base name `g<g>-n<n>-<uuid>.lance`, 5.1); a cursor-bearing part only once its `DependsOn::Rows` is met, with that version in `_cursor`. Requests: 1 PUT. [est 14]
    fn inline_put(&self, table: &str, part: &fg_protocol::control::Part, rows: RecordBatch, cursor: Option<u64>) -> tokio::task::JoinHandle<Result<fg_protocol::control::FileRef>>;
    /// The unmet waits of a new part: FIFO predecessor, `depends_on`, `Job` refs (6.6, 6.8, 6.15). [est 24]
    fn waits_of(st: &State, table: &str, job: &str, generation: u64, part: &fg_protocol::control::Part) -> Vec<WaitKey>;
    /// Whether a wait is met now (6.15: `Rows`: prefix ≥ pos; `Call`: record committed; `Cells`: files committed; `BlobPack`: pack version committed; `Append`: taken, or its n committed (6.8); `Seq`: taken). [est 18]
    fn met(st: &State, key: &WaitKey) -> bool;
    /// 6.27 step 2, run at `fence` and after each commit of a job with a fenced generation still queued: drop every queued part of the job with an unmet wait that can no longer be met, which is a wait on something of a fenced generation that is not queued: the Append of a `Job{g, n}` ref or `DependsOn::Cells` fragment with g fenced and no queued part of (g, table) carrying it; a `DependsOn::Rows{producer, pos}` whose producer is held only by fenced leases and whose committed prefix plus the ranges of that producer's queued publishes stays below pos; a `DependsOn::Call` or `BlobPack` that no queued part or publish of the job carries while no `Running` generation of the job is left to send it. Then, until nothing changes, drop every part waiting on a dropped part and every later seq of the same (generation, table). Each dropped part is acked None; its publish's `PendingAck.dropped` is set; wakes `settled` when no fenced part is queued. [est 34]
    fn drain(st: &mut State, job: &str);
    /// 6.10: with no cycle in flight and a ready part, start at once on (a) a wait on the table, (b) `now`, (c) a `lease_done` part with no other `Running` writer of the table in the job, (d) a `blobs.lance` part, (e) a rewrite group ready for `commit_interval` that no cycle took (groups alone, `Compact`); else `commit_interval` after `first_at`; never sooner than `last_probe` after the last id probe; spawns `run_cycle`. [est 24]
    fn maybe_start(self: &Arc<Self>, st: &mut State, table: &str);
    /// 6.11: every ready front part (fenced generations' queued parts included) and waiting edits, or one batch alone, plus every waiting rewrite group (not into a `Merge`); sets `Cycle.kind` and `jobs` (5.49) and `last_of`: a job whose every generation writing the table is `Done` or `Fenced` and whose queued parts for the table are all taken (5.44). [est 34]
    fn take(st: &mut State, table: &str) -> Option<Cycle>;
    /// 6.12: field and fragment ids (5.11, 5.33), (g, n) → id, `Job` refs resolved; deletes (5.20: `resolve_deletes(head, earlier, which, Some(&IdPages), committed id-tail addresses)`, `Ids` with no store read; upsert deletes from the id tail); groups checked (5.24); schemas unified (5.13-5.15; a widen goes first alone); post-images (5.34); the known-blob check (5.41), the pack (5.37); `CommitBatch{table, kind, jobs, .., properties, records}` with the records of publishes now whole in `records` (5.50: the one write path of call records). Errors: a part that does not unify or names a deleted blob fails alone (its job fails). Requests: +1 CS only for a cycle with uncached `Pos` deletes. [est 50]
    async fn build(&self, cycle: &mut Cycle) -> Result<(fg_store::commit::CommitBatch, Vec<tokio::task::JoinHandle<Result<()>>>)>;
    /// 5.49: `fg.ranges` (cumulative, every running job writing the table), `fg.kind`, `fg.jobs`, new `fg.codes`, `fg.calls`/`fg.covered` or `fg.records` past 16 KB, `fg.pending_from` on `calls_recent`. [est 22]
    fn properties(st: &State, cycle: &Cycle) -> BTreeMap<String, String>;
    /// One cycle (6.13): `build` (sets `CommitBatch.tags` = `cycle.last_of`), then `Committer::commit(batch, writes)` called directly (no pipe; the committer PUTs each listed job's output tag ∥ the manifest, retries transient errors itself and moves or deletes the tags, 5.44, 6.13a); `Ok(v)` → `after_commit`; `Err(e)` → `fail_cycle`; `in_flight` cleared; `maybe_start` again. Requests: data step (0-1) + manifest ∥ tags. [est 26]
    async fn run_cycle(self: Arc<Self>, cycle: Cycle);
    /// new (6.13a): a cycle whose commit failed: each taken part acked `None` with `errors[i] = Storage("commit of <table> failed: <e>")` and its job failed as in 5.17 (`JobPub.error`; later parts of the same (generation, table) dropped, acked None); edits and the batch get `Err(e)`; rewrite groups `None`; `open` counts and `settled` updated; parts of other jobs stay queued. Requests: none. [est 18]
    fn fail_cycle(st: &mut State, cycle: Cycle, e: &fg_core::Error);
    /// 6.14, in order: head from the returned manifest (5.35); prefixes from `ranges`, gaps included; (job, table) → version for every job in `jobs`, `tagged` for `last_of`; `calls` and `covered` of publishes now whole (6.9; a publish with a dropped part applies none; `Covered.fragment = Job{g, n}` resolved through `JobRefs`, 5.36); one `Notice` on `notify`; waiting parts marked ready; id tail and `__fg_id_idx` delta; due `Published` acks; the catalog transaction (`table_versions` row, `calls` Succeeded, `covered`) registered before the acks (5.52); `drain` when the job has a fenced generation queued. Requests: 1 catalog txn off the path. [est 45]
    async fn after_commit(self: &Arc<Self>, cycle: Cycle, version: u64);
    /// The `Committed` of a version (3.31, 3.36): `ranges`, `jobs`, manifest delta ≤ 256 KiB (none in test mode: host and runtime share `Tables`, 3.36, dedup H10), rows of a followed edit ≤ 256 KB, schema when it changed; for a system table (`fg.calls` via `system/calls_recent.lance`, `fg.errors`, `fg.logs`) `added` = the rows of the cycle's Append parts (inline ≤ 256 KiB in total, else the fragment ids they made; None for a maintenance version) (spec 3.38); `Server` strips it to header-only per node and keeps `added` only for live readers. [est 24]
    fn notice(&self, table: &str, version: u64, cycle: &Cycle) -> fg_protocol::control::Notice;
    /// 6.16: marks parts whose waits are met; finds sets S whose unmet waits all name members of S and marks them ready for one round. [est 32]
    fn mark_ready(st: &mut State, met: &[WaitKey]);
    /// A wait longer than 3 × `commit_interval` with no progress → `fg.errors` row as a planning bug (6.16). [est 10]
    fn report_stuck(self: &Arc<Self>, st: &State, table: &str);
    /// Sends the publish's `PublishAck` once `left` is 0 (`budget_full` from `inline_bytes`, 6.9). [est 10]
    fn ack(st: &mut State, ack: u64);
    /// Reads first/last `_pos` of fragments with unknown bounds (two `_pos` rows each, one ranged GET, in the background; after restart or for an outside writer's fragment, 6.1). [est 12]
    fn refill_bounds(self: &Arc<Self>, table: &str);
}
```

Sum: 900 lines vs budget 805 (+12%; `fail_cycle` 18, spec 6.13a; `Committed.added` +4, spec 3.38). Within 20%: the edit, literal, blob-row and hit-only routes
(`submit_edit`, `submit_parts`, `submit_records`: 40) and the fence (`check_generation`, `fence`,
`settled`, `drain`: 60) live here.

---

### `next/crates/coordinator/src/server.rs`
Budget 460 (spec §6 "Files"), from `C/server.rs` (909) and `C/server/calls.rs` (865). `fg server`:
listen, authenticate, dispatch, relay, tickets, the append-only `jobs.json` (6.3), the
node-control stream (`NodeControl`, spec §3 links table), publish and uplink receivers, the
restart sequence (6.32); − `reserve`, `secret` (node) routes (3.33). Project-scoped client methods
go to `ProjectHost::call` (8.0).

```rust
/// kept: C/server.rs:39; spec §6 "Types": `catalog` None = SQLite in each project's store (`C/server.rs:41-42`). [est 6]
pub struct ServerOptions { pub store_root: String, pub catalog: Option<String>, pub listen: fg_protocol::transport::net::Address,
                           pub state_dir: PathBuf, pub cache_dir: PathBuf }
/// The coordinator process (spec §6 "Types": fields here). [est 24]
pub struct Server {
    me: std::sync::Weak<Server>,
    opts: ServerOptions,
    authority: fg_protocol::transport::tls::Authority,
    registry: fg_store::auth::registry::Registry,
    projects: tokio::sync::Mutex<HashMap<String, Arc<ProjectHost>>>,
    pub(crate) nodes: Mutex<BTreeMap<String, Arc<crate::nodes::NodeEntry>>>,
    pub(crate) jobs: crate::leases::Jobs,
    log: JobLog,
    pub(crate) generations: crate::host::CounterBlock,     // ("", "generation"), 2^20 per block, reserved first at start (5.53, 6.32 step 1)
    next_node: std::sync::atomic::AtomicU64,
    submit_order: std::sync::atomic::AtomicU64,
    rejoin_until: Mutex<Option<Duration>>,                 // lease clock when the restart's wait for the fleet ends (6.32 step 7); None once leased
    tickets: Mutex<HashMap<String, Ticket>>,
    next_data_node: std::sync::atomic::AtomicU64,
    pub(crate) known: Mutex<BTreeMap<String, crate::nodes::Known>>,   // the last fleet (`Server.known`, 6.32 step 7)
    pub(crate) departed: Mutex<crate::nodes::Departed>,
    pub(crate) version: Mutex<Option<String>>,
    pub(crate) actors: crate::actors::ActorLocks,
    uploads: Mutex<HashMap<(u64 /* client pipe */, u64 /* key */), tokio::sync::mpsc::Sender<Bytes>>>,  // edits over 16 MiB (3.28)
}

/// `jobs.json` record of a submitted job (6.3): everything re-planning needs; no generation (leases live in memory only). [est 9]
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct JobEntry {
    pub project: String,
    pub job: String,
    pub submit_order: u64,
    pub request: fg_protocol::graph::RunRequest,   // the whole `RunRequest`
    pub body: Vec<String>,                     // the submit's body rows (call-site pickles), base64: the one base64 use left (6.3)
    pub inputs: BTreeMap<String, Value>,       // table → JSON value as `jobs.inputs` (6.43)
}
/// One line of the append-only `jobs.json` (6.3). [est 5]
#[derive(Serialize, Deserialize)]
#[serde(tag = "line")]
pub(crate) enum JobLine { Entry(JobEntry), Cancelled { job: String }, Ended { job: String } }
/// new: the log file. [est 4]
struct JobLog { path: PathBuf, file: Mutex<std::fs::File> }
impl JobLog {
    /// new: opens or creates `<state dir>/jobs.json` for append. Errors: Io. [est 8]
    fn open(state_dir: &Path) -> Result<JobLog>;
    /// new: appends one JSON line; `sync` fsyncs (only `Cancelled`, 6.3, 6.25 step 1; `Entry` and `Ended` unsynced). Errors: Io. [est 10]
    fn append(&self, line: &JobLine, sync: bool) -> Result<()>;
    /// new: every line in order; a torn last line is skipped. Errors: Io. [est 12]
    fn load(&self) -> Result<Vec<JobLine>>;
    /// new (6.3, 6.32 step 8): rewrites the file keeping only jobs with an `Entry` and neither `Cancelled` nor `Ended`, via a temp file and rename. Errors: Io. [est 12]
    fn compact(&self, keep: &BTreeSet<String>) -> Result<()>;
}
/// new: base64 of the submit's body rows and back (6.3: the one base64 use, a helper in `server.rs`). [est 6]
fn body_rows(body: Option<&RecordBatch>) -> Vec<String>;
fn body_batch(rows: &[String]) -> Result<Option<RecordBatch>>;

/// kept: C/server.rs:309. A client's one-time pass to a node's data port. [est 6]
struct Ticket { project: String, node: String, scope: fg_store::system::Scope, until: Instant }
/// kept: C/server.rs:319. [est 1]
const TICKET_TTL: Duration = Duration::from_secs(60);
/// kept: C/server.rs:322. `FG_REJOIN_GRACE_MS`, default 10,000. [est 8]
pub(crate) fn rejoin_grace() -> Duration;

/// The node-control stream link (spec §3 links table `NodeControl`): coordinator → one node, `Bytes{floor: CONTROL_FLOOR, cap: 64 MiB}`, path chunks; at the cap only the newest header-only `Committed` per table is kept in `held` (a gap → the node asks `head`). Unacked pushes are resent after reconnect while the node is not lost (3.8). [est 6]
pub(crate) struct NodeControl { peer: Arc<fg_protocol::transport::peer::Peer>, held: Mutex<BTreeMap<(String, String) /* project, table */, fg_protocol::control::Committed>> }
/// new: one push of the node-control stream (3.17 row "node control", 3.34). [est 10]
#[derive(Clone)] pub(crate) enum ControlPush {
    Lease(Box<fg_protocol::control::LeaseSpec>, Arc<fg_protocol::control::Body>),
    Peers(fg_protocol::control::Peers),                     // the job's whole route table (6.29, 6.31)
    Cancel { job: String, calls: Option<Vec<String>>, lease: Option<u64> },
    JobDone { job: String },
    Committed(fg_protocol::control::Notice),                // full or stripped to header-only (3.36)
    SecretRevoked { project: String, name: String },
    Shrink { job: String, generation: u64, set: String, give: u32 },
}
impl fg_protocol::pipe::PipeSend for NodeControl {
    type Req = ControlPush;
    type Resp = ();
    /// new: header + body bytes. [est 3]
    fn bytes(&self, req: &ControlPush) -> u64;
    /// new: the framed message with `env{pipe, key, from}`; resolves when the stream's cumulative `Ack` covers `key` (3.3, 3.19). [est 10]
    fn send<'a>(&'a self, key: u64, req: &'a ControlPush) -> BoxFuture<'a, Result<()>>;
}
/// new: per connection, what dispatch needs. [est 10]
struct ConnCtx {
    role: String,                                  // client | node | worker | relay
    project: String,                               // "" on a client connection whose `Hello` names no project: its `update` is `fg update` (3.33)
    access: fg_store::auth::Access,
    peer: Arc<fg_protocol::transport::peer::Peer>,
    node: Option<String>,                          // set by `join`
    protocol_ok: bool,                             // false: only `update` is served (3.34 `Hello`)
    publishes: Mutex<HashMap<u64 /* pipe */, fg_protocol::pipe::PipeRecv<(fg_protocol::control::Publish, fg_protocol::control::Body)>>>,
    uplink: Mutex<Option<fg_protocol::pipe::PipeRecv<UplinkMsg>>>,
}
/// new: messages of the node uplink stream (3.17 "node uplink", 3.34 `Progress`; a `Shrink`'s answer rides `Publish.shrunk`, 6.31). [est 3]
enum UplinkMsg { Progress { job: String, generation: u64, ops: BTreeMap<String /* op */, fg_protocol::control::Progress>, edges_down: Vec<fg_protocol::EdgeId>, units_left: BTreeMap<String /* set */, u32> } }

impl Server {
    /// kept: C/server.rs:403 (async now). Loads TLS authority and registry; refuses `FG_HANDOFF_MS` ≤ `FG_COMMIT_INTERVAL_MS` naming both (6.34); sets the `LANCE_*` env (3.16); raises `RLIMIT_NOFILE` (3.10). Errors: Definition, Io. [est 24]
    pub async fn new(opts: ServerOptions) -> Result<Arc<Server>>;
    /// Restart sequence (6.32), the same on a first start: (1) reserve the generation block (`generations`); a generation of an earlier process was never registered by this process's `Publisher::lease`, so it is refused (6.5); (2)-(4), (8) `recover_jobs`; (5) is inside `ProjectHost::open`; (6) the lease clock starts; listens; spawns `watch_leases`; sets `rejoin_until` = now + `FG_REJOIN_GRACE_MS` so step (7) `lease_queued` runs once every node of `known` joined or the grace passed. No lease of the old process is adopted (6.32). Returns the bound address. Errors: Io, Catalog. Requests: 1 synced catalog txn; per project 6.33's 2 CS steps. [est 22]
    pub async fn start(self: &Arc<Self>) -> Result<std::net::SocketAddr>;
    /// new (6.32 steps 2-4 and 8): loads `jobs.json`; a job with `Cancelled` gets catalog status `cancelled` (no lease); a job with an `Entry` and neither `Cancelled` nor `Ended` is running: its project opens (6.33 runs), then `ProjectHost::replan(request, inputs)` (committed prefixes from 6.33 via `Publisher::ranges`) and `Jobs::insert` queued in `submit_order`; a job the catalog lists running that is not running in `jobs.json` gets status `failed` with "the coordinator restarted before it stored the job's request; run it again" (`wait` returns it); then `JobLog::compact`. Errors: Catalog, Io. Requests: catalog reads and one txn per project. [est 32]
    async fn recover_jobs(self: &Arc<Self>) -> Result<()>;
    /// kept: C/server.rs:484 (+ `protocol`). [est 8]
    fn hello(&self) -> fg_protocol::message::Message;
    /// kept: C/server.rs:502. [est 6]
    pub(crate) async fn project(&self, name: &str) -> Result<Arc<ProjectHost>>;
    /// kept: C/server.rs:511. Opens a project: claims its store (6.2); when it creates the project, `Catalog::partitions(project, Some(FG_PARTITIONS or 1024))` first (6.30: read only at creation; a later different value is refused by the catalog); `ProjectHost::open`; subscribes `route_committed`, `route_index_pages`, `route_revoked`. [est 32]
    pub(crate) async fn project_in(&self, name: &str, client_store: Option<&str>) -> Result<Arc<ProjectHost>>;
    /// kept: C/server.rs:588. Token, role and certificate checks. Errors: PermissionDenied. [est 25]
    fn authenticate(&self, remote: &fg_protocol::transport::Remote, role: &str, project: &str, token: Option<&str>) -> Result<(fg_store::auth::Access, String)>;
    /// kept: C/server.rs:624. Hello (a `protocol` mismatch gets one `Error` naming both versions, then only `update`), relay, accept, then `on_message` per frame; on close `node_left`. [est 35]
    async fn connection(self: Arc<Self>, incoming: fg_protocol::transport::Incoming);
    /// new: one arm per received message: `Request` → `node_call` / `client_call` / `worker_cert`; `Publish` → `on_publish`; `Progress` → `on_uplink`; `Upload` chunk → `on_upload`; `Ack` → the `Peer` (frees `NodeControl` pushes and records the node's acked key for liveness, 6.26); `Chunk` reassembled by the `Peer` below dispatch; `Fetch` → `Error` "the coordinator serves no blob bytes" (kept C/server.rs:666-683). Every frame from a node sets `NodeEntry.last_frame` (6.26). [est 25]
    async fn on_message(self: &Arc<Self>, cx: &ConnCtx, frame: fg_protocol::frame::Frame);
    /// kept: C/server/calls.rs:49, new arm set (table below); typed args by the fg-protocol argument helper (dedup C1). Errors: per handler. [est 30]
    async fn node_call(self: &Arc<Self>, cx: &ConnCtx, method: &str, args: &serde_json::value::RawValue, body: Option<fg_protocol::control::Body>) -> Result<(Value, Option<fg_protocol::control::Body>)>;
    /// kept: C/server/calls.rs:401, new arm set (table below): the server's own methods; every other method goes to `ProjectHost::call` of the connection's project (8.0); `append`/`update` naming `upload` first join that `Upload` stream into the body (3.28). Errors: per handler. [est 28]
    async fn client_call(self: &Arc<Self>, cx: &ConnCtx, method: &str, args: &serde_json::value::RawValue, body: Option<fg_protocol::control::Body>) -> Result<(Value, Option<fg_protocol::control::Body>)>;
    /// new: a `Publish` on a lease's publish stream: `PipeRecv::accept` releases in key order; each `Part.inline` row of the body is decoded into its batch; `Publisher::submit(p, inline, body)` (its `check_generation` is the fence, 6.5); the ack goes back as `Published{env.key}`, a refusal as `Error{kind: Fenced}`; `shrunk` → `Server::shrunk` at receipt, awaited before `PipeRecv` releases this stream's next publish and before this publish's `lease_done` is handled (6.31 rule 4); `lease_done` → `Server::lease_done` (6.31); `error` → the job fails after the parts before it commit (3.31). Requests: ½ NC in, ½ CN out. [est 22]
    async fn on_publish(self: &Arc<Self>, cx: &ConnCtx, env: fg_protocol::Env, p: fg_protocol::control::Publish, body: fg_protocol::control::Body);
    /// new: `Progress` → per op `JobRecords::record_progress` (latest cumulative replaces, 3.32) + `Server::progressed` (stall clock, `units_left`, `edges_down`). [est 10]
    async fn on_uplink(self: &Arc<Self>, cx: &ConnCtx, env: fg_protocol::Env, msg: UplinkMsg);
    /// new: a chunk of a client `Upload` stream to the coordinator (a `Request{method: "upload"}`; `env` is its `Request.env`, 3.18), ordered by the stream's `PipeRecv`: forwarded to the waiting `append`/`update` (3.28); only the `end` chunk gets a `Reply`, once every chunk is held (3.33). [est 12]
    async fn on_upload(&self, cx: &ConnCtx, env: fg_protocol::Env, chunk: Bytes);
    /// new: pushes on a node's `NodeControl` pipe (`Pipe::push(&self)`, no lock around the pipe, dedup H5; never waits for a reply) and notes its send time in `NodeEntry.pushes` (6.26). Errors: the node is gone (ignored: liveness handles the lease). [est 8]
    pub(crate) async fn push(&self, node: &str, msg: ControlPush);
    /// new: per project, forwards each `Notice` (never waited for: the next cycle or edit starts at once, 3.38): full to nodes following or serving SQL on the table, nodes with a `LiveLog` reader of it, and lease holders of the table when `schema` is set; header only (fragments, rows None) to the job's other nodes (3.36); `Committed.added` (the system-table rows a version added) only to nodes whose running lease reads that system table live (`follow=True`, 3.38), filled by the committer from the version's Append parts (inline ≤ 256 KiB, else fragment ids). [est 26]
    async fn route_committed(self: Arc<Self>, project: String, rx: broadcast::Receiver<fg_protocol::control::Notice>);
    /// new: `IndexPages` on its own bulk stream to the nodes serving the table (3.17). [est 8]
    async fn route_index_pages(self: Arc<Self>, project: String);
    /// kept: C/server.rs:723; a ticket that `check_ticket` already accepted still routes relayed connections of its session until `TICKET_TTL` (spec 3.9). [est 15]
    async fn relay(&self, incoming: fg_protocol::transport::Incoming, project: &str, ticket: &str);
    /// kept: C/server.rs:750. [est 10]
    pub(crate) fn ticket(&self, project: &str, node: &str, scope: fg_store::system::Scope) -> Result<String>;
    /// kept: C/server.rs:769. [est 14]
    fn worker_cert(&self, access: &fg_store::auth::Access, args: &serde_json::value::RawValue) -> Result<Value>;
    /// kept: C/server/calls.rs:716. A data node address and ticket, in turn; the node then serves SQL on the project's tables (`route_committed`). [est 16]
    async fn data_node(&self, project: &str, access: &fg_store::auth::Access) -> Result<Value>;
    /// kept: C/server/calls.rs:790. `ProjectHost::plan`; hit-only → `finish_hit_only` (6.22); else the `Entry` line (no fsync, 6.3) before the first lease, `Jobs::insert` queued in `submit_order`, then `lease_queued` (6.39). Errors: Planning. Requests: submit ½ + lease ½ CN. [est 24]
    pub(crate) async fn submit(self: &Arc<Self>, project: &str, host: &Arc<ProjectHost>, req: fg_protocol::graph::RunRequest, body: Option<RecordBatch>) -> Result<String>;
    /// 6.25 steps 1-3: an ended job → no-op, replies at once; else the `Cancelled` line fsynced before the reply; `ProjectHost::cancel`; then `Server::cancel_job` (leases.rs). Requests: 1 fsync, n `Cancel` ½ CN. [est 16]
    async fn cancel(self: &Arc<Self>, project: &str, job: &str) -> Result<()>;
    /// new: node `head` (3.33, 6.19): `ProjectHost::head` with its body. Requests: 0, or 1 CS GET when the manifest copy is missing. [est 6]
    async fn head(&self, args: &serde_json::value::RawValue) -> Result<(Value, Option<fg_protocol::control::Body>)>;
    /// new: node `blob_rows` (3.33, 5.59): `ProjectHost::blob_rows(pack, rows)`, rows from the control body; replies the version after the commit. Requests: data 1 + manifest 1 CS. [est 6]
    async fn blob_rows(&self, args: &serde_json::value::RawValue, body: Option<fg_protocol::control::Body>) -> Result<Value>;
}
```

The argument helpers `arg`, `arg_str`, `parse` and `MessageArgs` (today `C/server.rs:347-358`,
`:788-792`) are deleted: every arm reads its typed arguments with the one fg-protocol helper
(dedup C1, `Request.args` as `RawValue`).

Dispatch arms (spec 3.33; each arm is one or two lines inside `node_call` / `client_call`,
counted there). "→" names the handler and its signature.

Node → coordinator (`node_call`):

| Method | Handler |
|---|---|
| `join` | `Server::join(&self, cx: &ConnCtx, args) -> Result<Value>` (nodes.rs) |
| `ready` | `Server::node_ready(&self, node: &str, listen: Option<String>) -> Result<()>` (nodes.rs; spec 3.33, kept form C/server/nodes.rs:155) |
| `update` | `Server::node_update(&self, args) -> Result<Value>` (version.rs) |
| `stores` | `Server::stores_changed(&self, node: &str, seen: &Value)` (nodes.rs) |
| `worker` | `ProjectHost::register_worker(&self, w: &WorkerRow, code: Option<&BTreeMap<String, String>>) -> Result<()>` (host.rs); args `{project, row, code?}` (spec 3.33) |
| `store_credentials` | `Server::store_credentials(&self, cx: &ConnCtx, args) -> Result<Value>` (nodes.rs) |
| `project_store` | `Server::project_store(&self, cx: &ConnCtx, project: &str) -> Result<Value>` (nodes.rs) |
| `check_ticket` | `Server::check_ticket(&self, cx: &ConnCtx, ticket: &str) -> Result<Value>` (nodes.rs) |
| `check_peer` | `Server::check_peer(&self, cert: &str) -> Result<Value>` (nodes.rs) |
| `fleet` | `Server::fleet(&self, access: &Access, args) -> Result<Value>` (nodes.rs) |
| `head` | `Server::head(&self, args) -> Result<(Value, Option<Body>)>` (server.rs) |
| `job_status` | `ControlPlane::job_status` of the project's `ProjectHost` (host.rs) |
| `blob_rows` | `Server::blob_rows(&self, args, body) -> Result<Value>` (server.rs; 5.59) |
| deleted: `secret`, `reserve`, `edit_commit`, `log`, `committed`, `next_chunk`, `chunk_done`, `produced`, `report_produced`, `finished`, `record_call`, `find_call`, `latest_call`, `progress` | the arm answers `Error{kind: Protocol}` "method removed" |

Client → coordinator (`client_call`). On a client connection whose `Hello` names no project,
`update` is `fg update` (3.33; today `C/server.rs:613`, `calls.rs:409`); with a project it is
the editable update and goes to `ProjectHost::call`.

| Method | Handler |
|---|---|
| `update` (no project) | `Server::update(&self, access: &Access, args) -> Result<Value>` (version.rs) |
| `use_store` | `Server::project_in(&self, name, Some(store))` (server.rs) |
| `remove_project` | `Server::remove_project(&self, project: &str) -> Result<()>` (nodes.rs, kept C/server/calls.rs:605) |
| `submit` | `Server::submit(&self, project, host, req, body) -> Result<String>` (server.rs) |
| `cancel` | `Server::cancel(&self, project, job)` (server.rs) |
| `data_node` | `Server::data_node(&self, project, access)` (server.rs) |
| `share` | `Server::share(&self, project: &str, args) -> Result<()>` (nodes.rs, kept C/server/calls.rs:582) |
| `stop_worker` | `Server::stop_worker(&self, project: &str, worker: &str) -> Result<u64>` (nodes.rs) |
| `worker_cert` (role worker) | `Server::worker_cert(&self, access, args)` (server.rs) |
| `actor_open` | `Server::actor_open(&self, project, host, args) -> Result<Value>` (actors.rs) |
| `append`, `update` (with project), `delete` naming `upload` | the `Upload` stream joined into the body, then `ProjectHost::call` |
| every other method (`open_store`, `define_view`, `status`, `wait`, `pin`, `progress`, `call_blob`, `table_kind`, `register_worker`, `secret`, `set_secret`, `remove_secret`, `job_graph`, `job_code`, `delete_recipe`, `store_uri`, `append`/`update`/`delete`, `sync_literal`, `declare`, `upload_bundle`, `stored_recipes`, `sql`, `gc`, `drop`, `draw`, `graph`) | `ProjectHost::call(method, args, body)` (host.rs, 8.0) |
| deleted: `table_version`, `table_uri`, `set_index`, `drop_table` | `Error{kind: Protocol}` "method removed" |

Messages received by the coordinator (`on_message`): `Hello` (first frame, `connection`),
`Request`, `Publish` (with `shrunk`, 6.31), `Progress` (uplink), `Ack`, `Chunk` (reassembled below
dispatch), `Upload` chunks, `Fetch` (refused), and `Reply`/`Error` to its own requests (resolved
by the `Peer`). Sent: `Lease`, `Peers`, `Cancel`, `JobDone`, `Committed`, `SecretRevoked`,
`Shrink` (`ControlPush`), `IndexPages` (`route_index_pages`), `Published`, `Ack` (publish and
uplink `PipeRecv`s, ≤ once per 100 ms), `Error`, and the requests `probe_stores`, `worker_jobs`,
`stop_worker` (nodes.rs).

Sum: 613 lines vs budget 460 (+33%; 2026-11-25: `shrunk` in `on_publish` +2, `Shrunk` out of the uplink −3, `Committed.added` routing +4, spec 3.38, 6.31).
FLAG: over 20% after moving the project arms to `ProjectHost::call` (D1) and deleting the
argument helpers (C1). Today's `server.rs` + `calls.rs` are 1,774 lines. What the spec puts here
and the 460 row did not count: the `jobs.json` log with its base64 body helper (`JobEntry`,
`JobLine`, `JobLog`, `body_rows`: 67, 6.3), the `NodeControl` link and `ControlPush` (26), the
publish and uplink receivers and `on_message` (77), `route_committed` and `route_index_pages`
(30), the restart sequence (`start`, `recover_jobs`: 54, 6.32). Without them 356. Proposed
budget: 610 (spec §6 "Files" row to change, reported).

---

### `next/crates/coordinator/src/leases.rs`
Budget 545 (spec §6 "Files"), from `C/server/leases.rs` (821). One lease per (job, node) under
one generation (6.26), the route table, `partition_leases` and row mode (6.30), the one recovery
path (6.27: fence, drain, plan from committed state, lease), node lost (6.26), rejoin of the same
node process (6.29), rebalance (6.31), hand-off with doubling (6.34), the queue (6.39) and cancel
(6.25). Nothing here is durable (6.26); the `jobs.json` lines are `server::JobLine`.

```rust
/// new: every running job of the server, in memory only (6.26). The fence itself is `Publisher::check_generation` (6.5, dedup C8); this keeps the lease records it mirrors. [est 6]
pub struct Jobs {
    inner: Mutex<HashMap<String, JobState>>,
    pub(crate) clock: Arc<LeaseClock>,
    pub(crate) changed: Notify,
}
/// new: one job's lease state (6.26). A job is queued while `leases` is empty and it is not cancelled (6.39). [est 17]
pub(crate) struct JobState {
    pub project: String,
    pub entry: Arc<crate::server::JobEntry>,
    pub plan: Arc<crate::plan::Planned>,                // from `plan` at submit, `replan` at re-lease and restart
    pub placement: Vec<fg_protocol::control::Placement>,// the last placement: `plan_placement`'s `previous` at re-lease
    pub leases: BTreeMap<u64 /* generation */, LeaseRecord>,   // fenced ones kept until the job ends (status `Fenced`)
    pub routes: Vec<fg_protocol::control::LeaseRoute>,  // the running leases (sent whole in `LeaseSpec.routes`, `Peers`)
    pub cancel: Option<Duration>,                       // lease clock when `Cancel` went out; Some = never leased again (6.25 step 2)
    pub releasing: bool,                                // a fence is draining; no second re-lease starts (6.27)
    pub handoffs: BTreeMap<(String /* set */, u32, u32), u32>,   // h per (stage set, lo, hi) (6.34)
    pub previous: BTreeMap<String /* set */, BTreeMap<String /* node */, (u32, u32)>>,  // kept boundaries (6.30)
    pub failed: Option<fg_protocol::control::WireError>,// a lease-level error (`Publish.error`): the job fails once its leases end
}
/// new: one lease (spec 6.26; reported in catalog `leases` rows and `fg.nodes.leases`). [est 13]
pub(crate) struct LeaseRecord {
    pub generation: u64,
    pub node: String,
    pub sets: Vec<fg_protocol::control::SetRange>,      // its route entry
    pub status: LeaseStatus,
    pub started: Duration,                              // lease clock
    pub progressed: Duration,                           // last committed part or rise of done + failed (6.34)
    pub done_failed: u64,
    pub units_left: BTreeMap<String /* set */, u32>,
    pub shrink: Option<(Duration /* sent at */, String /* idle node */)>, // a `Shrink` awaiting its answer (6.31 rules 1, 5; 6.34)
    pub edges_down: Vec<fg_protocol::EdgeId>,
}
/// new: running / done / fenced (6.26); `JobState`'s fenced set is the records whose status is `Fenced` (dedup C8). Catalog statuses `moved` and `cancelled` come from `FenceWhy` (5.51). [est 3]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeaseStatus { Running, Done, Fenced }

/// kept: C/server.rs:224. Time that pauses while the coordinator is stopped (100 ms tick). [est 3]
pub(crate) struct LeaseClock { micros: std::sync::atomic::AtomicU64 }
impl LeaseClock {
    /// kept: C/server.rs:231. [est 15]
    pub(crate) fn start() -> Arc<LeaseClock>;
    /// kept: C/server.rs:250. [est 3]
    pub(crate) fn now(&self) -> Duration;
}
/// kept: C/server/leases.rs:5. `FG_HANDOFF_MS`, default 30,000. [est 8]
pub(crate) fn handoff_after() -> Duration;

/// Partition ranges with equal fragment counts per stage set, each node keeping its previous boundaries where counts allow; row mode below 2 fragments per node (6.30). Home sets hold [0, P − 1]. [est 45]
pub fn partition_leases(fragments: &[u64], nodes: &[String],
                        previous: &BTreeMap<String, (u32, u32)>, p: u32) -> (fg_protocol::control::SplitMode, BTreeMap<String, (u32, u32)>);

impl Jobs {
    /// new. [est 4]
    pub(crate) fn new(clock: Arc<LeaseClock>) -> Self;
    /// new: runs `f` on a job's state under the lock. [est 4]
    pub(crate) fn with<R>(&self, job: &str, f: impl FnOnce(&mut JobState) -> R) -> Option<R>;
    /// new: registers a job at submit or restart, queued (no lease yet). [est 4]
    pub(crate) fn insert(&self, job: &str, state: JobState);
    /// new: removes a job once it ended (6.21: lease records forgotten). [est 3]
    pub(crate) fn remove(&self, job: &str) -> Option<JobState>;
    /// new: running lease records of `node` (`fg.nodes.leases`, liveness, node lost). [est 6]
    pub(crate) fn leases_of(&self, node: &str) -> Vec<(String, LeaseRecord)>;
}

impl Server {
    /// 6.39: leases queued jobs in `submit_order`, lowest first, stopping at the first that cannot be placed (a job whose resources are busy waits; no job is leased past an earlier waiting one). Not before restart step 7 (`rejoin_until`). Run at submit, `lease_done`, job end, `join`, `ready`, the end of the restart wait. [est 14]
    pub(crate) async fn lease_queued(self: &Arc<Self>);
    /// Leases a planned job whole (6.27 step 4, also the first lease): `plan_placement` over the live nodes with `JobState.placement` as `previous` (`Ok(None)` → returns false, queued), per stage set `partition_leases` with `previous`, one lease per node carrying all its stage sets, one new generation each (`generations`), a new route table; `positions` (first lease: fresh ranges from the `pos` block; re-lease: `Publisher::ranges` with committed prefixes under the original producer ids, fresh above); `given`: a hand-off's `SetRange`s placed on that node (6.34); `ProjectHost::lease_spec` per lease (fresh `seal_key` reseal per node); `Publisher::lease(job, g, writes, positions)` before the push; catalog `leases` rows off the path in one `CatalogTx::record_leases(project, rows)` (also how `release`, `lease_done`, cancel and `shrunk` write status changes: one upsert of the changed rows). Refuses a cancelled job (6.25 step 2). Returns false when it cannot be placed now (queued). Errors: Planning (`WorkerTooBig`). Requests: n `Lease` ½ CN. [est 50]
    pub(crate) async fn lease_job(self: &Arc<Self>, job: &str, given: Option<(String /* node */, Vec<fg_protocol::control::SetRange>)>) -> Result<bool>;
    /// The one recovery path (6.27), for node lost, node process restarted, edge cut and hand-off (`why` Relet or Handoff): (1) `Publisher::fence(job, every generation, why)`, records `Fenced`, catalog rows `moved`; (2) `Publisher::settled(job)`; (3) `ProjectHost::replan(entry.request, entry.inputs)` (`LeaseSpec.rerun`); (4) `lease_job(job, given)`. A cancelled job stops after (2) (6.25). A failed placement leaves the job queued. Requests: 6.27 counts. [est 26]
    pub(crate) async fn release(self: &Arc<Self>, job: &str, why: crate::publish::FenceWhy, given: Option<(String, Vec<fg_protocol::control::SetRange>)>);
    /// 6.29, called by `join` when `Hello.process_start` is unchanged: per `LeaseReport`, a `Running` record of a job not cancelled on this node is adopted; when the node's address changed the route table is updated and `Peers` goes to every node of the job; any other report gets `Cancel{lease: generation}`. Returns (adopted, cancelled). [est 22]
    pub(crate) async fn rejoin(self: &Arc<Self>, node: &str, reports: &[fg_protocol::control::LeaseReport], address_changed: bool) -> (Vec<(String, u64)>, Vec<(String, u64)>);
    /// A lease's `lease_done` publish was received (6.31): record `Done`, route entry removed, its `shrink` cleared (answered, nothing given: rule 5); when the job is not cancelled and the node holds no other lease of the job, `rebalance(job, node)`; the job ends (`end_job`) once every lease is `Done` or `Fenced`, no lease has a `shrink` out, and `settle` returns (6.21, 6.25 step 7); a lease's `shrink` naming this node as idle node stays out until answered. Then `lease_queued`. [est 22]
    pub(crate) async fn lease_done(self: &Arc<Self>, job: &str, generation: u64);
    /// 6.31 rule 1: when no `Shrink` is out for `idle`, over the job's rebalanceable stage sets the running lease with the most `units_left[set]` ≥ 2 among those with no `shrink` out gets `Shrink{set, give: ⌊units_left[set] / 2⌋}`, and its record `shrink = (now, idle)`; never for a cancelled job or a set fed by edges, sources or `by=`. Requests: `Shrink` ½ CN. [est 20]
    async fn rebalance(self: &Arc<Self>, job: &str, idle: &str);
    /// 6.31 rule 4, called by `on_publish` at receipt of `Publish.shrunk`, once: dropped unless the generation's record is `Running` with `shrink` out and the job is running and not cancelled; `shrink` cleared; `range` None → nothing (6.34 may act); else the holder's route entry narrows (fragment mode [lo, m − 1]; row mode unchanged), the record's idle node gets a `Lease` of that set under a new generation with route entry `SetRange{set, m, h, after}`, inserted `Running` before this returns, and `Peers` with the new table goes to every node of the job; when the idle node is gone, `release(job, Relet, None)` (6.27). Nothing is fenced; neither lease is `moved`. Requests: `Lease` ½ + `Peers` ½ CN. [est 28]
    pub(crate) async fn shrunk(self: &Arc<Self>, job: &str, generation: u64, units: fg_protocol::control::ShrunkUnits);
    /// `Progress`: `progressed` when `done + failed` rose, `units_left`, `edges_down` (6.34, 6.26 edge cut). [est 10]
    pub(crate) fn progressed(&self, job: &str, generation: u64, done_failed: u64, units_left: BTreeMap<String, u32>, edges_down: Vec<fg_protocol::EdgeId>);
    /// Every 100 ms tick (lease clock): node lost (6.26: (i) `NodeEntry.closed` older than `rejoin_grace()`; (ii) for a lease holder, `last_frame` or the oldest unacked push in `pushes` older than `DEAD_PEER` + `rejoin_grace()`) → `node_lost`; stalled leases → `release(Handoff, given)`; the 30 s cancel deadline → `Publisher::fence(job, [g], Cancel)` (6.25 step 6); `EDGE_GRACE` edge cuts (6.26); the end of the restart wait → `lease_queued` (6.32 step 7). [est 32]
    pub(crate) async fn watch_leases(self: Arc<Self>);
    /// 6.26 node lost: the node leaves `nodes` (`Departed`); per job it holds: cancelled → `Publisher::fence(job, [g], Cancel)`, records `Fenced`, ends the job when no lease is running (6.25 steps 3, 6); else `release(Relet)`. [est 14]
    pub(crate) async fn node_lost(self: &Arc<Self>, node: &str);
    /// 6.34: leases with no progress for `handoff_after() × 2^min(h, 16)` while a node of the set sent `lease_done`, holds no lease of the job, and is not the idle node of a `shrink` younger than `handoff_after()` (a `range: None` answer clears it); returns (job, generation, idle node). Never for a cancelled job. [est 20]
    fn stalled(&self, now: Duration) -> Vec<(String, u64, String)>;
    /// 6.25 steps 2-4: marks the job cancelled (`cancel` = now); a job no node holds (queued, or all its nodes lost) ends `cancelled` at once; else `Cancel` (header only) to each holding node after its `Lease`. Requests: n `Cancel` ½ CN. [est 16]
    pub(crate) async fn cancel_job(self: &Arc<Self>, job: &str);
    /// 6.21-6.23 on the cluster: `ProjectHost::finish` (settle, status, `jobs.outputs`, transaction), the `Ended{job}` line (unsynced, 6.3), `JobDone` to the job's nodes, `Publisher::end_job`, `Jobs::remove`; then `lease_queued`. Requests: n `JobDone` ½. [est 16]
    pub(crate) async fn end_job(self: &Arc<Self>, job: &str, outcome: crate::jobs::JobOutcome);
}
```

Deleted from today's `C/server/leases.rs`: `check_generation` and the `Fence` impl (the fence is
`Publisher::check_generation`, 6.5, dedup C8), `fence_lease` (cancel calls `Publisher::fence`
directly, 6.25 step 6), adoption at restart and `rejoin_window_end` (6.32 adopts nothing),
`Units` (spec `ShrunkUnits`), per-job `positions` (from `Publisher::ranges`), the "a lease whose
`lease_done` arrived is not leased again" rule (6.27 step 3 covers its units from committed
state).

Sum: 424 lines vs budget 545 (−22%; 2026-11-25: `shrunk` drop rules and the idle-node record +4, spec 6.31). Under by more than 20% because the spec removed adoption at
restart, the second fence and per-job position state; the budget row may drop to 420 (reported).

---

### `next/crates/coordinator/src/nodes.rs`
Budget 250 (spec §6 "Files"), from `C/server/nodes.rs` (385), `C/server/fleet.rs` (282),
`C/server/stores.rs` (269). Join (with the per-join `seal_key`, 6.47), rejoin (6.29), node
lost (6.26), fleet rows (`fg.projects`, `fg.nodes`, `fg.edges` through
`fg_store::system::Fleet`), stores seen, the small node requests.

```rust
/// kept: C/server.rs:53, changed: + process start, graphs sent, control pipe, seal key, liveness (6.26); − `sent_blobs` (blobs ride `LeaseSpec.blobs`). [est 22]
pub(crate) struct NodeEntry {
    pub id: String,
    pub host: String,
    pub labels: Vec<String>,
    pub resources: fg_protocol::control::Resources,
    pub addr: Mutex<Option<String>>,                 // data port; a changed address at rejoin → `Peers` (6.29)
    pub peer: Mutex<Arc<fg_protocol::transport::peer::Peer>>,
    pub access: fg_store::auth::Access,
    pub policy: Option<fg_store::auth::policy::Policy>,
    pub stores: Mutex<HashMap<String, Seen>>,
    pub started: i64,
    pub memory: u64,
    pub version: Option<String>,
    pub process_start: u64,                          // Hello.process_start: a change = restarted process (6.26)
    pub graphs: Mutex<HashSet<Key>>,                 // graph_hash values it holds (Hello.graphs + sent, 6.37)
    pub control: fg_protocol::pipe::Pipe<crate::server::NodeControl>,   // methods take &self: no lock (dedup H5)
    pub seal_key: Mutex<[u8; 32]>,                   // drawn at each `join`, replaced by the next (6.47)
    pub last_frame: Mutex<Duration>,                 // lease clock of its last frame of any kind (6.26 (ii))
    pub pushes: Mutex<VecDeque<(u64 /* key */, Duration /* sent */)>>,  // unacked node-control pushes; front = oldest (6.26 (ii))
    pub closed: Mutex<Option<Duration>>,             // lease clock when its connection closed (6.26 (i))
    pub serving: Mutex<BTreeSet<(String, String)>>,  // (project, table) it serves SQL on or follows: full `Committed`
}
/// kept: C/server.rs:78. [est 4]
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Seen { Id(String), Unseen(String) }
/// kept: C/server.rs:84. [est 6]
impl Seen { fn from_wire(v: &Value) -> Seen; }
/// kept: C/server.rs:332, + `process_start`, `leases` (spec `LeaseReport{job, generation}`), `graphs`, `protocol` (3.34 `Hello`). [est 12]
#[derive(Serialize, Deserialize)]
struct Join { host: String, labels: Vec<String>, resources: fg_protocol::control::Resources, policy: Option<fg_store::auth::policy::Policy>,
              names: Vec<String>, memory: u64, version: Option<String>, process_start: u64,
              leases: Vec<fg_protocol::control::LeaseReport>, graphs: Vec<Key>, protocol: u32 }
/// kept: C/server/fleet.rs:22. [est 5]
#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct Known { pub store: Option<String>, pub created: i64, pub opened: Option<i64> }
/// kept: C/server/fleet.rs:29. [est 1]
pub(crate) type Departed = BTreeMap<String, (fg_store::system::NodeRow, fg_store::auth::Access)>;
/// kept: C/server/fleet.rs:32 (used by `apps/fg/src/lib.rs:875`). [est 6]
pub fn known_stores(state_dir: &Path) -> Result<BTreeMap<String, String>>;
/// kept: C/server/fleet.rs:39. [est 8]
pub(crate) fn load_known(path: &Path) -> Result<BTreeMap<String, Known>>;
/// new: `fg_store::system::Fleet` over the server's nodes and jobs (`fg.nodes.leases`: each lease's `SetRange`s from `Jobs`, home sets [0, P − 1], 6.30). [est 4]
pub(crate) struct ServerFleet { server: std::sync::Weak<Server>, project: String }
impl fg_store::system::Fleet for ServerFleet {
    /// `fg.edges`: per lease `edges_down` and the nodes' edge reports (UC029). [est 8]
    fn edges(&self, who: &fg_store::auth::Access) -> RecordBatch;
    /// kept: C/server/fleet.rs:172 (`projects_of`). [est 12]
    fn projects(&self, who: &fg_store::auth::Access) -> RecordBatch;
    /// kept: C/server/fleet.rs:192 (`nodes_of`), leases from `Jobs::leases_of`. [est 20]
    fn nodes(&self, who: &fg_store::auth::Access) -> RecordBatch;
}

impl Server {
    /// kept: C/server/nodes.rs:6, changed (3.33, 6.29, 6.47): draws a fresh random `seal_key`; same node within the grace and same `process_start` → rejoin (`Server::rejoin`; its resent publishes are deduped by 6.6); a new or changed `process_start` → new id, its old leases are a "node process restarted" event (`node_lost`, 6.26). During the restart wait (6.32 step 7) a join may end the wait (`lease_queued`). Reply JSON: `{node, cert, key, ca, labels, stores, org, seal_key: hex}` (the identity reply of `C/server/nodes.rs:102-146` plus `seal_key`; Part B `Joined` reads it); no lease lists: every reported lease not adopted gets a `Cancel{lease}` on node control (`rejoin`, spec 6.29). Errors: PermissionDenied, protocol mismatch. Requests: reply ½. [est 38]
    pub(crate) async fn join(self: &Arc<Self>, cx: &crate::server::ConnCtx, args: &serde_json::value::RawValue) -> Result<Value>;
    /// kept: C/server/nodes.rs:155 (form and job kept). `ready{listen}`, sent once after `join` and after each rejoin (spec 3.33): records the node's data address, then `lease_queued` (6.39). Errors: NotFound (unknown node). Requests: reply ½. [est 8]
    pub(crate) async fn node_ready(self: &Arc<Self>, node: &str, listen: Option<String>) -> Result<()>;
    /// kept: C/server/nodes.rs:227. Connection closed: `closed` set; `watch_leases` declares the node lost after `rejoin_grace()` (6.26 (i)). [est 8]
    pub(crate) async fn node_left(self: &Arc<Self>, node: &str);
    /// kept: C/server/nodes.rs:357, :376. Live nodes serving a project. [est 8]
    pub(crate) fn project_nodes(&self, project: &str) -> Vec<Arc<NodeEntry>>;
    /// kept: C/server/nodes.rs:324. `stop_worker` request to the nodes running it. Requests: 1 per node. [est 12]
    pub(crate) async fn stop_worker(&self, project: &str, worker: &str) -> Result<u64>;
    /// kept: C/server/calls.rs:329. [est 5]
    pub(crate) async fn store_credentials(&self, cx: &crate::server::ConnCtx, args: &serde_json::value::RawValue) -> Result<Value>;
    /// kept: C/server/calls.rs:333. [est 8]
    pub(crate) async fn project_store(&self, cx: &crate::server::ConnCtx, project: &str) -> Result<Value>;
    /// kept: C/server/calls.rs:353, changed (spec 3.9): accepts a ticket once (marks it used instead of removing it, so `relay` finds its node until `TICKET_TTL`); a used ticket → PermissionDenied "unknown or expired data ticket". [est 11]
    pub(crate) fn check_ticket(&self, cx: &crate::server::ConnCtx, ticket: &str) -> Result<Value>;
    /// kept: C/server/calls.rs:373. [est 10]
    pub(crate) fn check_peer(&self, cert: &str) -> Result<Value>;
    /// kept: C/server/fleet.rs:243. [est 10]
    pub(crate) async fn fleet(&self, access: &fg_store::auth::Access, args: &serde_json::value::RawValue) -> Result<Value>;
    /// kept: C/server/calls.rs:582 (`share`). [est 10]
    pub(crate) async fn share(&self, project: &str, args: &serde_json::value::RawValue) -> Result<()>;
    /// kept: C/server/calls.rs:605 (`remove_project`). [est 10]
    pub(crate) async fn remove_project(&self, project: &str) -> Result<()>;
    /// kept: C/server/fleet.rs:89. A project readable by SQL of another organization. Errors: PermissionDenied (`not_shared`, :257). [est 18]
    pub(crate) async fn readable(&self, project: &str, table: &str, reader: &str) -> Result<Arc<ProjectHost>>;
    /// kept: C/server/fleet.rs:123, :132, :138 (`record_project`, `forget_project_record`, `write_known` folded). [est 16]
    pub(crate) fn record_project(&self, project: &str, change: Option<&dyn Fn(&mut Known)>);
    /// kept: C/server/fleet.rs:151, :165 (`depart`, `rejoined`). [est 12]
    fn depart(&self, n: &NodeEntry);
    /// kept: C/server/stores.rs:160. `probe_stores` request to nodes (coordinator → node, kept, 3.33). Requests: 1 per node, PROBE_TIMEOUT 10 s. [est 14]
    pub(crate) async fn probe_stores(&self, nodes: &[Arc<NodeEntry>], roots: &[String]);
    /// kept: C/server/stores.rs:181. Errors: `PlanError::StoreUnseen`. [est 14]
    pub(crate) async fn ensure_seen(&self, nodes: &[Arc<NodeEntry>], plan: &fg_protocol::graph::JobPlan) -> Result<()>;
    /// kept: C/server/stores.rs:204. Node `stores` request. [est 8]
    pub(crate) async fn stores_changed(&self, node: &str, seen: &Value);
}
/// kept: C/server/stores.rs:16 (with `unseen` :5, `sees` :98, `lease_roots` :78 folded). Store roots a plan needs and which nodes see them. [est 30]
pub(crate) fn roots_of<'a>(plan: &'a fg_protocol::graph::JobPlan, nodes: &[Arc<NodeEntry>]) -> (Vec<&'a str>, Vec<Arc<NodeEntry>>);
/// kept: C/server/stores.rs:105. [est 15]
fn store_error(roots: &[String], nodes: &[Arc<NodeEntry>]) -> Error;
/// kept: C/server/fleet.rs:47. [est 12]
fn node_row(n: &NodeEntry, leases: &[(String, crate::leases::LeaseRecord)]) -> fg_store::system::NodeRow;
/// kept: C/server/fleet.rs:65, :78 (`serves_every_org`, `scope_for`). [est 12]
fn scope_for(node: &fg_store::auth::Access, asked: fg_store::system::Scope) -> fg_store::system::Scope;
```

Sum: 397 lines vs budget 250 (+59%; 2026-11-25: `check_ticket` keeps a used ticket for the relay, +1, spec 3.9).
FLAG: the three files it replaces are 936 today, and the spec keeps each of their functions
(3.33 "kept unless listed": the fleet rows, store probing, the small node requests, `share` and
`remove_project`). The 250 row covers `join`, rejoin and `fleet` only; shaving would drop kept
behaviour (store probing, org scope rules). Proposed budget: 400 (spec §6 "Files" row, reported).

---

### `next/crates/coordinator/src/placement.rs`
Budget 300 (spec §6 "Files"), from `C/server/placement.rs` (423). `plan_placement`,
`place_serving`, `deal`; free functions now (no `&Server`). Placement rules: 6.39.

```rust
/// kept: C/server.rs:368. A node a worker may go to. [est 6]
pub(crate) struct Candidate<'a> { pub id: &'a str, pub host: &'a str, pub labels: &'a [String],
                                  pub resources: &'a fg_protocol::control::Resources, pub policy: &'a Option<fg_store::auth::policy::Policy> }
/// Kept, + previous holders (spec §6 "Types"): workers on the live nodes, a worker of a re-leased job back on its previous node when it still fits (`previous` = the job's last placement, empty at first lease). Errors: Planning only for `WorkerTooBig` (6.39); a busy fleet returns `Ok(None)` and the job stays queued. [est 40]
pub(crate) fn plan_placement(nodes: &[Arc<NodeEntry>], plan: &fg_protocol::graph::JobPlan, home_jobs: &HashMap<String, usize>,
                             previous: &[fg_protocol::control::Placement]) -> Result<Option<Vec<fg_protocol::control::Placement>>>;
/// kept: C/server/placement.rs:169. Workers serving `ops` only (None: every worker); planning errors name the worker. [est 65]
pub(crate) fn place_serving(plan: &fg_protocol::graph::JobPlan, home: &NodeEntry, nodes: &[Arc<NodeEntry>],
                            ops: Option<&BTreeSet<String>>, previous: &[fg_protocol::control::Placement]) -> Result<Vec<fg_protocol::control::Placement>>;
/// kept: C/server/placement.rs:28, changed: GPU per device through `fit_devices` (6.39); producers' node first, home on ties; against current reservations at lease time, a no-fit leaves the job queued with the reason "gpu: needs <f> of a device, every GPU of the fleet is held" (6.39). Errors: Planning only for `WorkerTooBig`. [est 42]
pub(crate) fn deal(spec: &fg_protocol::graph::WorkerSpec, candidates: &[Candidate<'_>], home: &str, near: &BTreeSet<String>,
                   specs: &[fg_protocol::graph::WorkerSpec], out: &mut Vec<fg_protocol::control::Placement>) -> Result<()>;
/// kept: C/server/placement.rs:89. [est 18]
pub(crate) fn free_capacity(n: &Candidate<'_>, specs: &[fg_protocol::graph::WorkerSpec], placed: &[fg_protocol::control::Placement]) -> (f64, u64);
/// kept: C/server/placement.rs:5. Errors: `PlanError::PolicyRejects` text. [est 18]
pub(crate) fn no_host_accepts(spec: &fg_protocol::graph::WorkerSpec, plan: &fg_protocol::graph::JobPlan, nodes: &[&Arc<NodeEntry>]) -> Error;
/// kept: C/server/placement.rs:129. [est 25]
pub(crate) fn producer_nodes(index: &fg_graph::index::GraphIndex<'_>, plan: &fg_protocol::graph::JobPlan, spec: &fg_protocol::graph::WorkerSpec,
                             specs: &[fg_protocol::graph::WorkerSpec], placed: &[fg_protocol::control::Placement]) -> BTreeSet<String>;
/// kept: C/server.rs:363. [est 4]
pub(crate) fn host_matches(hosts: &[String], labels: &[String]) -> bool;
// Stage sets come from `fg_graph::stage_sets(graph, plan, placement)` (signatures-base §3.2; the node's `Wiring` uses the same function); each set is cut by `partition_leases` (6.30). [est 0]
/// new (6.39): `gpu = k ≥ 1` takes k whole free devices; a fraction f takes the first device whose unreserved memory ≥ f × memory_total; None: no fit. Fills `Placement.devices`. Requests: none. [est 16]
pub(crate) fn fit_devices(gpus: &[fg_protocol::control::GpuDevice], reserved: &BTreeMap<u32, f64>, gpu: f64) -> Option<Vec<u32>>;
/// new (6.39): sets `Placement.start` for a worker serving an op with a non-empty `LeaseSpec.coverage` entry on this lease or an edge input. Requests: none. [est 10]
pub(crate) fn mark_start(placement: &mut [fg_protocol::control::Placement], plan: &fg_protocol::graph::JobPlan, lease: &fg_protocol::control::LeaseSpec);
/// new: whether a stage set may be rebalanced (input is a table; not edges, sources, `by=`, 6.31). [est 10]
pub(crate) fn rebalanceable(plan: &fg_protocol::graph::JobPlan, stages: &[String]) -> bool;
```

Sum: 276 lines vs budget 300 (−8%).

---

### `next/crates/coordinator/src/actors.rs`
Budget 80 (spec §6 "Files"), from `C/server/actors.rs` (78). `actor_open` (kept, 3.33): lock
per (project, actor), start the actor's job if none runs, answer the node address and ticket
once placement picks the node.

```rust
/// kept: C/server/actors.rs:15. [est 1]
const PLACED: Duration = Duration::from_secs(120);
/// new: replaces the global `OPEN` mutex (C/server/actors.rs:18) with one lock per (project, actor), so opening one actor never waits on another's 120 s placement. [est 4]
pub(crate) struct ActorLocks { locks: Mutex<HashMap<(String, String), Arc<tokio::sync::Mutex<()>>>> }
impl ActorLocks {
    /// new. [est 6]
    pub(crate) async fn lock(&self, project: &str, actor: &str) -> tokio::sync::OwnedMutexGuard<()>;
}
impl Server {
    /// kept: C/server/actors.rs:22. Errors: Worker ("actor ended", "found no node within 120 s"). Requests: submit (if no job) + wait for placement on `Jobs.changed` (a notify, no poll loop). [est 36]
    pub(crate) async fn actor_open(self: &Arc<Self>, project: &str, host: &Arc<ProjectHost>, args: &serde_json::value::RawValue) -> Result<Value>;
    /// kept: C/server/actors.rs:65. The running job of actor `name`. [est 8]
    fn actor_job(&self, project: &str, name: &str) -> Option<String>;
    /// kept: C/server/actors.rs:74. The node of the actor job's running lease that holds its home set. [est 8]
    fn home_of(&self, job: &str) -> Option<Arc<NodeEntry>>;
}
```

Sum: 63 lines vs budget 80 (−21%). Under by 21%: today's file is 78 and nothing is missing (the
per-actor lock replaces a global one); the budget row may drop to 65.

---

### `next/crates/coordinator/src/version.rs`
Budget 90 (spec §6 "Files"), from `C/server/version.rs` (99). `fg update` across nodes (3.33:
the client `update` on a connection with no project).

```rust
/// kept: C/server/version.rs:12. The cluster version from `<state dir>/version`. [est 8]
pub(crate) fn load(state_dir: &Path) -> Result<Option<String>>;
impl Server {
    /// kept: C/server/version.rs:22. [est 7]
    pub(crate) fn current(&self, node: &NodeEntry) -> bool;
    /// kept: C/server/version.rs:30, changed: reads `Jobs::leases_of`. [est 6]
    fn holds_work(&self, node: &str) -> bool;
    /// kept: C/server/version.rs:42. Node `update`: the version and whether it may update now. [est 8]
    pub(crate) fn node_update(&self, args: &serde_json::value::RawValue) -> Result<Value>;
    /// kept: C/server/version.rs:52. Client `fg update VERSION|latest`: install (`fg_core::update`), restart. Errors: PermissionDenied (owner token). [est 28]
    pub(crate) async fn update(&self, access: &fg_store::auth::Access, args: &serde_json::value::RawValue) -> Result<Value>;
    /// kept: C/server/version.rs:81. [est 15]
    pub(crate) async fn follow_version(&self);
}
```

Sum: 72 lines vs budget 90 (−20%).

---

### `next/crates/coordinator/src/secrets.rs`
Budget 165 (spec §6 "Files"), from `C/secrets.rs` (219, 185 without tests). Sealed secrets in
the catalog (kept scheme, 6.47), resealing a job's secrets under one node's `seal_key` into
`LeaseSpec.secrets`, and the `SecretRevoked` push. The keystream, MAC, `seal`, `unseal` and hex
helpers move to fg-core `seal.rs` (spec §2 row `seal.rs`, `C/secrets.rs:98-183`); key loading
stays here (6.47). Used by `apps/fg/src/lib.rs:826`, `:843` (`SecretStore::open`).

```rust
/// kept: C/secrets.rs:16, + `project` (catalog `secrets` rows are per project). [est 4]
pub struct SecretStore { catalog: fg_store::catalog::Catalog, project: String, key: [u8; 32] }
impl SecretStore {
    /// kept: C/secrets.rs:22, + `project`. Errors: Io (key file). [est 6]
    pub fn open(catalog: fg_store::catalog::Catalog, project: &str) -> Result<SecretStore>;
    /// kept: C/secrets.rs:29: `fg_core::seal::seal(key, name, value)` into the catalog. Errors: Definition (empty name). [est 9]
    pub async fn set(&self, name: &str, value: &str) -> Result<()>;
    /// kept: C/secrets.rs:39. Errors: NotFound. [est 7]
    pub async fn remove(&self, name: &str) -> Result<()>;
    /// kept: C/secrets.rs:47: `fg_core::seal::unseal`. Errors: Catalog (bad MAC). [est 8]
    pub async fn get(&self, name: &str) -> Result<Option<String>>;
    /// new (6.47): each named secret (`ArgValue::Secret` names of the plan) unsealed with the coordinator key and sealed again with `fg_core::seal::seal(seal_key, name, value)` as one `Sealed` body row; an unset secret is left out (the worker's request then fails NotFound). Requests: 1 catalog read. [est 14]
    pub async fn seal_for(&self, names: &BTreeSet<String>, seal_key: &[u8; 32], body: &mut fg_protocol::control::BodyBuilder) -> Result<BTreeMap<String, fg_protocol::control::Sealed>>;
}
/// kept: C/secrets.rs:58. `FG_SECRET_KEY_FILE` or `~/.config/fieldgraph/secret.key` (6.47). [est 10]
pub(crate) fn key_path() -> PathBuf;
/// kept: C/secrets.rs:69. Created once, mode 0600. [est 28]
fn load_or_create_key(path: &Path) -> Result<[u8; 32]>;
impl Server {
    /// new: per project, each name on `ProjectHost::revoked` → `SecretRevoked{project, name}` to every node holding a lease of the project (6.47, 7.7). Requests: n ½ CN. [est 12]
    pub(crate) async fn route_revoked(self: Arc<Self>, project: String, rx: broadcast::Receiver<String>);
}
```

Sum: 98 lines vs budget 165 (−41%). Under because spec §2 moves 84 lines of sealing to fg-core
`seal.rs`; the budget row should drop to 100 (reported).

---

# Part B: fg-node top-level files (signatures)

Scope: `next/crates/node/src/` top-level files in interfaces.md §1.2 row order. `execution/*`
is part C (other worker); its types are referenced, never defined here.

Abbreviations: `N/` = `crates/node/src/` (today), `C/` = `crates/coordinator/src/`,
`P/` = `crates/protocol/src/`, `S/` = `crates/store/src/`, `FG/` = `apps/fg/src/`.
`if.` = `plan/interfaces.md`, `spec` = `plan/spec.md`, `of.` = `plan/open-fixes.md`.

Cross-crate types follow `plan/spec.md` (wins), then `plan/signatures-base.md` (`SB`) and
`plan/signatures-store.md` (`SS`). Used:
- Messages of spec 3.34: `Lease`, `Peers{env, Peers{job, routes}}`, `Committed`, `Cancel{env,
  job, calls, lease}`, `JobDone`, `SecretRevoked`, `Shrink{set, give}` (answered by
  `Publish.shrunk: Option<ShrunkUnits>`), `Committed.added: Option<Added>` (spec 3.38),
  `Progress{env, job, generation, node, ops, edges_down, units_left}`, `IndexPages`,
  `SqlRows{env, end}`, `Push{.., fragment}`, `Hello{.., graphs, protocol, process_start,
  leases, session, bulk}`; `transport::Sessions` (spec 3.9).
- `Progress` is the cumulative count of one op in one lease (spec 3.31); `ControlPlane` and
  `Notice = Arc<(Committed, Option<Body>)>` as spec 3.32; `Msg{batch, kind, fragment}` in
  fg-protocol (spec §7 types).
- `Pipe` with `&self` methods `push`, `next`, `call`, `unacked` (no `withdraw`, spec 6.31), `PipeOpts.link`, and
  `Retry::{STORE, EDGE, PUBLISH, run}` (spec §3 "Types"); `PipeRecv`; `PipeBudget`;
  `CONTROL_FLOOR`; `DEAD_PEER`, `EDGE_GRACE` (spec 3.8). From SB: `PipeRecv::{from, ack_due}`,
  `AckCredit`, `PipeBudget::{publish_window, link_speed}`, `raise_nofile`.
- `fg_core::{seal, unseal}` (spec 6.47).
- From SS: `Blobs::new(store, peer)` (the `Store` carries the cache), `Blobs::{known, locate, learn, path, put_file,
  put_pack}` (`put_file` in the form of spec 5.59), `Tables::apply_delta`,
  `BlockCache::{put_range, dir, sweep, reserve}`, `SqlEngine::{with_memory, serve_projects}`,
  `Projects::engine`, `CatalogView`.

Requests notation: link names of plan/README.md; "½" one-way message, "1" request with
reply; shm links (node↔worker) are not network requests.

---

### `next/crates/node/src/lib.rs`
Budget 20 (if. §1.2), from `N/lib.rs` (26). Module list and re-exports.

```rust
/// Crate root: `#![recursion_limit = "256"]`; modules `pub batching, budget, bundle, pub check, docker, env, pub execution, host, http, image, kube, launch, peers, pool, processes, wait` (`commit_log` deleted, if. §7.3); re-exports `env::cache_root`, `launch::Mode`, `host::{NodeHost, NodeOptions}` (callers `FG/lib.rs:589-630`, `:892`). Every `Mutex`/`RwLock` in this part is `parking_lot`, so locks do not poison, and no guard is held across `.await` (open-fixes 4f-F rule 1). Requests: none. [est 20]
pub use env::cache_root;
pub use launch::Mode;
pub use host::{NodeHost, NodeOptions};
```

Sum: 20 lines vs budget 20 (0%).

---

### `next/crates/node/src/host.rs`
Budget 495 (if. §1.2), from `N/node.rs`, `N/node/coordinator.rs`, `N/node/leases.rs`,
`N/node/disk.rs`. `fg node`: join and rejoin (`LeaseReport`), the coordinator link
(`CoordLink`, `ControlPlane` on a cluster), the node-control stream (`Lease`, `Peers`,
`Cancel`, `JobDone`, `Committed`, `SecretRevoked`, `Shrink`), `IndexPages`, `Progress`
uplink with `units_left`, the Lance writer reservation, store watching, `fg update`, disk sweep.

Not ported (if. §7.3, and deleted routes of if. §3.3): `catch_up_edits`
(`N/node/coordinator.rs:137`, replaced by `Committed`), `RemoteEdits` (`N/node.rs:788`),
`PeerFeed` (`:821`), `Leasing` (`:917`), `end_now` (`:979`), `call_with_body` (`:399`),
`ProgressReports` (`:1058`), `RemoteControl` (`:1006`), `NodeLog`, `Relayed`, `peer_feeds`,
`announcers`, `job_added` (relay gone, if. §3.3 "Node → node"), `CoordFleet` (`:1014`: fleet
tables are catalog-only, served by the coordinator, if. §3.3 `sql`), the partition-chunk loop
(`N/node/leases.rs:154-287`).

```rust
/// kept: N/node.rs:51-52. How often the node asks `update` (5 s) and how long before a failed update is tried again (600 s). Requests: none. [est 2]
const UPDATE_POLL: Duration = Duration::from_secs(5); const UPDATE_RETRY: Duration = Duration::from_secs(600);
/// kept: N/node/coordinator.rs:15-20. Default store re-probe period in ms, overridden by `FG_STORE_PROBE_MS` (if. §6.7). Requests: none. [est 1]
const STORE_PROBE_MS: u64 = 2000;
/// kept: N/node/disk.rs:5,8. Disk sweep period (60 s) and the `FG_DISK_CACHE` default (64 GiB, if. §4.1 "Node disk cache"). Requests: none. [est 2]
const SWEEP_EVERY: Duration = Duration::from_secs(60); const DISK_CACHE: u64 = 64 << 30;
/// new: period of the uplink `Progress` push per held lease, also the liveness signal (if. §3.2 `Progress`, §5.6 "node lost"). Requests: none. [est 1]
const PROGRESS_EVERY: Duration = Duration::from_secs(1);
/// new: Lance `ObjectWriter` part size and the number of Lance write tasks a process runs at once (if. §2.1 "Lance's own writers": 8 MiB, semaphore 2). Requests: none. [est 2]
const LANCE_PART: usize = 8 << 20; const LANCE_WRITERS: usize = 2;

/// kept: N/node.rs:71-95, the 14 fields unchanged (if. §2.6). Built by `FG/lib.rs:605-630`. Requests: none. [est 20]
pub struct NodeOptions {
    pub coordinator: fg_protocol::transport::Address,
    pub mode: crate::launch::Mode,
    pub host: String,                         // host id; same host id → local transports
    pub labels: Vec<String>,
    pub listen: String,                       // data port bind address (TCP, mutual TLS)
    pub run_dir: PathBuf,                     // sockets, unpacked bundles, spill, identity.json, graphs/
    pub cache_root: PathBuf,
    pub python: PathBuf,                      // FG_PYTHON
    pub ca_pem: String,
    pub token: Option<String>,
    pub policy: Option<fg_store::auth::Policy>,
    pub resources: fg_protocol::Resources,
    pub config: fg_core::Config,
    pub worker_idle: Duration,                // FG_WORKER_IDLE_MS
}

/// One node process. `NodeHost::run` builds it and keeps it in an `Arc`; peers.rs, processes.rs and pool.rs add `impl NodeHost` blocks over these fields. Requests: none. [est 26]
pub struct NodeHost {
    pub(crate) opts: NodeOptions,
    pub(crate) id: String,                                    // node id from `join`
    pub(crate) org: Option<String>,                           // None: operator node (serves every org)
    pub(crate) identity: fg_protocol::transport::tls::Identity,
    pub(crate) seal_key: Mutex<[u8; 32]>,                     // from the join reply, replaced by every join (spec 6.47)
    pub(crate) link: Arc<NodeLink>,
    pub(crate) projects: tokio::sync::Mutex<HashMap<String, Arc<ProjectNode>>>,
    pub(crate) jobs: Arc<Jobs>,
    pub(crate) graphs: Mutex<HashMap<fg_core::Key, Arc<fg_protocol::GraphSpec>>>, // the node's one graph cache by graph_hash (spec §7 types, 6.37)
    pub(crate) stores: tokio::sync::Mutex<BTreeMap<String, Value>>,             // kept N/node.rs:317
    pub(crate) cache: Arc<fg_store::disk::BlockCache>,                         // one per process, FG_DISK_CACHE
    pub(crate) memory: fg_core::Budget,                                         // kept N/node.rs:300
    pub(crate) lance: Arc<LanceWriters>,
    pub(crate) pushes: crate::peers::PushStreams,                               // edge streams in, by pipe id
    pub(crate) peers: tokio::sync::Mutex<HashMap<String, Arc<fg_protocol::transport::Peer>>>, // node→node dials
    pub(crate) procs: Mutex<BTreeMap<String, Arc<crate::processes::Proc>>>,     // kept N/node.rs:320
    pub(crate) notify: Notify,                                                  // a process connected or freed a slot
    pub(crate) slice: Option<String>,                                           // kept N/node.rs:303
    pub(crate) socket: PathBuf,                                                 // node.sock
    pub(crate) overlay: Vec<PathBuf>,                                           // kept N/node.rs:328
    pub(crate) python: String,                                                  // version of opts.python, e.g. "3.12"
    pub(crate) worker_rows: tokio::sync::mpsc::UnboundedSender<Value>,         // kept N/node.rs:313
    pub(crate) listen: std::sync::OnceLock<String>,                             // the data port address peers dial
}

/// One project this node serves (leases, SQL, actors). Opened once by `NodeHost::project`; no `Catalog` (spec 7.2: nodes make no catalog query). Requests: none. [est 11]
pub(crate) struct ProjectNode {
    pub name: String,
    pub store: Arc<fg_store::Store>,
    pub tables: Arc<fg_store::tables::Tables>,
    pub blobs: Arc<fg_store::blobs::Blobs>,
    pub sql: Arc<fg_store::sql::SqlEngine>,            // CatalogView = peers::NodeCatalog
    pub link: Arc<CoordLink>,
    pub runtime: Arc<crate::execution::NodeRuntime>,
    pub pool: Arc<crate::pool::JobPool>,
    pub actors: Arc<crate::execution::Actors>,         // kept N/node.rs:290
    pub refs: Arc<crate::peers::JobRefs>,
}

/// One job this node holds a lease of (replaces `JobState`, `N/node.rs:218`); a node holds at most one lease per job (spec 6.26), so the lease is one slot. Lives from its first `Lease` until `JobDone` (or a `Cancel` that ended its lease). Requests: none. [est 14]
pub(crate) struct JobState {
    pub project: String,
    pub job: String,
    pub plan: Arc<fg_protocol::JobPlan>,
    pub graph: Arc<fg_protocol::GraphSpec>,           // from `graph_for` by `LeaseSpec.graph_hash` (`JobPlan` has no graph, SB)
    pub lease: Mutex<Option<(Arc<fg_protocol::LeaseSpec>, Arc<fg_protocol::Body>)>>, // the running lease; a higher generation replaces it
    pub cancelled: tokio::sync::watch::Sender<bool>,
    pub specs: Vec<fg_protocol::WorkerSpec>,
    pub secrets: Mutex<BTreeMap<String, Option<String>>>,          // unsealed at `Lease`; None = revoked (spec 7.7)
}

/// The node's jobs (replaces `NodeHost.jobs` + `job_added`, `N/node.rs:321-323`). Requests: none. [est 4]
pub(crate) struct Jobs { map: Mutex<HashMap<String, Arc<JobState>>>, added: Notify }
impl Jobs {
    /// The job if this node holds it. Requests: none. [est 3]
    pub fn get(&self, job: &str) -> Option<Arc<JobState>>;
    /// The job, waiting up to 30 s for its `Lease`: an edge push or an actor call may arrive before it (kept rule of `relayed_job`, N/node/peers.rs:288). Errors: NotFound after 30 s. Requests: none. [est 10]
    pub async fn wait(&self, job: &str) -> Result<Arc<JobState>>;
    /// Registers a lease: a new job, or a higher generation of the held one, which replaces the lease slot; a lower generation than the held one is stale and refused (spec 6.26, 3.17). Unseals every `LeaseSpec.secrets` entry with the current seal key (`fg_core::unseal`) into `secrets` at once, so a later `join` that replaces the key leaves this lease's secrets readable (spec 6.47, 6.29). Refuses a worker the host policy rejects (`policy_rejects`, kept N/node/leases.rs:27-38). Errors: PermissionDenied; Fenced (stale generation); Protocol (a secret that does not unseal). Requests: none. [est 24]
    pub fn register(&self, project: &str, plan: Arc<JobPlan>, spec: Arc<LeaseSpec>, body: Arc<Body>, seal_key: &[u8; 32], policy: Option<&Policy>, node: &str) -> Result<Arc<JobState>>;
    /// Removes the job (JobDone, or a cancel that ended its lease). Requests: none. [est 4]
    pub fn remove(&self, job: &str) -> Option<Arc<JobState>>;
    /// Every running lease as `LeaseReport{job, generation}` for the rejoin `Hello` (spec 3.34, 6.29). Requests: none. [est 6]
    pub fn reports(&self) -> Vec<LeaseReport>;
    /// True when no job of `project` is held (reap rule, kept N/node/leases.rs:345-352). Requests: none. [est 3]
    pub fn project_idle(&self, project: &str) -> bool;
}
impl JobState {
    /// A worker `secret` request, answered from the lease (spec 6.47, 3.33). Errors: NotFound "secret <name> not granted" when the lease has no such secret (spec 7.22); NotFound "secret <name> is not set" when revoked (spec 7.7). Requests: none. [est 6]
    pub fn secret(&self, name: &str) -> Result<String>;
    /// A worker `value` request: the result-blob hash of `Value` `name` from `LeaseSpec.values` (spec 3.31). Errors: NotFound. Requests: none. [est 4]
    pub fn value(&self, name: &str) -> Result<fg_core::Key>;
}

/// new: the node-wide coordinator connection shared by every project's `CoordLink`: the peer, the `Control` and uplink pipes, and the `PipeRecv` of the node-control stream. Requests: none. [est 10]
pub(crate) struct NodeLink {
    node: String,
    process_start: u64,                                   // random, drawn once per node process (Hello.process_start)
    peer: Mutex<Arc<Peer>>,
    replaced: Notify,
    control: Pipe<Control>,                               // Window::Count(64), retry: edge deadline (spec links table); shared by `&self` (spec §3 "Types")
    uplink: Pipe<Uplink>,                                 // Window::Bytes{CONTROL_FLOOR, MAX} (spec 3.4)
    recv: Mutex<Option<(u64 /* pipe */, PipeRecv<Frame>)>>,
    coordinator_start: AtomicU64,                         // the coordinator Hello's process_start; a change = coordinator restart
}
impl NodeLink {
    /// kept: N/node.rs:377. The current coordinator peer. Requests: none. [est 3]
    fn current(&self) -> Arc<Peer>;
    /// kept: N/node.rs:381, plus: returns true when `coordinator_start` changed (a restarted coordinator), and then drops the node-control `PipeRecv` (spec 3.20). Requests: none. [est 8]
    fn replace(&self, peer: Arc<Peer>, coordinator_start: u64) -> bool;
    /// A request to the coordinator: `control.call(ControlReq)` (spec §3 `Pipe::call`); waits across a reconnect, resent with the same key (spec 3.5). Errors: the coordinator's `Error` reply; Protocol on an unexpected frame. Requests: 1 × node↔coordinator. [est 6]
    pub async fn call(&self, method: &str, args: Value, body: Option<Body>) -> Result<(Value, Option<Body>)>;
    /// Fire and forget on the node uplink stream (`Progress` only; a `Shrink`'s answer rides the lease's publish, 6.31): `uplink.push`, results drained by one task started with the link. Requests: ½ node→coordinator. [est 5]
    pub fn up(&self, msg: Message);
    /// One frame of the node-control stream: `PipeRecv::accept(env.key, env.from, ..)`; returns the frames now in key order and sends `Ack{pipe, key}` when `ack_due(AckCredit::Every100ms, ..)` says so (spec 3.18-3.19). Requests: ≤ ½ node→coordinator `Ack` per 100 ms. [est 14]
    fn accept(&self, env: fg_protocol::Env, frame: Frame, bytes: u64) -> Vec<Frame>;
}

/// new: `PipeSend` impl of the node's `Control` link (spec links table, "`Control` (`node/host.rs`)"). Requests: none. [est 6]
pub(crate) struct Control { peer: Arc<Peer> }
#[derive(Clone)] pub(crate) struct ControlReq { pub method: String, pub args: Value, pub body: Option<Body> }
impl fg_protocol::pipe::PipeSend for Control {
    type Req = ControlReq;
    type Resp = (Value, Option<Body>);
    /// Header bytes plus body bytes. Requests: none. [est 3]
    fn bytes(&self, req: &ControlReq) -> u64;
    /// One `Request{seq, method, args}` with the body as its control body; the `Reply` value and body, or the `Error` as `fg_core::Error::from_wire`. Requests: 1 node↔coordinator. [est 11]
    fn send<'a>(&'a self, key: u64, req: &'a ControlReq) -> BoxFuture<'a, Result<(Value, Option<Body>)>>;
}

/// new: `PipeSend` impl of the node uplink stream (`Progress`; spec 3.17). Requests: none. [est 2]
pub(crate) struct Uplink { peer: Arc<Peer> }
impl fg_protocol::pipe::PipeSend for Uplink {
    type Req = Message;
    type Resp = ();
    /// Header bytes. Requests: none. [est 2]
    fn bytes(&self, req: &Message) -> u64;
    /// Sends the message with its `env`; resolves when the stream's cumulative `Ack` covers `key`. Requests: ½ node→coordinator. [est 8]
    fn send<'a>(&'a self, key: u64, req: &'a Message) -> BoxFuture<'a, Result<()>>;
}

/// The coordinator link of one project on this node: implements `ControlPlane` on a cluster over the node-wide `NodeLink` and one `Pipe<PublishLink>` per lease (spec 3.32, §7 types). Per project because `head(table, at)` and `job_status(job)` name no project while the `head`/`job_status` requests need one (spec 3.33), and notices are per project. Requests: none. [est 9]
pub struct CoordLink {
    project: String,
    link: Arc<NodeLink>,
    jobs: Arc<Jobs>,
    publishes: Mutex<HashMap<(String, u64), Arc<Pipe<crate::execution::publish::PublishLink>>>>,
    committed: tokio::sync::broadcast::Sender<fg_protocol::Notice>, // capacity 1024 (spec 3.32)
    progress: Mutex<BTreeMap<(String, u64), BTreeMap<String, Progress>>>, // per lease, per op: the latest cumulative totals (spec 3.31-3.32)
}
impl CoordLink {
    /// new: the link of `project`. Requests: none. [est 8]
    pub(crate) fn new(project: &str, link: Arc<NodeLink>, jobs: Arc<Jobs>) -> Arc<Self>;
    /// new: the publish stream of lease (job, generation), opened on first use with `Retry::PUBLISH` (no deadline), `Window::Bytes{CONTROL_FLOOR, MAX}` and the node's one 16 MiB publish counter (`PipeBudget::publish_window`); it is the only queue, window and resend layer of the lease's publishes (spec 3.8, links table `PublishLink`). Requests: none. [est 10]
    pub(crate) fn lease_pipe(&self, job: &str, generation: u64) -> Arc<Pipe<PublishLink>>;
    /// new: drops a lease's publish pipe and its progress entry when the lease ends (any `LeaseEnd`, spec 3.8 list); a dropped pipe aborts what it holds (spec 3.5). Requests: none. [est 5]
    pub(crate) fn end_lease(&self, job: &str, generation: u64);
    /// new: coordinator restart (spec 3.20): drops every publish pipe and progress entry; the leases themselves end `Moved` through `NodeRuntime::stop` (host.rs `rejoin`). Nothing is resent. Requests: none. [est 3]
    pub(crate) fn end_all(&self);
    /// new: the latest per-op totals of every held lease, read (not taken) by `progress_every`. Requests: none. [est 3]
    fn latest_progress(&self) -> BTreeMap<(String, u64), BTreeMap<String, Progress>>;
    /// new: hands a notice to every subscriber (`NodeRuntime` stages, followers, actors). Requests: none. [est 3]
    pub(crate) fn notify_committed(&self, n: fg_protocol::Notice);
}
impl fg_protocol::ControlPlane for CoordLink {
    /// `lease_pipe(job, generation).call(PublishReq{publish, inline, body, spilled: None})`; `PublishLink::send` encodes the inline batches into body rows (the cluster's one encoder, spec 3.32). Used for a publish outside the lease's publisher (`fail_lease`); the publisher pushes on the same pipe (spec 3.8). Resolves with the `Published` reply. Errors: Fenced (refused generation, spec 6.5). Requests: ½ node→coordinator + ½ `Published` back (path chunks ≤ 256 KiB, else bulk, spec 3.27). [est 8]
    fn publish(&self, p: Publish, inline: Vec<Option<RecordBatch>>, body: Body) -> BoxFuture<'_, Result<PublishAck>>;
    /// Stores `p` as the latest totals of `op` in lease (job, generation), replacing the earlier entry; `progress_every` sends them once a second (spec 3.32). Requests: none here. [est 4]
    fn progress(&self, job: &str, generation: u64, op: &str, p: Progress);
    /// A receiver of this project's notices in node-control order (spec 3.32). Requests: none. [est 2]
    fn committed(&self) -> tokio::sync::broadcast::Receiver<fg_protocol::Notice>;
    /// `Request head {project, table, at}` → `(InputHead, Body)` (spec 3.32-3.33, 6.19); a data node asks only for a job ref it has no notice for (LJ057). Errors: VersionGone, NotFound. Requests: 1 node↔coordinator. [est 10]
    fn head(&self, table: &str, at: Option<&VersionRef>) -> BoxFuture<'_, Result<(InputHead, Body)>>;
    /// `Request job_status {project, job}` → status or None. Requests: 1 node↔coordinator. [est 8]
    fn job_status(&self, job: &str) -> BoxFuture<'_, Result<Option<String>>>;
    /// The job's cancel flag (set by `Cancel`); a job not held gives a receiver that reads false. Requests: none. [est 6]
    fn is_cancelled(&self, job: &str) -> tokio::sync::watch::Receiver<bool>;
}

/// new: the Lance writer reservation (if. §2.1 "Lance's own writers"): each Lance write task (compaction rewrite, index segment) takes `LANCE_UPLOAD_CONCURRENCY × LANCE_PART` from the process `Budget` and one of `LANCE_WRITERS` permits. Requests: none. [est 4]
pub struct LanceWriters { permits: tokio::sync::Semaphore, budget: fg_core::Budget, bytes: usize }
impl LanceWriters {
    /// new: `bytes = upload_concurrency × LANCE_PART`. Requests: none. [est 5]
    pub fn new(budget: fg_core::Budget, upload_concurrency: usize) -> Arc<Self>;
    /// new: waits for a permit and the bytes; both return on drop. Errors: none (waits). Requests: none. [est 8]
    pub async fn acquire(&self) -> (tokio::sync::SemaphorePermit<'_>, fg_core::memory::Holder);
}
/// new: sets `LANCE_INITIAL_UPLOAD_SIZE` = 8 MiB and `LANCE_UPLOAD_CONCURRENCY` = k before any Lance call (k from the link speed and the store rtt stored in `run_dir`, 150 ms on first start; if. §2.1). Requests: none. [est 6]
fn set_lance_env(run_dir: &Path) -> usize;

/// kept: N/node.rs:574-600. Credentials of a client-owned store: the lease's `credentials` first, then `store_credentials` before they expire. Requests: 1 node↔coordinator per refresh. [est 5]
struct LeasedCredentials { link: Arc<NodeLink>, project: String, first: Mutex<Option<fg_store::StoreOptions>> }
impl std::fmt::Debug for LeasedCredentials {
    /// kept: N/node.rs:581. Requests: none. [est 5]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result;
}
impl fg_store::CredentialSource for LeasedCredentials {
    /// kept: N/node.rs:587. Errors: Protocol on a bad reply. Requests: 0 for the first, then 1 `store_credentials`. [est 10]
    fn fetch(&self) -> BoxFuture<'_, Result<fg_store::StoreOptions>>;
}
/// kept: N/node.rs:602-638 (`SqlEngine::serve_projects` is kept, SS §29). Gives SQL the other projects of one organization (`project.table` reads); each is checked by `project_store`. Requests: 1 `project_store` per cross-project read. [est 4]
struct Siblings { node: std::sync::Weak<NodeHost>, org: String }
impl fg_store::sql::Projects for Siblings {
    /// kept: N/node.rs:608, signature as SS (`project` only). Errors: PermissionDenied from the coordinator. Requests: 1 node↔coordinator. [est 18]
    fn engine<'a>(&'a self, project: &'a str) -> BoxFuture<'a, Result<Arc<fg_store::sql::SqlEngine>>>;
}

/// new: the `join` reply (spec 3.33 `join`, 6.29, 6.47). The coordinator answers every reported lease it does not adopt with a `Cancel` on node control (spec 6.29), so the reply carries no lease lists. Requests: none. [est 7]
struct Joined {
    node: String,
    org: Option<String>,
    labels: Vec<String>,
    stores: Vec<String>,                 // store roots to probe (kept, N/node.rs:769)
    identity: Identity,                  // node certificate
    seal_key: [u8; 32],                  // unseals LeaseSpec.secrets (spec 6.47)
}

impl NodeHost {
    /// Starts `fg node`: lowers its OOM score, raises `RLIMIT_NOFILE` (`fg_protocol::transport::raise_nofile() -> Result<(u64, u64)>`, SB §2.9), sets the Lance env, deletes `BlockCache::dir("spill")` (spec 7.20), kills orphaned worker groups (`processes::kill_orphans`, open-fixes 4f-F rule 2), joins, refuses an operator node in `process` mode without `--policy` (kept N/node.rs:677-682), listens on the worker socket and the data port, sends `ready`, sends `ready.send(data_addr)`, starts `watch_stores`, `follow_version`, `sweep_disk_every`, `progress_every`, then loops: node-control frames → `on_frame`; on a lost connection, `rejoin`. Errors: join refused, policy refusal, bind failure. Requests: dial (TLS + `Hello` 1) + `join` 1 + `ready` 1, node↔coordinator. [est 50]
    pub async fn run(opts: NodeOptions, ready: tokio::sync::oneshot::Sender<SocketAddr>) -> Result<()>;
    /// Dials the coordinator with `hello` and calls `join` (args: host, labels, resources, policy, node, names, memory, version; the leases ride in `Hello.leases`). Replaces `join_coordinator`, N/node.rs:478. Errors: dial, TLS, `Error` reply (a `protocol` mismatch names both versions, UC084). Requests: dial + 1 `join`. [est 22]
    async fn join(opts: &NodeOptions, process_start: u64, node: Option<&str>, leases: Vec<LeaseReport>, graphs: Vec<Key>) -> Result<(Arc<Peer>, tokio::sync::mpsc::Receiver<Frame>, Joined)>;
    /// Replaces `rejoin`, N/node/coordinator.rs:100: dials until the coordinator answers (`Retry::PUBLISH.run`, spec 3.7), rejoins with `Jobs::reports` and the cached graph hashes, takes the new `seal_key`, swaps the peer in. Same coordinator process: the lease publish pipes resend their unacked publishes with their keys (spec 6.29, 3.20); the coordinator answers each report it does not adopt with `Cancel{lease}`. New `process_start` (`NodeLink::replace` returns true): every project's `NodeRuntime::stop(None)` ends each lease `Moved`, `CoordLink::end_all` drops their unacked publishes, `NodePublisher` drops their spill, and the leases the new process sends run fresh (spec 3.20, 6.32). Errors: none (retries forever; leased work goes on meanwhile, UC021). Requests: per attempt dial + `join` + `ready`. [est 22]
    async fn rejoin(self: &Arc<Self>) -> tokio::sync::mpsc::Receiver<Frame>;
    /// One frame from the coordinator: node-control messages through `NodeLink::accept` (ordered), `IndexPages` (own stream, any order), `Request`s `probe_stores`/`worker_jobs`/`stop_worker` (kept N/node/coordinator.rs:238-263). Requests: the replies (½ each). [est 14]
    async fn on_frame(self: &Arc<Self>, frame: Frame);
    /// Dispatches one released node-control message in key order: `Lease`, `Peers` → `NodeRuntime::repoint`, `Cancel`, `JobDone`, `Committed`, `SecretRevoked`, `Shrink`. Rule: spec 3.19 (a `Cancel`/`Peers` never overtakes its `Lease`). Requests: none. [est 30]
    async fn on_control(self: &Arc<Self>, frame: Frame);
    /// A `Lease`: takes the graph from `graph_for`, opens the project (`project`), registers the job (`Jobs::register`, which unseals the secrets), spawns `run_lease`. A higher generation of a held job is just run: `NodeRuntime::run` ends the older one with `LeaseEnd::Moved` (spec 3.8 list). Errors → `fail_lease`. Requests: none (no catalog, spec 7.2). [est 26]
    async fn on_lease(self: &Arc<Self>, lease: LeaseSpec, body: Body);
    /// The node's one graph cache (spec §7 types): `lease.graph` when sent, else the cache. A sent graph is cached by `graph_hash` in memory and in `BlockCache::dir("graphs")/<hash>.json` (spec 5.3, 6.37). Errors: NotFound when neither (a coordinator bug: it sends the graph unless `Hello.graphs` listed it, spec 6.37). Requests: none. [est 16]
    fn graph_for(&self, lease: &LeaseSpec, body: &Body) -> Result<Arc<GraphSpec>>;
    /// Runs one lease inside `caught()`: a panic fails the lease with the panic text (spec 7.25). It starts this node's share of workers (`start_share`, only `Placement.start` workers, ∥ the input reads, spec 7.21) and runs `NodeRuntime::run(lease, body, job.graph, link, PublishTo::Pipe(link.lease_pipe(job, generation)))`; on any `LeaseEnd` clears `JobState.lease` if it still holds this generation and calls `CoordLink::end_lease`; on `Cancelled`, `Jobs::remove` and `reap_later`. Errors → `fail_lease`. Requests: those of the runtime. [est 22]
    async fn run_lease(self: Arc<Self>, pn: Arc<ProjectNode>, job: Arc<JobState>, lease: Arc<LeaseSpec>, body: Arc<Body>);
    /// A lease-level failure (env build, policy reject, ENOSPC, spawn failure) as the lease's last publish: `Publish{parts: [], lease_done: true, now: true, error: Some(WireError)}` through `ControlPlane::publish`; replaces the deleted `finished` request (N/node/coordinator.rs:208-222; spec 3.31 `Publish.error`). Requests: ½ + ½ (`Published`). [est 10]
    async fn fail_lease(&self, link: &CoordLink, lease: &LeaseSpec, e: Error);
    /// `Cancel{job, calls, lease}`: sets the cancel watch (whole job, or only when the held generation equals `lease` on a rejoin refusal, spec 6.29), and kills the job's processes, or only those running `calls` (a DDP group or one call, UC014), through `processes::cancel`. The runtime then stops dispatch and sends its last publish (spec 6.20). Requests: none (node→worker `Cancel` on shm). [est 12]
    async fn on_cancel(&self, job: &str, calls: Option<Vec<String>>, lease: Option<u64>);
    /// `JobDone{job}`: a lease of the job still running (a fenced one) ends `Moved` through `NodeRuntime::stop(Some(job))` with its unacked publishes dropped (spec 3.8 list); then removes the job and keeps its warm workers for `worker_idle` (`reap_later`, kept N/node/leases.rs:334-375). Requests: none. [est 8]
    fn on_job_done(self: &Arc<Self>, job: &str);
    /// `Committed` with its body: goes to the project's `CoordLink` as one `Notice` and to its `JobRefs` (job, table) → version map (spec 7.18). When `fragments` is set, the held head of the table is advanced with `Tables::apply_delta(head, version, delta)` (spec 3.36). The held head is dropped, so the next read asks `head`, on a `Storage` error there (the held head is not `version − 1`) and on a header-only notice (spec 3.36). This keeps `NodeCatalog` from serving a stale version. Requests: none. [est 12]
    async fn on_committed(&self, c: Committed, body: Option<Body>);
    /// `SecretRevoked{project, name}`: marks `name` revoked (None) in every held job of `project` (spec 7.7). Requests: none. [est 6]
    fn on_secret_revoked(&self, project: &str, name: &str);
    /// `Shrink{job, generation, set, give}`: `NodeRuntime::shrink(job, generation, set, give)`, which stops the set's readers before the given units and hands the answer to that lease's `NodePublisher::shrunk` (a publish sent at once, `Trigger::Shrunk`; nothing when its `lease_done` publish is already closed) (spec 6.31 rules 2-3, 7.6). Requests: the publish ½ node→coordinator. [est 8]
    async fn on_shrink(&self, job: &str, generation: u64, set: &str, give: u32);
    /// `IndexPages{project, table, pages: IndexPages{segment, lookup}}`: writes the lookup bytes with `BlockCache::put_range(store.page_lookup_path(table, segment), 0, bytes)`, so `OpCache::probe` and `Blobs::locate` hit it (spec 5.30, 3.12). Requests: none. [est 6]
    async fn on_index_pages(&self, project: &str, table: &str, pages: IndexPages, body: Body);
    /// Opens a project once: `Store::open(uri, creds, cache)`, `Tables`, `Blobs::new(store, Some(PeerBlobs))`, `CoordLink`, `JobRefs`, `SqlEngine::new(.., NodeCatalog, ..).with_memory(FG_SQL_MEMORY, BlockCache::dir("spill"))` plus `serve_projects(Siblings)`, `JobPool`, `NodeRuntime::new(tables, sql, pool, budget, config, dial: self as Arc<dyn Dial>)` (spec §7 types), `Actors` (replaces N/node/coordinator.rs:290-347; no `Catalog::open`, no `load_placement`). Errors: Storage. Requests: none until the first read. [est 26]
    pub(crate) async fn project(self: &Arc<Self>, name: &str, store: &str, credentials: Option<BTreeMap<String, String>>) -> Result<Arc<ProjectNode>>;
    /// new: every `PROGRESS_EVERY` (1 s), per held lease, `Message::Progress{env, job, generation, node, ops, edges_down, units_left}` on the uplink: `ops` = `CoordLink::latest_progress` (cumulative per op, spec 3.31-3.32), `edges_down` and `units_left` from `NodeRuntime`. Also sent when `ops` is empty: it is the liveness signal (UC020). Requests: ½ node→coordinator per lease per second. [est 16]
    fn progress_every(self: Arc<Self>);
    /// kept: N/node/coordinator.rs:14-51. Probes `uris` and every root asked about each `FG_STORE_PROBE_MS`, reporting changes with `stores`. Requests: 1 `stores` per change. [est 22]
    fn watch_stores(self: Arc<Self>, uris: Vec<String>);
    /// kept: N/node/coordinator.rs:88-97. The coordinator's `probe_stores`: probe now and watch. Requests: store probe writes (node↔store). [est 8]
    async fn probe_stores(&self, uris: Vec<String>) -> Value;
    /// kept: N/node/coordinator.rs:5-11. `{"id": store_id}` or `{"unseen": why}`. Requests: node↔store probe. [est 6]
    async fn see_store(uri: &str) -> Value;
    /// kept: N/node/coordinator.rs:54-85 (`fg update`): polls `update` every `UPDATE_POLL`; when idle, stops idle processes and installs that version. Requests: 1 `update` per 5 s. [est 22]
    fn follow_version(self: Arc<Self>);
    /// kept (moved): N/node/disk.rs:12-40. Every `SWEEP_EVERY` (60 s): `BlockCache::sweep` for blobs/, blocks/, graphs/ and the spill dirs within `FG_DISK_CACHE`, and `budget::free_up` over envs, images and unpacked bundles when the disk has under 10% free (spec 5.3). Errors: a bad `FG_DISK_CACHE`. Requests: none. [est 20]
    fn sweep_disk_every(self: Arc<Self>) -> Result<()>;
}
/// kept: N/node.rs:457-475, plus `graphs`, `protocol`, `process_start`, `leases` (if. §3.2 `Hello`). Only the coordinator gets the token. Requests: none. [est 20]
fn hello(opts: &NodeOptions, process_start: u64, listen: Option<String>, token: Option<String>, leases: Vec<LeaseReport>, graphs: Vec<Key>) -> Message;
/// new (open-fixes 4f-E rule 2, SB §2.3 conflicts: "memory_free comes from the node's own nvidia-smi query"): `Resources.gpus` as `GpuDevice{index, memory_total, memory_free}` per GPU, from one `nvidia-smi --query-gpu=index,memory.total,memory.free --format=csv,noheader,nounits` run, at join and at each rejoin. It returns an empty list when nvidia-smi is missing. Requests: none. [est 16]
fn gpus() -> Vec<fg_protocol::GpuDevice>;
/// kept: N/node.rs:510-530. The Python version and the `sys.path` overlay of `opts.python`, run once per node process (also the version `env::build` uses, see env.rs). Errors: Worker when it cannot import fieldgraph. Requests: none. [est 22]
fn overlay_paths(python: &Path) -> Result<(Vec<PathBuf>, String)>;
/// kept: N/node.rs:533-541. Requests: none. [est 8]
fn public_host(listen: &str) -> Result<String>;
/// kept: N/node.rs:544-555 (three helpers over `run_dir/identity.json`). Requests: none. [est 9]
fn saved_identity(run_dir: &Path) -> Option<Identity>; fn saved_node(run_dir: &Path) -> Option<String>; fn saved_join(run_dir: &Path) -> Option<Value>;
/// kept: N/node.rs:557-572. Writes identity.json mode 0600. Requests: none. [est 12]
fn save_identity(run_dir: &Path, node: &str, id: &Identity) -> Result<()>;
/// kept: N/node.rs:657-664. Requests: none. [est 8]
fn lower_oom_score();
/// kept: N/node.rs:1238-1243. Buffer budget: limit − workers − headroom, ≥ MIN_BUFFERS. Requests: none. [est 6]
pub(crate) fn buffers(limit: u64, workers: u64) -> u64;
```

Sum: the `[est]` tags = **857** lines vs budget 495 (+73%).

Why over: kept code moved here with no budget line of its own (store watching, `fg update`
follow, disk sweep, identity files, `overlay_paths`, `LeasedCredentials`, `Siblings`, ≈ 205
lines), and the node-control dispatch (`Shrink`, `SecretRevoked`, `Peers`, `IndexPages`,
rejoin reports, coordinator restart, the uplink, ≈ 130) is all spec 3.20, 6.29, 6.31, 6.47,
7.7. Nothing can go without dropping a feature (`fg.nodes` stores seen, `fg update`,
`FG_DISK_CACHE`). The node total stays within +20% of spec §13 (see the part totals).

---

### `next/crates/node/src/peers.rs`
Budget 245 (if. §1.2), from `N/node/peers.rs`, `N/node/actors.rs`. The data port: peer and
client connections, tickets, SQL streamed over `Pipe<SqlStream>` with the (job, table) →
version map from `Committed`, blob serving, actor calls, `Push` edge streams in.

Handlers per method (if. §3.3, spec 3.33):
- client → data node: `sizes`, `storage`, `sample`, `has_blobs`, `upload` (the client's
  `Upload` stream), `sql` → `client_request` / `client_sql`; `Fetch` (with `loc`) →
  `client_request`; `actor_call`, `actor_stop`, `actor_flush`, `actor_detach` →
  `actor_request`. Deleted here: `has_blob`, `put_blob`, `settle`, `append`, `update`,
  `delete`, `sync_literal` (spec 3.33).
- node → node: `Push` (in) → `on_push` → `NodeRuntime::pushed`; `Fetch` (`BlobFetch` from a
  peer, with `loc`) → `serve_blob`. Deleted: `push` request (`:59`), `abort` and the
  `Batch`/`Read` relays (`relay`, `:306-460`; `relayed_job` folds into `Jobs::wait`).
- worker started by hand dialing the data port → `NodeHost::worker_connection` (processes.rs).
- a further connection of an open session (`Hello.session` set, spec 3.9) → `fg_protocol::transport::Sessions::join` on the data port's one `Sessions`; a first connection's answering `Hello` carries `Sessions::open`. The coordinator's listener does the same with its own `Sessions`.

```rust
/// kept: N/node/actors.rs:20. How long an actor call waits for its job to start here (120 s). Requests: none. [est 1]
const STARTING: Duration = Duration::from_secs(120);
/// kept: N/node/actors.rs:22. The reply future of one actor request. Requests: none. [est 1]
type Answer = BoxFuture<'static, Result<(Value, Option<RecordBatch>)>>;
/// kept: N/node/actors.rs:24. NotFound "actor {name:?} is not running here". Requests: none. [est 3]
fn gone(name: &str) -> Error;

/// new: `PipeRecv` per incoming edge stream, by pipe id, shared by every connection of every peer (a stream is striped over bulk connections, if. §2.1 `EdgePush`). Requests: none. [est 4]
#[derive(Default)]
pub(crate) struct PushStreams { map: Mutex<HashMap<u64, PipeRecv<PushIn>>> }
/// new: one `Push` as released to the runtime (if. §3.2 `Push`). Requests: none. [est 9]
pub(crate) struct PushIn {
    pub job: String,
    pub generation: u64,
    pub edge: fg_protocol::EdgeId,
    pub kind: fg_protocol::RowKind,
    pub end: bool,
    pub fragment: Option<fg_protocol::FragmentRef>,
    pub batch: RecordBatch,
}

impl NodeHost {
    /// kept: N/node/peers.rs:6-79, without the relay: a `client` Hello → `client_connection`; a node or worker is checked by `check_peer` before it gets the node's `Hello`; a worker → `worker_connection`; a node → `node_connection`. Requests: 1 `check_peer` node↔coordinator per new connection. [est 22]
    pub(crate) async fn peer_connection(self: Arc<Self>, incoming: Incoming);
    /// kept: N/node/peers.rs:85-105. Mutual TLS: the org the peer's certificate serves (`*` = all); a worker must serve the project it names. Errors: PermissionDenied. Requests: 1 `check_peer`. [est 16]
    pub(crate) async fn check_peer(&self, cert: Option<&[u8]>, hello: &Message) -> Result<String>;
    /// kept: N/node/peers.rs:108-118. `org.project` of a hand-started worker's `FG_PROJECT`. Errors: Definition on an operator node without an org. Requests: none. [est 9]
    pub(crate) fn project_key(&self, project: &str) -> Result<String>;
    /// new: a peer node's frames: `Push` → `on_push`, `Fetch` → `serve_blob` (its org checked against `serves`), anything else → Protocol error. Requests: replies only. [est 20]
    async fn node_connection(self: Arc<Self>, peer: Arc<Peer>, rx: tokio::sync::mpsc::Receiver<Frame>, serves: String);
    /// new: one `Push`: `Jobs::wait(job)` (org checked), `PipeRecv::accept(env.key, env.from, ..)`, each released message → `NodeRuntime::pushed(job, generation, &edge, from: <producer node id of the peer>, msg)`, where `msg` is `Some(fg_protocol::Msg{batch, kind, fragment})`, or `None` for the stream's end message (spec §7 types). When it returns `true`, `on_push` sends `Ack{pipe, key: released()}`; the runtime decides when an ack is due, once per MiB and on the end message (spec 3.19). Errors: NotFound (no lease in 30 s), PermissionDenied, the runtime's error (out of table order). Rule: spec 7.9. Requests: ≤ ½ `Ack` per MiB, node→node. [est 20]
    async fn on_push(&self, peer: &Peer, env: fg_protocol::Env, push: PushIn, bytes: u64, serves: &str) -> Result<()>;
    /// replaces N/node/peers.rs:254-286: a blob range for a peer's `BlobFetch` from this node's disk cache (`Blobs::path` without store fallback, `loc` ignored here), from projects the peer serves. Errors: NotFound when not cached (the peer then reads the store, if. §2.1 `BlobFetch`). Requests: none (the `Blob` reply). [est 14]
    async fn serve_blob(&self, seq: u64, hash: &Key, offset: u64, len: Option<u64>, serves: &str) -> Result<Frame>;
    /// kept: N/node/peers.rs:121-215 without the SQL semaphore: `check_ticket` → (project, scope, store, credentials), `project`, then per frame: actor requests in order (`client_actor_request`), `Ack` → the query's `SqlStream` window, `sql` → `client_sql`, the rest → `client_request`; on close, `detach_all`. Errors: refused ticket. Requests: 1 `check_ticket` node↔coordinator per connection. [est 28]
    async fn client_connection(self: Arc<Self>, incoming: Incoming);
    /// kept: N/node.rs:445-480 (`worker_link.rs:445`), without stream feeds: a kept mutual-TLS connection to node `node` at `addr`, for edges (`remote_edge`) and blob fetches. Errors: dial, TLS. Requests: dial (TCP + TLS + Hello) once per peer. [est 14]
    pub(crate) async fn peer(&self, node: &str, addr: &str) -> Result<Arc<Peer>>;
}
impl crate::execution::runtime::Dial for NodeHost {
    /// new: the dialer passed to `NodeRuntime::new` (spec §7 types); calls `peer(node, addr)`. Errors: dial, TLS. Requests: as `peer`. [est 5]
    fn dial<'a>(&'a self, node: &'a str, addr: &'a str) -> BoxFuture<'a, Result<Arc<Peer>>>;
}
impl NodeHost {
    /// kept: N/node/actors.rs:30. Requests: none. [est 3]
    fn is_actor_request(method: &str) -> bool;
    /// kept: N/node/actors.rs:35-60. The actor's sender: running here, or waited for up to `STARTING` while its job starts (wait on `Actors::wait`, not a poll, risks-fieldgraph O1 "acquire waits on a channel"). Errors: NotFound (`gone`). Requests: none. [est 16]
    async fn actor(&self, project: &str, name: &str) -> Result<tokio::sync::mpsc::Sender<crate::execution::ActorMsg>>;
    /// kept: N/node/actors.rs:63-129. `actor_call` / `actor_stop` / `actor_flush` / `actor_detach` handed to the actor in arrival order; resolves to the reply (`reply_to_wire`). A `resume=` call is answered only after its call-log row's `Published` ack (spec 7.17, inside the actor). Errors: Protocol, NotFound. Requests: none here. [est 36]
    async fn actor_request(&self, project: &str, frame: &Frame) -> Answer;
    /// kept: N/node/actors.rs:132-155. Hands one actor request on before the next frame is read; returns (actor, handle) of a call so it detaches when the connection closes. Requests: the reply (½). [est 14]
    async fn client_actor_request(&self, peer: &Arc<Peer>, project: &str, frame: &Frame) -> Option<(String, String)>;
    /// kept: N/node/actors.rs:158-169. Requests: none. [est 10]
    async fn detach_all(&self, project: &str, handles: Vec<(String, String)>);
}
/// new: the node's `fg_store::blobs::BlobPeer` (SS §24: "fg-node implements it"), passed to `Blobs::new`. Requests: none. [est 2]
pub(crate) struct PeerBlobs { node: std::sync::Weak<NodeHost>, job: String }
impl fg_store::blobs::BlobPeer for PeerBlobs {
    /// One `Fetch{hash, offset, len, loc}` to peer node `peer` on a bulk connection (`NodeHost::peer`, the address from the job's route table, `LeaseRoute.address`, spec 3.31). Errors: NotFound or the dial error; `BlobFetch` then falls back to the store. Requests: 1 node↔node. [est 14]
    fn fetch<'a>(&'a self, peer: &'a str, range: &'a fg_store::blobs::BlobRange) -> BoxFuture<'a, Result<Bytes>>;
}
/// kept: N/node/peers.rs:501-607, minus the edit routes: `sizes` (`Tables::sizes`, cached by version, ui-scale), `storage`, `sample`, `has_blobs(hashes ≤ 65,536) → bitmap` (`Blobs::known` per hash, spec 3.33), `upload` (each `UploadChunk` of the client's `Pipe<Upload>` goes to the upload's `Upload` state below), and `Fetch{hash, offset, len, loc}` (blob in the project, else PermissionDenied; `Blobs::path` then the range). Errors: Protocol for any other method ("a node runtime serves no client call"). Requests: per method, node↔store reads only. [est 22]
async fn client_request(peer: &Arc<Peer>, pn: &ProjectNode, project: &str, frame: Frame) -> Result<()>;
/// new: one client upload on this data node (spec 5.59, LJ023): the files of one `Upload` stream in stream order, each with the client's hash and length from the first chunk's `UploadChunk.files: Vec<UploadFile{hash: Option<Key>, len}>` (spec 5.59, signatures-base.md `UploadChunk`/`UploadFile`). `hash: None` is a directory value the client packed: the node uses the key it computes (BLAKE3 of the bytes for a small file in `small`, the key `put_file` returns for a larger one) and makes no "changed while it was sent" comparison for it. Requests: none. [est 6]
struct UploadIn { files: VecDeque<fg_protocol::transport::UploadFile>, small: Vec<(Key, Bytes)>, small_bytes: u64, rows: Vec<RecordBatch>, current: Option<FileIn> }
/// new: the larger file being received, appended to a file under `BlockCache::dir("spill")`; `hash` None as in `UploadFile`. Requests: none. [est 2]
struct FileIn { hash: Option<Key>, left: u64, file: tokio::fs::File, path: PathBuf }
impl UploadIn {
    /// Takes the bytes of one chunk in file order: a file ≤ 256 KB is gathered into `small`, and `small` goes out as one `Blobs::put_pack(&FixedSizeBinaryArray, &LargeBinaryArray)` (hashes and bytes built from `small`) when it would pass `SMALL_PACK`; a larger file is appended to its spill file and, when complete, sent with `Blobs::put_file(path)` (one read hashes and streams the multipart, spec 5.59), whose key must equal the client's hash when it sent one (`Some`); the spill file is then deleted. Each returned `RecordBatch` (non-empty) joins `rows`. Errors: Protocol "file changed while it was sent" on a hash mismatch; Storage. Requests: the pack PUT, or the file's multipart PUTs (node→store, `StorePut`). [est 24]
    async fn chunk(&mut self, blobs: &fg_store::blobs::Blobs, bytes: Bytes) -> Result<()>;
    /// At the stream's end: the last pack, then every row of the upload in one `blob_rows` request (`NodeLink::call`, body over 256 KiB on bulk); replies to the client's `upload` after that commit (spec 5.59, 3.33). Errors: Storage; the coordinator's error. Requests: last pack PUT 1 NS + `blob_rows` 1 NC. [est 12]
    async fn end(self, blobs: &fg_store::blobs::Blobs, link: &CoordLink) -> Result<()>;
}
/// replaces N/node/peers.rs:465-498: a client's query (`query`, `params` positional or named, the client's unplanned `recipes`) on the project's `SqlEngine`, each batch a `SqlRows{env, end}` on its own `Pipe<SqlStream>` (window `Bytes{floor: 8 MiB, cap: MAX}`, retry `Some(1)`, spec links table, LJ058), end marker last. Errors: SQL errors as `Error` reply; Cancelled when the client drops the reader. Requests: the stream (data node → client), its `Ack`s. [est 18]
async fn client_sql(peer: &Arc<Peer>, pn: &ProjectNode, seq: u64, args: &Value, scope: fg_store::system::Scope) -> Result<()>;

/// new: `PipeSend` impl `SqlStream` (if. §2.1 links table, "`SqlStream` (`node/peers.rs`)"). Requests: none. [est 3]
pub(crate) struct SqlStream { peer: Arc<Peer>, seq: u64 }
impl fg_protocol::pipe::PipeSend for SqlStream {
    type Req = (RecordBatch, bool /* end */);
    type Resp = ();
    /// The batch's Arrow bytes. Requests: none. [est 2]
    fn bytes(&self, req: &(RecordBatch, bool)) -> u64;
    /// One `SqlRows` frame; resolves on the client's cumulative `Ack`. Requests: ½ data node→client. [est 8]
    fn send<'a>(&'a self, key: u64, req: &'a (RecordBatch, bool)) -> BoxFuture<'a, Result<()>>;
}

/// new: the (job, table) → version map from `Committed` notices, for `FOR VERSION AS OF` job refs on this node (spec 7.18; if. §9.4 LJ057). Requests: none. [est 3]
#[derive(Default)]
pub(crate) struct JobRefs { map: Mutex<HashMap<(String, String), u64>> }
impl JobRefs {
    /// Records `c.job`'s version of `c.table`. Requests: none. [est 6]
    pub fn committed(&self, c: &Committed);
    /// `VersionRef::Job(j)` → `Version(v)` when a notice named it; other refs unchanged. Requests: none. [est 8]
    pub fn resolve(&self, table: &str, at: Option<&VersionRef>) -> Option<VersionRef>;
}
/// new: the data node's `CatalogView` (spec §5 `CatalogView`: "node: ControlPlane::head/job_status"): job refs resolved by `JobRefs` first, a version the node's `Tables` holds from notices answered locally, else `CoordLink::head`. Requests: 0, or 1 `head` node↔coordinator. [est 4]
pub(crate) struct NodeCatalog { refs: Arc<JobRefs>, tables: Arc<Tables>, link: Arc<CoordLink> }
impl fg_store::sql::CatalogView for NodeCatalog {
    /// As above: `at` None and `Tables::held(table)` set (kept current by the `Committed`
    /// notices the node applies) → that head, no request; else one
    /// `head` request. Errors: VersionGone, NotFound from the coordinator. Requests: 0 or 1. [est 12]
    fn head(&self, table: &str, at: Option<&VersionRef>) -> BoxFuture<'_, Result<(InputHead, Body)>>;
    /// `CoordLink::job_status`. Requests: 1 node↔coordinator. [est 3]
    fn job_status(&self, job: &str) -> BoxFuture<'_, Result<Option<String>>>;
}
```

Sum: the `[est]` tags = **394** lines vs budget 245 (+61%; review-15 N1: `UploadIn` +1).

Why over: `N/node/actors.rs` (169 lines today) moves in almost whole (≈ 80 lines here). New on
top: the edge stream receiver (`PushStreams`, `on_push`, `node_connection`, ≈ 53), `SqlStream`
(≈ 13), `PeerBlobs` (≈ 16, the `BlobPeer` signatures-store asks fg-node for) and the client
upload of spec 5.59 (`UploadIn`, ≈ 45).

---

### `next/crates/node/src/processes.rs`
Budget 400 (if. §1.2), from `N/node/processes.rs`, `N/node/worker_link.rs` (and `Proc`,
`stop_processes`, `kill`, `reap_later`, `cancel` from `N/node.rs`, `N/node/leases.rs`).
Ensure, admit, supervise, assign and reap worker processes; serve worker requests.

```rust
/// kept: N/node.rs:55,58,61-69. `STOP_GRACE` 30 s for `close()`; `WORKER_REQUESTS` 64 answered at once per worker connection; `THREAD_VARS`, the 7 thread-pool variables sized per process. Requests: none. [est 12]
const STOP_GRACE: Duration; const WORKER_REQUESTS: usize; const THREAD_VARS: [&str; 7];
/// kept: N/node.rs:97. (job, op). Requests: none. [est 1]
pub(crate) type JobOp = (String, String);

/// kept: N/node.rs:99-145, `busy` replaced by the per-process `Pipe<WorkerBatch>` window (spec 7.3), `running` gains the call id (Cancel{calls}, UC014). One worker process slot. Requests: none. [est 27]
pub(crate) struct Proc {
    pub id: String,
    pub project: String,
    pub worker: String,
    pub spec: Mutex<WorkerSpec>,
    pub token: String,
    pub pid: AtomicU32,
    pub peer: Mutex<Option<Arc<Peer>>>,
    pub batches: Mutex<Option<Arc<fg_protocol::pipe::Pipe<crate::pool::WorkerBatch>>>>, // set when the process connects; its window is the only node → worker window (spec 7.3)
    pub logs: Arc<Mutex<Vec<(JobOp, LogLine)>>>,
    pub assigned: Mutex<HashSet<(String, String)>>,            // (job, op) sent `Assign`
    pub wanted: AtomicBool,
    pub hand_started: bool,
    pub admitted: AtomicU64,
    pub devices: Mutex<Vec<(usize, f64)>>,
    pub uses: Mutex<Vec<PathBuf>>,
    pub waiting: Mutex<Option<String>>,
    pub container: Mutex<Option<Container>>,
    pub running: Mutex<Vec<(String, Option<String>)>>,         // (job, call) per running call
    pub exit: tokio::sync::watch::Sender<Option<(u32, Option<u64>)>>,
    pub feeds: Mutex<HashMap<u64, Arc<dyn crate::execution::StreamFeed>>>,
    pub calls: AtomicU32,                                      // generator calls running here
    pub declared: Mutex<Declared>,
}
/// kept: N/node.rs:141-145. Requests: none. [est 4]
#[derive(Clone)] pub(crate) enum Container { Docker(String), Pod(String) }
/// kept: N/node.rs:147-150 (spec 7.27). The ops a process in another language named in its `Hello` and the code version it declared per op (`Hello.code`). Requests: none. [est 4]
#[derive(Clone, Default)] pub(crate) struct Declared { pub ops: Vec<String>, pub code: BTreeMap<String, String> }
impl Declared {
    /// kept: N/node.rs:155-163: the version the process runs `op` with, if it runs `op`: `ops` empty (a Python process) → `Some(None)` for every op of its worker; else `Some(code.get(op))` when `ops` names it, `None` when not. Requests: none. [est 8]
    pub fn runs(&self, op: &str) -> Option<Option<&str>>;
}
impl Proc {
    /// kept: N/node.rs:168 (+ call). A call of `job` starts here. Requests: none. [est 3]
    pub fn begin(&self, job: &str, call: Option<&str>);
    /// kept: N/node.rs:173. Requests: none. [est 6]
    pub fn end(&self, job: &str, call: Option<&str>);
    /// kept: N/node.rs:181 (+ calls). Whether it runs a call of `job` (of one of `calls` when given). Requests: none. [est 4]
    pub fn runs(&self, job: &str, calls: Option<&[String]>) -> bool;
    /// kept: N/node.rs:186-200. Kill now: pid, or its container / pod. Requests: Docker/k8s API call in container modes. [est 14]
    pub fn kill(&self);
    /// kept: N/node.rs:202. Requests: none. [est 3]
    pub fn connected(&self) -> Option<Arc<Peer>>;
    /// kept: N/node.rs:207-214. Requests: none. [est 8]
    pub fn take_logs(&self, of: &JobOp) -> Vec<LogLine>;
}

impl NodeHost {
    /// kept: N/node/processes.rs:4-10. The job's code root: the client's own directory on the same host, else `run_dir/bundles/<hash>`. Requests: none. [est 7]
    fn code_dir(&self, code: &CodeRef, bundle: &Key) -> PathBuf;
    /// kept: N/node/processes.rs:13-75 minus the `plan.blobs` loop (blobs moved to `LeaseSpec.blobs`, a prefetch list, if. §2.2): the bundle by hash, taken from the lease body when `LeaseSpec.bundle` is set (SB §2.3, LJ004) and from `Blobs::path(plan.bundle)` otherwise, then `bundle::unpack`, then the env: `docker://` → `image_env`, a `uv.lock` → `env::build` with the node's known Python version (env.rs), the client's other Python → `env::bare`, else the node's own Python. Errors: Definition, Worker (uv). Requests: 0, or the bundle's blob GETs node↔store once per hash. [est 32]
    async fn resolve_env(&self, pn: &ProjectNode, spec: &WorkerSpec, job: &JobState) -> Result<env::Env>;
    /// kept: N/node/processes.rs:79-101. Requests: registry GETs on first use of an image. [est 18]
    async fn image_env(&self, image: &str) -> Result<env::Env>;
    /// kept: N/node/processes.rs:103-176. Brings `project`'s worker `spec` to `count` processes on this machine (env resolved once, slots created, `supervise`d). Errors: as `resolve_env`. Requests: as `resolve_env`. [est 40]
    pub(crate) async fn ensure_workers(self: &Arc<Self>, pn: &ProjectNode, spec: &WorkerSpec, count: u32, job: &JobState) -> Result<()>;
    /// new (from N/node/coordinator.rs:349-369): `ensure_workers` for each placement of the lease on this node with `Placement.start` true, then `assign_all`. A worker with `start = false` is started by `JobPool::acquire` at the first probe miss of its op, so a fully covered op builds no env (open-fixes 4f-E rule 1, I18). Errors: Planning (unknown worker), as `ensure_workers`. Requests: as above. [est 14]
    pub(crate) async fn start_share(self: &Arc<Self>, pn: &ProjectNode, job: &Arc<JobState>) -> Result<()>;
    /// kept: N/node/processes.rs:178-268. The `Launch` of process `index` of `count`: argv and env. The env strips `FG_*`, cloud credential variables, `LANCE_MEM_POOL_SIZE`, `MIMALLOC_*` and `MALLOC_*` (open-fixes F5h.4), and sets `THREAD_VARS`, `CUDA_VISIBLE_DEVICES` from `Placement.devices` (open-fixes 4f-E rule 2) and the DDP variables (`MASTER_PORT` in 20000-39999). Also the mounts, cgroup slice. Errors: Definition. Requests: none. [est 55]
    fn launch_spec(&self, proc: &Proc, spec: &WorkerSpec, index: u32, count: u32, env: &env::Env) -> Result<Launch>;
    /// kept: N/node/processes.rs:270-289. Requests: none. [est 18]
    fn image_binds(&self, overlay: &[String]) -> Vec<PathBuf>;
    /// kept: N/node/processes.rs:292-357. Starts a process and restarts it (`Retry::PUBLISH.run`, 100 ms doubling to 5 s, spec 3.7) whenever it exits while wanted; records its OOM peak in `exit`. Requests: none. [est 45]
    fn supervise(self: Arc<Self>, proc: Arc<Proc>, launch: Launch);
    /// kept: N/node/processes.rs:360-431, minus the GPU search: waits until `bytes` fit the node limit, stopping idle processes first, and reports `waiting` with the reason. GPUs are no longer picked here, because the coordinator names them in `Placement.devices` (open-fixes 4f-E rule 2). Returns those devices; None when the process is no longer wanted. Requests: none. [est 35]
    async fn admit(&self, proc: &Proc, bytes: u64) -> Option<Vec<usize>>;
    /// kept: N/node/processes.rs:522-563, plus: the process gets its own process group with `PR_SET_PDEATHSIG = SIGKILL` in `pre_exec`, and its (pid, start time) is appended to `run_dir/pids` (open-fixes 4f-F rule 2). Requests: none (container modes: Docker/k8s API). [est 40]
    async fn start_process(&self, l: &Launch) -> Result<Option<tokio::process::Child>>;
    /// kept: N/node/processes.rs:566-580. `Assign` for every op of `job` each connected local process serves. Requests: node→worker `Assign` (shm, no reply). [est 12]
    pub(crate) async fn assign_all(&self, job: &JobState);
    /// kept: N/node/processes.rs:583-630. One `Assign{job, op, op_key, bundle, entry, init, batch, workdir}` per op; the worker loads call sites off its receive loop (spec 7.4). Errors: Protocol. Requests: node→worker `Assign`. [est 30]
    pub(crate) async fn assign(&self, p: &Arc<Proc>, job: &JobState) -> Result<()>;
    /// kept: N/node/processes.rs:435-456. Requests: none. [est 16]
    pub(crate) fn worker_jobs(&self, project: &str, worker: &str) -> Vec<String>;
    /// kept: N/node/processes.rs:460-475. `fg worker stop`. Requests: none. [est 14]
    pub(crate) fn stop_worker(&self, project: &str, worker: &str) -> usize;
    /// kept: N/node/processes.rs:479-505. Requests: none. [est 22]
    pub(crate) fn stop_idle_processes(&self) -> bool;
    /// new (open-fixes 4f-E rule 3): op `op` of `job` has sent its end and has no open call. A process whose ops have all ended this way, in every job, is stopped and its GPU reservation ends. Actors, follow jobs, loops and hand-started workers are kept. Requests: none. [est 16]
    pub(crate) fn input_ended(&self, job: &str, op: &str);
    /// kept: N/node/processes.rs:508-518. `memory` = `host::buffers(limit, admitted)`. Requests: none. [est 10]
    pub(crate) fn rebudget(&self);
    /// kept: N/node/leases.rs:342-375. After `after` with no job of `project`, stop its processes; with none running now, release its disk-cache pins. Requests: none. [est 22]
    pub(crate) fn reap_later(self: Arc<Self>, project: String, after: Duration);
    /// kept: N/node/leases.rs:377-427 (+ calls). Kills processes running a call of `job` (only of `calls` when given) that run nothing else; sends `Cancel` to the others; stops the job's workers no other job uses; `rebudget`. Rule: of. §1 rule 5. Requests: node→worker `Cancel` (shm). [est 30]
    pub(crate) async fn cancel(&self, job: &str, calls: Option<&[String]>);
    /// kept: N/node/processes.rs:633-663. A `fg.workers` row through `worker_rows` (one task, in order): args `{project, row}`, plus `code` = the process's `Declared.code` when the status is `Running` and it is non-empty (spec 3.33, 7.27). Requests: 1 `worker` node↔coordinator per row, off every path. [est 26]
    pub(crate) fn report_worker(&self, p: &Proc, transport: &str, status: WorkerStatus, reason: Option<String>);
    /// kept: N/node/worker_link.rs:5-195. A worker's connection (Unix socket, or the data port for a hand-started one): matches or creates its slot, sets `peer`, `declared` = `Declared{ops: Hello.ops, code: Hello.code}` (spec 7.27) and its `Pipe<WorkerBatch>` (`pool::worker_pipe`), `report_worker`, `assign_all` for held jobs, then serves its `Request`/`Fetch`/`Log` frames (≤ `WORKER_REQUESTS` at once) until it closes. Requests: none on the network. [est 60]
    pub(crate) async fn worker_connection(self: Arc<Self>, conn: Conn, h: Message);
    /// kept: N/node/worker_link.rs:197-251. One worker `Request` (→ `worker_request` / `remote_worker_request`) or `Fetch{hash, offset, len, loc}` (→ `Blobs::path`, then a path for a local worker, bytes for a remote one). Errors: as `Error` reply. Requests: blob GETs node↔store (or peer `BlobFetch`) on a miss. [est 28]
    async fn worker_frame(&self, proc: &Proc, peer: &Peer, remote: bool, frame: Frame);
    /// replaces N/node/worker_link.rs:402-443 for a local (shm) worker: `value` (`JobState::value(name)` → `Blobs::path`) and `secret` (`JobState::secret(name)`), both from the lease, no coordinator request (spec 6.47, 3.33). A local worker sends no `put_blob`: blobs it makes ride in its `Result`/`Yield` body (pool.rs `put_made_blobs`, spec 7.23). Errors: NotFound ("not granted", "not set"), Protocol. Requests: none, or blob GETs. [est 14]
    async fn worker_request(&self, proc: &Proc, method: &str, args: &Value) -> Result<Value>;
    /// kept: N/node/worker_link.rs:366-400. A worker on another machine (TCP): `put_blob` carries the bytes (written to a spill file, then `Blobs::put_file(path)`, `Blobs::learn(rows)`, `NodeRuntime::add_blobs(job, generation, rows)`; waits while the publish spill is full, spec 7.23), `value` replies with the bytes. Requests: as `worker_request`. [est 18]
    async fn remote_worker_request(&self, proc: &Proc, method: &str, args: &Value, body: Option<&RecordBatch>) -> Result<(Value, Option<RecordBatch>)>;
}
/// kept: N/node.rs:873-904. Requests: none. [est 26]
pub(crate) fn stop_processes(procs: Vec<Arc<Proc>>);
/// kept: N/node.rs:906-912. Requests: none. [est 6]
pub(crate) fn kill(pid: u32);
/// kept: N/node.rs:640-655. Requests: none. [est 14]
fn is_cloud_credential(name: &str) -> bool;
/// new (open-fixes 4f-F rule 2): at node start, kills every process group in `run_dir/pids` whose pid still has the recorded start time, then truncates the file. Requests: none. [est 18]
pub(crate) fn kill_orphans(run_dir: &Path);
// Deleted: `pick_gpus` (N/node/processes.rs:668-684). Devices come from `Placement.devices`.
```

Sum: the `[est]` tags = **780** lines vs budget 400 (+95%; `Declared.code` and `runs`, `report_worker`'s `code`, spec 7.27: +7).

Why over: today these items are ≈ 1,230 lines (`processes.rs` 686 without tests,
`worker_link.rs` 484, `Proc`/`stop_processes`/`cancel`/`reap_later` ≈ 200); the rewrite
removes the peer relay, the coordinator `value`/`secret` calls and the local `put_blob`
(≈ 130). Every other item serves a kept feature (workers: modes, admission, GPUs, hand-started
and remote workers, restarts; spec 7.21, 7.4). The node total stays within spec §13's +20%
(see the part totals).

---

### `next/crates/node/src/pool.rs`
Budget 450 (if. §1.2), from `N/pool.rs` (1,684). `JobPool`: the node's `WorkerPool`
(`crate::execution::worker::WorkerPool`, part C, kept trait `E/worker.rs:172` with the new
method set of spec §7 types) over this machine's processes; one `Pipe<WorkerBatch>` per process
(two batches per process, spec 7.4); fused slots; DDP rank placement. Nothing is withdrawn
(spec 6.31: a rebalance gives only rows the reader has not handed on, 7.5). The pool makes one attempt and takes a new process after a crash; `with_retries`
(stage.rs) is the only retry loop (spec 7.3). Deleted: `Exec::Remote`, `try_remote`,
`remote_inflight`, remote `run` branch (`N/pool.rs:298-320`, `:583-608`; stages run on their
op's node, spec 3.33), `code_version` (`:903`; stages call `JobPlan::coded`, spec 7.27),
`attempts`, `all_failed` (spec 7.3). Kept: `call_costs` (`:968`, spec 3.31 `BatchMode::Costs`),
`check_declared` (`:426-439`, spec 7.27).

```rust
/// new: `PipeSend` impl `WorkerBatch` (spec links table, "`WorkerBatch` (`node/pool.rs`)"): node → worker over shm. Requests: none. [est 3]
pub(crate) struct WorkerBatch { peer: Arc<Peer> }
/// new: if. §2.1 `BatchReq`; Clone (`PipeSend::Req: Clone`, spec 3). Requests: none. [est 4]
#[derive(Clone)] pub(crate) struct BatchReq { pub msg: Message /* Message::Batch */, pub body: RecordBatch, pub job: String, pub op: String }
/// new: if. §2.1 `BatchReply`. Requests: none. [est 4]
pub(crate) struct BatchReply { pub result: Message /* Message::Result | Error */, pub body: Option<RecordBatch> }
impl fg_protocol::pipe::PipeSend for WorkerBatch {
    type Req = BatchReq;
    type Resp = BatchReply;
    /// The body's bytes (shm). Requests: none. [est 2]
    fn bytes(&self, req: &BatchReq) -> u64;
    /// One `Batch` frame (body in shm ≥ `SHM_MIN_BYTES`), the `Result`/`Error` reply. Retry `Some(1)`; stage retries take a process again instead (spec links table, 7.3). Requests: node↔worker shm. [est 10]
    fn send<'a>(&'a self, key: u64, req: &'a BatchReq) -> BoxFuture<'a, Result<BatchReply>>;
}
/// new: the per-process pipe set on connect (spec links table `WorkerBatch`, 3.1-3.2): `Window::Bytes{floor: 0, cap: MAX}`, which the pipe sizes to 2 × rate × dispatch latency from its own replies, or `Window::Count(1)` when the process's ops have `timeout=` (UA025, LT026). `JobPool::acquire` gives a process a batch while it holds fewer than 2 batches or its window has room, so a process always holds ≥ 2 (spec 7.4). Requests: none. [est 6]
pub(crate) fn worker_pipe(peer: Arc<Peer>, timeout: bool) -> Arc<Pipe<WorkerBatch>>;

/// kept: N/pool.rs:26-36. Requests: none. [est 10]
fn row_error(e: WireError) -> RowError;
/// kept: N/pool.rs:263-273 minus `Any`'s remote half. Which process may take a batch. Requests: none. [est 6]
#[derive(Clone, Debug)] enum Target { Any, Slot { worker: String, slot: u32 }, Local }
/// kept: N/pool.rs:237-246 over a local `Proc` only. A process slot held for a call, given back on drop. Requests: none. [est 10]
struct Taken { pool: Arc<JobPool>, proc: Arc<Proc>, shared: bool }
impl Drop for Taken {
    /// Releases the slot (`release`). Requests: none.
    fn drop(&mut self);
}
/// kept: N/pool.rs:276. Rows of a part and its reply, logs, worker and time. Requests: none. [est 1]
type Part = (Vec<u32>, Result<(BatchReply, Vec<LogLine>, String, Duration)>);

/// The node's worker pool for one project: per project, not per job, because `NodeRuntime::new` takes one pool (spec §7 types); requests name their job, whose placement and worker specs come from `Jobs`. Requests: none. [est 6]
pub struct JobPool {
    host: PoolHost,
    project: String,
    rates: Mutex<HashMap<String /* proc id */, f64 /* rows per s */>>,  // the one rows/s estimate per process; `batching::RateSizer` reads it
}
/// new (spec 9.4, 3.36): test mode's worker threads, implemented by `apps/py` (`Threads`): runs the worker loop of `conn` (the worker half of `fg_protocol::transport::in_process_pair()`) on a Python thread. Requests: none. [est 3]
pub trait ThreadWorkers: Send + Sync { fn start(&self, conn: fg_protocol::transport::Conn, hello: fg_protocol::Message) -> Result<()>; }

/// new: where the pool's processes come from. Node: `NodeHost`'s `Processes` and `Jobs`. InProcess (test mode, no `NodeHost`): one slot per worker name, made on first `acquire` with `in_process_pair()` and `ThreadWorkers::start`; a DDP call with ranks > 1 starts `python -m fieldgraph.workers` children over a Unix socket with the rank env (spec 9.4), killed with the pool. Requests: none. [est 8]
enum PoolHost { Node(Arc<NodeHost>),
                InProcess { threads: Arc<dyn ThreadWorkers>, budget: fg_core::Budget, python: PathBuf, slots: Mutex<HashMap<String, Arc<Proc>>> } }

impl JobPool {
    /// new. Requests: none. [est 4]
    pub fn new(node: Arc<NodeHost>, project: &str) -> Arc<Self>;
    /// new (spec 9.4, 3.36): the test-mode pool `NodeRuntime::new` gets from `apps/py`: the same `JobPool` over `PoolHost::InProcess`; `acquire` makes the slot and its in-process connection on first use (worker links `TransportKind::Direct`, shown `direct`). Errors: Worker when a thread or DDP child cannot start. Requests: none (in memory). [est 30]
    pub fn in_process(threads: Arc<dyn ThreadWorkers>, project: &str, budget: fg_core::Budget, python: PathBuf) -> Arc<dyn WorkerPool>;
    /// new: the held job of a request. Errors: NotFound. Requests: none. [est 6]
    fn job(&self, job: &str) -> Result<Arc<JobState>>;
    /// kept: N/pool.rs:356-424, local only, waiting on `NodeHost::notify` (a channel wake, not the 1 s poll, risks-fieldgraph O1): a connected process serving `op` at the job's declared version (`check_declared`, spec 7.27) with room in its window (`Target::Slot` → that slot), with `StartWait` (600 s, `wait.rs`) and `LongWait`. When the op's worker has `Placement.start = false` and has not started yet, this probe miss is the point where it starts (`ensure_workers`, open-fixes 4f-E rule 1). Errors: Planning (no worker serves op, unplaced worker), Worker (no process started in 600 s). Requests: none. [est 38]
    async fn acquire(&self, job: &JobState, op: &str, node: &str, target: &Target) -> Result<Arc<Proc>>;
    /// kept: N/pool.rs:426-439 (spec 7.27). `acquire` and `acquire_shared` take only a process whose `declared.runs(op) == Some(plan.declared.get(op))`, and call this when none is free: with `code` Some(v), Ok while a connected process of `job.project` declares v for `op`; else `Error::Worker("op <op>: no connected process declares code version <v>, the version this job keys it by")`, so the op's rows fail instead of waiting. `code` None: Ok. Requests: none. [est 14]
    fn check_declared(&self, job: &JobState, op: &str, code: Option<&str>) -> Result<()>;
    /// kept: N/pool.rs:444-503 (local). A process for a generator call, which shares it with other calls. Errors: as `acquire`. Requests: none. [est 24]
    async fn acquire_shared(&self, job: &JobState, op: &str, target: &Target) -> Result<Arc<Proc>>;
    /// kept: N/pool.rs:527-545. Requests: none. [est 8]
    fn release(&self, proc: &Proc, shared: bool);
    /// new: records a reply's rows per second for the process in `rates` (read by `batching::RateSizer`). Requests: none. [est 4]
    fn record(&self, proc: &Proc, rows: usize, took: Duration);
    /// kept: N/pool.rs:322-336 (local placements only). The fused worker of `op` and its process count on this node when > 1. Requests: none. [est 14]
    fn fused_slots(&self, job: &JobState, op: &str) -> Option<(String, u32)>;
    /// kept: N/pool.rs:339-353. Placement index, placement and process index of `slot`. Requests: none. [est 14]
    fn slot_of(&self, job: &JobState, worker: &str, slot: u32) -> Option<(usize, Placement, u32)>;
    /// kept: N/pool.rs:547-582 (local branch): `Pipe::call` on the process's `Pipe<WorkerBatch>` with its stream feed registered while it runs; the reply and the lines the process logged for that op; then `put_made_blobs`. A `Batch` of `job` is one of the process's running calls until the reply (kept `exec_on`, N/pool.rs:39-55), so a cancel finds it. Errors: Worker (not connected), Cancelled. Requests: node↔worker shm. [est 24]
    async fn run(&self, proc: &Proc, job: &JobState, req: BatchReq, feed: Option<&Arc<dyn StreamFeed>>, of: &JobOp) -> Result<(BatchReply, Vec<LogLine>)>;
    /// new (spec 7.23): a local worker's reply carries the paths of blobs it made in its blob column; per path `Blobs::put_file(path)` (one read hashes it), `Blobs::learn(rows)`, `NodeRuntime::add_blobs(job, generation, rows)`, and the column gets the hashes. Waits while the publish spill is full. Errors: Storage. Requests: the file's PUTs (node→store). [est 14]
    async fn put_made_blobs(&self, job: &JobState, reply: &mut BatchReply) -> Result<()>;
    /// kept: N/pool.rs:612-625. A `Read` of a generator call on the connection it started on. Errors: Protocol "peer closed" after a restart. Requests: shm. [est 9]
    async fn pull(&self, proc: &Proc, link: &Option<Arc<Peer>>, msg: Message, of: &JobOp) -> Result<(BatchReply, Vec<LogLine>)>;
    /// kept: N/pool.rs:634-641. Whether `op` has `batch=`. Requests: none. [est 6]
    fn batched(&self, job: &JobState, op: &str) -> bool;
    /// kept: N/pool.rs:653-751 (local), one attempt (spec 7.3): a worker that dies fails the batch with `WorkerDied`/`OutOfMemory` (`died_of_oom`) and its process restarts (`supervise`); an OOM of a multi-row `batch=` batch returns at once so the `Batcher` splits it (spec 7.3-7.4). Errors: Cancelled (no row failed), Planning, the worker's error. Requests: shm. [est 40]
    async fn batch(&self, job: &JobState, req: &RowsRequest, mode: BatchMode, target: &Target) -> Result<(BatchReply, Vec<LogLine>, String, Duration)>;
    /// kept: N/pool.rs:754-814. Whole, or for a fused worker split by root `_id` hash over its local slots so every step of a row runs on one process. Errors: Cancelled, Planning (job errors, not row errors). Requests: shm. [est 48]
    async fn dispatch(&self, job: &JobState, req: RowsRequest, mode: BatchMode) -> Result<Vec<Part>>;
    /// kept: N/pool.rs:1129-1153. A DDP rank's master host and local rank. Requests: none. [est 24]
    fn rank_place(&self, job: &JobState, req: &StreamRequest, target: &Target) -> Option<RankPlace>;
    /// kept: N/pool.rs:1156-1189. DDP rank r / `by=` partition p → slot; else `Local`. Errors: Planning (too few processes). Requests: none. [est 32]
    fn stream_target(&self, job: &JobState, req: &StreamRequest) -> Result<Target>;
}
/// kept: N/pool.rs:66-80. A `Discard` of GPU handles to the process that exported them. Requests: node→worker shm. [est 12]
async fn send_discard(proc: &Proc, handles: ArrayRef);
/// kept: N/pool.rs:840-846. Requests: none. [est 6]
fn set_seq(m: &mut Message, to: u64);
/// kept: N/pool.rs:848. Requests: none. [est 1]
const EXIT_REPORT: Duration = Duration::from_secs(10);
/// kept: N/pool.rs:856-876. The OOM error of a process killed by its memory limit. Requests: none. [est 20]
async fn died_of_oom(p: &Proc, pid: u32, failed: &Error) -> Option<Error>;
/// kept: N/pool.rs:878-886. Requests: none. [est 8]
fn running(pid: u32) -> bool;
/// kept: N/pool.rs:888-900. Errors: the reply's `Error`. Requests: none. [est 12]
fn reply_errors(r: &BatchReply) -> Result<(Vec<RowError>, String)>;
/// kept: N/pool.rs:1386-1393. Requests: none. [est 8]
fn oom_log(e: &Error) -> Option<LogLine>;
/// kept: N/pool.rs:1395-1506. Joins parts in row order into one `RowsResponse` (`in_worker` from the reply); the values go back in row order through `execution::util::scatter(n, parts)`, the one "values back in row order, types unified" helper (replaces `remap_rows`, `concat_unified`). Errors: Protocol. Requests: none. [est 40]
fn merge_rows(n: usize, parts: Vec<Part>) -> Result<RowsResponse>;
/// kept: N/pool.rs:1508-1544: the parts' yields as one `YieldChunk` (today's trait form); + `worker` = the name of the process the parts ran on (the first part's, as `merge_rows` names `RowsResponse.worker`) and `gpu_seconds` = Σ the parts' `Yield.gpu_seconds` (review-15 B3; `GenCall::next` fills the same two fields of each stream chunk). Requests: none. [est 30]
fn merge_yields(parts: Vec<Part>) -> Result<YieldChunk>;
/// kept: N/pool.rs:1601-1610. Requests: none. [est 10]
fn empty_yields() -> RecordBatch;
/// kept: N/pool.rs:1192-1222. The one-row body of a `Stream` batch. Requests: none. [est 28]
fn stream_body(req: &StreamRequest) -> Result<RecordBatch>;
/// kept: N/pool.rs:1232-1246 (local). Requests: none. [est 5]
fn forget_feed(proc: &Proc, call: u64);

/// kept: N/pool.rs:1248-1258 and :1612-1620 joined: one generator call (stream or source) running on one process until it ends; a source's chunks have `positions: None`. Requests: none. [est 9]
struct GenCall { pool: Arc<JobPool>, taken: Option<Taken>, link: Option<Arc<Peer>>, of: JobOp, pid: u32, call: u64, source: bool, result: Option<RecordBatch> }
impl GenCall {
    /// kept: N/pool.rs:1260. Requests: none. [est 6]
    fn end(&mut self);
}
impl crate::execution::StreamCall for GenCall {
    /// kept: N/pool.rs:1268-1330 (and the source branch :1623-1663). The next chunk via `Read`. Errors: worker errors. Requests: shm. [est 60]
    fn next(&mut self) -> BoxFuture<'_, Result<Option<StreamChunk>>>;
    /// kept: N/pool.rs:1332. Requests: none. [est 3]
    fn result(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>>>;
    /// kept: N/pool.rs:1336-1356. Kills the process (a DDP group restarts whole, US026). Requests: none. [est 18]
    fn abort(&mut self) -> BoxFuture<'_, ()>;
    /// kept: N/pool.rs:1358-1384 (source: :1669-1683). Requests: shm `Cancel`. [est 22]
    fn close(&mut self) -> BoxFuture<'_, ()>;
}

impl crate::execution::WorkerPool for JobPool {
    /// kept: N/pool.rs:930-951. `dispatch(Rows)`, handles of multi-process merges discarded, `merge_rows`. Errors: Cancelled, Planning; row failures are `RowError`s. Requests: shm. [est 18]
    fn call_rows(&self, req: RowsRequest) -> BoxFuture<'_, Result<RowsResponse>>;
    /// kept: N/pool.rs:959-966. `dispatch(Expand)`, `merge_yields`. Requests: shm. [est 8]
    fn call_expand(&self, req: RowsRequest) -> BoxFuture<'_, Result<YieldChunk>>;
    /// kept: N/pool.rs:994-1056. `Batch{mode: Source, stream: StreamStart{call_id, seed, ..}}` on a shared process. Errors: the worker's `Error`. Requests: shm. [est 40]
    fn start_source(&self, job: &str, node: &str, op: &str, call_id: &str, seed: u64) -> BoxFuture<'_, Result<Box<dyn StreamCall>>>;
    /// kept: N/pool.rs:1058-1124. `Batch{mode: Stream}` on `stream_target`'s process with the call's feed. Errors: as above, Planning. Requests: shm. [est 50]
    fn start_stream(&self, req: StreamRequest) -> BoxFuture<'_, Result<Box<dyn StreamCall>>>;
    /// kept: N/pool.rs:968-992 (spec 3.31 `BatchMode::Costs`): `dispatch(Costs)`; the worker runs `fg.Batch(cost=<function>)` and returns one cost per row, which the `Batcher` uses to cut batches. Errors: as `call_rows`. Requests: shm. [est 14]
    fn call_costs(&self, req: RowsRequest) -> BoxFuture<'_, Result<Vec<f64>>>;
    /// replaces N/pool.rs:909-928, today's signature (`E/worker.rs:172-216`): the batch's blobs into the disk cache in one step (`Blobs::locate` then `Pipe<BlobFetch>`, peers first, spec links table), only when a worker of the job runs here. A hash already in the disk cache returns at once with no request, and a hash whose fetch is in flight (from `prefetch`, stage.rs) is joined, not fetched again, so `RowOp::call`'s own call for a unit's hashes (the `blob_s` measure, review-15 B3) adds no request. Requests: ≤ 1 locate step + the GETs, node↔node or node↔store. [est 12]
    fn fetch_blobs<'a>(&'a self, op: &'a str, blobs: &'a fg_store::blobs::Blobs, hashes: &'a [Key]) -> BoxFuture<'a, Result<()>>;
    /// kept: N/pool.rs:953-957, today's signature: `send_discard` to process `producer`. Requests: shm. [est 8]
    fn discard(&self, producer: &str, handles: ArrayRef) -> BoxFuture<'_, ()>;
}
```

Sum: the `[est]` tags = **874** lines vs budget 450 (+94%; 2026-11-25: `withdraw` and the `withdrawn` field deleted, −12, spec 6.31; review-15 B3: `merge_yields` fills `worker`/`gpu_seconds`, `fetch_blobs` joins in-flight hashes, +4), of which 41 are the test-mode `in_process` form (spec 9.4) and 14 `check_declared` (spec 7.27).

Why over: the budget (450 for 1,684) assumes the relay removal and `Pipe<WorkerBatch>`
replace ≈ 1,230 lines; they replace ≈ 390 (`Exec::Remote`, `try_remote`, the remote `run`
branch, `busy`, `code_version`, `exec_on`, `link_of`), and the one-attempt
pool, `util::scatter` and one generator-call type remove ≈ 150 more. The rest is kept logic:
fused split, generator calls, DDP/`by=` placement, OOM (spec 7.4, 9.4).

---

### `next/crates/node/src/launch.rs`
Budget 350 (if. §1.2), from `N/launch.rs` (415 without tests). Deployment modes
`Mode{Process, Docker, K3s}`, cgroup and OOM wrappers. All items kept unchanged
(if. §7.2 "N/launch.rs ... same").

```rust
/// kept: N/launch.rs:14-19. Requests: none. [est 6]
#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub enum Mode { Process, Docker, K3s }
impl Mode {
    /// kept: N/launch.rs:22. Errors: Definition "--runtime {other:?}: expected process, docker or k3s". Requests: none. [est 10]
    pub fn parse(s: &str) -> Result<Mode>;
    /// kept: N/launch.rs:32. Requests: none. [est 8]
    pub fn as_str(self) -> &'static str;
}
/// kept: N/launch.rs:42-65 (fields: id, argv, env: BTreeMap<String, String>, cpu: f64, gpu: f64, memory_bytes: u64, uv_cache: PathBuf, envs: PathBuf, socket_dir: PathBuf, image: Option<String>, rootfs: Option<PathBuf>, binds: Vec<PathBuf>, slice: Option<String>). Requests: none. [est 24]
#[derive(Clone, Debug)] pub struct Launch { pub id: String, pub argv: Vec<String>, pub env: BTreeMap<String, String>, pub cpu: f64, pub gpu: f64, pub memory_bytes: u64, pub uv_cache: PathBuf, pub envs: PathBuf, pub socket_dir: PathBuf, pub image: Option<String>, pub rootfs: Option<PathBuf>, pub binds: Vec<PathBuf>, pub slice: Option<String> }
/// kept: N/launch.rs:69. Requests: none. [est 3]
pub const BASE_IMAGE: &str = "ghcr.io/fieldgraph/worker-base:py3.13-cuda12";
/// kept: N/launch.rs:73. The image a container worker runs for `env`. Errors: Definition. Requests: none. [est 18]
pub fn docker_image(env: &str) -> Result<Option<String>>;
/// kept: N/launch.rs:92. Docker Engine create body. Requests: none. [est 30]
pub fn docker_create(l: &Launch) -> Value;
/// kept: N/launch.rs:123. k3s pod body. Requests: none. [est 43]
pub fn k3s_pod(l: &Launch, node_name: &str, namespace: &str) -> Value;
/// kept: N/launch.rs:167. `systemd-run --scope` with the memory limit, when cgroups are delegated and `FG_NO_CGROUP` unset. Requests: none. [est 32]
pub fn cgroup_wrapper(l: &Launch) -> Option<Vec<String>>;
/// kept: N/launch.rs:200. Requests: none. [est 2]
pub const WORKER_OOM_SCORE: i32 = 800;
/// kept: N/launch.rs:204. Requests: none. [est 14]
pub fn oom_score_wrapper() -> Vec<String>;
/// kept: N/launch.rs:219. Requests: none. [est 10]
fn user_runtime_dir() -> Option<std::path::PathBuf>;
/// kept: N/launch.rs:230. Requests: none. [est 11]
fn systemd(program: &str) -> std::process::Command;
/// kept: N/launch.rs:242. The node's parent cgroup slice of its process workers. Errors: Worker. Requests: none. [est 47]
pub fn node_slice(limit: u64) -> Result<Option<String>>;
/// kept: N/launch.rs:290. Requests: none. [est 26]
fn stop_dead_slices();
/// kept: N/launch.rs:317. Requests: none. [est 22]
fn cgroups_delegated() -> bool;
/// kept: N/launch.rs:340. Requests: none. [est 6]
pub(crate) fn launch_id(slot: &str) -> String;
/// kept: N/launch.rs:347. Requests: none. [est 6]
pub fn cgroup_unit(l: &Launch) -> String;
/// kept: N/launch.rs:354. The peak memory when the scope was OOM-killed. Requests: none. [est 25]
pub(crate) async fn oom_killed(l: &Launch) -> Option<u64>;
/// kept: N/launch.rs:380. Requests: none. [est 18]
pub(crate) async fn kill_scope(l: &Launch);
/// kept: N/launch.rs:399. Requests: none. [est 9]
pub(crate) fn reset_unit(l: &Launch);
/// kept: N/launch.rs:409. Requests: none. [est 7]
pub(crate) fn which(program: &str) -> Option<PathBuf>;
```

Sum: 6+10+8+24+3+18+30+43+32+2+14+10+11+47+26+22+6+6+25+18+9+7 = 377, plus ≈ 13 lines of
imports = **390** lines vs budget 350 (+11%).

---

### `next/crates/node/src/env.rs`
Budget 240 (if. §1.2), from `N/env.rs` (224 without tests). uv envs, `Python{Own, Version}`;
the env check is remembered per lock digest: `.fg-ready` is read before any Python is spawned
(UC050, risks-fieldgraph O1 "The env check reads `.fg-ready` before it spawns Python").

Change against today: `build` called `python.request_and_version()` (which spawns
`python -c` for `Python::Own`, `N/env.rs:68-82`) before it looked at `.fg-ready`
(`N/env.rs:110` vs `:116`), on every lease. The node knows its own Python's version from
`overlay_paths` at start (`NodeHost.python`), so `Python::Own` now carries it.

```rust
/// kept: N/env.rs:13. `FG_CACHE_ROOT` or the user cache dir. Requests: none. [est 7]
pub fn cache_root() -> PathBuf;
/// kept: N/env.rs:20-27. Requests: none. [est 8]
#[derive(Clone, Debug, PartialEq, Eq)] pub struct Env { pub python: PathBuf, pub dir: Option<PathBuf>, pub rootfs: Option<PathBuf> }
/// kept: N/env.rs:30. Requests: none. [est 2]
pub(crate) const WORKER_PACKAGES: [&str; 3] = ["pyarrow>=15", "pandas>=2", "cloudpickle>=3"];
/// changed from N/env.rs:35-39: `Own` carries the version the node read once at start, so no env check spawns Python. Requests: none. [est 6]
#[derive(Clone, Debug, PartialEq, Eq)] pub enum Python { Own { path: PathBuf, version: String }, Version(String) }
impl Python {
    /// changed from N/env.rs:43: no subprocess; `Own` returns its stored version. Requests: none. [est 6]
    fn request_and_version(&self) -> (std::ffi::OsString, String);
    /// kept: N/env.rs:50. Requests: none. [est 3]
    fn managed(&self) -> bool;
}
/// kept: N/env.rs:57. Requests: none. [est 10]
fn has_private_sources(lock: &str) -> bool;
/// kept: N/env.rs:68. Runs `python -c` once; callers: `NodeHost::run` (via `overlay_paths`) and `bare`. Errors: Worker. Requests: none. [est 15]
pub fn python_version(python: &Path) -> Result<String>;
/// kept: N/env.rs:84. The env dir and uv cache, keyed by the lock's digest and the Python version. Requests: none. [est 12]
pub fn env_paths(root: &Path, project: &str, lock: &str, py_version: &str) -> (PathBuf, PathBuf);
/// changed from N/env.rs:96-154: reads `uv.lock`, derives the dir by digest, returns at once when `<dir>/.fg-ready` exists (no lock, no subprocess); else takes the `FileLock`, re-checks, runs `uv sync --frozen`, writes `.fg-ready`. Errors: Definition (no uv.lock / pyproject.toml), Worker (uv failed). Requests: none (uv's own package downloads on a first build). [est 60]
pub fn build(root: &Path, project: &str, project_dir: &Path, python: &Python) -> Result<Env>;
/// kept: N/env.rs:157-207, plus the same `.fg-ready` early return. Errors: Worker. Requests: none. [est 50]
pub fn bare(root: &Path, version: &str) -> Result<Env>;
/// kept: N/env.rs:211. Requests: none. [est 2]
pub(crate) struct FileLock(std::fs::File);
impl FileLock {
    /// kept: N/env.rs:214. Errors: Io. Requests: none. [est 10]
    pub(crate) fn acquire(path: &Path) -> Result<FileLock>;
}
```

Sum: 7+8+2+6+6+3+10+15+12+60+50+2+10 = 191, plus ≈ 12 lines of imports = **203** lines vs
budget 240 (−15%).

---

### `next/crates/node/src/docker.rs`
Budget 150 (if. §1.2), from `N/docker.rs` (198 with tests, 77 without). Docker Engine API.
All kept.

```rust
/// kept: N/docker.rs:9. `FG_DOCKER_SOCKET` or `/var/run/docker.sock`. Requests: none. [est 4]
pub fn socket() -> String;
/// kept: N/docker.rs:14. Requests: none. [est 4]
pub fn container_name(id: &str) -> String;
/// kept: N/docker.rs:19. Create and start a container. Errors: Worker. Requests: Docker API (local socket) create + start. [est 3]
pub async fn run(create: &Value) -> Result<String>;
/// kept: N/docker.rs:23. Requests: as `run`. [est 33]
async fn run_at(sock: &str, create: &Value) -> Result<String>;
/// kept: N/docker.rs:57. Requests: Docker API kill + remove. [est 3]
pub async fn kill(name: &str) -> Result<()>;
/// kept: N/docker.rs:61. Requests: as `kill`. [est 16]
async fn kill_at(sock: &str, name: &str) -> Result<()>;
```

Sum: 4+4+3+33+3+16 = 63, plus ≈ 8 lines of imports = **71** lines vs budget 150 (−53%).

FLAG: −53%. The budget is today's whole file (198) including its `#[cfg(test)]` module
(`N/docker.rs:78-198`), which §1.2 says is not counted. Suggested budget 77.

---

### `next/crates/node/src/kube.rs`
Budget 120 (if. §1.2), from `N/kube.rs` (142 with tests, 93 without). k3s pods. All kept.

```rust
/// kept: N/kube.rs:10. Requests: none. [est 1]
const SA: &str = "/var/run/secrets/kubernetes.io/serviceaccount";
/// kept: N/kube.rs:12. `FG_KUBE_API` or the in-cluster address. Errors: Worker. Requests: none. [est 11]
fn api() -> Result<String>;
/// kept: N/kube.rs:24. Requests: none. [est 4]
pub fn pod_name(id: &str) -> String;
/// kept: N/kube.rs:29. Errors: Worker. Requests: 1 Kubernetes API DELETE. [est 20]
pub async fn delete_pod(ns: &str, name: &str) -> Result<()>;
/// kept: N/kube.rs:50. Requests: none. [est 4]
type Auth = (Vec<(&'static str, String)>, Option<std::sync::Arc<rustls::ClientConfig>>);
/// kept: N/kube.rs:56. The service account's token and CA. Errors: Io. Requests: none. [est 12]
fn auth(base: &str) -> Result<Auth>;
/// kept: N/kube.rs:69. Requests: 1 Kubernetes API POST. [est 3]
pub async fn create_pod(pod: &Value) -> Result<()>;
/// kept: N/kube.rs:73. Requests: 1 POST. [est 20]
async fn create_pod_at(base: &str, pod: &Value) -> Result<()>;
```

Sum: 1+11+4+20+4+12+3+20 = 75, plus ≈ 8 lines of imports = **83** lines vs budget 120 (−31%).

FLAG: −31%. As docker.rs: the budget counts the test module (`N/kube.rs:94-142`). Suggested
budget 93.

---

### `next/crates/node/src/image.rs`
Budget 350 (if. §1.2), from `N/image.rs` (399 without tests). `docker://` images in
`process` mode (pulled, unpacked, run with chroot). All kept.

```rust
/// kept: N/image.rs:18. Accept header for manifests and indexes. Requests: none. [est 5]
const INDEX_TYPES: &str;
/// kept: N/image.rs:24-29. Requests: none. [est 6]
#[derive(Debug, PartialEq, Eq)] pub struct ImageRef { pub registry: String, pub repository: String, pub digest: String }
impl ImageRef {
    /// kept: N/image.rs:34. `docker://registry/repo@sha256:…` only (pinned). Errors: Definition. Requests: none. [est 25]
    pub fn parse(image: &str) -> Result<ImageRef>;
}
/// kept: N/image.rs:60. Requests: none. [est 5]
fn sha256_hex(bytes: &[u8]) -> String;
/// kept: N/image.rs:66-70. Requests: none. [est 5]
struct Registry { http: reqwest::Client, image: ImageRef, token: Option<String> }
impl Registry {
    /// kept: N/image.rs:73. Anonymous token when the registry asks. Errors: Worker. Requests: 1-2 registry GETs. [est 46]
    async fn connect(image: ImageRef) -> Result<Registry>;
    /// kept: N/image.rs:120. Requests: none. [est 12]
    fn get(&self, path: &str) -> reqwest::RequestBuilder;
    /// kept: N/image.rs:133. Errors: Worker, digest mismatch. Requests: 1 registry GET. [est 20]
    async fn manifest(&self, digest: &str) -> Result<Value>;
    /// kept: N/image.rs:154. Errors: Worker, digest mismatch. Requests: 1 registry GET (streamed). [est 23]
    async fn blob(&self, digest: &str, dest: &Path) -> Result<()>;
}
/// kept: N/image.rs:178. Errors: Worker. Requests: none. [est 11]
fn check_digest(want: &str, got: &str) -> Result<()>;
/// kept: N/image.rs:190. One layer tar(.gz) with whiteouts. Errors: Worker. Requests: none. [est 57]
fn apply_layer(layer: &Path, media: &str, root: &Path) -> Result<()>;
/// kept: N/image.rs:248. Requests: none. [est 9]
fn remove(path: &Path) -> Result<()>;
/// kept: N/image.rs:258. Pulls and unpacks once per digest under `cache_root/images`; returns the root and the config. Errors: Worker. Requests: registry GETs on first use only. [est 48]
pub async fn unpack(cache_root: &Path, image: &str) -> Result<(PathBuf, Value)>;
/// kept: N/image.rs:307. Errors: Definition (no python in the image). Requests: none. [est 17]
pub fn python_in(root: &Path, config: &Value) -> Result<String>;
/// kept: N/image.rs:325. Requests: none. [est 35]
pub fn chroot_argv(root: &Path, binds: &[PathBuf], argv: &[String]) -> Vec<String>;
/// kept: N/image.rs:361. The worker's packages for the image's Python. Errors: Worker. Requests: none (uv downloads once). [est 38]
pub fn worker_env(root: &Path, python: &str, uv: &Path, uv_cache: &Path) -> Result<String>;
```

Sum: 5+6+25+5+5+46+12+20+23+11+57+9+48+17+35+38 = 362, plus ≈ 17 lines of imports =
**379** lines vs budget 350 (+8%).

---

### `next/crates/node/src/check.rs`
Budget 120 (if. §1.2), from `N/check.rs` (67 without tests). `fg node --check`: what the
machine lacks (exit 1, `FG/lib.rs:892-897`), plus the socket and link values of if. §2.1
"Sockets" as warnings in a separate function (they never fail the check: invariant FRI 45,
"warns, never refuses").

```rust
/// kept: N/check.rs:7. Requests: none. [est 1]
const OPEN_FILES: u64 = 65536;
/// kept: N/check.rs:12. What this machine lacks, one line each with the fix (C compiler, Python headers, open-file limit, nvrtc with GPUs); unchanged so `fg node --check` still exits 1 only for these. Requests: none. [est 33]
pub fn missing(python: &Path, gpus: usize) -> Vec<String>;
/// new: informational lines for `fg node --check` (printed as `note:`, never failing it, spec 3.14): `tcp_wmem`, `wmem_max`, `rmem_max`, `tcp_slow_start_after_idle`, the soft and hard `RLIMIT_NOFILE` (raised to hard at start), the link speed of the default-route interface (spec 3.13), and the bulk stripe count k they imply (spec 3.10). Requests: none. [est 32]
pub fn network() -> Vec<String>;
/// new: the MSS of a connection to the coordinator (`TCP_INFO.tcpi_snd_mss`), when `FG_CLUSTER`/`--connect` is given (spec 3.9 "`fg node --check` prints the MSS of its coordinator connection"). Errors: dial errors as a note line. Requests: 1 TCP connect node↔coordinator. [est 14]
pub async fn coordinator_mss(addr: &fg_protocol::transport::Address) -> Option<u32>;
/// new: one `/proc/sys/net/...` value. Requests: none. [est 4]
fn sysctl(path: &str) -> Option<String>;
/// new: the interface of the default route (`/proc/net/route`), for `fg_protocol::pipe::PipeBudget::link_speed(iface)` (SB §2.6). Requests: none. [est 8]
fn default_iface() -> Option<String>;
/// kept: N/check.rs:45. Requests: none. [est 4]
fn on_path(cmd: &str) -> bool;
/// kept: N/check.rs:50. Requests: none. [est 6]
fn python_says(python: &Path, code: &str) -> Option<String>;
/// kept: N/check.rs:58, now (soft, hard). Requests: none. [est 10]
fn open_files() -> Option<(u64, u64)>;
```

Sum: 1+33+32+14+4+8+4+6+10 = 112, plus ≈ 5 lines of imports = **117** lines vs budget 120 (−3%).

---

### `next/crates/node/src/bundle.rs`
Budget 148 (if. §1.2), reused (`N/bundle.rs`, if. §7.1). Unpack code bundles once per hash.

```rust
/// kept: N/bundle.rs:13. Requests: none. [est 2]
pub const UNPACKED: &str = ".fg-unpacked";
/// kept: N/bundle.rs:15. Unpacks a tar of regular files and directories into `dest` once (marker `UNPACKED`); refuses entries that escape `dest`. Errors: Definition (bad tar, escaping path), Io. Requests: none. [est 62]
pub fn unpack(archive: &Path, dest: &Path) -> Result<()>;
/// kept: N/bundle.rs:77. Requests: none. [est 5]
fn field(b: &[u8]) -> String;
/// kept: N/bundle.rs:82. Errors: Definition "bad tar size". Requests: none. [est 9]
fn octal(b: &[u8]) -> Result<u64>;
/// kept: N/bundle.rs:91. Errors: Definition. Requests: none. [est 17]
fn safe_relative(p: &str) -> Result<PathBuf>;
```

Sum: 2+62+5+9+17 = 95, plus 13 lines of module doc and imports (`N/bundle.rs:1-12`) =
**108** lines (today's file before `#[cfg(test)]` at `N/bundle.rs:108`) vs budget 148 (−27%).

FLAG: −27%. Copied unchanged; the budget is the whole file with its test module
(`N/bundle.rs:108-148`). Suggested budget 107.

---

### `next/crates/node/src/batching.rs`
Budget 400 (if. §1.2), from `N/batching.rs` (362 without tests). `fg.Batch` queues per op,
arguments and schema; cost packing; OOM split; in-flight cap `count × concurrency`; the next
batch prepared (decoded, blobs fetched) but not sent; ENOSPC text naming the disk budget;
dispatch sizing for rebalanced stage sets. Nothing queued is withdrawn (spec 6.31).

Costs: as today, the stage asks `WorkerPool::call_costs` for an op with `fg.Batch(cost=<function>)`
and passes the costs to `submit(input, costs)`; without `cost=` each row costs 1.0 (spec 3.31
`BatchMode::Costs` kept). Splits: a failed or OOM `fg.Batch` batch is split only here
(`Queue::finish`, kept `N/batching.rs:281`); the stage has no bisect (spec 7.3).

```rust
/// kept: N/batching.rs:25. Requests: none. [est 2]
const WINDOW_BATCHES: usize = 4;
/// kept: N/batching.rs:29. Requests: none. [est 2]
const GROW_AFTER: usize = 8;
/// kept: N/batching.rs:31-38, + `prepare`. `inflight` = worker processes × `concurrency` (if. §7.1: `count × concurrency`, the 2× of LT029 withdrawn). Requests: none. [est 9]
#[derive(Clone)] pub struct Policy { pub max_items: usize, pub max_cost: Option<f64>, pub max_wait: Duration, pub inflight: usize, pub prepare: Option<Prepare> }
/// new: prepares a packed batch before a slot frees (decode, `fetch_blobs`), without sending it (spec 7.4 "a prepared next batch"). Requests: those of `fetch_blobs`. [est 1]
pub type Prepare = Arc<dyn Fn(&RecordBatch) -> BoxFuture<'static, Result<()>> + Send + Sync>;
/// kept: N/batching.rs:41-49. Requests: none. [est 9]
#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub enum Fit { Ran, Failed, OutOfMemory }
/// kept: N/batching.rs:52. Requests: none. [est 3]
pub trait Outcome: Send + Sync + 'static { fn fit(&self, rows: usize) -> Fit; }
/// kept: N/batching.rs:57-61. Requests: none. [est 5]
pub struct Part<O> { pub outcome: Arc<O>, pub rows: Vec<(u32, u32)> }
/// kept: N/batching.rs:63. Requests: none. [est 1]
pub type Dispatch<O> = Arc<dyn Fn(RecordBatch) -> BoxFuture<'static, Result<O>> + Send + Sync>;
/// kept: N/batching.rs:65-69 (`Submit`, the one message of the queue channel). Requests: none. [est 5]
struct Submit<O> { input: RecordBatch, costs: Vec<f64>, reply: oneshot::Sender<Result<Vec<Part<O>>>> }
/// kept: N/batching.rs:72-82. Requests: none. [est 10]
pub struct Batcher<O> { tx: mpsc::Sender<Submit<O>>, stopped: Arc<std::sync::OnceLock<Error>> /* new: the queue task's exit error, open-fixes 4f-I rule 3 (+2) */ }
impl<O: Outcome> Batcher<O> {
    /// kept: N/batching.rs:85. Requests: none. [est 5]
    pub fn spawn(policy: Policy, dispatch: Dispatch<O>) -> Batcher<O>;
    /// kept: N/batching.rs:92-115, its error text changed (`disk_full_text`). Errors: Worker ("{n} costs for {m} rows", "batching queue stopped: <its error>" from `stopped`, open-fixes 4f-I rule 3). Requests: none. [est 25]
    pub async fn submit(&self, input: RecordBatch, costs: Vec<f64>) -> Result<Vec<Part<O>>>;
}
/// kept: N/batching.rs:118-123. Requests: none. [est 6]
struct Waiting<O> { input: RecordBatch, reply: Option<oneshot::Sender<Result<Vec<Part<O>>>>>, remaining: usize, parts: Vec<Part<O>> }
/// kept: N/batching.rs:126. Requests: none. [est 1]
type Row = (u64, u32);
/// kept: N/batching.rs:128-148, + `prepared`. Requests: none. [est 22]
struct Queue<O> { policy: Policy, dispatch: Dispatch<O>, next_sub: u64, subs: HashMap<u64, Waiting<O>>, pending: Vec<(Row, f64)>, oldest: Option<Instant>, ready: VecDeque<Vec<Row>>, prepared: Option<(Vec<Row>, RecordBatch)>, resent: HashSet<Row>, limit: usize, fitted: usize, ran: bool, blind: usize }
impl<O: Outcome> Queue<O> {
    /// kept: N/batching.rs:151. Requests: none. [est 17]
    fn new(policy: Policy, dispatch: Dispatch<O>) -> Queue<O>;
    /// kept: N/batching.rs:168-207, + prepares the head of `ready` while `inflight` is full. Requests: none. [est 52]
    async fn run(self, rx: mpsc::Receiver<Submit<O>>);
    /// kept: N/batching.rs:209. Requests: none. [est 18]
    fn add(&mut self, input: RecordBatch, costs: Vec<f64>, reply: oneshot::Sender<Result<Vec<Part<O>>>>);
    /// kept: N/batching.rs:228. Sort the window by cost and cut it. Requests: none. [est 20]
    fn pack(&mut self);
    /// kept: N/batching.rs:249. Requests: none. [est 32]
    fn input_of(&self, chunk: &[Row]) -> Result<RecordBatch>;
    /// kept: N/batching.rs:281. OOM halves the limit and splits; a failure splits up to log2(max_items) + 1 times before any value. Requests: none. [est 60]
    fn finish(&mut self, chunk: Vec<Row>, outcome: Result<O>);
    /// kept: N/batching.rs:343, its error through `disk_full_text`. Requests: none. [est 18]
    fn fail(&mut self, chunk: &[Row], e: Error);
}
/// kept: N/batching.rs:357. Requests: none. [est 6]
async fn sleep_until(deadline: Option<Instant>);
/// new (UC078; today's `N/batching.rs` has no ENOSPC text, so this is new): an error whose text has "No space left on device" (ENOSPC) becomes Worker "the node's disk is full (FG_DISK_CACHE = {n}): {os text}". Requests: none. [est 12]
fn disk_full_text(e: Error) -> Error;
/// new (spec 7.5, 6.31): dispatch-batch size of a per-row op on a stage set that can be rebalanced: 1 row for a process's first batch (no rate yet), then the rows its rate computes in 1 s, at least 1, at most `batch_rows`; never cuts an `fg.Batch` model batch (only how many are handed out ahead). The rate is `JobPool.rates`, the one rows/s estimate per process. Requests: none. [est 4]
pub struct RateSizer { cap: usize }
impl RateSizer {
    /// new. Requests: none. [est 3]
    pub fn new(batch_rows: usize) -> Self;
    /// new: rows for the next batch of a process whose rate is `rate` (None before its first reply). Requests: none. [est 5]
    pub fn next_rows(&self, rate: Option<f64>) -> usize;
}
```

Sum: the `[est]` tags 353 plus ≈ 12 lines of module doc and imports = **365** lines vs budget
400 (−9%; 2026-11-25: `Batcher::withdraw`, `Queue::withdraw` and `Command::Withdraw` deleted, −30, spec 6.31).

---

### `next/crates/node/src/budget.rs`
Budget 183 (if. §1.2), reused to `:183` (`N/budget.rs`, if. §7.1). The node's disk budget
over envs, images, bundles (and the units `sweep_disk_every` passes it).

```rust
/// kept: N/budget.rs:15. Units used this recently are pinned (600 s). Requests: none. [est 2]
pub(crate) const RECENT: Duration = Duration::from_secs(600);
/// kept: N/budget.rs:18-23. Requests: none. [est 6]
#[derive(Debug)] pub(crate) struct Unit { pub path: PathBuf, pub used: SystemTime, pub hold: Hold }
/// kept: N/budget.rs:25-33. Requests: none. [est 9]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)] pub(crate) enum Hold { Cache, Kept, Pinned }
/// kept: N/budget.rs:36. Bytes under `path`, each inode once. Requests: none. [est 18]
fn size(path: &Path, seen: &mut HashSet<(u64, u64)>) -> u64;
/// kept: N/budget.rs:55. Requests: none. [est 2]
pub(crate) const LOW_DISK: f64 = 0.10;
/// kept: N/budget.rs:58. Evicts LRU units past `budget`. Requests: none. [est 4]
pub(crate) fn sweep(units: Vec<Unit>, budget: u64, now: SystemTime) -> Vec<PathBuf>;
/// kept: N/budget.rs:63. Frees `need` bytes, oldest first. Requests: none. [est 8]
pub(crate) fn free_up(units: Vec<Unit>, need: u64, now: SystemTime) -> Vec<PathBuf>;
/// kept: N/budget.rs:72. Bytes missing to `LOW_DISK` free. Requests: none. [est 23]
pub(crate) fn disk_shortfall(path: &Path) -> u64;
/// kept: N/budget.rs:96. Requests: none. [est 40]
fn sweep_with(units: Vec<Unit>, now: SystemTime, budget_of: impl FnOnce(u64) -> u64) -> Vec<PathBuf>;
/// kept: N/budget.rs:137. Requests: none. [est 19]
fn remove(path: &Path) -> bool;
/// kept: N/budget.rs:157. Requests: none. [est 6]
pub(crate) fn used(path: &Path) -> SystemTime;
/// kept: N/budget.rs:164. Requests: none. [est 6]
pub(crate) fn touch(path: &Path);
/// kept: N/budget.rs:171. Requests: none. [est 13]
pub(crate) fn entries(dir: &Path) -> Vec<PathBuf>;
```

Sum: the file to `N/budget.rs:183`, copied: **183** lines (items above 156 + module doc and
imports 27) vs budget 183 (0%).

---

### `next/crates/node/src/wait.rs`
Budget 115 (if. §1.2), reused (`N/wait.rs`, if. §7.1). `StartWait` (600 s deadline for a
process to start), `LongWait` (warn once after 60 s).

```rust
/// kept: N/wait.rs:9. Requests: none. [est 2]
pub(crate) const LONG: Duration = Duration::from_secs(60);
/// kept: N/wait.rs:13. Requests: none. [est 3]
pub(crate) const START: Duration = Duration::from_secs(600);
/// kept: N/wait.rs:17-19. Requests: none. [est 3]
pub(crate) struct StartWait { since: Instant }
impl StartWait {
    /// kept: N/wait.rs:22. Requests: none. [est 5]
    pub fn start() -> StartWait;
    /// kept: N/wait.rs:30. Errors: Worker "no worker process started in {s} s: {why}" after `START` with none connected. Requests: none. [est 3]
    pub fn round(&mut self, connected: bool, why: impl FnOnce() -> String) -> Result<()>;
    /// kept: N/wait.rs:34. Requests: none. [est 20]
    fn round_at(&mut self, now: Instant, connected: bool, why: impl FnOnce() -> String) -> Result<()>;
}
/// kept: N/wait.rs:56-59. Requests: none. [est 4]
pub(crate) struct LongWait { since: Instant, warned: bool }
impl LongWait {
    /// kept: N/wait.rs:62. Requests: none. [est 6]
    pub fn start() -> LongWait;
    /// kept: N/wait.rs:70. Requests: none. [est 3]
    pub fn round(&mut self, what: impl FnOnce() -> String);
    /// kept: N/wait.rs:74. Requests: none. [est 11]
    fn round_at(&mut self, now: Instant, what: impl FnOnce() -> String) -> bool;
}
```

Sum: 2+3+3+5+3+20+4+6+3+11 = 60, plus module doc, imports and blank lines to
`N/wait.rs:84` = **84** lines vs budget 115 (−27%).

FLAG: −27%. Copied unchanged; the budget is the whole file including the test module
(`N/wait.rs:85-115`). Suggested budget 84.

---

### `next/crates/node/src/http.rs`
Budget 119 (if. §1.2), reused (`N/http.rs`, if. §7.1, no test module). HTTP/1.1 over a Unix
socket or TCP/TLS for the Docker Engine and Kubernetes APIs, one request per connection.

```rust
/// kept: N/http.rs:9-12. Requests: none. [est 4]
pub struct Response { pub status: u16, pub body: String }
/// kept: N/http.rs:14. Writes the request, reads the response (chunked bodies joined). Errors: Worker. Requests: 1 HTTP request on `s`. [est 43]
async fn exchange<S: AsyncRead + AsyncWrite + Unpin>(s: S, method: &str, host: &str, path: &str, headers: &[(&str, String)], body: Option<&serde_json::Value>) -> Result<Response>;
/// kept: N/http.rs:58. Requests: none. [est 16]
fn dechunk(s: &str) -> String;
/// kept: N/http.rs:75. Errors: Worker "connecting to {socket}". Requests: 1 HTTP request (Docker socket). [est 12]
pub async fn unix(socket: &str, method: &str, path: &str, body: Option<&serde_json::Value>) -> Result<Response>;
/// kept: N/http.rs:88. `http://` or `https://` base with optional TLS config. Errors: Worker "bad API URL". Requests: 1 HTTP request (Kubernetes API). [est 32]
pub async fn tcp(base: &str, method: &str, path: &str, headers: &[(&str, String)], body: Option<&serde_json::Value>, tls: Option<Arc<rustls::ClientConfig>>) -> Result<Response>;
```

Sum: 4+43+16+12+32 = 107, plus 12 lines of module doc and imports = **119** lines vs budget
119 (0%).

---

# Part C: `next/crates/node/src/execution/` core files

Types follow `plan/spec.md` §7 (wins), §3 (`Pipe`, links, 3.31 control types, 3.32
`ControlPlane`), §5.8-5.10, 5.19-5.20, then `plan/signatures-base.md` (fg-core, fg-protocol,
fg-graph types: `Msg{batch, kind, fragment}`, `RowKind`, `EdgeId`, `FragmentRef`,
`ProducerRange`, `Ids`, `Peer`, `PipeSend`, `Pipe`, `LiveLog::push(&Msg)`, `fragment_class`,
`partition_of`, `Budget`/`Holder`) and `plan/signatures-store.md` (`pos_values`,
`write_fragment`, `merged_with_old`, `existing_rows`, `FRAGMENT_ROWS`, `batch_blobs`,
`cell_keys`, `OpCache`/`Probe`, `BlockCache::reserve`/`Reserved`). Today's code:
`crates/node/src/execution/` (`E/`). Paths: `E/` = `crates/node/src/execution/`, `N/` =
`crates/node/src/`, `S/` = `crates/store/src/`, `P/` = `crates/protocol/src/`, `G/` =
`crates/graph/src/`.

Position words follow spec 3.35: a `u64` position is the first element p of `_pos`; a
`Vec<i64>` position is a whole `_pos`. `PosRange { lo: Vec<i64>, hi: Vec<i64>, call }` (deletes,
spec 5.20) and `ProducerRange { table, producer, lo: u64, hi: u64 }` (completed ranges) are two
types.

### `next/crates/node/src/execution/mod.rs`
Budget 20 (interfaces §1.2), from `N/execution.rs` (today's module root, 28 lines). Module tree
and re-exports for `host.rs`, `peers.rs`, `pool.rs` and the variant files.

```rust
/// new: the module tree; re-exports what host.rs (NodeRuntime, Dial, PublishLink, Actors), peers.rs (Inbox via NodeRuntime::pushed, EdgePush), pool.rs (WorkerPool and request types) and the variant files (stage, publish, cells) use. Rule: §1.2 row. Requests: none. [est 20]
mod actor; mod cells; mod edge; mod expand; mod follow; mod loops; mod of; mod publish;
mod reorder; mod resume; mod row; mod runtime; mod stage; mod stream; mod util; mod view;
mod worker; mod writers;
pub use cells::CellWriters;
pub use edge::{EdgeId, EdgeKind, EdgePush, Inbox, Kind, Msg, MsgExt, PeerSlot, PushBatch, Receiver, Sender, edge, remote_edge, route, writer};
pub use publish::{NodePublisher, PartBody, PublishLink, PublishReq, PublishTo, Trigger};
pub use reorder::ReorderBuffer;
pub use runtime::{Ctx, Dial, LeaseEnd, NodeRuntime, Routes};
pub use actor::{ActorMsg, Actors, Outcome, Reply, UNANSWERED, reply_from_wire};   // part D owns them; peers.rs, host.rs and apps/py name them here
pub use fg_protocol::ipc_bytes;      // signatures-base.md; apps/py actor.rs calls `fg_node::execution::ipc_bytes` (one encoder, no copy)
pub use stage::{Outlet, Outlets, Output, Produced, Reads, StageEnd, StageSpec, Unit, UnitKind, Variant, Waits, run_stage};
pub use worker::{LogLine, RowError, RowsRequest, RowsResponse, StreamCall, StreamChunk,
                 StreamFeed, StreamRequest, StreamStart, WorkerPool, YieldChunk, root_skip};
```

Sum: 22 lines vs budget 20 (+10%).

### `next/crates/node/src/execution/runtime.rs`
Budget 415 (interfaces §1.2), from `E/runtime.rs` (1,560). `NodeRuntime` runs one lease's
stages; `Ctx`; wiring of stages, in-node edges, remote edges and inboxes; input reads of the
leased fragments; the notice follower; cumulative progress counts (sent by `CoordLink`).

```rust
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, OnceLock, RwLock, atomic::AtomicU64};
use arrow::array::RecordBatch;
use fg_core::{Budget, Config, Error, Key, Result, StoredKey};
use fg_graph::{GraphIndex, streaming::LiveLog};
use fg_protocol::{Body, ControlPlane, EdgeId, FragmentRef, GraphSpec, JobPlan, LeaseRoute, LeaseSpec, Notice,
                  NodeKind, Peer, Peers, Progress, Shape, ShrunkUnits, WireError};
use fg_store::{cache::OpCache, sql::SqlEngine, tables::Tables};
use lance::Dataset;
use tokio::sync::{broadcast, watch};
use tokio::task::JoinSet;
use crate::execution::{cells::CellWriters, edge::*, publish::NodePublisher, stage::*, worker::WorkerPool};

/// One machine's stage runtime: runs the stages of each lease it gets and holds no job state between leases. Graphs are not cached here: `NodeHost::graph_for` holds them and passes the lease's graph to `run` (spec §7 types; `JobPlan` has no `graph` field, SB `JobPlan`). Errors: none (struct). Rule: spec §7 types `NodeRuntime`; ≤ 1 running lease per job (spec 6.26, 3.8). Requests: none. [est 10]
pub struct NodeRuntime {
    tables: Arc<Tables>,
    sql: Arc<SqlEngine>,
    pool: Arc<dyn WorkerPool>,
    budget: Budget,
    config: Config,
    /// The dialer of other nodes' data ports (host.rs `NodeHost` implements it with peers.rs `peer`).
    dial: Arc<dyn Dial>,
    /// This node's id, set by `join` after `hello` (`Publish.node`).
    node: OnceLock<String>,
    /// The running lease of each job on this node, keyed by job.
    runs: Mutex<HashMap<String, Arc<LeaseRun>>>,
    /// The node's actor instances, shared by every lease (`actor::Actors`); `Ctx.actors` clones it.
    actors: Arc<crate::execution::actor::Actors>,
}

/// new: how a runtime reaches another node's data port for edges (spec §7 types `dial: Arc<dyn Dial>`); host.rs implements it over the node's peer connections (peers.rs `peer`). Errors: `Error::Network` when the address cannot be dialled. Rule: spec links table `EdgePush` (bulk connections of the pair, shared `PipeBudget`). Requests: the dial (host.rs's). [est 4]
pub trait Dial: Send + Sync {
    fn dial<'a>(&'a self, node: &'a str, addr: &'a str) -> BoxFuture<'a, Result<Arc<Peer>>>;
}

/// new: the job's route table, shared by every edge of a lease and replaced whole by `repoint` (spec 7.8). Requests: none. [est 1]
pub type Routes = Arc<RwLock<Arc<Vec<LeaseRoute>>>>;

/// new: one lease running on this node: its context, its route table, the inboxes of its remote input edges, the peer slot per other node, and the stop signal. Errors: none. Rule: spec 3.8 (the one list of lease ends), 7.8. Requests: none. [est 12]
struct LeaseRun {
    job: String,
    generation: u64,
    ctx: Arc<Ctx>,
    routes: Routes,
    /// Inbox per remote input edge.
    inboxes: Mutex<HashMap<EdgeId, Arc<Inbox>>>,
    /// Shared peer handle per other node of the job: `repoint` swaps it when the address changed, the edge pipes redial.
    slots: Mutex<HashMap<String /* node id */, PeerSlot>>,
    /// Set once: Moved (higher generation, coordinator restart, `JobDone`, `Fenced`), Cancelled (`Cancel`).
    stop: watch::Sender<Option<LeaseEnd>>,
    /// Resolves when `run` returned (a newer generation waits for it before starting).
    done: tokio::sync::Notify,
    /// One `Pace` per (rebalanceable set, input table) of the lease (spec 7.5); `shrink` and `units_left` read them.
    paces: Mutex<HashMap<(String /* set */, String /* table */), Arc<Pace>>>,
}

/// new (spec 7.5-7.6): the pace of one table reader of a rebalanceable set. Stages ask for units; the reader hands rows on only against asks; `shrink` cuts the range under the same lock, so no row is both handed on and given. Errors: none. Requests: none. [est 6]
pub(crate) struct Pace { state: Mutex<PaceState>, asked: Notify }
/// asks per reading stage; the last handed-on `_pos`; the range it still reads; fetched-unread rows per partition (row mode) or unread fragments (fragment mode). [est 4]
struct PaceState { asks: BTreeMap<String /* stage */, u32>, last: Option<Vec<i64>> /* `_pos` path, as `SetRange.after` */, range: (u32, u32), unread: BTreeMap<u32, u64>, mode: SplitMode }
impl Pace {
    /// A stage asks for `units` more rows' worth (at start 2 × `inflight`; one per ended unit; covered or cache-hit rows give theirs back at once). Requests: none. [est 6]
    pub(crate) fn ask(&self, stage: &str, units: u32);
    /// The reader waits for the least-asked stage's ask, takes it, and records the handed-on rows (`last`, `unread`) under the lock; returns None when the row's partition is no longer in `range` (given away). Requests: none. [est 14]
    pub(crate) async fn hand_on(&self, rows: &RecordBatch) -> Option<RecordBatch>;
    /// spec 6.31 rule 2 under the lock: fragment mode the upper all-unread [m, hi] with ≤ `give` fragments; row mode the upper half [m, h] of `range` for rows after `last`. Requests: none. [est 16]
    pub(crate) fn give(&self, give: u32) -> Option<((u32, u32), Option<Vec<i64>>)>; // the `after` of `ShrunkUnits` (spec 3.31, `Vec<i64>`)
    /// unread units for `Progress.units_left` (spec 7.5). Requests: none. [est 4]
    pub(crate) fn unread(&self) -> u32;
}

/// How a lease ended (spec §7 types, 3.8). `Moved` drops unacked publishes and spill (spec 7.1). Errors: none. Requests: none. [est 3]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseEnd { Done, Cancelled, Moved }

impl NodeRuntime {
    /// new (spec §7 types): builds the runtime over the node's tables, SQL engine, worker pool, memory budget, config and peer dialer; `actors` is `Actors::new()`. Errors: none. Requests: none. [est 8]
    pub fn new(tables: Arc<Tables>, sql: Arc<SqlEngine>, pool: Arc<dyn WorkerPool>,
               budget: Budget, config: Config, dial: Arc<dyn Dial>) -> Arc<Self>;
    /// new: the runtime's actors, for `apps/py`'s test-mode `LocalRoute` (`Actors::{get, wait}`); peers.rs uses the same. Errors: none. Requests: none. [est 2]
    pub fn actors(&self) -> &Arc<crate::execution::actor::Actors>;

    /// new: sets this node's id once (host.rs `project` calls it after `join`), before the first lease. Errors: none (a second call is ignored). Rule: `Publish.node` names this id. Requests: none. [est 3]
    pub fn join(&self, node: String);

    /// new (spec 6.31 rules 2-3, 7.5-7.6; host.rs `on_shrink`): units are partitions; the set is `Shrink.set`. `Pace::give` on the set's paces cuts only unread units under the lock that hands rows on: fragment mode the upper all-unread [m, hi] (range becomes [lo, m − 1]); row mode the upper half [m, h] of the partitions it still reads, for rows after the last handed-on `_pos` p. Every row already handed on stays and runs here; nothing admitted or queued is taken back. The answer `ShrunkUnits{set, range: Some((m, h)), after}` (`after` = p in row mode, None in fragment mode), or `range: None` when nothing is unread, goes to the lease's `NodePublisher::shrunk`; nothing is sent when the lease's `lease_done` publish is already closed or no lease of that generation runs. Errors: none. Requests: the publish (½ node→coordinator). [est 22]
    pub fn shrink(&self, job: &str, generation: u64, set: &str, give: u32) -> BoxFuture<'_, ()>;

    /// new (spec 7.5, 6.31): per rebalanceable set of the lease, its unread units (`Pace::unread`), for `Progress.units_left`. Errors: none (empty when no such lease). Requests: none. [est 6]
    pub fn units_left(&self, job: &str, generation: u64) -> BTreeMap<String, u32>;

    /// new: remote edges of the lease whose pipe is past `DEAD_PEER` without an ack, for `Progress.edges_down` (UC029, spec 3.34). Errors: none. Requests: none. [est 8]
    pub fn edges_down(&self, job: &str, generation: u64) -> Vec<EdgeId>;

    /// new (spec 7.23, 7.13; pool.rs `put_made_blobs`, processes.rs `remote_worker_request`): `blobs.lance` rows (hash, pack file) of blobs a worker of this lease made, handed to the lease's publisher as a `blobs.lance` part (`Trigger::BlobPack`, a publish of its own). Errors: `Error::NotFound` (no running lease). Requests: 1 publish at once. [est 6]
    pub fn add_blobs(&self, job: &str, generation: u64, rows: RecordBatch) -> Result<()>;

    /// Runs this node's stages of one lease until they end or the lease ends by spec 3.8 (spec 7.1). A `Lease` of the same job with a higher generation ends the running one with `LeaseEnd::Moved` (`displace`). Steps: `displace` → `context` → `wire` → `finish`. `graph` is the host's `graph_for` result and `to` the lease's publish target (cluster: `PublishTo::Pipe(CoordLink::lease_pipe)`, since spec 3.8 has the publisher push on that pipe and read acks with `Pipe::next`; test mode: `PublishTo::Control`). Spec §7 gives `run(lease, body, control)`; with `JobPlan.graph` gone (SB, dedup C6) and `PublishLink` an fg-node type that `ControlPlane` cannot name, both must be passed (see the part C Needs list). Errors: the first stage error (sent as `Publish.error` with `lease_done`, then returned). Rule: spec 7.1-7.3. Requests: input reads (spec 5.45); publishes 1 per trigger on node↔coordinator; 0 catalog queries (spec 7.2). [est 30]
    pub async fn run(&self, lease: Arc<LeaseSpec>, body: Arc<Body>, graph: Arc<GraphSpec>, control: Arc<dyn ControlPlane>,
                     to: crate::execution::publish::PublishTo) -> Result<LeaseEnd>;

    /// new (spec §7 types `pushed`): an edge push from another node, already released in key order by that pair's `PipeRecv` (peers.rs calls it); `None` is the stream's end message. Returns `true` when peers.rs should send the cumulative `Ack` now (≥ 1 MiB since the last ack, or the end). Waits only while a `Bounded` edge's reader is full; `Stored` edges spill. Errors: `Error::NotFound` (no running lease of `job` at `generation`: the push is dropped and acked), out of table order (from `Inbox::deliver`). Rule: spec 7.9, 3.19. Requests: none (the `Ack` is peers.rs's ½ node↔node). [est 14]
    pub async fn pushed(&self, job: &str, generation: u64, edge: &EdgeId, from: &str, msg: Option<Msg>) -> Result<bool>;

    /// `Peers{job, routes}` (spec 3.34, 7.8): replaces the lease's route table whole; swaps the `PeerSlot` of each node whose address changed (edge pipes redial and resend their unacked batches, spec 3.20). The inboxes read the new table, so a rebalance's new producer lease is accepted from here on (spec 7.9). Errors: none (a dial failure shows up as the edge's own retry). Requests: none (redials are the pipes'). [est 10]
    pub fn repoint(&self, peers: Peers);

    /// new: ends running leases with `LeaseEnd::Moved` (stages stop; the publisher drops unacked publishes and spill; spec 7.1): every lease when `job` is None (a coordinator restart, spec 3.20), else that job's (`JobDone` on a fenced lease, spec 3.8). Not in spec §7's method list; it is the one place the 3.8 ends that come from host.rs act. Errors: none. Requests: none. [est 8]
    pub fn stop(&self, job: Option<&str>);

    /// new: before a lease starts: a running lease of the same job with a lower generation gets `stop = Moved` and is awaited; when the running one has the higher generation the new one is stale and returns `Err(Fenced)`. Errors: `Error::Fenced`. Rule: spec 3.8, 3.17 (node-control order). Requests: none. [est 12]
    async fn displace(&self, job: &str, generation: u64) -> Result<()>;

    /// new: builds the `Ctx` of one lease: `NodePublisher::new` (its pipe or `ControlPlane`, and ticker), `CellWriters::new`, the cancel watch from `control.is_cancelled`, empty op-cache, live-log and value maps. Errors: `Error::Protocol` (a `BodyIdx` past the body). Rule: spec §7 types `Ctx`. Requests: none. [est 20]
    fn context(&self, lease: Arc<LeaseSpec>, body: Arc<Body>, graph: Arc<GraphSpec>, control: Arc<dyn ControlPlane>,
               to: crate::execution::publish::PublishTo) -> Result<Arc<Ctx>>;

    /// new: `Wiring::new`, then per edge an in-node `edge(kind)` or, when the reader's stage set runs on another node, `remote_edge` (writer side) / an `Inbox` (reader side); spawns `read_input` per leased input table, `run_stage` per stage with `variant(...)` and `follow_notices`; also one `loops::Loops` per lease passed to `StreamOp::new`, `follow::Follower::run` per followed editable table, `Follower::run_appended` per system table a `follow=True` lease reads live (spec 3.38), and `loops::finish_loop` per loop of the lease, all in the same `JoinSet`; `follow_notices` also feeds notices into `resume::Covering`. Errors: from `Wiring::new` (`Error::Planning`), `Dial::dial`. Rule: spec 5.9 (who writes), 6.30 (modes), 7.8. Requests: none here. [est 55]
    async fn wire(&self, run: &Arc<LeaseRun>) -> Result<JoinSet<Result<StageEnd>>>;

    /// new: joins the stage tasks; the first error aborts the rest and is the lease's error (named by `blame`). Done or Cancelled: `trigger(Cancelled)` on cancel, then `publisher.end(true, error)`, which puts every pending part in the `lease_done` publish and waits for every ack (spec 7.1, 6.20). Moved (or a `Fenced` reply): no last publish; `publisher.drop_all()`. Errors: the stage error, after its `Publish.error` is acked. Requests: 1 last publish (½ node↔coordinator, `now` on cancel). [est 22]
    async fn finish(&self, run: &Arc<LeaseRun>, set: JoinSet<Result<StageEnd>>) -> Result<LeaseEnd>;
}

/// new: picks the variant of a stage by node kind and shape: `RowOp` (Row), `RowStream`: `StreamOp` when `plan.loop_of(node)` is set (stream read live), else `RowOp::with_stream` (stream read in full per row at a fixed version; today's split `E/stages/stream.rs:107` / `E/stages/loop_rows.rs:75`), `ExpandOp` (Expand), `StreamOp` (Stream, Reduce, Value, ExpandStream, Source), `ActorOp` (Actor), `ViewOp` (View), `OfOp` (Of), `WritersOp` (a table with writers). Errors: `Error::Planning("node <id> cannot run as a stage")` for `Graph` nodes. Rule: spec §7 types "Variants" (the one list). Requests: none. [est 18]
fn variant(ctx: &Arc<Ctx>, spec: &StageSpec) -> Result<Box<dyn Variant>>;

/// new: reads one input table of one leased stage set and sends its rows, one `Msg` per batch with `fragment: Some(Id(f))`, then `FragmentEnd{Id(f), rows}` after each fragment, to every reader edge: fragment mode reads `LeasedSet.fragments[table]` in `_pos` order; row mode reads the rows whose root `_id` partition (`fg_core::partition_of(root, P)`, P = `LeaseSpec.partitions`) is in the set's `SetRange` of this lease in `routes`, after its `after`; home mode reads everything. On a rebalanceable set every batch goes through the set's `Pace::hand_on` (spec 7.5), so a `shrink` stops it at the given partitions with nothing handed on lost or repeated (spec 6.31). `InputHead.rows` (≤ 256 KB in the body) is used with no GET. Covered fragments of a consumer still flow (as `Replayed`) only to readers that need rows (views, children readers). Errors: store errors after `Retry::STORE`'s deadline (UC030). Rule: §5.8, §9.5 (`InputHead.rows`), spec 5.45, LT028 (read-ahead through `BlockCache::read_ahead`). Requests: `Tables::open` 0 (manifest in the lease, R7-N2); 1 ranged GET per ≤ 16 MiB of pages through `Pipe<StoreRead>` (node↔store), in flight ≥ 2 × rate × rtt; 0 with `InputHead.rows`. [est 40]
async fn read_input(ctx: Arc<Ctx>, set: String, table: String, readers: Vec<(Sender, Reads)>) -> Result<()>;

/// new: listens to `control.committed()` for this lease's job and tables: advances `Ctx.versions`, evicts live-log segments (`LiveLog::committed`), raises `OutputHead.schema_version` when `schema` is set, and fires `Trigger::ReaderWaits`'s waiters. Ends with the lease. Errors: none (a lagged receiver re-reads `head` for the tables it missed). Rule: spec 3.32 (`Notice`), 3.36, 7.17-7.18. Requests: none; on lag 1 `head` per missed table (node↔coordinator). [est 18]
async fn follow_notices(ctx: Arc<Ctx>, rx: broadcast::Receiver<Notice>);

/// kept: `E/runtime.rs:509` `blame` merged with `:521` `blame_table`: the op or table a stage failure is recorded under ("" when no op caused it). Errors: none. Rule: design §3.3 (`fg.errors.op`). Requests: none. [est 10]
fn blame(index: &GraphIndex<'_>, node: &str) -> String;

/// kept: `E/runtime.rs:530` `error_type`, now building the `WireError` of `Publish.error` (`DuplicateId` and `TypeConflict` keep their kinds and ids). Errors: none. Rule: §2.2 `Publish.error`, §4.2 rule 7. Requests: none. [est 10]
fn wire_error(op: &str, e: &Error) -> WireError;

/// kept: `E/runtime.rs:1262-1274`: which stages a lease has and how they connect; now only the stages of `LeaseSpec.sets`, and each reader names the stage set that runs it (here, or another lease found by `route`). The set of a stage on another node comes from `fg_graph::stage_sets(&ctx.graph, &ctx.plan, &ctx.lease.placement)`, the function the coordinator cuts leases with (see the part C Needs list). Errors: none. Rule: spec 6.26, 7.8. Requests: none. [est 9]
struct Wiring {
    /// Stage node → its stage set id, for every stage of the job.
    set_of: BTreeMap<String, String>,
    /// (set, input table) pairs this lease reads from the store.
    inputs: BTreeSet<(String, String)>,
    /// Table → stage nodes (here or elsewhere) that produce its rows, writers in rank order.
    producers: BTreeMap<String, Vec<String>>,
    /// Table → stage nodes reading its rows through an edge, with what they read.
    consumers: BTreeMap<String, Vec<(String, Reads)>>,
    /// Column stages per table (the op stages whose output is `Output::Column`).
    columns: BTreeMap<String, Vec<String>>,
}

impl Wiring {
    /// kept: `E/runtime.rs:1291-1406` `Wiring::new`, minus split/chunk leases; `skip_unread` (`:1416`, W2) folded in: a `store=False` node whose listed readers all hit is not wired unless `refresh=` names its op (hits are known from `LeaseSpec.coverage`, no `latest_call`). Errors: `Error::Planning("<t> has an unlisted producer")`, ("column node <id> has no table"). Rule: design §3.4, §7.2. Requests: none. [est 45]
    fn new(index: &GraphIndex<'_>, plan: &JobPlan, lease: &LeaseSpec) -> Result<Wiring>;
    /// kept: `E/runtime.rs:1277-1289`: whether `node` reads `t` in table order (a stream parameter, or a row-local view whose own rows a listed node reads in order). Errors: none. Rule: design §7. Requests: none. [est 14]
    fn reads_in_order(&self, index: &GraphIndex<'_>, node: &str, t: &str) -> bool;
    /// kept: `E/runtime.rs:1408-1413` `stored`: `EdgeKind::Stored` when the reader stores its output, else `Bounded`. Errors: none. Rule: design §4 "Which ops store". Requests: none. [est 5]
    fn kind(&self, index: &GraphIndex<'_>, node: &str) -> EdgeKind;
}

/// Everything a stage of one lease shares: the public fields of spec §7 types, then the per-lease state the rules need (spec §7 does not list them: `body` resolves `BodyIdx` (3.23), `routes` (7.8), `node` (`Publish.node`), `actors`, `versions` (7.17), live logs, op caches, values, progress totals, and `graph`, since `JobPlan` has no graph). Errors: none. Requests: none. [est 29]
pub struct Ctx {
    pub job: String,
    pub generation: u64,
    pub plan: Arc<JobPlan>,
    pub lease: Arc<LeaseSpec>,
    pub tables: Arc<Tables>,
    pub sql: Arc<SqlEngine>,
    pub workers: Arc<dyn WorkerPool>,
    pub control: Arc<dyn ControlPlane>,
    pub config: Config,
    pub memory: Budget,
    pub publisher: NodePublisher,
    pub cells: CellWriters,                       // shared by the lease's stages; `&self` methods behind its own lock
    pub cancelled: watch::Receiver<bool>,
    /// The lease's control body: every `BodyIdx` of `lease` indexes it.
    pub body: Arc<Body>,
    /// The job's graph (`NodeHost::graph_for`).
    pub graph: Arc<GraphSpec>,
    /// The job's route table (`LeaseRun.routes`).
    pub routes: Routes,
    /// This node's id.
    pub node: String,
    /// The node's actors (today `ctx.actors`, `E/stages/actor.rs:372`).
    pub actors: Arc<crate::execution::actor::Actors>,
    /// The newest committed version per table this lease has a notice for; starts from `lease.inputs` versions.
    pub versions: watch::Receiver<BTreeMap<String, u64>>,
    /// Live logs of tables a loop or stream reader reads live, by table.
    pub(crate) live: Mutex<HashMap<String, Arc<LiveLog>>>,
    op_caches: Mutex<HashMap<String, Arc<OpCache>>>,
    /// Value node → result-blob hash once its call ended in this lease (Err: it failed).
    values: Mutex<HashMap<String, watch::Sender<Option<std::result::Result<Key, String>>>>>,
    /// Per op ("" = the lease total): cumulative counts of this lease (spec 3.31).
    totals: Mutex<BTreeMap<String, Progress>>,
}

impl Ctx {
    /// kept: `E/runtime.rs:300`, now from the `cancelled` watch (no poll). Errors: `Error::Cancelled`. Rule: §7.2 row "200 ms cancel poll" deleted. Requests: none. [est 5]
    pub fn check_cancelled(&self) -> Result<()>;
    /// kept: `E/runtime.rs:310`: resolves once the job is cancelled, from the watch. Errors: none. Rule: as above. Requests: none. [est 5]
    pub async fn cancelled(&self);
    /// kept: `E/runtime.rs:317`: the recipe version this job pinned for a column. Errors: none. Rule: design §3.7. Requests: none. [est 3]
    pub fn recipe(&self, table: &str, column: &str) -> Option<&str>;
    /// kept: `E/runtime.rs:321`: whether `refresh=` names `op`. Errors: none. Rule: UA068. Requests: none. [est 3]
    pub fn refresh(&self, op: &str) -> bool;
    /// new: opens `table` at its leased version from `lease.inputs[table]` and `body` (`Tables::open`, `know_size` first). Errors: `Error::NotFound("<t> is not an input of this lease")`. Rule: R7-N1, R7-N2. Requests: 0 (manifest and index section in the lease). [est 10]
    pub async fn open_input(&self, table: &str) -> Result<Dataset>;
    /// new (replaces `E/runtime.rs:174` `op_cache`): the op's cache opened from `lease.caches[op]` and `body`, once per lease. Errors: `Error::NotFound` (no `CacheHead` for op). Rule: `OpCache::open(&Arc<Store>, name, head, body) -> Result` (signatures-store.md); `IndexPages` come beside the lease (spec 5.30). Requests: none. [est 10]
    pub fn op_cache(&self, op: &str) -> Result<Arc<OpCache>>;
    /// new (replaces `E/runtime.rs:334-387`): a Value node's value (one row, column `value`): from `lease.values[node]` (result-blob hash), else waits for the call of this lease (`value_ready`), then reads the blob. Errors: `Error::Planning("the call producing the Value of <node> failed")`, ("the Value of op <op> has never been computed: list the call that produces it"). Rule: §2.2 `LeaseSpec.values` (risks-fieldgraph R7b); `latest_call` deleted (§3.3). Requests: 0-1 blob read (node↔store or node↔node `BlobFetch`), none when the blob is in the disk cache. [est 18]
    pub async fn value(&self, node: &str) -> Result<(Key, RecordBatch)>;
    /// new (replaces `E/runtime.rs:326` `call_finished`): records the end of a call node of this lease (its result-blob hash, or its error text). Errors: none. Rule: as `value`. Requests: none. [est 6]
    pub fn value_ready(&self, node: &str, blob: std::result::Result<Key, String>);
    /// new: the live log of `table` in this lease, created on first use with `LiveLog::new(table, &memory)`. Errors: none. Rule: §2.4 `LiveLog`. Requests: none. [est 6]
    pub fn live_log(&self, table: &str) -> Arc<LiveLog>;
    /// new: adds `delta` to the cumulative totals of `op` and of "" (the lease total), and hands both to `control.progress(job, generation, op, total)`, which keeps the latest; `CoordLink` sends them once a second, so the runtime has no progress timer (spec 3.31-3.32). Errors: none. Requests: none. [est 7]
    pub fn count(&self, op: &str, delta: Progress);
}
```

Sum: the `[est]` tags 578 + imports 12 = **590** lines vs budget 415 (+42%; 2026-11-25: `Pace` +51 and `shrink` −8, spec 7.5-7.6; it replaces the 55 withdrawal lines deleted from pool.rs and batching.rs).

Why over: remote edges, inboxes, notice following, `shrink` and `stop` are new here (≈ 110
lines: `pushed`, `repoint`, `stop`, `LeaseRun`, `follow_notices`, `shrink`), and the budget's
source `E/runtime.rs` had none of them.

### `next/crates/node/src/execution/edge.rs`
Budget 435 (interfaces §1.2), from `E/edge.rs` (551; 411 before its tests) and `E/split.rs`
(441, the `Inbox`, §7.2 row "E/split.rs"). In-node edges with spill (kept), `Msg` over
`RowKind`, `route`, remote edges (`Pipe<EdgePush>`), the `Inbox` rules over the ordered pipe,
and the by-`_pos` merge for ordered readers.

```rust
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs::File;
use std::sync::{Arc, Mutex, RwLock};
use arrow::array::RecordBatch;
use fg_core::{Budget, Error, FLOOR_BATCHES, Holder, Result, STORED_WINDOW};
use fg_protocol::{FragmentRef, Peer, PipeOpts, PipeSend, Retry, Window, pipe::Pipe};
use futures::future::BoxFuture;
use tokio::sync::Notify;

/// The edge identity, the message kinds and `Msg{batch, kind, fragment}` come from fg-protocol (spec §7 types: fg-graph `LiveLog::push(&Msg)` names it); `fragment` is the fragment a row batch belongs to, the `Push.fragment` header on a remote edge. Errors: none. Requests: none. [est 1]
pub use fg_protocol::{EdgeId, Msg, RowKind as Kind};

/// new: constructors of edge messages (inherent methods cannot be added to the fg-protocol type; with the trait in scope they are still called `Msg::rows(..)`): a row batch in table order, a marker (`Settled`, `ParentEnded`, `FragmentEnd`, empty batch), cells (`Cells`), blobs (`Blobs`: hash FixedSizeBinary(32), bytes LargeBinary). Errors: none. Rule: §3.2 `Push`, §4.2 "Who writes". Requests: none. [est 3]
pub trait MsgExt {
    fn rows(batch: RecordBatch, fresh: bool, fragment: Option<FragmentRef>) -> Msg;
    fn deleted_rows(batch: RecordBatch) -> Msg;
    fn deleted(ids: Vec<String>) -> Msg;
    fn marker(kind: Kind, fragment: Option<FragmentRef>) -> Msg;
    fn cells(fragment: FragmentRef, batch: RecordBatch) -> Msg;
    fn is_rows(&self) -> bool;
}

impl MsgExt for Msg {
    /// kept: `E/edge.rs:76`: rows, `Fresh` or `Replayed`, of `fragment`. Errors: none. Rule: as Msg. Requests: none. [est 5]
    fn rows(batch: RecordBatch, fresh: bool, fragment: Option<FragmentRef>) -> Msg;
    /// kept: `E/edge.rs:83`: rows gone from a live input, as full rows. Errors: none. Rule: follow and views (spec 7.18). Requests: none. [est 3]
    fn deleted_rows(batch: RecordBatch) -> Msg;
    /// kept: `E/edge.rs:91`: rows gone from a live input, as an `_id` batch. Errors: none. Rule: as above. Requests: none. [est 8]
    fn deleted(ids: Vec<String>) -> Msg;
    /// new: a marker with an empty batch (`Settled`, `ParentEnded`, `FragmentEnd`). Errors: none. Rule: §2.2 `RowKind`. Requests: none. [est 5]
    fn marker(kind: Kind, fragment: Option<FragmentRef>) -> Msg;
    /// new: cells of `fragment` for its writer on another node (row mode, combined writer): op columns, `__fg_key_<c>`, `__fg_recipe_<c>`, `_pos`. Errors: none. Rule: §4.2 "Who writes", rule 3. Requests: none. [est 4]
    fn cells(fragment: FragmentRef, batch: RecordBatch) -> Msg;
    /// new: whether the message carries table rows (`Fresh`, `Replayed`, `Deleted`), the only kinds `recv_batch` joins and reorder buffers hold. Errors: none. Rule: §2.2 `RowKind`. Requests: none. [est 4]
    fn is_rows(&self) -> bool;
}

/// kept: `E/edge.rs:105`. Errors: none. Rule: design §7 (stored edges never block, `store=False` edges block). Requests: none. [est 3]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EdgeKind { Stored, Bounded }

/// kept: `E/edge.rs:111`: where a queued batch is. Errors: none. Rule: as above. Requests: none. [est 5]
enum Place { Memory(Msg), Disk { at: u64, len: u64 }, Loading }

/// kept: `E/edge.rs:121`. Errors: none. Rule: as above. Requests: none. [est 4]
struct Slot { place: Place, bytes: usize }

/// kept: `E/edge.rs:126`, the spill file now the shared `util::SpillFile` (spec 7.3). Errors: none. Rule: as above. Requests: none. [est 8]
struct State { queue: VecDeque<Slot>, front: u64, spill: Option<Arc<crate::execution::util::SpillFile>>, loading: usize, senders: usize }

/// kept: `E/edge.rs:137`. Errors: none. Rule: as above. Requests: none. [est 6]
struct Inner { kind: EdgeKind, holder: Holder, state: Mutex<State>, readable: Notify }

/// kept: `E/edge.rs:144`: the writing half of an in-node edge (a remote edge is one too: `remote_edge` drains it into a pipe). Errors: none. Rule: as above. Requests: none. [est 4]
pub struct Sender { inner: Arc<Inner>, ordered: bool }

/// kept: `E/edge.rs:151`. Errors: none. Rule: as above. Requests: none. [est 4]
pub struct Receiver { inner: Arc<Inner>, held: Option<Msg> }

/// kept: `E/edge.rs:157-181`: an edge drawing on the node budget: `Stored` takes up to `STORED_WINDOW` then spills to a temp file within the disk budget (spec 7.10), `Bounded` blocks past its floor. Errors: none. Rule: design §7, `FLOOR_BATCHES` 4. Requests: none. [est 25]
pub fn edge(kind: EdgeKind, budget: &Budget) -> (Sender, Receiver);

/// kept: `E/edge.rs:183-191`. Errors: none. Rule: senders counted for the end. Requests: none. [est 9]
impl Clone for Sender { fn clone(&self) -> Self; }
/// kept: `E/edge.rs:193-199`: the last sender's drop ends the edge. Errors: none. Rule: as above. Requests: none. [est 7]
impl Drop for Sender { fn drop(&mut self); }

impl Sender {
    /// kept: `E/edge.rs:227`. Errors: none. Rule: an ordered reader (streaming call) needs table order. Requests: none. [est 4]
    pub fn into_ordered(self) -> Sender;
    /// kept: `E/edge.rs:232`. Errors: none. Rule: as above. Requests: none. [est 3]
    pub fn is_ordered(&self) -> bool;
    /// kept: `E/edge.rs:236-281`: queue in memory within the floor or budget, else spill (`Stored`) or wait for room (`Bounded`). Errors: IO errors of the spill file. Rule: design §7. Requests: none. [est 46]
    pub async fn send(&self, msg: Msg) -> Result<()>;
}

impl Inner {
    /// kept: `E/edge.rs:287-344`: takes the head batch when in memory and reads back the next two spilled ones ahead. Errors: IO. Rule: as above. Requests: none. [est 58]
    fn take(self: &Arc<Self>) -> Result<std::result::Result<Msg, bool>>;
}

impl Receiver {
    /// kept: `E/edge.rs:349-361`. Errors: IO. Rule: as above. Requests: none. [est 13]
    pub async fn recv(&mut self) -> Result<Option<Msg>>;
    /// kept: `E/edge.rs:364-369`. Errors: IO. Rule: as above. Requests: none. [est 6]
    fn try_next(&mut self) -> Result<Option<Msg>>;
    /// kept (changed): `E/edge.rs:374-407`: joins the row messages queued behind the first up to `max_rows` and `COALESCE_MAX_BYTES`, only when kind freshness, schema and `fragment` are equal (cells of two fragments never merge). Errors: Arrow concat as `Error::Storage`. Rule: §3.1 "Row batches" (≤ 1,024 rows, ≤ 1 MiB). Requests: none. [est 36]
    pub async fn recv_batch(&mut self, max_rows: usize) -> Result<Option<Msg>>;
}

/// kept: `E/edge.rs:410`. Errors: none. Rule: §3.1 "Row batches". Requests: none. [est 1]
const COALESCE_MAX_BYTES: usize = 1 << 20;

/// The lease that gets rows of stage set `set` (spec 7.8): the entry of `routes` whose `SetRange` of `set` holds the partition; when two hold it (a row-mode rebalance), the one with the greatest `after` below the row's `_pos` (None counts as lowest). The partition of `Id(f)` is `fragment_class(f) mod p`; of `Job{g, n}`, `fragment_class(xxh3(g, n)) mod p`; with `row: Some((partition, pos))` (row mode) the row's root `_id` partition (`fg_core::partition_of(root, p)`) and its `_pos`. None when no entry holds it (a coordinator bug: the route table covers [0, P − 1] for every set). Errors: none. Requests: none. [est 16]
pub fn route<'a>(routes: &'a [LeaseRoute], set: &str, fragment: FragmentRef, row: Option<(u32, &[i64])>, p: u32) -> Option<&'a LeaseRoute>;

/// The writer of fragment `fragment`'s op file for stage set `set` (spec 7.8, 5.9): the entry whose `SetRange` of `set` with `after` None holds the fragment's partition; others send it their cells. Errors: none. Requests: none. [est 6]
pub fn writer<'a>(routes: &'a [LeaseRoute], set: &str, fragment: FragmentRef, p: u32) -> Option<&'a LeaseRoute>;

/// new: a peer handle shared by the edge pipes to one other node; `NodeRuntime::repoint` replaces the `Peer` when the node's address changed and the pipes' next dial uses it. Errors: none. Rule: spec 7.8, 3.20. Requests: none. [est 1]
pub type PeerSlot = Arc<RwLock<Arc<Peer>>>;

/// new (spec §7 types `remote_edge`): the writing half of an edge whose reader runs on another node: an in-node edge of `kind` (so a `Stored` producer never blocks and spills locally) whose receiver a spawned `forward` task drains into one `Pipe<EdgePush>` per (edge, generation) (spec 7.10). Errors: none at creation; a cut past `DEAD_PEER + EDGE_GRACE` fails the stage with the edge as reason (spec 3.8, UC029). Requests: none here. [est 20]
pub fn remote_edge(peer: PeerSlot, job: &str, id: EdgeId, generation: u64, kind: EdgeKind, budget: &Budget) -> Sender;

/// new: drains a remote edge's receiver into its pipe in order: the `Blobs` batch of this stream before the rows that name them, then the rows, then `PushBatch{msg: None}` once every sender is gone; waits for the pipe's drain before it returns. Errors: the pipe's error after its deadline. Rule: spec 3.19. Requests: 1 `Push` per batch (½ node↔node, bulk), cumulative `Ack`s back. [est 18]
async fn forward(mut rx: Receiver, pipe: Pipe<EdgePush>, edge: EdgeId) -> Result<()>;

/// new: one batch on an edge stream (spec links table `PushBatch{edge, msg}`); `msg: None` is the end message (`Push.end`), the form `NodeRuntime::pushed` takes (spec §7 types). Errors: none. Requests: none. [est 4]
#[derive(Clone)] pub struct PushBatch { pub edge: EdgeId, pub msg: Option<Msg> }

/// new: the `PipeSend` of node → node edge pushes, one per connection the pipe dials from the `PeerSlot`. Errors: none. Rule: spec links table. Requests: none. [est 5]
pub struct EdgePush { peer: Arc<Peer>, job: String, generation: u64 }

/// new: frames `Push{env, job, generation, edge, kind, end, fragment}` with the batch as body; the reply is the cumulative `Ack`. Window `Stored`: `Bytes{floor: STORED_WINDOW, cap: share}`, `Bounded`: `Bytes{floor: 4 batches, cap: share}`; retry `Retry::EDGE`; striped on the bulk connections. Errors: `Error::Network` (transient, retried by the pipe). Rule: spec links table, 3.8. Requests: 1 `Push` (½ node↔node) per call. [est 22]
impl PipeSend for EdgePush {
    type Req = PushBatch;
    type Resp = ();
    fn bytes(&self, req: &PushBatch) -> u64;
    fn send<'a>(&'a self, key: u64, req: &'a PushBatch) -> BoxFuture<'a, Result<()>>;
}

/// Spec 7.9 over messages that arrive in push order: a stream is accepted only when the current route table has an entry with its (node, generation) whose `sets` include the producing stage set `set` (a generation names one lease, spec 6.26), others dropped; an end marks the stream ended and later pushes of that generation are dropped (`E/split.rs:59-95`); rows strictly after the last position passed per producer, resent rows at or before it dropped (`:134-136`, `:255-266`); a row before it fails "out of table order". Acks at most once per MiB and on the end message. The child `_id` set comparison and reader restart are gone. Errors: none (struct). Requests: none. [est 12]
pub struct Inbox {
    table: String,
    /// The producing stage set.
    set: String,
    memory: Budget,
    /// The lease's route table, replaced whole by `repoint`.
    routes: Routes,
    /// One stream per (producer stage node, generation).
    streams: Mutex<HashMap<(String, u64), InStream>>,
    /// Unordered readers: every accepted stream feeds this one edge.
    out: Option<Sender>,
    /// Ordered readers: `merge` takes new streams from here.
    wake: Notify,
    /// Bytes delivered since the last `Ack` was asked for.
    unacked: Mutex<u64>,
}

/// new (from `E/split.rs:38-46` `RangeIn` and `:128-139` `Stream`): one producer stream of an inbox. Errors: none. Rule: as Inbox. Requests: none. [est 8]
struct InStream {
    /// Ordered readers: the stream's own edge, taken by `merge`.
    tx: Option<Sender>,
    rx: Option<Receiver>,
    ended: bool,
    /// The last `_pos` passed on from this producer.
    last: Option<Vec<i64>>,
}

impl Inbox {
    /// new (from `E/split.rs:49-57`): an inbox of one remote input edge of `table` from stage set `set`; returns the receiver the reading stage gets (for an ordered reader, the output of `merge`, spawned here). Errors: none. Rule: as Inbox. Requests: none. [est 14]
    pub fn new(table: &str, set: &str, routes: Routes, ordered: bool, batch_rows: usize, memory: &Budget) -> (Arc<Inbox>, Receiver);
    /// new (from `E/split.rs:59-95` `deliver`): applies the rules above to one pushed message (`None`: the end) of producer `from` under `generation`, queues it (memory or spill), and returns whether an `Ack` is due (≥ 1 MiB since the last, or the end). Errors: "<table>: rows of <from> are out of table order" (`E/split.rs:261-264`). Rule: as Inbox. Requests: none. [est 36]
    pub async fn deliver(&self, from: &str, generation: u64, msg: Option<Msg>) -> Result<bool>;
    /// new (from `E/split.rs:255-266`): drops rows at or before `last`, checks the rest are strictly increasing in `_pos`, advances `last`; markers and cells pass unchanged. Errors: out of table order. Rule: as Inbox. Requests: none. [est 22]
    fn in_order(&self, s: &mut InStream, msg: Msg) -> Result<Option<Msg>>;
}

/// kept (simplified): `E/split.rs:155-286` `merge`: an ordered reader's rows from every producer stream, merged by `_pos` (k-way over the stream heads, rows picked with `util::gather` after `util::unify`), up to `batch_rows` per batch; markers pass at once. While only one stream is open its batches pass through with no gather (one copy less per batch). Ends when every accepted stream ended. Errors: out of table order. Rule: spec 3.35, 7.9. Requests: none. [est 58]
async fn merge(inbox: Arc<Inbox>, out: Sender, batch_rows: usize) -> Result<()>;
```

Sum: the `[est]` tags 517 + imports 9 = **526** lines vs budget 435 (+21%).

Why over: today's kept edge code is ≈ 380 lines (`E/edge.rs:1-411` less the spill encoding,
now `util::SpillFile`); added are the `Inbox` (≈ 95, from `E/split.rs`), the ordered merge (58),
remote edges (≈ 70) and `route`/`writer` (22), each a rule of spec 7.8-7.10.

### `next/crates/node/src/execution/reorder.rs`
Budget 200 (interfaces §1.2), reused (`E/reorder.rs`, 225 with tests; §7.1 row). The reorder
buffer of row results in front of ordered readers. Items with today's signatures; the spill
file is the shared `util::SpillFile` (spec 7.3), so `RowKind::to_byte`/`from_byte` are not needed.

```rust
/// kept: `E/reorder.rs:18-22`: a waiting batch's place. Errors: none. Rule: design §7. Requests: none. [est 5]
enum Slot { Empty, Mem(Msg), Spilled { offset: u64, len: u64 } }

/// kept: `E/reorder.rs:24-31`. Errors: none. Rule: batches finish out of order; an ordered reader gets them in input order; past the budget they spill (the next batch stays). Requests: none. [est 7]
pub struct ReorderBuffer { next: u64, pending: BTreeMap<u64, Slot>, mem_bytes: usize, holder: Holder,
                           spill: Option<crate::execution::util::SpillFile> }

impl ReorderBuffer {
    /// kept: `E/reorder.rs:34-44`. Errors: none. Rule: as above. Requests: none. [est 11]
    pub fn new(budget: &Budget) -> ReorderBuffer;
    /// kept: `E/reorder.rs:47-50` (`#[cfg(test)]`). Errors: none. Rule: tests only. Requests: none. [est 4]
    pub fn mem_bytes(&self) -> usize;
    /// kept: `E/reorder.rs:53-56` (`#[cfg(test)]`). Errors: none. Rule: tests only. Requests: none. [est 4]
    pub fn spilled(&self) -> bool;
    /// kept: `E/reorder.rs:58-81`: hand in the result of batch `seq` (`None`: no rows). Errors: IO of the spill file. Rule: as above. Requests: none. [est 24]
    pub fn insert(&mut self, seq: u64, msg: Option<Msg>) -> Result<()>;
    /// kept: `E/reorder.rs:84-105`: the next batch in order. Errors: IO. Rule: as above. Requests: none. [est 22]
    pub fn pop(&mut self) -> Result<Option<Msg>>;
    /// kept: `E/reorder.rs:108-110`. Errors: none. Rule: non-zero at the end means a batch never arrived. Requests: none. [est 3]
    pub fn waiting(&self) -> usize;
    /// changed from `E/reorder.rs:112-135`: `SpillFile::append(m)`. Errors: IO, `Error::Storage` (IPC). Rule: as above. Requests: none. [est 8]
    fn write(&mut self, m: &Msg) -> Result<Slot>;
    /// changed from `E/reorder.rs:137-157`: `SpillFile::read(offset, len)` (the header gives `kind` and `fragment`), then `free`. Errors: `Error::Storage("reorder spill file is gone")`, IO. Rule: as above. Requests: none. [est 8]
    fn read(&mut self, offset: u64, len: u64) -> Result<Msg>;
}
```

Sum: the `[est]` tags 96 + module doc and imports 25 = **121** lines vs budget 200 (−40%): the
budget is today's file with its test module; `SpillFile` took the spill encoding.

### `next/crates/node/src/execution/util.rs`
Budget 200 (interfaces §1.2), from `E/util.rs` (324; 296 before tests). Arrow helpers shared by
stages, `seeds`, and the `_pos` helpers of spec 3.35.

```rust
/// kept: `E/util.rs:16`. Errors: none. Rule: system `_x`, internal `__fg_x` and unnamed computed `~node` columns are not user data. Requests: none. [est 3]
pub fn is_user_column(name: &str) -> bool;
/// kept: `E/util.rs:20`. Errors: none (casts to Utf8; a failing cast panics as today). Rule: helper. Requests: none. [est 12]
pub fn strings(batch: &RecordBatch, name: &str) -> Vec<Option<String>>;
/// kept (changed): `E/util.rs:33`: `_pos` of each row as `list<int64>` (`fg_store::tables::pos_values` now returns `Vec<i64>`, `plan/signatures-store.md:532`). Errors: none. Rule: spec 3.35. Requests: none. [est 9]
pub fn positions(batch: &RecordBatch) -> Vec<Vec<i64>>;
/// kept: `E/util.rs:43`. Errors: none. Rule: helper. Requests: none. [est 1]
pub type Metadata = std::collections::HashMap<String, String>;
/// kept: `E/util.rs:47`: a column following struct fields, with its field metadata. Errors: none. Rule: helper. Requests: none. [est 22]
pub fn extract(batch: &RecordBatch, column: &str, fields: &[String]) -> (ArrayRef, Metadata);
/// kept: `E/util.rs:72`: the row's user columns as one struct (computed columns left out). Errors: `Error::Storage`. Rule: design §3.5 (adding a column changes no cell key). Requests: none. [est 24]
pub fn row_struct(batch: &RecordBatch, computed: &[String]) -> Result<ArrayRef>;
/// kept: `E/util.rs:98`. Errors: `Error::Storage`. Rule: helper. Requests: none. [est 22]
pub fn set_column(batch: &RecordBatch, name: &str, array: ArrayRef, metadata: std::collections::HashMap<String, String>) -> Result<RecordBatch>;
/// kept: `E/util.rs:122`: the `SEED` column of rows `idx` (`fg_protocol::seed`). Errors: none. Rule: per-call RNG seeds from cell keys. Requests: none. [est 6]
pub fn seeds(keys: &[fg_core::Key], idx: &[u32]) -> ArrayRef;
/// kept: `E/util.rs:128`. Errors: `Error::Storage`. Rule: consecutive rows are a slice. Requests: none. [est 12]
pub fn take_rows(batch: &RecordBatch, idx: &[u32]) -> Result<RecordBatch>;
/// kept: `E/util.rs:142`. Errors: `Error::Storage`. Rule: as above. Requests: none. [est 7]
pub fn take_values(a: &ArrayRef, idx: &[u32]) -> Result<ArrayRef>;
/// kept: `E/util.rs:150`. Errors: none. Rule: as above. Requests: none. [est 7]
fn consecutive(idx: &[u32]) -> Option<usize>;
/// kept: `E/util.rs:159`: `a` at `dt` by the unification rule (`fg_store::tables::{unify, cast_unified, adopt}`). Errors: "cannot store a <t> value in a <dt> column" (`Error::Storage`; C8 refusals come from `cast_unified`). Rule: §4.2 "Types" rule 1. Requests: none. [est 18]
pub fn cast_to(a: &ArrayRef, dt: &DataType) -> Result<ArrayRef>;
/// kept: `E/util.rs:180`. Errors: none. Rule: as above. Requests: none. [est 16]
pub fn common_type(pieces: &[&ArrayRef]) -> DataType;
/// kept: `E/util.rs:197`. Errors: none. Rule: helper. Requests: none. [est 3]
pub fn str_array(v: Vec<Option<String>>) -> ArrayRef;
/// kept: `E/util.rs:202`: a string quoted for a Lance/DataFusion predicate. Errors: none. Rule: helper (`Scope::only`, scan filters). Requests: none. [est 3]
pub fn quote(s: &str) -> String;
/// kept: `E/util.rs:230`: batches with different user columns on one schema. Errors: `Error::Storage`. Rule: helper (merge, view unions). Requests: none. [est 38]
pub fn unify(batches: &[RecordBatch]) -> Result<Vec<RecordBatch>>;
/// kept: `E/util.rs:273`. Errors: `Error::Storage`. Rule: helper (merge). Requests: none. [est 10]
pub fn gather(batches: &[RecordBatch], order: &[(usize, usize)]) -> Result<RecordBatch>;
/// kept: `E/util.rs:284`. Errors: none. Rule: helper. Requests: none. [est 12]
pub fn u32s(batch: &RecordBatch, name: &str) -> Vec<Option<u32>>;
/// new: P⁺, the end of P's children range (P with its last element + 1). Errors: none. Rule: spec 5.19. Requests: none. [est 5]
pub fn pos_after(p: &[i64]) -> Vec<i64>;
/// new (spec 7.3): the one values-back-in-row-order helper (pool `merge_rows`, `RowOp`, the batcher's parts): `parts` of (row indices, values) of `n` rows become one array in row order, pieces unified with `common_type`/`cast_to`. Errors: `Error::Storage`. Requests: none. [est 18]
pub fn scatter(n: usize, parts: Vec<(Vec<u32>, ArrayRef)>) -> Result<ArrayRef>;
/// new (spec 7.3): the one spill file of edges, reorder buffers and the publish spill, under `BlockCache::dir("spill")` (spec 5.3, deleted at node start, 7.20). A record is `u32 header_len ‖ JSON header ‖ Arrow IPC` (the header holds the `Msg`'s kind and fragment, or a publish's header). Disk use counts against the disk budget; past it `append` fails `PublishBufferFull`/IO and the caller pauses or blocks. Errors: none. Requests: none. [est 6]
pub struct SpillFile { file: std::fs::File, path: tempfile::TempPath, end: u64, live: u64, reserved: fg_store::disk::Reserved }
impl SpillFile {
    /// Creates the file in `dir`. Errors: IO. Requests: none. [est 5]
    pub fn new(dir: &std::path::Path, cache: &fg_store::disk::BlockCache) -> Result<SpillFile>;
    /// Appends one record (header and batch); returns (offset, len). Errors: IO; the disk budget (`BlockCache::reserve`). Requests: none. [est 16]
    pub fn append(&mut self, header: &serde_json::Value, batch: &RecordBatch) -> Result<(u64, u64)>;
    /// Reads the record at (offset, len) back. Errors: IO, `Error::Storage` (IPC). Requests: none. [est 14]
    pub fn read(&self, offset: u64, len: u64) -> Result<(serde_json::Value, RecordBatch)>;
    /// Frees one record; the file is truncated to 0 when nothing is live. Errors: none. Requests: none. [est 8]
    pub fn free(&mut self, offset: u64, len: u64);
}
// Deleted: `delete_ids` (`E/util.rs:207-227`): nodes delete only through `PosRange` parts (spec 5.20).
```

Sum: the `[est]` tags 297 + imports 10 = **307** lines vs budget 200 (+54%).

Why over: every kept helper has a caller in this part or part D (`unify`/`gather` in `merge` and
views, `extract`/`row_struct` in `call_args`, `cast_to`/`common_type` in `cells.rs`); `scatter`
and `SpillFile` replace three copies each elsewhere (pool.rs, edge.rs, reorder.rs, publish.rs).

### `next/crates/node/src/execution/worker.rs`
Budget 130 (spec §7), from `E/worker.rs` (216). The `WorkerPool` trait and request types, kept
(spec §7 types); `code_version` deleted (the declared version is `JobPlan.declared`, read through `JobPlan::coded`, spec 7.27); `call_costs` kept. `SourceCall` and `StreamCall` are one
trait (a source's chunks have `positions: None`, dedup D2).

```rust
/// kept: `E/worker.rs:12-22`: one failed row (or call) after all its attempts. Errors: none. Rule: `fg.errors`; `out_of_memory` splits the batch (spec 7.4). Requests: none. [est 10]
#[derive(Clone, Debug)]
pub struct RowError { pub row: u32, pub attempt: u32, pub error_type: String, pub message: String,
                      pub traceback: String, pub out_of_memory: bool }

/// kept: `E/worker.rs:24-28`. Errors: none. Rule: `fg.logs` rows. Requests: none. [est 4]
#[derive(Clone, Debug)]
pub struct LogLine { pub stream: String, pub line: String }

/// kept: `E/worker.rs:32-42`: rows for a per-row call, one column per parameter; `streams` for a per-row op with stream parameters; `root_skip` writer segments. Errors: none. Rule: as today. Requests: none. [est 10]
#[derive(Clone)]
pub struct RowsRequest { pub job_id: String, pub node: String, pub op: String, pub input: RecordBatch,
                         pub streams: Option<Arc<dyn StreamFeed>>, pub root_skip: usize }

/// kept: `E/worker.rs:46-63`: 1 when the rows a per-row call reads come from a table with writers, else 0. Errors: none. Rule: as today. Requests: none. [est 18]
pub fn root_skip(graph: &fg_protocol::GraphSpec, node: &str) -> usize;

/// kept + 1 field: `E/worker.rs:67-79`: results of a 1→1 call (column `value`, one row per input row; failed rows null and listed); + `gpu_seconds` (spec 3.31 `CallRecord.gpu_seconds`: CUDA event time, else wall × NVML utilisation, else wall; 0 without `gpu=`). Errors: none. Requests: none. [est 11]
#[derive(Clone, Debug)]
pub struct RowsResponse { pub values: RecordBatch, pub errors: Vec<RowError>, pub logs: Vec<LogLine>, pub worker: String,
                          pub compute: std::time::Duration, pub in_worker: Option<std::time::Duration>,
                          pub gpu_seconds: f64 }

/// kept + 2 fields: `E/worker.rs:84-89`: yielded records (`__fg_row`, `__fg_index`, `__fg_idval`, `type`, then fields); + `worker` (the process name `name@host:pid` that ran the call, filled by `pool.rs` as it fills `RowsResponse.worker`; today a 1→N call row says "default", `E/stages/expand.rs:448`) and `gpu_seconds` (the sum of the call's `Yield.gpu_seconds`, spec 7.26; moved here from `StreamChunk`, so a stream chunk carries it as `chunk.gpu_seconds`). Both feed the `fg.calls` row (review-15 B3). Errors: none. Rule: as today. Requests: none. [est 5]
#[derive(Clone, Debug)]
pub struct YieldChunk { pub rows: RecordBatch, pub errors: Vec<RowError>, pub logs: Vec<LogLine>, pub worker: String, pub gpu_seconds: f64 }

/// kept: `E/worker.rs:93-101`: rows of a running call's stream parameters (`Read`/`Rows`). Errors: as the read. Rule: as today. Requests: node↔worker shm only. [est 6]
pub trait StreamFeed: Send + Sync {
    fn read(&self, param: &str, pass: u64, offset: u64) -> BoxFuture<'_, Result<Option<RecordBatch>>>;
}

/// kept: `E/worker.rs:104-109`: where a stream parameter continues (node side; `pool.rs` maps it to `fg_protocol::StreamStart.starts`; the two types share a name in different crates, as today). Errors: none. Rule: resume (spec 7.17). Requests: none. [est 3]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamStart { pub param: String, pub pass: u64, pub offset: u64 }

/// kept: `E/worker.rs:113-133`: a call that reads streams (N→M, N→1, value, per-row with a live stream in a loop). Errors: none. Rule: as today. Requests: none. [est 16]
pub struct StreamRequest { pub job_id: String, pub node: String, pub op: String, pub call_id: String, pub seed: u64,
                           pub row: Option<RecordBatch>, pub values: Option<RecordBatch>, pub resume: Option<RecordBatch>,
                           pub starts: Vec<StreamStart>, pub feed: Arc<dyn StreamFeed>, pub rank: u32, pub ranks: u32,
                           pub partition: u32 }

/// kept: `E/worker.rs:152-162`, also for sources (`SourceCall`, `:136-148`, folded in: its chunks have `positions: None`): a running generator call; chunks of a stream-reading call carry `__fg_cursor`. Errors: worker errors. Rule: as today. Requests: shm only. [est 7]
pub trait StreamCall: Send {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<StreamChunk>>>;
    fn result(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>>>;
    fn close(&mut self) -> BoxFuture<'_, ()>;
    fn abort(&mut self) -> BoxFuture<'_, ()> { self.close() }
}

/// kept: `E/worker.rs:165-170`; the per-chunk `gpu_seconds` (open-fixes C-SYS-013) is `chunk.gpu_seconds` (`YieldChunk`, review-15 B3). Errors: none. Rule: as today. Requests: none. [est 3]
#[derive(Clone, Debug)]
pub struct StreamChunk { pub chunk: YieldChunk, pub positions: Option<String> }

/// Kept trait (`E/worker.rs:172-216`, spec §7 types): today's methods with the new `Blobs` and `Key` types; `code_version` deleted; `start_source` returns the joined `StreamCall`. Errors: `Error::Worker` (crash, OOM after split), `Error::Cancelled`. Requests: node↔worker shm (`WorkerBatch`); `fetch_blobs`: `BlobFetch` node↔node then node↔store. [est 16]
pub trait WorkerPool: Send + Sync {
    fn call_rows(&self, req: RowsRequest) -> BoxFuture<'_, Result<RowsResponse>>;
    fn call_expand(&self, req: RowsRequest) -> BoxFuture<'_, Result<YieldChunk>>;
    /// `fg.Batch(cost=<function>)`: the cost of each row, the function run by the worker over the whole request (spec 3.31 `BatchMode::Costs`).
    fn call_costs(&self, req: RowsRequest) -> BoxFuture<'_, Result<Vec<f64>>>;
    fn start_source(&self, job: &str, node: &str, op: &str, call_id: &str, seed: u64)
        -> BoxFuture<'_, Result<Box<dyn StreamCall>>>;
    fn start_stream(&self, req: StreamRequest) -> BoxFuture<'_, Result<Box<dyn StreamCall>>>;
    /// Puts the blobs a batch of `op` opens in the disk cache, all at once.
    fn fetch_blobs<'a>(&'a self, op: &'a str, blobs: &'a fg_store::blobs::Blobs, hashes: &'a [Key]) -> BoxFuture<'a, Result<()>>;
    /// CUDA handle release to the process that exported them (`N/pool.rs:75`, `py/workers/process.py:391`).
    fn discard(&self, producer: &str, handles: ArrayRef) -> BoxFuture<'_, ()>;
}
```

Sum: the `[est]` tags 109 + module doc and imports 8 = **117** lines vs budget 130 (−10%; review-15 B3: `YieldChunk` +1, `StreamChunk` −1).

### `next/crates/node/src/execution/stage.rs`
Budget 760 (interfaces §1.2), from `E/stages/mod.rs` (363), `E/stages/misses.rs` (434) and the
loop parts of `E/stages/table.rs` (1,980: `Reader`/`Reads` `:102-212`, `Inflight`/`Slot`/`Worked`/
`ChunkRows` `:1842-1962`, probes `table/compute.rs:29-130`). The one stage loop for every op:
read edge → coverage → probe → dispatch → emit, plus retries, timeouts, prefetch and sub-batch
joining (spec 7.3); `Outlets` (readers, base files, cells, publisher). No bisect: a failed
`fg.Batch` batch is split only by the batcher; no stage-side in-flight cap: the only window on
the node → worker path is the per-process `Pipe<WorkerBatch>` window that `acquire` reads, plus
the batcher's prepared next batch (spec 7.3).

The loop (one rule, every variant). Per message from `input`:
0. Every message first goes to `Variant::take(ctx, input_table, &msg)`; `Some(units)`
   dispatches those units as in step 3 and skips steps 1-2 for the message. A stage with no
   inputs (`StageSpec.inputs` empty: Source, Value, Actor) calls `misses` once with an empty
   batch and no keys.
1. Markers: `FragmentEnd{f, rows}` → `ctx.cells.fragment_end` and forwarded; `Cells{f}` →
   `ctx.cells.add` (this node writes f); `Settled(v)` of a followed table at a column stage →
   `follow::settle_through(..)` and `Settled(returned version)` forwarded; `ParentEnded`,
   `Deleted` → forwarded to the readers (views and follows act on them); `Blobs` →
   `Blobs::learn` + disk cache, forwarded.
2. Rows: the fragment's coverage (`LeaseSpec.coverage`) for this stage's consumer; covered rows
   go on as `Replayed` with their stored cells. For an op with a cache (`LeaseSpec.caches[op]`),
   `cell_keys` then one `OpCache::probe` per batch; hits go through `Variant::hits`.
3. `Variant::misses` on the missed rows → units; blobs a unit's rows name are prefetched
   (`WorkerPool::fetch_blobs`, LT028), then `Variant::call` runs with `with_retries`, the one
   retry loop (spec 7.3). Units run concurrently as spawned tasks; they wait only in
   `JobPool::acquire` (process window) or the `Batcher` (`fg.Batch` queue). On a rebalanceable
   set the stage asks the set's `Pace` (runtime.rs) for rows: 2 × `inflight` asks at start, one
   more each time a unit ends, covered and cache-hit rows giving their ask back at once; an
   `fg.Batch` op asks in whole model batches (spec 7.5). Nothing it was handed is taken back.
4. `Produced` → `Outlets::emit`: cells to `ctx.cells` (or `Cells` to the fragment's writer, spec
   7.8 `writer`), rows to the readers and base files, errors and logs as `fg.errors`/`fg.logs`
   rows, entries as op-cache parts (`Interval`, or `SlowRow` when the unit took longer than
   `commit_interval`).
5. Input queue empty and nothing in flight → `Trigger::Idle` (`out.idle`). Every
   `commit_interval` → `out.tick` (base files and op files due). Input end → drain in-flight
   units, `Variant::end`, `out.end`.

```rust
use std::sync::{Arc, Mutex, atomic::{AtomicUsize, Ordering}};
use std::time::{Duration, Instant};
use arrow::array::{ArrayRef, RecordBatch};
use async_trait::async_trait;
use fg_core::{Error, Key, Result, StoredKey};
use fg_graph::streaming::LiveLog;
use fg_protocol::{ArgSpec, FragmentRef, OpSpec, Part, PosRange, Shape};
use fg_store::cache::Probe;
use crate::execution::{cells::CellWriters, edge::*, publish::{NodePublisher, PartBody, Trigger}, runtime::Ctx, worker::*};

/// One stage of a lease: the graph node it runs, its op (None for views, `.of`, writers), shape, output and input tables. Errors: none. Rule: §2.6. Requests: none. [est 4]
pub struct StageSpec { pub node: String, pub op: Option<Arc<OpSpec>>, pub shape: Shape,
                       pub output: Output, pub inputs: Vec<String> }

/// What a stage writes: a column of a table (op file per fragment when `stored`), a table's rows (base files), a yields table (`t.of(T)` reads it), or nothing (`store=False` per-row ops read inside their readers). Errors: none. Rule: §2.6. Requests: none. [est 3]
pub enum Output { Column { table: String, column: String, stored: bool }, Table(String), Yields(String), None }

/// The loop above. Returns the stage's counters for `fg.edges` and the job's progress. Errors: the variant's error, the first unit error after its retries when the op fails the job (`DuplicateId`, `TypeConflict`, a worker crash past restarts), `Error::Cancelled` (stops dispatch; cells written so far go out with `out.end`), out of table order (inbox). Rule: §2.6, §9.1 "Stage loop" (LT020, LT024, LT026, LT028, LT031, UA025), spec 7.3. Requests: 1 `OpCache::probe` per batch (index pages: 0 when in the block cache, else ranged GETs node↔store through `Pipe<StoreRead>`); worker calls over shm; output requests are `Outlets`'. [est 100]
pub async fn run_stage(ctx: Arc<Ctx>, spec: StageSpec, input: Receiver, out: Outlets,
                       variant: Box<dyn Variant>) -> Result<StageEnd>;

/// Spec §7 types `Variant`: one op variant over the loop; every method but `end` takes `&self` so units run concurrently (state behind the variant's own locks); `hits` and `take` have defaults; `end` gets the shared `&Outlets`. Errors: per method. Requests: per variant. [est 13]
#[async_trait]
pub trait Variant: Send + Sync {
    /// Cells or calls needed for these input rows after coverage and probes (`rows` and `keys` are the missed rows only; a variant with no cache gets every row and empty keys).
    async fn misses(&self, ctx: &Ctx, rows: &RecordBatch, keys: &[StoredKey]) -> Result<Vec<Unit>>;
    /// Runs one unit on the pool (row batch, 1→N parent, stream call, actor call).
    async fn call(&self, ctx: &Ctx, unit: Unit) -> Result<Produced>;
    /// new: the probe's hits as output (default: `probe.values` taken at the hit rows as the cells, `Replayed`).
    async fn hits(&self, ctx: &Ctx, rows: &RecordBatch, probe: &Probe) -> Result<Produced> { hit_cells(rows, probe) }
    /// new: every edge message of input table `input` before coverage and probes; `Some(units)` dispatches those units and skips coverage, probes and `misses` for it (views, writers, `.of`, streams need the table and `Kind`).
    async fn take(&self, ctx: &Ctx, input: &str, msg: &Msg) -> Result<Option<Vec<Unit>>> { Ok(None) }
    /// The input ended (`out` is shared; the variant drops its own `Outlets` clones here).
    async fn end(&mut self, ctx: &Ctx, out: &Outlets) -> Result<()>;
}

/// A unit of work: its rows, their cell keys, and what it is. Errors: none. Rule: §2.6. Requests: none. [est 2]
pub struct Unit { pub rows: RecordBatch, pub keys: Vec<StoredKey>, pub kind: UnitKind }

/// Errors: none. Rule: §2.6. Requests: none. [est 2]
pub enum UnitKind { Rows, Parent, Stream, ActorCall }

/// Spec §7 types `Produced`: what one unit produced: cells (op columns with `_pos`, `__fg_key_<c>`, `__fg_recipe_<c>`), rows (yielded table rows with system columns), errors (`fg.errors`), the unit's seconds, and the op-cache entry rows the variant built with `OpCache::entries` from rows without a `RowError` only (open-fixes FRI 26). Errors: none. Rule: §2.6, §4.3 "Entries". Requests: none. [est 6]
pub struct Produced { pub cells: Option<RecordBatch>, pub rows: Option<RecordBatch>, pub errors: Vec<RowError>,
                      pub seconds: f64, pub entries: Option<RecordBatch>,
                      /// review-15 B3: the `fg.calls` id the unit's `fg.errors` rows name (`RowOp`: its call row's id, as `compute.rs:225`); None for every other variant, as today (`expand.rs:394`).
                      pub call: Option<String> }

/// Errors: none. Rule: §2.6 (`fg.edges`). Requests: none. [est 2]
pub struct StageEnd { pub rows_in: u64, pub cached: u64, pub failed: u64, pub waits: Waits }

/// Errors: none. Rule: §2.6 (`starved`, `saturated`, `blocked` of `fg.edges`). Requests: none. [est 2]
#[derive(Default)]
pub struct Waits { pub starved_s: f64, pub saturated_s: f64, pub blocked_s: f64 }

/// new (spec §7 types: `Outlets` is Clone, its methods take `&self`): where a stage's output goes: the reader edges with what each reads, the live log of its output table, the lease's publisher, the open base file per output table (spec 7.12: state kept here, numbering by `NodePublisher::new_fragment`), and the edges to the writers of fragments this node does not write (spec 7.8 `writer`). Op files are `ctx.cells` (spec §7 `Ctx.cells`). Errors: none. Rule: spec 5.8-5.9, 7.12. Requests: none. [est 15]
// Sharing: `Clone` is cheap; every method takes `&self`; the mutable state (open base files) sits behind `tokio::sync::Mutex` inside `Arc`s, so a variant's spawned tasks (sources, N→M, actors, followers) hold a clone and emit over time. The reader edges end when the last clone drops (`Sender` counts senders, `E/edge.rs:193-199`), so `end` waits for the variant to drop its clones (`Variant::end` runs first).
#[derive(Clone)]
pub struct Outlets {
    pub readers: Arc<Vec<Outlet>>,
    pub live: Option<Arc<LiveLog>>,
    pub publisher: NodePublisher,
    /// The lease context (the `&self` methods below need no `ctx` argument).
    ctx: Arc<Ctx>,
    /// Open base file per table this stage produces rows of.
    bases: Arc<tokio::sync::Mutex<std::collections::BTreeMap<String, OpenBase>>>,
    /// Writer node → edge for `Cells` of fragments routed to it (row mode, combined writer).
    cells_to: Arc<std::collections::BTreeMap<String, Sender>>,
    /// The op whose column this stage writes (None: rows only).
    op: Option<String>,
    /// The table this stage's column or rows belong to.
    table: Option<String>,
}

/// new: one reader edge of a stage: the reading stage node, its edge, and what it reads. Errors: none. Rule: kept from `E/stages/table.rs:102-113` `Reader` (`children`, `sole`, `only` dropped: fragments are routed, coverage is the lease's). Requests: none. [est 4]
pub struct Outlet { pub to: String, pub tx: Sender, pub reads: Reads }

/// kept: `E/stages/table.rs:116-124`: whole rows, these columns, or every row with its failed cells marked (a reader on another node that takes its own part). Errors: none. Rule: a row whose cell failed reaches only readers that do not read that cell. Requests: none. [est 5]
pub enum Reads { Rows, Columns(Vec<String>), Marked }

impl Reads {
    /// kept: `E/stages/table.rs:128-152` `Reader::reads`: what of `table` `node` reads. Errors: none. Rule: as above. Requests: none. [est 22]
    pub fn of(node: &fg_protocol::NodeSpec, table: &str) -> Reads;
}

/// new: the producer's open base file of one table (§4.2 "Base files"): its `Job{generation, n}` ref, rows not yet published, the 1→N `PosRange`s that go with its first rows, the `_id`s by value, timing for T. Errors: none. Rule: §4.2 "Base files" (R10-B1), spec 5.8. Requests: none. [est 14]
struct OpenBase {
    fragment: FragmentRef,
    rows: Vec<RecordBatch>,
    count: u64,
    bytes: u64,
    /// The clamp: min(planned rows / (4 × nodes leased), 65,536, the table's target) or the target for sources and `follow=True` (§4.2 "Fragments").
    target: u64,
    /// Rows bring `_id` by value (sources and writers with given ids, `key="id"` yields).
    given_ids: bool,
    deletes: Vec<PosRange>,
    first_unpublished: Option<Instant>,
    /// Duration of this producer's last base-file write (T = max(commit_interval, 10 × it)).
    last_write: Duration,
    /// (call, producer, YieldPoint) of the last yield in these rows, for `last_pending`.
    yielded: Option<fg_protocol::YieldPoint>,
    producer: Option<String>,
}

impl Outlets {
    /// new: an outlet for one stage: its readers, `CellWriters::new` for its op, the live log when a live reader reads its output, and the lease's publisher. Errors: none. Rule: as Outlets. Requests: none. [est 12]
    pub fn new(ctx: &Arc<Ctx>, spec: &StageSpec, readers: Vec<Outlet>, cells_to: std::collections::BTreeMap<String, Sender>) -> Outlets;
    /// new (for the variants of part D): rows of this stage's output table (`spec.output` `Table`/`Yields`) to its open base file and the readers, as `rows(table, rows, ids, vec![], None)`; `depends_on` goes on the base file's part (`DependsOn::BlobPack` of an N→1 value, `Rows`, `Call`, `Cells`). Errors: as `rows`. Rule: §4.2 "Base files", US002. Requests: none until a close. [est 10]
    pub async fn write(&self, rows: RecordBatch, ids: bool, depends_on: Vec<fg_protocol::DependsOn>) -> Result<()>;
    /// new (for the variants of part D): a message to the readers only (no base file): markers, `Deleted`, view rows; `fragment` set on the message. Errors: as `emit`. Rule: as `emit`. Requests: as `emit`. [est 5]
    pub async fn send(&self, msg: Msg, fragment: Option<FragmentRef>) -> Result<()>;
    /// new (for the variants of part D): cells of `fragment` (a `RowStream` call's results) to this node's `CellWriters` or to the fragment's writer, as `produced` does. Errors: as `produced`. Rule: §4.2 "Who writes". Requests: as `emit` when the writer is remote. [est 8]
    pub async fn cells(&self, cells: RecordBatch, fragment: FragmentRef) -> Result<()>;
    /// new (for the variants of part D): a `Delete` part of `ranges` for this stage's output table (`NodePublisher::add`), and when `rows` is given, `Kind::Deleted` rows to the readers. Errors: as `emit`. Rule: §4.2 "1→N children", spec 5.19, part D D-C7. Requests: none (rides the next publish). [est 10]
    pub async fn deletes(&self, ranges: Vec<PosRange>, rows: Option<RecordBatch>) -> Result<()>;
    /// new: sends a message to every reader as its part (`Reads::part`), and to the live log; rows of a computed column go with the cell joined as a column (with the `__fg_failed:<c>` mark of failed cells). Errors: the edges' IO errors. Rule: kept `E/stages/table.rs:205-212` `send`. Requests: in-node edges none; remote edges 1 `Push` per batch (½ node↔node). [est 16]
    pub async fn emit(&self, msg: Msg) -> Result<()>;
    /// new: the output of one unit: cells to `ctx.cells` when `writer` (spec 7.8) gives this node for the fragment (else `Msg::cells` to `cells_to[writer]`), rows to `rows`, errors to `report_errors(ctx, op, p.call.as_deref(), ids, &p.errors)` (the only place a unit's `fg.errors` rows are written; variants do not call it), entries as an op-cache Append part (`Trigger::SlowRow` when `seconds > commit_interval`, else left for `Interval`). Errors: as `rows`, `emit`. Rule: §4.2 "Who writes", §4.3 "Entries" (R2-B6), LT039. Requests: as `emit`; entries 0 (inline parts ride the next publish). [est 30]
    pub async fn produced(&self, fragment: Option<FragmentRef>, p: Produced) -> Result<()>;
    /// new: appends root or child rows of `table` to its open base file (opened with `NodePublisher::new_fragment` on the first row; `deletes` ride its first part, which then becomes `Update`), emits them to the readers with that fragment ref, and closes the file when the clamp is reached. Returns the fragment ref. Errors: as `close_base`. Rule: §4.2 "Base files", "1→N children", spec 5.8, 5.19. Requests: none until a close. [est 30]
    pub async fn rows(&self, table: &str, rows: RecordBatch, given_ids: bool, deletes: Vec<PosRange>,
                      yielded: Option<(fg_protocol::YieldPoint, String /* producer */)>) -> Result<FragmentRef>;
    /// new: closes `table`'s open base file: < 256 KiB and `!publisher.budget_full()` → inline Append part (`FileRef` with no files, the ref and `pos` bounds); else `write_fragment` through `Pipe<StorePut>` and an Append part with its `FileRef`; `ids` from the rows when `given_ids`; then `FragmentEnd{fragment, rows}` to the readers and `Trigger::FragmentClosed` (or `why`). Errors: store errors past `Retry::STORE`; `TypeConflict{table, column}` from the kind check against `LeaseSpec.outputs[table]` (§4.2 "Types" rule 6; nothing of the file is published). Rule: §4.2 "Base files", §3.1 "Inline publish parts", spec 3.27. Requests: inline 0; else 1 PUT (≤ 16 MiB, else multipart of ⌈S / 16 MiB⌉ + 2) node↔store. [est 40]
    pub async fn close_base(&self, table: &str, why: Trigger) -> Result<()>;
    /// new: drops this stage's unsent rows of `call` after `pos` from its open base files (rows already handed to the publisher are withdrawn by `NodePublisher::drop_after`). Errors: none. Rule: §2.6 `drop_after`, spec 7.16. Requests: none. [est 12]
    pub async fn drop_after(&self, call: &str, pos: u64);
    /// new: input queue empty: closes every open base file (`Idle`), writes due op files with the waiting-reader rule, and `publisher.trigger(Idle)`. Errors: as `close_base`, `CellWriters::due`. Rule: §2.6 `Trigger::Idle` (P13; US046, US052, LJ044, LJ045). Requests: as `close_base` and `due`; 1 publish (½ node↔coordinator) with `now`. [est 10]
    pub async fn idle(&self) -> Result<()>;
    /// new: every `commit_interval`: closes base files past T, and hands the due op-file parts (`CellWriters::due(.., false)`) to the publisher. Errors: as above. Rule: §4.2 "Base files", "When an op file is written". Requests: as `close_base` and `due`. [est 12]
    pub async fn tick(&self, now: Instant) -> Result<()>;
    /// new: stage end (input ended, cancel): closes every base file, writes every op file (`due(.., true)`), sends their parts, records the stage's covered fragments (`covered_rows`), and drops the reader edges (their end). Errors: as above. Rule: §4.2 "When an op file is written" (job end, cancel), §5.5 step 1. Requests: as `close_base` and `due`. [est 22]
    pub async fn end(self, why: Trigger) -> Result<()>;
}

/// kept: `E/stages/table.rs:154-202` `Reader::part`: a reader's part of a message, without the rows whose read cells failed (unless `Marked`). Errors: `Error::Storage` (Arrow). Rule: as `Reads`. Requests: none. [est 35]
fn part(reads: &Reads, msg: &Msg) -> Result<Option<Msg>>;

/// new: the default `Variant::hits`: the probe's values at the hit rows as cells. Errors: `Error::Storage`. Rule: §2.3 `Probe { hits, values }`. Requests: none. [est 10]
pub fn hit_cells(rows: &RecordBatch, probe: &Probe) -> Result<Produced>;

/// new: whether `fragment` of `table` is covered for this stage's consumer, from `LeaseSpec.coverage` (uncovered fragments per (table, consumer); a `Job` fragment is never covered). Errors: none. Rule: s1 coverage, §2.2 `LeaseSpec.coverage`. Requests: none. [est 8]
fn covered(ctx: &Ctx, table: &str, consumer: &str, fragment: FragmentRef) -> bool;

/// new: the `Covered` rows of the fragments this stage finished with no failed row, for `NodePublisher::covered`. Errors: none. Rule: §2.2 `Publish.covered`, open-fixes FRI 26 (a failed row's fragment gets none). Requests: none. [est 18]
fn covered_rows(ctx: &Ctx, spec: &StageSpec, done: &[(FragmentRef, u64)]) -> Vec<fg_protocol::Covered>;

/// new (from `E/stages/table.rs:446-483` `key_arrays` and `S/cache/keys.rs:225`): the cell keys of a batch: `cell_keys(key_base ⊕ Value contents, args, extra (stream identities of `CallPlan.streams`), rows)`. Errors: as `call_args`. Rule: design §3.5. Requests: none. [est 18]
pub fn keys(ctx: &Ctx, node: &str, args: &[ArgSpec], batch: &RecordBatch, values: &[ResolvedValue], key_base: Key) -> Result<Vec<StoredKey>>;

/// kept: `E/stages/mod.rs:27-70`: the per-row arguments of a call: the arrays its cell keys hash and the worker input batch. Errors: `Error::Storage("batch without _id")`, `Error::Planning("node <n>: Value <p> was not resolved")`. Rule: as today. Requests: none. [est 40]
pub fn call_args(node: &str, args: &[ArgSpec], batch: &RecordBatch, computed: &[String],
                 values: &[ResolvedValue]) -> Result<(Vec<ArrayRef>, RecordBatch)>;

/// kept: `E/stages/mod.rs:75-80`. Errors: none. Rule: a `Value` argument read once per lease. Requests: none. [est 5]
#[derive(Clone)]
pub struct ResolvedValue { pub param: String, pub array: ArrayRef, pub metadata: std::collections::HashMap<String, String> }

/// kept: `E/stages/mod.rs:84-110`, now through `Ctx::value`: the `Value` arguments and `key_base` extended by each value's blob hash. Errors: as `Ctx::value`. Rule: a new value recomputes. Requests: as `Ctx::value`. [est 22]
pub async fn resolve_value_args(ctx: &Ctx, args: &[ArgSpec], key_base: Key) -> Result<(Vec<ResolvedValue>, Key)>;

/// kept: `E/stages/mod.rs:114-118`. Errors: none. Rule: as `with_retries`. Requests: none. [est 4]
pub struct Attempt<R> { pub resp: R, pub rows: Vec<u32> }

/// kept: `E/stages/mod.rs:127-174`: runs `attempt` on every row, then on the rows that failed after a backoff (100 ms doubling, ≥ half the failed attempt), up to `retries` attempts; returns every attempt and the last error of each row that failed them all. Errors: the attempt's own error (not a row error). Rule: `retries=` (`py/graph/ops.py:559`), spec 7.3 (the one retry loop: row errors and worker crashes; a crashed process is replaced by the pool). Requests: shm only. [est 45]
pub async fn with_retries<R, F, Fut>(input: &RecordBatch, retries: u32, errors: impl Fn(&R) -> &[RowError],
                                      attempt: F) -> Result<(Vec<Attempt<R>>, Vec<RowError>)>
where F: FnMut(Vec<u32>, RecordBatch) -> Fut, Fut: std::future::Future<Output = Result<R>>;

/// new (LT020): for `by=` ops, joins queued sub-batches up to 1 MiB or `wait` (1 ms), whichever comes first, keeping order. Errors: as `recv`. Rule: §9.1 "Stage loop". Requests: none. [est 18]
pub async fn joined(rx: &mut Receiver, max_rows: usize, max_bytes: usize, wait: Duration) -> Result<Option<Msg>>;

/// new (LT024): runs per-batch Arrow work (keys, casts, concat) on the blocking pool so it spreads over cores. Errors: `Error::Worker` on a panicked task. Rule: §9.1. Requests: none. [est 8]
pub async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T>;

/// new (LT028): the blob hashes the rows of the next queued batches name (`fg_store::batch_blobs`), fetched at once with `WorkerPool::fetch_blobs`. Errors: none here (a failed fetch leaves the worker to read on demand). Rule: §9.1. Requests: `BlobFetch` node↔node then node↔store, one step for all hashes. [est 12]
async fn prefetch(ctx: &Ctx, batch: &RecordBatch);

/// kept (changed): `E/stages/mod.rs:207-229` `report_errors`: one `fg.errors` row per failed row (job, op, call, row `_id`, attempts, type, message, traceback, time), handed to `NodePublisher::record` as rows of the job's `fg.errors` part (§5.5 step 2; no `SystemWriter`). An unfit value (the worker's `_Unfit` row error, message "<op> returned <value>, which <is beyond int64 | is beyond 2^53 next to floats>") gets the prefix "<table>.<column>: " and the suffix ", for row <_id>" here, since only the node knows the table, column and `_id`; the type is `ValueError`, giving spec 9.3's text. Errors: none. Rule: invariant 39 (records in Lance before the end), spec 9.3. Requests: none (rides the next publish). [est 28]
pub fn report_errors(ctx: &Ctx, op: &str, call: Option<&str>, ids: &[Option<String>], errors: &[RowError]);

/// kept (changed): `E/stages/mod.rs:232-245` `report_logs`: `fg.logs` rows through `NodePublisher::record`. Errors: none. Rule: as above. Requests: none. [est 12]
pub fn report_logs(ctx: &Ctx, op: &str, worker: &str, logs: &[LogLine]);

/// kept: `E/stages/mod.rs:180-206` `args_text`: `fg.calls.args` of a call site (a `Value` by its result-blob hash, a secret by name). Errors: as `Ctx::value`. Rule: as today. Requests: none. [est 26]
pub async fn args_text(ctx: &Ctx, args: &[ArgSpec]) -> Result<Arc<Vec<(String, String)>>>;

/// kept: `E/stages/mod.rs:290-296` `Hits`: what of one op hit in a stage, summed into one `fg.calls` row per op and lease when the stage ends (design §3.4). Errors: none. Rule: as today. Requests: none. [est 12]
#[derive(Default)]
pub struct Hits(Mutex<Option<Summed>>);

/// kept: `E/stages/mod.rs:298-312` `Summed` and `HitKey`. Errors: none. Rule: as above. Requests: none. [est 10]
struct Summed { started: i64, rows_in: u64, rows_out: u64, rows_cached: u64, call_key: Option<Key>, many: bool }

impl Hits {
    /// kept: `E/stages/mod.rs:314-336`. Errors: none. Rule: as above. Requests: none. [est 18]
    pub fn add(&self, rows_in: u64, rows_out: u64, rows_cached: u64, call: Option<Key>);
    /// kept (changed): `E/stages/mod.rs:338-362`: the summed row as an `fg_store::system::CallEvent` (`gpu_seconds` 0, `times: None` for hits) through `report_call`. Errors: none. Rule: as above. Requests: none. [est 22]
    pub fn record(&self, ctx: &Ctx, op: &str, op_key: Key, args: Option<Arc<Vec<(String, String)>>>);
}

/// new (review-15 B3; replaces `SystemWriter::call`, `S/system/writer.rs`): the one way a node writes an `fg.calls` row: `fg_store::system::calls_rows(&[e])` handed to `ctx.publisher.record("fg.calls", rows)`. Every node-written call row goes through it: `RowOp::call`, `ExpandOp::call`, `Hits::record`, and the actor, stream, source and loop call records (today's `CallEvent` sites `E/stages/actor.rs:608`, `stream/call.rs:145`, `:211`, `source.rs:298`, `loop_rows.rs:381`, `mod.rs:339`, `runtime.rs:1069`). The rows join the job's one inline `system/calls_recent.lance` Append part of the next publish (`NodePublisher::record`, the same part as the `Hits` rows); the coordinator commits it in that table's cycle, in parallel with the output tables' cycles (spec 5.50; latency-jobs LJ002: "one `fg.calls` row", "`fg.calls` row inline in the publish", its file ∥ txn in the step already counted). No message, part or step is added. Errors: none (a schema error is a bug, logged). Rule: invariant 39, `__init__.pyi:373-378`. Requests: none (rides the next publish). [est 8]
pub fn report_call(ctx: &Ctx, e: fg_store::system::CallEvent);

/// kept: `E/stages/table.rs:1699-1706` `partition_of`: `fg.calls.partition` of row `i`: its root `_id` (the `_parent` column when the rows have one, else `_id`; "" when neither is set) through `fg_core::partition_of(root, ctx.lease.partitions)` (`docs/features/partitions.md:20`: always the row's root `_id` partition). Errors: none. Requests: none. [est 8]
pub fn call_partition(ctx: &Ctx, rows: &RecordBatch, i: usize) -> u32;

/// kept: `E/stages/mod.rs:285-290` `fg_catalog_now`: microseconds since the epoch. Errors: none. Rule: helper. Requests: none. [est 5]
pub fn now_us() -> i64;

/// kept: `E/stages/table.rs:1890-1895` `Worked`. Errors: none. Rule: as `ChunkRows`. Requests: none. [est 5]
#[derive(Clone, Copy, Default)]
struct Worked { compute: Duration, queued: Duration }

/// kept without its lanes (`E/stages/table.rs:1905-1912`): rows per unit (≥ `concurrency`, grown to `CHUNK_TIME` of compute; on rebalanceable sets `batching::RateSizer` instead, spec 7.5). The lane semaphore and `Inflight` are deleted: the process window is the only cap (spec 7.3). Errors: none. Requests: none. [est 6]
struct ChunkRows { rows: AtomicUsize, min: usize, max: usize }

impl ChunkRows {
    /// kept: `E/stages/table.rs:1915-1926`. Errors: none. Requests: none. [est 8]
    fn new(min: usize, max: usize) -> ChunkRows;
    /// kept: `E/stages/table.rs:1928-1930`. Errors: none. Requests: none. [est 3]
    fn rows(&self) -> usize;
    /// kept: `E/stages/table.rs:1942-1962`, without the lane growth. Errors: none. Requests: none. [est 14]
    fn finished(&self, rows: usize, worked: Worked, wall: Duration);
}

/// kept: `E/stages/table.rs:1813`. Errors: none. Requests: none. [est 1]
const CHUNK_TIME: Duration = Duration::from_millis(100);

/// kept: `E/stages/table.rs:248` (the mark of a failed cell). Errors: none. Rule: as `Reads`. Requests: none. [est 1]
const FAILED: &str = "__fg_failed:";
```

Sum: the `[est]` tags 841 + imports 10 = **851** lines vs budget 760 (+12%; review-15 B3: `report_call` 8, `call_partition` 8).

The loop itself (100) and `Outlets` (≈ 200 with `OpenBase`) are the new code; the rest is
today's helpers with their `kept:` lines, less `bisect`, `Inflight` and the lanes (spec 7.3).

### `next/crates/node/src/execution/row.rs`
Budget 300 (interfaces §1.2), from `E/stages/misses.rs` (434) and `E/stages/table/compute.rs`
(458). `RowOp`: the `Variant` of 1→1 ops (`Shape::Row`) and 1→1 ops with a stream parameter
(`Shape::RowStream`), with `fg.Batch` queues through `batching.rs`.

```rust
use std::sync::Arc;
use arrow::array::{ArrayRef, RecordBatch};
use async_trait::async_trait;
use fg_core::{Key, Result, StoredKey};
use fg_protocol::{ArgSpec, OpSpec};
use fg_store::cache::{OpCache, Probe};
use crate::batching::{Batcher, Dispatch, Fit, Outcome, Policy};
use crate::execution::{runtime::Ctx, stage::*, worker::*};

/// new (from `E/stages/table.rs:50-60` `ColumnPlan`): one 1→1 call site of a lease: node, column, op, `key_base` extended by its Values, args, the computed columns its row struct leaves out, its cache, the `fg.Batch` queue when the op has `batch=`, and the stream feed of a `RowStream` op. Errors: none. Rule: §2.6 "Variants: RowOp (row.rs)". Requests: none. [est 16]
pub struct RowOp {
    node: String,
    table: String,
    column: String,
    op: Arc<OpSpec>,
    key_base: Key,
    args: Vec<ArgSpec>,
    values: Vec<ResolvedValue>,
    computed: Vec<String>,
    cache: Option<Arc<OpCache>>,
    batcher: Option<Batcher<RowsResponse>>,
    /// `RowStream`: the call's stream parameters, read in full per row (part D `stream.rs` `CallFeed`).
    streams: Option<Arc<dyn StreamFeed>>,
    root_skip: usize,
    hits: Hits,
    args_text: Arc<Vec<(String, String)>>,
}

impl RowOp {
    /// new: builds the call site from the graph node: `key_base` = `ctx.plan.coded(op, key_base)` (and the op key `hits.record` writes = `ctx.plan.coded(op, op_key)`, spec 7.27), then `resolve_value_args`, `Ctx::op_cache` when `LeaseSpec.caches` has the op, the batcher when `options.batch` is set, `root_skip`. Errors: `Error::Planning("column node <id> has no table")`, `Ctx::value` errors (a failed Value call). Rule: §2.6. Requests: as `Ctx::value` (0-1 blob read per Value). [est 30]
    pub async fn new(ctx: &Arc<Ctx>, spec: &StageSpec) -> Result<RowOp>;
    /// new: as `new` for `Shape::RowStream`, with the stream feed of its stream parameters (live log in a loop, else the input version opened from the lease, §7.3 row "feed.rs"). Errors: as `new`. Rule: §6.1 `stream=(...)` row. Requests: as `new`. [est 8]
    pub async fn with_stream(ctx: &Arc<Ctx>, spec: &StageSpec, feed: Arc<dyn StreamFeed>) -> Result<RowOp>;
    /// kept (changed): `E/stages/misses.rs:36-92` `call`: the results of one unit aligned with its rows, retried by `with_retries` (`options.retries`), merged over attempts with `util::scatter`; an `fg.Batch` op's failed batch is split by its `Batcher` only (spec 7.3). Also returns the unit's `CallTimes`, measured as today (`E/stages/table/compute.rs:180-217`) around the whole `run`: `blob` = the time `ctx.workers.fetch_blobs(op, blobs, hashes)` of the unit's input blob hashes (`fg_store::batch_blobs`) takes, awaited before the first attempt (0 when `prefetch` already holds them; a failed fetch is logged at debug and the worker reads on demand, as today); then `calling = Instant::now()`; `wait` = `calling.elapsed()` − Σ attempts' `compute` (time in a worker queue or the op's `batch=` queue); `worker` = Σ `in_worker` (None when any attempt's reply has none); `transfer` = Σ `compute` − `worker` (None with `worker`); `bytes_in` = `get_array_memory_size()` of the first attempt's worker input (the `call_args` rows with `SEED`); `bytes_out` = `get_array_memory_size()` of the merged `values`. The merged `RowsResponse` carries `worker` of the last attempt and Σ `gpu_seconds`. Errors: the attempt's error (`Error::Cancelled`). Rule: invariant I9, spec 7.3, `__init__.pyi:373-378`. Requests: ≥ 1 `call_rows` over shm per attempt; `fetch_blobs` none beyond `prefetch`'s (pool.rs). [est 44]
    async fn run(&self, ctx: &Ctx, unit: &Unit) -> Result<(RowsResponse, fg_store::system::CallTimes)>;
    /// new (review-15 B3; from `E/stages/table/compute.rs:247-269`): the `fg.calls` row of one computed unit: `id` (the `new_call_id()` `call` made, also `Produced.call`), `job` = `ctx.job`, `op`, `op_key` = `ctx.plan.coded(op, op_key)` hex (the key `Hits::record` writes, spec 7.27, 9.4), `call_key` None (as today), `partition` = `call_partition(ctx, &unit.rows, 0)` (the unit's first row, as today's `misses[0]`), `worker` = `resp.worker`, `attempt` 1 (the unit's failed rows are sent again within the call, so its `attempt` is 1: `docs/design.md:486-488`, today `compute.rs:254`), `started` (`now_us()` when `call` began), `finished` = `now_us()`, `status` "succeeded" with no `RowError`, else "failed" (as today), `rows_in` = unit rows, `rows_out` = rows without a `RowError`, `rows_cached` 0 (a unit holds only missed rows; the stage's hits are summed in the `Hits` row, so per-op sums equal today's), `cursor` None, `gpu_seconds` = `resp.gpu_seconds`, `times: Some(times)`, `args: Some(self.args_text)`. One row per unit (one row per computing chunk, latency-throughput LT046's count), not per attempt. Errors: none. Rule: `__init__.pyi:373-378`, `docs/features/ui.md` (worker tags, per-row time, calls per worker process). Requests: none. [est 18]
    fn call_event(&self, ctx: &Ctx, unit: &Unit, id: String, started: i64, resp: &RowsResponse,
                  times: fg_store::system::CallTimes) -> fg_store::system::CallEvent;
    /// kept: `E/stages/misses.rs:94-158` `attempt`: one attempt, through the op's `Batcher` for `batch=` ops, else one `call_rows`; logs reported with `report_logs`. Errors: as `run`. Rule: spec 7.4 (two batches per process, model batches whole). Requests: 1 `call_rows` (shm). [est 30]
    async fn attempt(&self, ctx: &Ctx, input: RecordBatch) -> Result<RowsResponse>;
    /// kept: `E/stages/misses.rs:161-244` `merge`, now `util::scatter` over the attempts' answers plus the worker name. Errors: `Error::Storage`. Rule: as today. Requests: none. [est 10]
    fn merge(n: usize, parts: &[(&RowsResponse, &[(u32, u32)])]) -> Result<(ArrayRef, String)>;
    /// kept: `E/stages/misses.rs:379-433` `batcher`: the op's batching queue for one set of arguments and input schema, shared by the lease's stages with that `key_base` (`Policy{max_items, max_cost, max_wait, inflight = processes × concurrency}`); for `cost=<function>` the costs come from `WorkerPool::call_costs` before `submit` (spec 3.31). Errors: none. Rule: spec 7.4, `batch-where-possible`. Requests: none. [est 30]
    fn batcher(ctx: &Arc<Ctx>, op: &OpSpec, key_base: Key, args: &[ArgSpec], node: &str) -> Batcher<RowsResponse>;
    /// new (from `E/stages/table/compute.rs:200-280`): the cells of one unit: `value` cast to the column's stored type (`LeaseSpec.outputs[table]`), `_pos`, `__fg_key_<c>` (cell keys), `__fg_recipe_<c>` (`Ctx::recipe`); failed rows NULL. Errors: `Error::Storage` (cast; C8 refusals name the column). Rule: §4.2 "Data files" 2, "Types" rule 1. Requests: none. [est 22]
    fn cells(&self, ctx: &Ctx, unit: &Unit, values: &ArrayRef, errors: &[RowError]) -> Result<RecordBatch>;
    /// new: the op-cache entry rows of the rows that did not fail (`OpCache::entries(op, table, column, keys, ids, job, values, None)`). Errors: `Error::Storage`. Rule: open-fixes FRI 26, §4.3 "Entries". Requests: none. [est 14]
    fn entries(&self, ctx: &Ctx, unit: &Unit, values: &ArrayRef, errors: &[RowError]) -> Result<Option<RecordBatch>>;
}

/// kept: `E/stages/misses.rs:22-33`: how a `fg.Batch` reply fits (OOM split, failed whole, ran). Errors: none. Rule: spec 7.4 (OOM split kept). Requests: none. [est 12]
impl Outcome for RowsResponse { fn fit(&self, rows: usize) -> Fit; }

#[async_trait]
impl Variant for RowOp {
    /// new: the missed rows cut into units of `ChunkRows::rows()` (≥ `concurrency`); `call_args` builds each unit's worker input. Errors: as `call_args`. Rule: LT026. Requests: none. [est 18]
    async fn misses(&self, ctx: &Ctx, rows: &RecordBatch, keys: &[StoredKey]) -> Result<Vec<Unit>>;
    /// new: `started = now_us()`, `id = new_call_id()`; `run`; `report_call(ctx, self.call_event(ctx, &unit, id.clone(), started, &resp, times))`; then `Produced{cells, rows: None, errors, seconds: compute, entries, call: Some(id)}` (`Outlets::produced` writes the `fg.errors` rows naming that call); counts `done`/`failed` with `Ctx::count`. Errors: as `run`. Rule: §2.6. Requests: as `run`. [est 22]
    async fn call(&self, ctx: &Ctx, unit: Unit) -> Result<Produced>;
    /// new: hit cells from the probe, counted in `Hits` and `cached`. Errors: as `hit_cells`. Rule: design §3.4. Requests: none. [est 8]
    async fn hits(&self, ctx: &Ctx, rows: &RecordBatch, probe: &Probe) -> Result<Produced>;
    /// new: records the summed hit row (`Hits::record`) and drops the batcher. Errors: none. Rule: design §3.4. Requests: none. [est 8]
    async fn end(&mut self, ctx: &Ctx, out: &Outlets) -> Result<()>;
}
```

Sum: the `[est]` tags 290 + imports 9 = **299** lines vs budget 300 (0%; review-15 B3: `run` timing +10, `call_event` 18, `call` +2).

### `next/crates/node/src/execution/expand.rs`
Budget 345 (interfaces §1.2), from `E/stages/expand.rs` (1,218; `InPlace` `:713-1075` deleted,
§7.3) and `E/stages/yields.rs` (175). `ExpandOp`: the `Variant` of 1→N ops (`Shape::Expand`,
and the per-row part of `ExpandStream`); yielded records to rows (`_id`, `_pos` = P ++ [index],
`_parent`), shared with `stream.rs`, `actor.rs`, `of.rs` and `writers.rs` (part D); the parent's
children range sent with its first new children; the orphan check off the path.

```rust
use std::collections::BTreeSet;
use std::sync::Arc;
use arrow::array::RecordBatch;
use async_trait::async_trait;
use fg_core::{Key, Result, StoredKey};
use fg_protocol::{FragmentRef, OpSpec, PosRange};
use fg_store::cache::{OpCache, Probe};
use crate::execution::{runtime::Ctx, stage::*, util::*, worker::*};

/// kept: `E/stages/yields.rs:14-16`: bookkeeping columns of a yield entry. Errors: none. Rule: §4.2 "Yields tables". Requests: none. [est 3]
pub const ROW: &str = "__fg_row";
pub const INDEX: &str = "__fg_index";
pub const IDVAL: &str = "__fg_idval";

/// kept: `E/stages/yields.rs:21-27`: the writer a producing stage is in a table with writers (rows `<name>:<id>`, `_source = <name>`, `_pos` after `[rank]`). Errors: none. Rule: UD041, `docs/features/tables.md` writers. Requests: none. [est 5]
#[derive(Clone, Debug)]
pub struct Scope { pub name: String, pub rank: u64 }

impl Scope {
    /// kept: `E/stages/yields.rs:29-35`. Errors: none. Rule: as above. Requests: none. [est 7]
    pub fn of(index: &fg_graph::GraphIndex<'_>, node: &str) -> Option<Scope>;
    /// kept: `E/stages/yields.rs:44-46`: the SQL predicate of this writer's rows. Errors: none. Rule: as above. Requests: none. [est 3]
    pub fn only(&self) -> String;
    /// kept: `E/stages/yields.rs:50-77`: rows of another table as this writer's. Errors: `Error::Storage`. Rule: as above. Requests: none. [est 26]
    pub fn apply(&self, rows: &RecordBatch) -> Result<RecordBatch>;
}

/// kept: `E/stages/yields.rs:81-86`: per yield entry, its parent's (or call's) `_id`, position prefix and cell or call key. Errors: none. Rule: design "Order". Requests: none. [est 6]
pub struct Owner<'a> { pub id: &'a str, pub pos: &'a [i64], pub key: Option<Key>, pub is_parent: bool }

/// kept: `E/stages/yields.rs:88-175` `rows_from_entries`: one table row per yield entry: `_id` from the record's key field or `<owner>:<index>` (writer-prefixed), `_pos` = [rank] ++ owner pos ++ [index], `_parent` or `_call`, `_job`; duplicate `_id`s within the batch refused. Errors: `Error::Definition("duplicate _id <id> in <table>: yielded records need distinct key fields (or key=None)")`. Rule: UA005, spec 3.35, §4.2 "Ids and upserts". Requests: none. [est 70]
pub(crate) fn rows_from_entries(entries: &RecordBatch, owners: &[Owner<'_>], table: &str, job: &str,
                         call: Option<&str>, scope: Option<&Scope>) -> Result<RecordBatch>;

/// new (from `E/stages/expand.rs:48-70` `ExpandStage`): one 1→N call site: node, parent and child tables, op, key base with Values, args, cache, writer scope, whether children bring `_id` by value (`key="id"`), and the fragments whose parents may already have committed children. Errors: none. Rule: §2.6 "ExpandOp (expand.rs)". Requests: none. [est 16]
pub struct ExpandOp {
    node: String,
    parent: String,
    table: String,
    op: Arc<OpSpec>,
    key_base: Key,
    args: Vec<fg_protocol::ArgSpec>,
    values: Vec<ResolvedValue>,
    cache: Option<Arc<OpCache>>,
    scope: Option<Scope>,
    given_ids: bool,
    /// Fragments of `parent` whose parents may have committed children (§4.2 "1→N children" (1)-(3)): every leased fragment when refreshed or `LeaseSpec.rerun`, else `LeaseSpec.replace_children[op]`.
    replace: BTreeSet<u64>,
    /// Parents of this lease whose children were already handed to the publisher (case (4): a retry in one generation sends the range again).
    sent: std::sync::Mutex<BTreeSet<Vec<i64>>>,
    hits: Hits,
}

impl ExpandOp {
    /// new (from `E/stages/expand.rs:72-104`): builds the call site; spawns `orphans` beside the input loop when `ctx.lease.orphans` holds the child table (spec 7.2, 3.31 `LeaseSpec.orphans`). Errors: as `RowOp::new`. Rule: §9.5 O1 (no catalog query; orphan check off the path). Requests: as `Ctx::value`. [est 28]
    pub async fn new(ctx: &Arc<Ctx>, spec: &StageSpec) -> Result<ExpandOp>;
    /// new: the children of one unit's parents from the worker's yield chunks: `rows_from_entries` with each parent as owner, cast to `LeaseSpec.outputs[table]` by the base-file writer. Errors: as `rows_from_entries`. Rule: design "Order" (P ++ [index]). Requests: none. [est 22]
    fn children(&self, ctx: &Ctx, parents: &RecordBatch, chunks: &[YieldChunk]) -> Result<RecordBatch>;
    /// new: the `PosRange{lo: P, hi: P⁺, call: None}` of each parent of the unit that may already have committed children (cases (1)-(4)); adjacent such parents share one range, a cache-hit parent between them breaks it. Errors: none. Rule: §4.2 "1→N children" (R10-B2), spec 5.19. Requests: none. [est 22]
    fn replaced(&self, parents: &RecordBatch, fragment: Option<FragmentRef>, hit: &[bool]) -> Vec<PosRange>;
    /// new: the op-cache entries of the parents that did not fail: their children under the parent's cell key with `__fg_index` (`OpCache::entries(.., Some(index))`). Errors: `Error::Storage`. Rule: open-fixes FRI 26, §4.3. Requests: none. [est 16]
    fn entries(&self, ctx: &Ctx, unit: &Unit, children: &RecordBatch, errors: &[RowError]) -> Result<Option<RecordBatch>>;
    /// new (open-fixes 4i.2 rule 1): off the path, per fragment of the child table touched by the parent's change since its last check: reads `_parent` of that fragment, looks the parents up with `existing_rows` through the parent's `__fg_id_idx`, and publishes the orphans as `PosRange` Delete parts in batches of 1,000. Memory: one fragment's `_parent` column. Errors: store errors past `Retry::STORE`. Rule: §9.5 O1, open-fixes 4i.2. Requests: per touched fragment 1 ranged GET (node↔store) + the id pages not in the block cache; 0 when no parent change is marked. [est 40]
    async fn orphans(ctx: Arc<Ctx>, parent: String, table: String, scope: Option<Scope>) -> Result<()>;
    /// new: a deleted parent (live input, `Deleted`): its children range as a `PosRange` Delete part. Errors: none. Rule: §4.2 "1→N children", replaces `delete_children` (`E/stages/expand.rs:182-222`). Requests: none (rides the next publish). [est 14]
    fn parents_deleted(&self, ctx: &Ctx, rows: &RecordBatch) -> Result<()>;
    /// new (review-15 B3; kept from `E/stages/expand.rs:430-458`): the `fg.calls` rows of one computed unit, one per parent that ran (today's rule: "fg.calls for a 1→N op is per parent row"): `id` = `new_call_id()`, `job`, `op`, `op_key` = `ctx.plan.coded(op, op_key)` hex, `call_key` = the parent's cell key (`unit.keys[i]`) hex, `partition` = `call_partition(ctx, &unit.rows, i)` (`_parent` of the parent, else its `_id`), `worker` = `worker` of the attempt the parent ended on (the last `Attempt` whose `rows` hold it), `attempt` 1 (retries run within the call, as for a per-row batch, `docs/design.md:486-488`; today `expand.rs:449`), `started` (when `call` began), `finished` = `now_us()`, `status` "failed" when the parent is in `failed` (the last errors `with_retries` returned), else "succeeded", `rows_in` 1, `rows_out` = its children (0 when failed), counted from `_parent` of `children` (the `children()` batch), `rows_cached` 0, `cursor` None, `gpu_seconds` = Σ over attempts of `gpu_seconds` / parents that ran (spread evenly, so per-op sums stay right), `times: None` (the six time-split columns NULL: `__init__.pyi:375-377` "NULL for other calls"; today `times: None`, `:457`), `args: Some(args_text)`. Volume: one row per computed parent (`docs/design.md:491`, `:1451`), more than LT046's one row per chunk; at ≈ 300 B a row they ride the same node-written `fg.calls` file per interval when over 256 KB (LT046 path, no added step). unverified: the byte rate of a cheap 1→N op with many parents per second; settled by the after-rewrite measurement (README review rules). Errors: none. Rule: `__init__.pyi:373-378`. Requests: none. [est 22]
    fn call_events(&self, ctx: &Ctx, unit: &Unit, attempts: &[Attempt<YieldChunk>], failed: &[RowError],
                   children: &RecordBatch, started: i64) -> Vec<fg_store::system::CallEvent>;
}

#[async_trait]
impl Variant for ExpandOp {
    /// new: one `UnitKind::Parent` unit per chunk of missed parents (`call_args` input). Errors: as `call_args`. Rule: LT026. Requests: none. [est 14]
    async fn misses(&self, ctx: &Ctx, rows: &RecordBatch, keys: &[StoredKey]) -> Result<Vec<Unit>>;
    /// new: `call_expand` with `with_retries`, then `children`, `replaced` (handed to `Outlets::rows` with the children by `run_stage`), `entries`; counts with `Ctx::count`; then `report_call` for each of `call_events(ctx, &unit, &attempts, &failed, &children, started)` (`started = now_us()` at entry; `(attempts, failed)` as `with_retries` returns them); `Produced.call` None (as `expand.rs:394`). Errors: worker errors past retries; `DuplicateId` within the batch. Rule: §2.6, §4.2 "1→N children". Requests: ≥ 1 `call_expand` over shm. [est 32]
    async fn call(&self, ctx: &Ctx, unit: Unit) -> Result<Produced>;
    /// new: children of hit parents from the probe's entries (`__fg_index` order) as `Replayed` rows; a hit parent sends no range. Errors: `Error::Storage`. Rule: §7.3 row "InPlace" (hits come from the probe). Requests: none. [est 16]
    async fn hits(&self, ctx: &Ctx, rows: &RecordBatch, probe: &Probe) -> Result<Produced>;
    /// new: a parent that ended with no children and may have had some sends its range as a `Delete` part (with its call end); records `Hits`. Errors: none. Rule: §4.2 "1→N children". Requests: none. [est 12]
    async fn end(&mut self, ctx: &Ctx, out: &Outlets) -> Result<()>;
}
```

Sum: the `[est]` tags 374 + imports 9 = **383** lines vs budget 345 (+11%; review-15 B3: `call_events` 22, `call` +2).


## Part D: `next/crates/node/src/execution/` variant files

Sources (cited by short name): `plan/spec.md` (SP; wins), `plan/interfaces.md` (I),
`plan/open-fixes.md` (OF). Today's code: `crates/node/src/execution/stages/` (E/stages),
`crates/node/src/node/actors.rs` (N/actors), `crates/protocol/src/graph.rs` (P/graph),
`crates/graph/src/streaming/` (G/streaming).

Common path prefixes used in the code blocks below:

- `Ctx`, `NodeRuntime`: `crate::execution::runtime` (SP §7 types).
- `Variant`, `Unit`, `UnitKind`, `Produced`, `Outlets`, `StageSpec`, `Output`: `crate::execution::stage` (SP §7 types).
- `Msg` (= `fg_protocol::Msg{batch, kind, fragment}`), `Kind` (= `fg_protocol::RowKind`), `EdgeId`: re-exported by `crate::execution::edge` (SP §7 types).
- `NodePublisher`, `Trigger`: `crate::execution::publish` (SP §7 types).
- `RowError`, `StreamRequest`, `StreamCall` (also for sources), `StreamFeed`, `StreamChunk`, `StreamStart`, `YieldChunk`, `LogLine`: `crate::execution::worker` (kept, `E/worker.rs:13-165`, SP §7 types).
- `LiveLog`, `Changed`: `fg_graph::streaming::live`; `CallCursor`, `Position`, `PassRead`, `StreamRead`, `ReadOrder`, `YieldRead {index, is_resume_type, positions}`, `resume_point(&[YieldRead], limits)`: `fg_graph::streaming::cursor` (signatures-base.md `pub use cursor::{..}` and `pub struct YieldRead`).
- Protocol types (`CallPlan`, `CallRecord`, `CallStatus`, `Part`, `PartKind`, `PosRange`, `ProducerRange`, `DependsOn`, `FragmentRef`, `YieldPoint`, `Committed`, `Notice`, `NodeSpec`, `NodeKind`, `OpSpec`, `Shape`, `SourceArm`, `BY_BUCKETS`, `group_op_key`): `fg_protocol::{control, graph}` (SP 3.31-3.32, 3.37; signatures-base.md type text).
- Store types (`Tables`, `SqlEngine`, `MemTable` (DataFusion), `read::{scan, by_ids, changed_ids, Changes, DIFF_ROWS, Order}`, `sql::{ViewShape, Arm, classify}`): `fg_store::...` (signatures-store.md; `enum Changes { Rows{changed, deleted}, TooMany }`, spec 5.64).

Shared rule for every variant here (SP 7.3 `run_stage`): `run_stage` owns coverage, probes,
retries of row batches (`with_retries`), prefetch and sub-batch joining; there is no bisect.
A variant that produces rows over time (a source, an N→M call, an actor, a follower)
emits them through its own clone of `Outlets` (SP §7: `Clone`, every method `&self`),
because `Variant::call` returns one `Produced` and `end` runs only after the input ends.
`misses`, `call`, `hits` and `take` take `&self` (SP §7 `Variant`; units run concurrently);
each variant says below which fields sit behind a lock or an atomic. Edge messages with a
`Kind` (`Deleted`, `ParentEnded`, `Settled`) or whose input table matters reach a variant
through `take`; a unit built there carries its input table in the batch's schema metadata
`__fg_input` (a `Unit` has no input field). No variant here builds op-cache entries:
`Produced.entries` is always None (RowStream cells outside a loop are `RowOp::with_stream`'s,
part C; streams, views, writers, `.of` and actors are not in the op cache).

---

### `next/crates/node/src/execution/stream.rs`
Budget 550 (I §1.2), from `E/stages/stream.rs` (1,353), `E/stages/stream/call.rs` (692), `E/stages/source.rs` (340), `E/stages/feed.rs` (759), `E/stages/loop_rows.rs` (450). One line: `StreamOp`, the one variant for `Shape::{Stream, Reduce, Value, RowStream, ExpandStream, Source}` (I §6.1 row "`fg.op(fn)` shapes", CT §2.6 "the one list"), with `by=` buckets and DDP groups.

```rust
/// kept: E/stages/stream.rs:53. A stream parameter: the parameter, the table it reads, and the Column passed (name, struct fields), if any. Requests: none. [est 6]
#[derive(Clone)]
pub struct StreamArg { pub param: String, pub table: String, pub column: Option<(String, Vec<String>)> }

/// kept: E/stages/stream.rs:59. The stream arguments of a call node, in parameter order (`ArgValue::Stream`). Requests: none. [est 18]
pub fn stream_args(node: &NodeSpec) -> Vec<StreamArg>;

/// kept: E/stages/stream.rs:81. Values of a node's `ArgValue::Value` arguments as one row (one column per parameter), read through `Ctx::value(node) -> Result<(Key, RecordBatch)>` (part C runtime.rs) from the result blobs the lease names (`LeaseSpec.values`, risks-fieldgraph R7b). Errors: `NotFound` when a blob is missing. Requests: ≤ 1 node↔store GET per Value not in the disk cache. [est 18]
pub async fn resolve_values(ctx: &Ctx, node: &NodeSpec) -> Result<Option<RecordBatch>>;

/// kept: E/stages/feed.rs:68. Which rows of each stream one call sees: all, a `by=` bucket, or a DDP rank (raw row i with i mod ranks == rank, complete groups only). Requests: none. [est 5]
#[derive(Clone, Copy, Debug)]
pub enum Select { All, Bucket { index: u32 }, Rank { rank: u32, ranks: u32 } }

/// new: Where a stream parameter's rows come from: produced in this job (the stage's own `LiveLog`, which later reads of evicted segments serve from committed fragments, I §2.4 `LiveLog::committed`), or an input not written in the job at its leased version. Requests: none. [est 5]
#[derive(Clone)]
pub enum Source { Live { table: String, log: Arc<LiveLog> }, Fixed { table: String, version: u64 } }

/// kept: E/stages/feed.rs:59. One stream parameter of a call: its name, its source and the Column it passes. Requests: none. [est 5]
#[derive(Clone)]
pub struct Param { pub name: String, pub source: Source, pub column: Option<(String, Vec<String>)> }

/// kept: E/stages/feed.rs:86. The `by=` bucket of a row from the hash of its key (`BY_BUCKETS` = 4096, `P/graph.rs:602`). Requests: none. [est 3]
pub fn bucket_of(h: &Key) -> u32;

/// kept: E/stages/stream.rs:178. Rows of a batch grouped by their `by=` bucket, in table order within each bucket (`hash_row_values` of the `by` column). Errors: `Storage` on an Arrow take failure. Requests: none. [est 20]
fn split_by_bucket(batch: &RecordBatch, by: &str) -> Result<Vec<(u32, RecordBatch)>>;

/// new (replaces `E/stages/feed.rs:136` `CallFeed`): the rows one call reads, per (parameter, pass): live passes read the bucket's `LiveLog`, fixed passes scan the leased version in `_pos` order; skipped rows (failed `retries` times) are left out. Requests: none (fields). [est 10]
pub struct CallFeed {
    tables: Arc<Tables>,
    params: Vec<Param>,
    select: Select,
    /// `_id`s skipped after failing `retries` times (`CallCursor.skipped`).
    skipped: HashSet<String>,
    /// Raw rows each (parameter, pass) has read from its source.
    raw: std::sync::Mutex<BTreeMap<(String, u64), u64>>,
    /// (version read, rows handed out, reached the end) per (parameter, pass): the call's cursor.
    info: std::sync::Mutex<BTreeMap<(String, u64), (u64, u64, bool)>>,
    /// Set when the call is replaced (rewind, cancel): every read, waiting or later, ends its pass.
    cancelled: tokio::sync::watch::Sender<bool>,
}

impl CallFeed {
    /// new: A feed over `params` seen through `select`, skipping `skipped`. Requests: none. [est 8]
    pub fn new(tables: Arc<Tables>, params: Vec<Param>, select: Select, skipped: HashSet<String>) -> Self;
    /// kept: E/stages/feed.rs:284. Raw rows read so far of `param`'s first pass (for the rewind check). Requests: none. [est 4]
    pub fn raw_read(&self, param: &str) -> u64;
    /// new: The call's read positions now, one `Position` per (parameter, pass), and the `CallCursor` they make. Requests: none. [est 12]
    pub fn cursor(&self) -> (Vec<Position>, CallCursor);
    /// kept: E/stages/feed.rs:264. Ends every pass; a waiting read returns `None`. Requests: none. [est 3]
    pub fn cancel(&self);
    /// new: Rows of a fixed source from `offset` in pass `pass`: `scan(ds, columns, None, Order::Pos)` over the leased dataset, skipping `offset` rows. Errors: `VersionGone` when the leased version was collected (OF §3.1 4c.9 rule 1 says gc spares it). Requests: 1 node↔store ranged GET per 16 MiB block not in the block cache. [est 20]
    async fn read_fixed(&self, table: &str, version: u64, pass: u64, offset: u64) -> Result<Option<RecordBatch>>;
    /// kept: E/stages/feed.rs:569. Applies `select` and `skipped` to a raw batch starting at raw offset `raw_start`, and shapes it to `_id` plus user columns (or `_id` plus `value` for a Column, `:598`). Requests: none. [est 18]
    fn select_rows(&self, p: &Param, raw_start: u64, b: &RecordBatch) -> Result<RecordBatch>;
}

/// kept: E/stages/feed.rs:635. The worker's reads of a call's streams (`StreamFeed` trait, `E/worker.rs:93`). Requests: none (in memory) for live passes; see `read_fixed` for fixed ones. [est 22]
impl StreamFeed for CallFeed {
    fn read(&self, param: &str, pass: u64, offset: u64) -> BoxFuture<'_, Result<Option<RecordBatch>>>;
}

/// new: Where one call starts, from `CallPlan` (decided at planning by `resume_rule`, I §2.4) or from memory after a failed attempt (`resume::last_resume`). Requests: none. [est 6]
enum Start {
    Fresh,
    /// Continue or rewind (design §3.5): yields after `point.pos` are withdrawn first (`resume::drop_after`).
    Resume { point: YieldPoint, value: RecordBatch, starts: Vec<StreamStart> },
    /// The bucket's committed yields stand (call key hit): nothing runs; readers read them committed.
    Hit,
}

/// new: One call of the op: the single call, or one `by=` bucket. Requests: none. [est 14]
struct Bucket {
    /// `by=` bucket (0 without `by=`).
    index: u32,
    /// `new_call_id()`, the `_call` of its yields and the `CallRecord.id`.
    call_id: String,
    /// `derive(plan.call_key, index, BY_BUCKETS)` (fg-graph `keys.rs`, I §2.4); `plan.call_key` without `by=`.
    key: Key,
    start: Start,
    /// Per stream parameter: this bucket's rows of the job's live input (one log per parameter).
    logs: BTreeMap<String, Arc<LiveLog>>,
    /// The call's task was spawned.
    running: bool,
    /// Rows routed to this bucket (`CallRecord.rows_in`).
    rows_in: u64,
}

/// new: How one call ended, returned by its task to `end`. Requests: none. [est 7]
struct Ended {
    bucket: u32,
    status: CallStatus,
    rows_out: u64,
    /// The return value (N→1, Value): column `value`, one row.
    result: Option<RecordBatch>,
    cursor: CallCursor,
    errors: Vec<RowError>,
}

/// new: the one DDP group type of streams and actors (joins `E/stages/stream/call.rs:456` and `E/stages/actor.rs:256`, dedup D3): rank 0's yields are the call's, the other ranks run alongside as tasks. An actor's group also holds its call rows, its log index and the ranks' done channel (`actor: Some`). Requests: none. [est 9]
pub(crate) struct Group {
    pub lead: Box<dyn StreamCall>,
    pub others: tokio::task::JoinSet<Box<dyn StreamCall>>,
    pub started: std::time::Instant,
    pub abort: tokio::sync::watch::Sender<bool>,
    pub actor: Option<(Arc<crate::execution::actor::CallRows>, u64 /* at */, tokio::sync::mpsc::Receiver<std::result::Result<(), String>> /* ranks */)>,
}

impl Group {
    /// kept: E/stages/stream/call.rs:624 and E/stages/actor.rs:270 joined. Stops every rank; `kill` ends their processes (`StreamCall::abort`), since a rank blocked in a collective never returns (US026: a DDP group restarts whole). Requests: node↔worker 1 abort or close per rank. [est 16]
    pub(crate) async fn stop(self, kill: bool);
}

/// new: The variant of every streaming shape. `misses`/`call` take `&self` (part C stage.rs `Variant`), so the mutable state is behind locks: `buckets` (a `std::sync::Mutex`, never held across an await), `calls` (a `tokio::sync::Mutex`, taken by `call` to spawn and by `end` to join), `rows_in` (an atomic). Requests: none (fields). [est 21]
pub struct StreamOp {
    /// The lease context, for the spawned `drive` tasks (`variant(ctx: &Arc<Ctx>, ..)`, part C runtime.rs).
    ctx: Arc<Ctx>,
    node: Arc<NodeSpec>,
    op: Arc<OpSpec>,
    shape: Shape,
    plan: CallPlan,
    /// The yields or Value table (`Output::Table`/`Output::Yields`), None for an unstored Value.
    table: Option<String>,
    streams: Vec<StreamArg>,
    /// The annotation of the `resume=` parameter (kept, `E/stages/stream.rs:367-372`).
    resume_type: Option<String>,
    values: Option<RecordBatch>,
    buckets: std::sync::Mutex<BTreeMap<u32, Bucket>>,
    calls: tokio::sync::Mutex<tokio::task::JoinSet<Result<Ended>>>,
    /// The feedback loop this node is in (`loops.rs`), for `RowStream`/`ExpandStream` calls that stop when the loop's returning calls have returned.
    in_loop: Option<Arc<crate::execution::loops::LoopState>>,
    /// The writer this op is in a writers table (`WriterRows::Node`), from `GraphIndex::writer_of`.
    scope: Option<crate::execution::expand::Scope>,
    /// Covering versions of the inputs read, from `Committed` notices (`resume::Covering`).
    covering: Arc<std::sync::Mutex<crate::execution::resume::Covering>>,
    /// This variant's own clone, taken (dropped) by `end` (part C `Variant::end`: the variant drops its clones there).
    out: Option<Outlets>,
    rows_in: std::sync::atomic::AtomicU64,
}

impl StreamOp {
    /// new: Builds the variant from the stage spec and the call's `CallPlan` (`JobPlan.calls[node]`). Errors: `Planning` when the node is not a call or has no call plan (kept texts, `E/stages/stream.rs:352-361`). Requests: none. [est 28]
    pub fn new(ctx: &Arc<Ctx>, spec: &StageSpec, index: &GraphIndex<'_>, loops: &crate::execution::loops::Loops, out: Outlets) -> Result<StreamOp>;
    /// new: The bucket `b` in the locked map, created on first use with its `Start` from `plan.resume[b]` (Continue/Rewind), `plan.hits` (Hit) or Fresh, and one `LiveLog` per stream parameter (`LiveLog::new(table, &ctx.memory)`). Requests: none. [est 22]
    fn bucket<'a>(&self, buckets: &'a mut BTreeMap<u32, Bucket>, b: u32) -> &'a mut Bucket;
    /// new: Takes bucket `b` out of the map's running state (marks `running`) and spawns its `drive` task into `calls` with a clone of `self.ctx`; a `Hit` bucket spawns nothing. Requests: none. [est 12]
    fn spawn(&self, calls: &mut tokio::task::JoinSet<Result<Ended>>, b: &mut Bucket);
    /// kept: E/stages/stream/call.rs:397 (`attempt` setup). Starts one `StreamCall` per rank (`StreamRequest{rank, ranks, partition: b mod by, seed, resume, starts, feed}`) or, for `Source`, one `start_source` call (also a `StreamCall`). Errors: `Worker` when a rank's process is not back (the attempt fails). Requests: node↔worker 1 `start_stream` per rank, in parallel (or 1 `start_source`). [est 25]
    async fn start(ctx: &Ctx, op: &OpSpec, node: &NodeSpec, b: &Bucket, plan: &CallPlan, feed: Arc<CallFeed>, values: Option<RecordBatch>) -> Result<Group>;
    /// new (from `E/stages/stream/call.rs:5` `run_call` and `:397` `attempt`): one call to its end. Loop: next chunk of rank 0 → `yield_rows` → `Outlets::write` with `DependsOn::Rows` for the input positions read; a failed attempt retries from `resume::last_resume` (with `resume=`) or from the start after `resume::drop_after` of its yields; a row failing `retries` times is skipped (`CallCursor.skipped`); a live input edited before what the call read rewinds it (`rewind_limits`); with `timeout=` no chunk from any rank for `timeout` restarts the group (`stall_error`); cancel and loop end (`LoopState::done`) close it. Errors: the call's last error after `retries` attempts (`Ended.status = Failed`), `Cancelled`. Requests: node↔worker 1 `next` per chunk; publishes through `NodePublisher` (none of its own). [est 75]
    async fn drive(ctx: Arc<Ctx>, op: Arc<OpSpec>, node: Arc<NodeSpec>, plan: CallPlan, b: Bucket, values: Option<RecordBatch>, resume_type: Option<String>, out: Outlets, in_loop: Option<Arc<crate::execution::loops::LoopState>>, covering: Arc<std::sync::Mutex<crate::execution::resume::Covering>>) -> Result<Ended>;
    /// kept: E/stages/stream/call.rs:648. A chunk's rows with their system columns: `_id` (`key="id"`: the yielded id through `expand::rows_from_entries`, part C; else `<_call>:<index>`), `_pos` = [p] with p = the bucket's producer range start + yield index (spec 3.35: a top-level row's `_pos` is [p]; `resume::yield_pos`), `_call`, `_cursor` (`resume::cursor_column`, filled once the covering versions are known, I §5.4); for a writer of a writers table, then `expand::Scope::apply` (part C) (`<name>:<id>`, `_source`, [rank] ++ `_pos`). Errors: `Storage` on a column build. Requests: none. [est 30]
    fn yield_rows(chunk: &StreamChunk, b: &Bucket, plan: &CallPlan, first_index: u64, cursor: &CallCursor, covering: &BTreeMap<String, u64>) -> Result<RecordBatch>;
    /// kept: E/stages/stream.rs:296. For each live input edited at or before what the call has read (`LiveLog::changed_since(epoch)`, `CallFeed::raw_read`): the `(parameter, offset)` to rewind to. Requests: none. [est 18]
    fn rewind_limits(feed: &CallFeed, live: &mut [(String, Arc<LiveLog>, tokio::sync::watch::Receiver<u64>, u64)]) -> Vec<(String, u64)>;
    /// new (OF §4.2 US002): an N→1 or Value return: Arrow IPC (as `.result` reads it), hashed with `Hasher`, added as a `blobs.lance` part (`Trigger::BlobPack`, its own publish) when ≤ 256 KB, else `Blobs::put_pack` by the node; returns the hash for `CallRecord.result_blob`. Errors: `Storage` on IPC encode or PUT. Requests: ≤ 256 KB: 1 `Publish` node↔coordinator; else 1 node↔store PUT (multipart over 16 MiB). [est 18]
    async fn put_value(ctx: &Ctx, value: &RecordBatch) -> Result<Key>;
    /// new: The call's `CallRecord` (kept fields, `P/control.rs:52`, + `rows_cached` from OF §4.3 UD002), sent with `NodePublisher::call_end`. Requests: none (rides the next publish). [est 12]
    fn call_record(&self, ctx: &Ctx, e: &Ended, result_blob: Option<Key>) -> CallRecord;
    /// new: The bucket index a `Unit{kind: Stream}` names (column `__fg_bucket: UInt32`, one row). Requests: none. [est 4]
    fn unit_bucket(u: &Unit) -> u32;
}

/// kept: E/stages/stream.rs:1260. The `RowError` of a group that sent nothing for `timeout=` (UA025). Requests: none. [est 10]
fn stall_error(t: std::time::Duration) -> RowError;

/// kept: E/stages/stream.rs:1230, :1242 (merged). The `RowError` of a rank whose process died; the group restarts from its last yield. Requests: none. [est 10]
fn rank_died(e: &Error) -> RowError;

/// kept: E/stages/stream.rs:1272, :1284 (merged). Read positions and the failing row's `_id` from a chunk's `positions` JSON (`StreamChunk.positions`). Requests: none. [est 12]
fn chunk_positions(s: &str) -> (Vec<Position>, Option<String>);

#[async_trait]
impl Variant for StreamOp {
    /// Stream, Reduce: the rows go into each bucket's `LiveLog` (split by `by=` bucket first); returns one `Unit{kind: Stream}` per bucket that has its first rows now. RowStream (inside a loop only; outside one it is `RowOp::with_stream`, runtime.rs `variant`), ExpandStream: one `Unit{kind: Rows}` / `Unit{kind: Parent}` per row (the probes were done by `run_stage`). Source, Value: called once with an empty batch (part C run_stage step 0), returns one `Unit{kind: Stream}`. Locks `buckets` (no await while held); `rows_in` by `fetch_add`. Requests: none. [est 30]
    async fn misses(&self, ctx: &Ctx, rows: &RecordBatch, keys: &[StoredKey]) -> Result<Vec<Unit>>;
    /// Stream units: locks `buckets` then `calls`, spawns the bucket's `drive` task and returns an empty `Produced` (`entries: None`; its yields go through `out`). Rows/Parent units (RowStream, ExpandStream): spawns one per-row call (`StreamRequest.row`), whose cells (`Outlets::cells`) or children (`Outlets::write`) go through `out`. Requests: none here (see `drive`). [est 22]
    async fn call(&self, ctx: &Ctx, unit: Unit) -> Result<Produced>;
    /// Override (part C `take`): `Deleted`, `ParentEnded` and `Settled` messages of a stream input go to its bucket logs (`LiveLog::push(&Msg)`, split by `by=` bucket) and return `Some(vec![])`; row messages return None (coverage, probes, `misses`). Requests: none. [est 8]
    async fn take(&self, ctx: &Ctx, input: &str, msg: &Msg) -> Result<Option<Vec<Unit>>>;
    /// Not overridden: streaming calls are not probed per row (hits are per call, `CallPlan.hits`), and in-loop `RowStream`/`ExpandStream` calls are not cached on their own (the loop is cached whole, `E/stages/loop_rows.rs:1-4`); the default `hit_cells` never runs for this variant. `Produced.entries` is always None. [est 0]
    // async fn hits(&self, ctx: &Ctx, rows: &RecordBatch, probe: &Probe) -> Result<Produced>;  (default)
    /// Closes every bucket's logs (the input ended), awaits every call task, puts return values (`put_value`), sends each `CallRecord` (`NodePublisher::call_end`; a `Succeeded` record is a dependent part, I §5.4), reports progress. Errors: the first call's error after all calls ended (kept, `E/stages/stream.rs:416-456`). Requests: the `Publish`es of `NodePublisher` (none of its own). [est 25]
    async fn end(&mut self, ctx: &Ctx, out: &Outlets) -> Result<()>;
}
```

Sum: the `[est]` tags = **611** lines vs budget 550 (+11%).

---

### `next/crates/node/src/execution/resume.rs`
Budget 310 (I §1.2), from `E/stages/stream/call.rs:292-394`, `E/stages/stream.rs:1128-1186`, `:1293-1353`, `E/stages/actor.rs:1028-1066`. One line: `_cursor`, `resume=` per bucket, in-job rewinds, `drop_after` (I §1.2 row `execution/resume.rs`).

```rust
/// Builds the `_cursor` cell of one yield: a list of structs (`param`, `table`, `version`, `pass`, `offset`, design §8) from `cursor`, each pass's `version` replaced by `covering[table]` for a live input (the version holding every row it read, I §5.4; `E/stages/stream.rs:1295` `cursor_array`). Errors: none (panics never; a table missing from `covering` keeps the pass's own version). Requests: none. [est 32]
pub fn cursor_column(cursor: &CallCursor, covering: &BTreeMap<String, u64>) -> ArrayRef;

/// From `NodePublisher::last_pending`, else `CallPlan.resume` (no request; SP 7.17, §7 types `last_resume`): the last yield of the `resume=` type of call `call_id` of bucket `bucket` and its row: first the newest one not yet acked (`ctx.publisher.last_pending(call_id)`), else `CallPlan.resume[bucket]` read back from its fragment (`committed_yield`). SP §7 names only `last_resume`; the bucket and call id are needed because one `CallPlan` holds every bucket's resume point. Errors: `VersionGone` when the yields version was collected (OF §3.1 4c.9 says gc spares it). Requests: none to the coordinator; from `CallPlan.resume`: 1-2 node↔store ranged GETs (fragment tail and page) unless block-cached. [est 30]
pub async fn last_resume(ctx: &Ctx, plan: &CallPlan, bucket: u32, call_id: &str) -> Result<Option<(YieldPoint, RecordBatch)>>;

/// Delete part for rows already published (E/stages/stream/call.rs:332-394), the stage-side helper over `Outlets::drop_after(call, pos)` and `NodePublisher::drop_after(call, pos) -> Option<Part>` (part C stage.rs, publish.rs) returning the part it queued (None when every withdrawn row was unsent) (one rule, two entry points; SP 7.16, §7 types `drop_after(ctx, table, call, pos) -> Part`, here `Option` because nothing may have been sent): withdraws the yields of `call` in `table` after `pos`: rows still in the stage's open base file are dropped by `Outlets::drop_after`, rows handed to the publisher but unsent by `NodePublisher::drop_after`; sent ones by a `PartKind::Delete` part `PosRange{lo: [pos + 1], hi: [producer range end], call: Some(call)}` (`pos` is the first `_pos` element, spec 3.35; spec 5.20), whose seq is above the withdrawn rows' (I §2.6 `drop_after`, US014, US015, US026, US084). Errors: `Planning` when the lease holds no producer range for `table`. Requests: none (the part rides the next `Publish`). [est 25]
pub async fn drop_after(ctx: &Ctx, out: &Outlets, table: &str, call: &str, pos: u64) -> Result<Option<Part>>;

/// kept: E/stages/stream.rs:367-372. The annotation of the op's `resume=` parameter: the yield type a call resumes from. Requests: none. [est 8]
pub fn resume_type(op: &OpSpec) -> Option<String>;

/// kept: E/stages/stream.rs:1293. One `_cursor` entry: the position, the table read, the version. Requests: none. [est 1]
pub type CursorEntry = (Position, String, u64);

/// kept: E/stages/stream.rs:1329. The entries of row `row` of a `_cursor` column. Requests: none. [est 22]
pub fn cursor_entries(col: &ArrayRef, row: usize) -> Vec<CursorEntry>;

/// kept: E/stages/stream.rs:920. A call's own read positions from cursor entries: drops entries of parameters it does not read (a `store=False` input's producer positions). Requests: none. [est 10]
pub fn own_positions(entries: Vec<CursorEntry>, streams: &[crate::execution::stream::StreamArg]) -> Vec<Position>;

/// new: Where each stream parameter starts when a call resumes at `positions` (one `StreamStart` per parameter at its last pass). Requests: none. [est 10]
pub fn starts(positions: &[Position]) -> Vec<StreamStart>;

/// new: The `_pos` of yield `index` of a call whose producer range starts at `start`: [start + index] (spec 3.35; an actor log row k is [k], start 0). Requests: none. [est 5]
pub fn yield_pos(start: u64, index: u64) -> Vec<i64>;

/// new: The `_pos` range this lease produces `table` under for `producer`, from `LeaseSpec.positions[table]` (`LeasedRange.range`). Errors: `Planning` when absent. Requests: none. [est 12]
pub fn producer_range(ctx: &Ctx, table: &str, producer: &str) -> Result<std::ops::Range<u64>>;

/// new: Reads the row a committed `YieldPoint` names: `Tables::read_fragment(table, body[point.fragment], &[point.pos])` (the manifest entry in the lease body; spec 3.35, 7.17). Errors: `NotFound` when the row is gone (withdrawn), `VersionGone`. Requests: 1-2 node↔store ranged GETs, 0 when block-cached. [est 30]
async fn committed_yield(ctx: &Ctx, table: &str, point: &YieldPoint) -> Result<Option<RecordBatch>>;

/// new: The resume-type yields of one running call, kept in memory for in-job rewinds (design §3.5 rewind): index and read positions. Holds only `resume=`-typed yields since the call started. Requests: none. [est 6]
pub struct ResumeLog { points: Vec<(u64, Vec<Position>)>, resume_type: Option<String> }

impl ResumeLog {
    /// new: Empty log for a call with this `resume=` type. Requests: none. [est 3]
    pub fn new(resume_type: Option<String>) -> Self;
    /// new: Records the yields of a chunk whose `type` is the resume type, with the positions at that yield. Requests: none. [est 10]
    pub fn push(&mut self, first_index: u64, rows: &RecordBatch, positions: &[Position]);
    /// kept: G/streaming/cursor.rs:149 `resume_point` over the kept points. The last resume-type yield whose positions are all before `limits` (parameter, offset); None: rewind to the start. Requests: none. [est 12]
    pub fn before(&self, limits: &[(String, u64)]) -> Option<(u64, Vec<Position>)>;
}

/// new: In-job rewind of a running call (a live input row it read was edited, design §3.5): picks `ResumeLog::before(limits)`, reads its value (`last_pending` or the stage's own emitted rows), withdraws later yields with `drop_after`, and returns where to restart; None restarts the call from its first yield. Errors: from `drop_after`. Requests: none (parts ride the next `Publish`). [est 25]
pub async fn rewind(ctx: &Ctx, table: &str, call: &str, start: u64, log: &ResumeLog, limits: &[(String, u64)]) -> Result<Option<(u64, RecordBatch, Vec<StreamStart>)>>;

/// new: Covering versions per (input table, producer): from every `Committed` notice (full or header only, I §2.2 `Committed.ranges`), the version at which each producer's rows through `hi` are committed. A yield's `_cursor` is written once every position it names is covered (I §5.4 "A node writes a file with `_cursor` values only once it has the covering version"). Requests: none. [est 6]
#[derive(Default)]
pub struct Covering { versions: BTreeMap<(String, String), Vec<(u64, u64)>> }

impl Covering {
    /// new: Takes one notice's ranges (`ProducerRange{table, producer, lo, hi}`, `Committed.ranges`) at `c.version`. Requests: none. [est 10]
    pub fn observe(&mut self, c: &Committed);
    /// new: The covering version per table for these reads (table, producer, last `_pos` read), or None while one is not committed yet. Requests: none. [est 14]
    pub fn covering(&self, reads: &[(String, String, u64)]) -> Option<BTreeMap<String, u64>>;
}
```

Sum: 271 lines vs budget 310 (−13%).

---

### `next/crates/node/src/execution/loops.rs`
Budget 250 (I §1.2), from `E/runtime.rs:64-65`, `:385-401`, `:812-816`, `:1180-1210` (`returning_calls`, `watch_loop`, `loop_done`, `loop_logs`) and `E/stages/loop_rows.rs:44-68`. One line: feedback loops (design §3.10): which calls return, when the never-returning calls stop, the loop's live inputs and its one call record. The loop-key hit (`skip_finished_loops`, `E/runtime.rs:605-640`) moves to the coordinator's planning (C `streaming.rs` "loop plans, call hits", I §1.2); the node gets only loops that run.

```rust
/// new (from E/runtime.rs:64): The state of one running loop on this node: its plan, its returning calls and their end, and the "done" signal its endless calls stop on. Requests: none. [est 10]
pub struct LoopState {
    pub plan: LoopPlan,
    /// Member calls that return (not `RowStream`/`ExpandStream` endless readers), with the members that feed them (kept, `E/runtime.rs` `returning_calls`).
    returning: Vec<(String, Vec<String>)>,
    /// Members whose calls have ended (succeeded or failed).
    finished: tokio::sync::watch::Sender<BTreeSet<String>>,
    /// Set once the returning calls have returned: endless calls stop (kept rule, `E/runtime.rs:1190-1203`).
    done: tokio::sync::watch::Sender<bool>,
    /// Rows the loop's members produced (`CallRecord.rows_out` of the loop record).
    rows_out: std::sync::atomic::AtomicU64,
}

impl LoopState {
    /// new: State for `plan` with its returning members from the graph. Requests: none. [est 8]
    pub fn new(plan: LoopPlan, index: &GraphIndex<'_>) -> Arc<Self>;
    /// new: Marks member `node`'s call ended and re-evaluates `done`. Requests: none. [est 6]
    pub fn finished(&self, node: &str, rows_out: u64);
    /// kept: E/runtime.rs:394-401 `loop_done`. Resolves once the loop's never-returning calls should stop. Requests: none. [est 6]
    pub async fn done(&self);
    /// new: Whether `node` is a member. Requests: none. [est 3]
    pub fn contains(&self, node: &str) -> bool;
    /// kept: E/runtime.rs:1180-1205 `watch_loop`, as a pure check: done when some returning call finished and every running member is fed only by finished members or itself, or when none is running. Requests: none. [est 22]
    fn evaluate(&self, finished: &BTreeSet<String>) -> bool;
}

/// kept: E/runtime.rs `returning_calls`. The members of a loop whose calls return, each with the members it reads (Tarjan SCC from `fg_graph::loops`, reused). Requests: none. [est 25]
pub fn returning_calls(index: &GraphIndex<'_>, members: &BTreeSet<String>) -> Vec<(String, Vec<String>)>;

/// new: The loops of one lease, by member node. Requests: none. [est 4]
pub struct Loops { by_node: BTreeMap<String, Arc<LoopState>> }

impl Loops {
    /// new: One `LoopState` per `JobPlan.loops` entry that has a member among this lease's stages (a loop runs on one node, design.md §10 "loops on one node"). A `follow=True` job's loops never set `done` (kept, `E/runtime.rs:812`). Requests: none. [est 14]
    pub fn new(plan: &JobPlan, index: &GraphIndex<'_>, stages: &[String]) -> Self;
    /// new: The loop holding `node`. Requests: none. [est 3]
    pub fn of(&self, node: &str) -> Option<Arc<LoopState>>;
    /// new: Every loop, for the runtime's end of lease. Requests: none. [est 3]
    pub fn all(&self) -> impl Iterator<Item = &Arc<LoopState>>;
}

/// new (from E/runtime.rs `live_logs` for loop members, `:820-830`, and `E/stages/loop_rows.rs:44`): the edges inside a loop. A back edge (from a member to an earlier member) is `EdgeKind::Stored` (spills, never blocks), so a cycle cannot deadlock on full `Bounded` edges (I §6.6 "execution: … no deadlock"); others keep their kind. Requests: none. [est 22]
pub fn loop_edge_kinds(index: &GraphIndex<'_>, state: &LoopState) -> Vec<(EdgeId, crate::execution::edge::EdgeKind)>;

/// new: The stream parameters of a member read live: each member input produced inside the loop is a `stream::Source::Live` over the input's `LiveLog`, every other one is `Source::Fixed` at its leased version (kept rule, `E/stages/loop_rows.rs:44-68`). Requests: none. [est 22]
pub fn live_params(ctx: &Ctx, streams: &[crate::execution::stream::StreamArg], logs: &BTreeMap<String, Arc<LiveLog>>) -> Vec<crate::execution::stream::Param>;

/// new: The loop's one `CallRecord` (key `LoopPlan.key`, status from the members' ends): a loop is cached as a whole (design §3.10), so a later run with the same key is a hit at planning. Sent with `NodePublisher::call_end` once every member ended. Requests: none (rides the last publish of the lease). [est 18]
pub fn loop_record(ctx: &Ctx, state: &LoopState, status: CallStatus) -> CallRecord;

/// new: Waits for every member of `state` to end, then sends `loop_record`. Called by the runtime per loop. Errors: `Cancelled`. Requests: none of its own. [est 18]
pub async fn finish_loop(ctx: Arc<Ctx>, state: Arc<LoopState>) -> Result<()>;
```

Sum: 184 lines vs budget 250 (−26%). FLAG: under budget because the loop-key hit (`skip_finished_loops`, ≈ 40 lines) moved to the coordinator's planning (I §1.2 C `streaming.rs` "loop plans, call hits") and per-row loop calls are `StreamOp` (`RowStream`, `ExpandStream`), per the one list (I §6.1); no item is missing.

---

### `next/crates/node/src/execution/follow.rs`
Budget 260 (I §1.2), from `E/stages/table.rs:1389-1530` (`follow_edits`, `settle`, `reread`) and `E/stages/view.rs:731-768` (`run_followed`). One line: `follow=True`, settle markers, followed-view diff and deletes (I §1.2; I §6.6 row "followed set-based views").

```rust
/// new (from E/stages/table.rs:1389 `follow_edits`): turns the `Committed` notices of one followed editable table (read live inside graphs too, C7) into edge messages in commit order: the full old rows of deleted and updated `_id`s as `Kind::Deleted` (C2, `E/stages/table.rs:1410-1423`), the written rows as `Kind::Fresh`, then `Kind::Settled(version)`. Requests: none (fields). [est 10]
pub struct Follower {
    table: String,
    /// The version whose rows readers have now.
    version: u64,
    /// That version, open (held from the lease or the previous notice; I §2.2 `Committed.fragments`).
    held: Option<lance::Dataset>,
    notices: tokio::sync::broadcast::Receiver<fg_protocol::Notice>,   // SP 3.32: one notice type, with its body
    out: Outlets,
}

impl Follower {
    /// new: A follower from the table's leased version (`LeaseSpec.inputs[table]`). Errors: `Planning` when the table is not in the lease's inputs. Requests: none (`Tables::open` from the lease's manifest, no GET, I §2.2 `InputHead`). [est 12]
    pub async fn new(ctx: &Ctx, table: &str, out: Outlets) -> Result<Self>;
    /// new: Until cancel or `JobDone`: per notice of `table` (own job's own writes skipped: they already flowed on edges), `changes`, `send_old`, `send_new`, then `Settled(version)`; a lagged broadcast or a `Changes::TooMany` diff re-sends everything (`reread`, spec 5.64). Errors: `Cancelled`; `Storage` from reads. Requests: per notice: 0 when `Committed.fragments` and `rows` are inline (≤ 256 KiB), else 1 node↔coordinator `head` (I §3.3); plus reads below. [est 40]
    pub async fn run(mut self, ctx: Arc<Ctx>) -> Result<()>;
    /// new: Opens the notice's version from the held manifest plus the delta (`Tables::apply_delta`, the same call host.rs `on_committed` uses, SP 3.36; dedup C10) and diffs it against `held` with `changed_ids` (bounded by `DIFF_ROWS`, OF §3.1 4a). Requests: node↔store reads of the changed fragments' `_id`/hash pages only (block cache first). [est 25]
    async fn changes(&mut self, ctx: &Ctx, c: &Committed) -> Result<(lance::Dataset, fg_store::tables::read::Changes)>;
    /// new: Sends the full old rows of `ids` from the held version as `Kind::Deleted`, in batches of 1,000 (`by_ids`, kept from `E/stages/table.rs:1410-1423`). Requests: node↔store GETs of those rows' pages. [est 14]
    async fn send_old(&self, old: &lance::Dataset, ids: &StringArray) -> Result<()>;
    /// new: Sends the written rows of `ids` from the new version as `Kind::Fresh` (or from `Committed.rows` when inline). Requests: 0 inline, else node↔store GETs of those rows' pages. [est 14]
    async fn send_new(&self, new: &lance::Dataset, ids: &StringArray, inline: Option<RecordBatch>) -> Result<()>;
    /// kept: E/stages/table.rs:1500 `reread`. Every row of `held` as `Kind::Deleted`, then every row of the new version as `Kind::Fresh`. Requests: one scan of each version. [est 20]
    async fn reread(&mut self, new: lance::Dataset) -> Result<()>;
    /// new (spec 3.38): the follower of a system table (`fg.calls`, `fg.errors`, `fg.logs`) a `follow=True` lease reads live: per `Committed` of its backing table carrying `added`, the added rows as `Kind::Fresh` (the job's own rows included: they reach the table only by the coordinator's commit), then `Settled(version)`; a notice with `added: None` (a maintenance version) sends nothing; fg.calls follows `system/calls_recent.lance`, so a record moved to `calls.lance` is not sent again. No diff and no `Deleted` (the tables are append-only). Errors: `Cancelled`; `Storage` from reads. Requests: 0 when `Added.rows` is inline (≤ 256 KiB), else 1 node↔store GET per added fragment (block cache first). [est 22]
    pub async fn run_appended(mut self, ctx: Arc<Ctx>) -> Result<()>;
}

/// new: Settle markers per (stage, generation), voided on re-lease (I §2.2 `RowKind::Settled`, US090): per followed table, the newest version whose edits and cells every path to this stage has settled. Requests: none. [est 6]
pub struct Settles { generation: u64, inputs: BTreeMap<String, tokio::sync::watch::Sender<Option<u64>>> }

impl Settles {
    /// new: One watch per followed table, none settled. Requests: none. [est 6]
    pub fn new(generation: u64, followed: &[String]) -> Self;
    /// new: A `Settled(version)` for `table` arrived on every input path of the stage; markers of another generation are ignored. Requests: none. [est 8]
    pub fn mark(&self, generation: u64, table: &str, version: u64);
    /// new: The watch of `table`. Errors: `Planning` when not followed. Requests: none. [est 5]
    pub fn receiver(&self, table: &str) -> Result<tokio::sync::watch::Receiver<Option<u64>>>;
}

/// new (from E/stages/table.rs:1465 `settle`): what a column stage does with a `Settled(v)` marker before passing it on: flushes its pending cells (`NodePublisher::flush`, `Trigger::ReaderWaits`) and returns the version of `table` holding them (the highest acked version, `PublishAck.versions`), which it forwards as `Settled`. Requests: 1 `Publish`/`Published` node↔coordinator when cells are pending, else none. [est 18]
pub async fn settle_through(ctx: &Ctx, table: &str, version: u64) -> Result<u64>;

/// new (from E/stages/view.rs:731 `run_followed`): a set-based view of a `follow=True` job: waits until each followed input settled once, computes, and on each later settled set of versions diffs against the last result (I §6.6). Requests: none (fields). [est 8]
pub struct FollowedView {
    settled: Vec<(String, tokio::sync::watch::Receiver<Option<u64>>)>,
    last: Option<BTreeMap<String, u64>>,
    /// The view's last result: its committed version (stored view) or the (`_id`, row hash with `_pos`, C5) pairs of an unstored one, at most `DIFF_ROWS`.
    previous: Option<Previous>,
}

/// new: The last result a followed view diffs against. Requests: none. [est 4]
enum Previous { Stored(lance::Dataset), Hashes(BTreeMap<String, StoredKey>), TooMany }

impl FollowedView {
    /// new: From the `Settles` of the stage and the followed inputs. Requests: none. [est 8]
    pub fn new(settles: &Settles, followed: &[String]) -> Result<Self>;
    /// new: The next set of settled versions to compute at (all inputs settled, different from `last`); None on cancel. Versions that settle while it computes are taken together next time (kept, `E/stages/view.rs:727-730`). Errors: `Planning` "an input of view <v> stopped settling" (kept text, `:760`). Requests: none. [est 25]
    pub async fn next(&mut self, ctx: &Ctx) -> Result<Option<BTreeMap<String, u64>>>;
    /// new: Emits the old rows of changed `_id`s as `Kind::Deleted` with the full old rows (C2), then the changed rows as `Kind::Fresh`; past `DIFF_ROWS` every old row as a delete and every row again (I §6.6). Returns the rows sent. Requests: stored: node↔store reads of the changed fragments only; unstored: none. [est 30]
    pub async fn emit_diff(&mut self, ctx: &Ctx, out: &Outlets, result: &[RecordBatch], stored: Option<lance::Dataset>) -> Result<u64>;
}
```

Sum: 275 lines vs budget 260 (+6%; 2026-11-25: `run_appended` +22, spec 3.38).

---

### `next/crates/node/src/execution/actor.rs`
Budget 600 (I §1.2), from `E/stages/actor.rs` (1,408 with tests; items `:36-1388`) and `N/actors.rs` (169, the node side of calls moves to `peers.rs`, I §1.2). One line: actors (design §3.11): call log, replay, rewind, catch-up; the resume point after a re-lease is the last committed call-log position from `CallPlan.resume` (UC017); a `resume=` actor call is answered only after the `Published` ack of the publish carrying its call-log row (FRI 21, req §6d N; CT §2.6).

```rust
/// kept: E/stages/actor.rs:36. Calls a handle may have unanswered; the next call waits (design §3.11, F5b.25). [est 1]
pub const UNANSWERED: usize = 64;

/// kept: E/stages/actor.rs:39. The stream parameter the instance reads its calls from. [est 1]
const CALLS: &str = "calls";

/// kept: E/stages/actor.rs:44. The `type` of the record a rank yields when the method raised. [est 1]
pub(crate) const RAISED: &str = "fieldgraph.workers.inprocess:Raised";

/// kept: E/stages/actor.rs:47. One call from a handle: handle and client host, the call's index in the handle's sequence (its log row), method, args (one row, column `args`), hash(method, args), and where its reply goes. Requests: none. [est 10]
pub struct ActorCall {
    pub handle: String,
    pub client: String,
    pub index: u64,
    pub method: String,
    pub args: RecordBatch,
    pub hash: Key,
    pub reply: tokio::sync::oneshot::Sender<Result<Reply>>,
}

/// kept: E/stages/actor.rs:61. What `peers.rs` sends the actor: a call, `stop()` (after the calls before it), a handle's detach, a flush (the handle's kept calls are full). Requests: none. [est 8]
pub enum ActorMsg {
    Call(ActorCall),
    Stop { handle: String, reply: tokio::sync::oneshot::Sender<Result<()>> },
    Detach { handle: String },
    Flush { reply: tokio::sync::oneshot::Sender<Result<u64>> },
}

/// kept: E/stages/actor.rs:78. A reply and the log rows committed (the client drops kept calls below it). Requests: none. [est 4]
pub struct Reply { pub outcome: Outcome, pub committed: u64 }

/// kept: E/stages/actor.rs:85. The reply record, the `RAISED` record, or why the call cannot be answered. Requests: none. [est 5]
#[derive(Clone)]
pub enum Outcome { Value(RecordBatch), Raised(RecordBatch), Failed(String) }

/// kept: E/stages/actor.rs:96. The actors running on a node, by name (`NodeRuntime` holds one; `peers.rs` looks calls up in it). Requests: none. [est 4]
#[derive(Default)]
pub struct Actors { running: std::sync::Mutex<HashMap<String, (String, tokio::sync::mpsc::Sender<ActorMsg>)>>, changed: tokio::sync::Notify }

impl Actors {
    /// kept: E/stages/actor.rs:103. The running actor `name`: its job and where its calls go. Requests: none. [est 3]
    pub fn get(&self, name: &str) -> Option<(String, tokio::sync::mpsc::Sender<ActorMsg>)>;
    /// kept: E/stages/actor.rs:108. Waits until actor `name` runs in `job` (None: any), at most `timeout` (`N/actors.rs:20` `STARTING` = 120 s at the caller). Requests: none. [est 14]
    pub async fn wait(&self, name: &str, job: Option<&str>, timeout: std::time::Duration) -> Option<tokio::sync::mpsc::Sender<ActorMsg>>;
    /// kept: E/stages/actor.rs:128. [est 6]
    fn register(&self, name: &str, job: &str, tx: tokio::sync::mpsc::Sender<ActorMsg>);
    /// kept: E/stages/actor.rs:136. Removes `name` only when `job` still owns it. [est 6]
    fn unregister(&self, name: &str, job: &str);
}

/// kept: E/stages/actor.rs:146. The calls the instance reads, shared by its ranks: each rank reads every row; a row all ranks have read is dropped. Requests: none. [est 5]
pub(crate) struct CallRows { state: std::sync::Mutex<RowsState>, grew: tokio::sync::Notify, drained: tokio::sync::Notify }
/// kept: E/stages/actor.rs:156. Held rows, offset of `rows[0]`, rows each rank has asked past, closed. [est 6]
struct RowsState { rows: std::collections::VecDeque<RecordBatch>, base: u64, read: Vec<u64>, closed: bool }
/// kept: E/stages/actor.rs:154. A call runs on every rank before the next is pushed, so only the previous row can still wait. [est 1]
const HELD_ROWS: usize = 2;

impl CallRows {
    /// kept: E/stages/actor.rs:166. [est 10]
    fn new(ranks: u32) -> Arc<CallRows>;
    /// kept: E/stages/actor.rs:179. Waits while `HELD_ROWS` are held. [est 12]
    async fn push(&self, row: RecordBatch);
    /// kept: E/stages/actor.rs:194. [est 3]
    fn close(&self);
    /// kept: E/stages/actor.rs:199. Rows from `offset` for `rank`; None once closed and read. [est 18]
    async fn read(&self, rank: usize, offset: u64) -> Result<Option<RecordBatch>>;
}

/// kept: E/stages/actor.rs:231. One rank's view of the calls. Requests: none. [est 3]
struct RankFeed { rows: Arc<CallRows>, rank: usize }

/// kept: E/stages/actor.rs:236. Errors: `Worker` "an actor reads its calls once, as \"calls\"" for another parameter or pass. Requests: none. [est 14]
impl StreamFeed for RankFeed {
    fn read(&self, param: &str, pass: u64, offset: u64) -> BoxFuture<'_, Result<Option<RecordBatch>>>;
}

// The running instance is `stream::Group` with `actor: Some((rows, at, ranks))`: one stream call per rank at log index `at`; rank 0's yield is the reply (F5b.25).

/// kept: E/stages/actor.rs:294. How a call ran: reply, raised, or a death that restarts the group. [est 4]
enum Ran { Reply(RecordBatch), Raised(RecordBatch), Died(String) }

/// new (from E/stages/actor.rs:323 `Log`): what the session knows about its log, the table `<name>` (columns `method`, `args`, `reply`, `_id`, `_pos` = [k], `_job`, `_call`, I §4.2 "Yields tables"). Requests: none. [est 12]
struct Log {
    /// Rows in the log: committed, sent, and the call running.
    len: u64,
    /// Rows committed (from `Committed.ranges` of the log table): the client forgets calls below it.
    committed: u64,
    /// The log was written under another call key (`CallPlan.replaces` set): the first call rewinds to row 0.
    stale: bool,
    /// Calls whose attempts all died: catch-up skips them (`CallCursor.skipped`).
    skipped: BTreeSet<u64>,
    /// Rows logged in this lease and not yet committed, by index (catch-up reads them from memory).
    recent: BTreeMap<u64, RecordBatch>,
    /// The types of `args` and `reply` so far (kept, `fit`).
    types: HashMap<String, DataType>,
}

/// new: The handle driving the actor (kept, `E/stages/actor.rs:309`). [est 2]
struct Driver { handle: String, client: String }

/// new (from E/stages/actor.rs:314 `ActorStage`): the actor variant's fixed part. `misses`/`call` take `&self` (part C `Variant`), so the session's mutable state is one `ActorState` behind a `tokio::sync::Mutex`, locked once by `call` for the whole `serve` (an actor runs one unit) and by `end`. Requests: none (fields). [est 11]
pub struct ActorOp {
    node: Arc<NodeSpec>,
    op: Arc<OpSpec>,
    plan: CallPlan,
    table: String,
    resume_type: Option<String>,
    /// `NodeRuntime`'s registry (part C adds `actors` to the runtime and `Ctx`).
    actors: Arc<Actors>,
    call_id: String,
    started: i64,
    /// This variant's own clone, taken (dropped) by `end` (part C `Variant::end`: the variant drops its clones there).
    out: Option<Outlets>,
    state: tokio::sync::Mutex<ActorState>,
}

/// new (from E/stages/actor.rs:562 `Session`): the session's mutable state; every `ActorOp` method below that changes it takes `s: &mut ActorState`. Requests: none. [est 8]
struct ActorState {
    rx: Option<tokio::sync::mpsc::Receiver<ActorMsg>>,
    attempt: u32,
    group: Option<Group>,
    driver: Option<Driver>,
    log: Log,
    notices: tokio::sync::broadcast::Receiver<fg_protocol::Notice>,   // SP 3.32: one notice type, with its body
}

impl ActorOp {
    /// kept: E/stages/actor.rs:340. Errors: `Planning` "actor <id> has no call log" (kept text). Registers under the log's name (`Actors::register`). Requests: none. [est 22]
    pub fn new(ctx: &Ctx, spec: &StageSpec, index: &GraphIndex<'_>, actors: Arc<Actors>, out: Outlets) -> Result<ActorOp>;
    /// new (from E/stages/actor.rs:381-418): log length from the leased head of the log table (`LeaseSpec.inputs[table]`, rows minus deletions, in memory), `stale` from `CallPlan.replaces`, `skipped` from the resume cursor. Requests: none (the manifest is in the lease). [est 18]
    async fn open_log(&self, s: &mut ActorState, ctx: &Ctx) -> Result<()>;
    /// kept: E/stages/actor.rs:378 `serve`. Until stop, idle (`JobPlan.idle_ms`) or cancel: calls, flushes (`NodePublisher::flush`, answer `log.len`), stops, detaches; `Committed` notices of the log raise `log.committed`. At the end: calls queued behind it fail with the error that ended it or "actor <name> is not running"; the group stops (killed on error); the final record goes out. Errors: `Cancelled`, the session's error. Requests: per flush 1 `Publish` node↔coordinator. [est 40]
    async fn serve(&self, s: &mut ActorState, ctx: &Ctx) -> Result<()>;
    /// kept: E/stages/actor.rs:654. One call: refused with `PermissionDenied` when another handle drives (kept text); index past the log → `NotFound` (the handle resends its kept calls); a logged row with the same hash is a hit (its logged reply, or `Failed` when it raised); a different one rewinds to it; then `run_new`. Requests: none of its own. [est 25]
    async fn take_call(&self, s: &mut ActorState, ctx: &Ctx, c: ActorCall) -> Result<()>;
    /// kept: E/stages/actor.rs:703. Sends the outcome with `log.committed`. [est 4]
    fn answer(&self, s: &ActorState, reply: tokio::sync::oneshot::Sender<Result<Reply>>, outcome: Outcome);
    /// new (from E/stages/actor.rs:709): drops log rows from `k` on: unsent ones by `NodePublisher::drop_after(call_id, k)`, sent ones by a `PartKind::Delete` part `PosRange{lo: [k], hi: [i64::MAX], call: None}` (rows of earlier sessions have other `_call`s); the group restarts if it is past `k`. Requests: none (the part rides the next `Publish`). [est 18]
    async fn rewind(&self, s: &mut ActorState, ctx: &Ctx, k: u64) -> Result<()>;
    /// kept: E/stages/actor.rs:729. Runs call `k` at the end of the log, restarting the group when an attempt dies (`retries`); writes its row; a reply of the `resume=` type, a reply holding files, or a skipped call waits for its row's ack before it is answered (`answer_acked`). Requests: node↔worker 1 chunk per rank per attempt. [est 30]
    async fn run_new(&self, s: &mut ActorState, ctx: &Ctx, c: ActorCall) -> Result<()>;
    /// new: FRI 21: sends the publish carrying row `k` at once (`NodePublisher::flush`) and answers only after its `Published` ack names a version for that part. Errors: the publish's error (`Fenced` after a re-lease). Requests: 1 `Publish`/`Published` node↔coordinator. [est 14]
    async fn answer_acked(&self, s: &mut ActorState, ctx: &Ctx, k: u64, reply: tokio::sync::oneshot::Sender<Result<Reply>>, outcome: Outcome) -> Result<()>;
    /// kept: E/stages/actor.rs:786. An attempt of call `k` died: records the attempt (`fg.calls`), stops the group, and records `fg.errors` once `spent`. Requests: none (rows ride the next publish). [est 14]
    async fn failed_attempt(&self, s: &mut ActorState, ctx: &Ctx, k: u64, why: &str, spent: Option<u32>) -> Result<()>;
    /// kept: E/stages/actor.rs:818. The `fg.errors` row of a raised call. [est 12]
    fn report_raised(&self, ctx: &Ctx, k: u64, raised: &RecordBatch);
    /// kept: E/stages/actor.rs:843. Appends call `k` with its reply (NULL when it raised or failed) through `Outlets::write` (ids by value: `_id` = k), keeps it in `log.recent`. Errors: `TypeConflict` from `fit`. Requests: none. [est 25]
    async fn write(&self, s: &mut ActorState, ctx: &Ctx, k: u64, c: &ActorCall, reply: Option<&RecordBatch>) -> Result<()>;
    /// new (from E/stages/actor.rs:905): log row `k`: from `log.recent`, else from the leased log version (`scan` with `_pos >= [k]` in `_pos` order, read ahead `WINDOW` = 256 rows, kept constant). Requests: 1 node↔store ranged read per 256 rows not block-cached. [est 20]
    async fn row(&self, s: &mut ActorState, ctx: &Ctx, k: u64) -> Result<RecordBatch>;
    /// kept: E/stages/actor.rs:952 `at`. Catch-up: brings the instance to index `k` from the last `resume=` reply before `k` (`resume_before`) or `init`, running the logged calls between again and keeping their logged replies; gives up after `retries × 4` deaths (`check_deaths`, kept). Requests: node↔worker 1 chunk per rank per replayed call. [est 30]
    async fn at(&self, s: &mut ActorState, ctx: &Ctx, k: u64) -> Result<()>;
    /// kept: E/stages/actor.rs:1016. Errors: `Worker` "actor <name> keeps dying before it reaches call <k>: <why>". [est 8]
    fn check_deaths(&self, deaths: u32, why: &str) -> Result<()>;
    /// new (from E/stages/actor.rs:1028): the last `resume=` reply before `k` and the index after it: from `resume::last_resume` (pending, else `CallPlan.resume[0]`, UC017), else from `log.recent`; (0, None) starts from `init`. Requests: see `resume::last_resume`. [est 16]
    async fn resume_before(&self, s: &mut ActorState, ctx: &Ctx, k: u64) -> Result<(u64, Option<RecordBatch>)>;
    /// kept: E/stages/actor.rs:1067. Starts one stream call per rank over fresh call rows (a new call id per start: DDP ranks derive their rendezvous port from it). Requests: node↔worker 1 `start_stream` per rank, in parallel. [est 32]
    async fn start(&self, ctx: &Ctx, resume: Option<RecordBatch>) -> Result<Group>;
    /// kept: E/stages/actor.rs:1148. Runs one call row on every rank; rank 0's yield is the reply; `timeout=` or a rank's death is `Ran::Died`. Errors: `Worker` when `__init__` raised (the actor cannot run). Requests: node↔worker 1 `next` per rank. [est 32]
    async fn run_row(&self, s: &mut ActorState, ctx: &Ctx, row: RecordBatch) -> Result<Ran>;
    /// new (from E/stages/actor.rs:580 `record`, `:631` `cursor`): the actor's `CallRecord` (cursor: the log position and the skipped calls), sent with `NodePublisher::call_end` at the end. Requests: none. [est 14]
    fn call_record(&self, s: &ActorState, status: CallStatus) -> CallRecord;
}

/// kept: E/stages/actor.rs:1228. The row the instance reads for call `k`: `_id`, `method`, `args`. [est 16]
fn call_row(k: u64, method: &str, args: &RecordBatch) -> Result<RecordBatch>;
/// kept: E/stages/actor.rs:1249. The user columns of a yielded record. [est 10]
fn user_record(rows: &RecordBatch) -> Result<RecordBatch>;
/// kept: E/stages/actor.rs:1262. The logged reply of a row, None when it raised or failed. [est 14]
fn reply_record(row: &RecordBatch) -> Result<Option<RecordBatch>>;
/// kept: E/stages/actor.rs:1292. [est 1]
const PACKED: &str = "__fg_ipc";
/// kept: E/stages/actor.rs:1280, :1297 (merged). A column whose type changed across calls is packed as Arrow IPC (`PACKED`); a field holding files is never packed. Errors: `TypeConflict{table, column}`. [est 28]
fn fit(field: Field, col: ArrayRef, types: &mut HashMap<String, DataType>) -> Result<(Field, ArrayRef)>;
/// kept: E/stages/actor.rs:1342. [est 12]
fn unpacked(row: &RecordBatch, name: &str) -> Result<Option<RecordBatch>>;
/// kept: E/stages/actor.rs:1356. The row's `__fg_key` (hash of method, args). [est 4]
fn row_hash(row: &RecordBatch) -> Option<StoredKey>;
/// kept: E/stages/actor.rs:1361. Reply → JSON header and body (used by `peers.rs`). [est 10]
pub fn reply_to_wire(r: &Reply) -> (serde_json::Value, Option<RecordBatch>);
/// kept: E/stages/actor.rs:1373. Errors: `Protocol` on a malformed reply. [est 14]
pub fn reply_from_wire(v: &serde_json::Value, body: Option<RecordBatch>) -> Result<Reply>;

#[async_trait]
impl Variant for ActorOp {
    /// An actor has no input rows: called once with an empty batch (part C run_stage step 0), locks `state`, opens the log and returns one `Unit{kind: ActorCall}`. Requests: none. [est 8]
    async fn misses(&self, ctx: &Ctx, rows: &RecordBatch, keys: &[StoredKey]) -> Result<Vec<Unit>>;
    /// Locks `state` and runs `serve` to its end; `Produced` carries only `seconds` (`entries: None`: the call log is the actor's cache, not the op cache). Requests: see `serve`. [est 8]
    async fn call(&self, ctx: &Ctx, unit: Unit) -> Result<Produced>;
    /// Not overridden: an actor is never probed (no op-cache entries; logged calls are hits inside `take_call`). [est 0]
    // async fn hits(&self, ctx: &Ctx, rows: &RecordBatch, probe: &Probe) -> Result<Produced>;  (default)
    /// Unregisters, sends the final `CallRecord` (`Succeeded`, `Cancelled` or `Failed`). Requests: none of its own. [est 10]
    async fn end(&mut self, ctx: &Ctx, out: &Outlets) -> Result<()>;
}
```

Sum: the `[est]` tags = **681** lines vs budget 600 (+14%); the group moved to `stream.rs` (`Group`, dedup D3). Today's file is ≈ 1,380 lines without tests; the cut is the committed-read and sink paths (`flush_behind`, SQL `resume_before`, SQL `row`, delete-by-`_id` rewinds), not features (F5b.25 keeps the 64-call bound, one driver, rank-0 replies, the rejection list).

---

### `next/crates/node/src/execution/view.rs`
Budget 500 (I §1.2), from `E/stages/view.rs` (2,179). One line: `ViewOp`: row-local and set-based views over edges and the live log, the `_parent` index, external tables (OF §2), the §9.7 view rules (C1, C5, W2, `check_unique`, `create_empty`, capped inputs). `catch_up`, `earlier`, `emit_committed`, `write_refs`'s writer path and the committed `_parent` join are deleted (I §7.3 row `E/stages/view.rs` committed paths); writer arms move to `writers.rs`; the followed set-based run is `follow::FollowedView`.

```rust
/// new: The `ViewOp` variant. `misses`/`call`/`take` take `&self` (part C `Variant`): `logs` is built in `new` and only read (`LiveLog` takes `&self`); `parents` is a `std::sync::Mutex` (never held across an await); `next_pos` and `rows_out` are atomics; `follow` is used only in `end` (`&mut self`). Requests: none (fields). [est 22]
pub struct ViewOp {
    name: String,
    /// The SQL with `params` bound (kept, `E/stages/view.rs:164` `bound_sql`).
    sql: String,
    store: bool,
    shape: ViewShape,
    inputs: Vec<String>,
    /// Inputs produced in this job (kept, `E/stages/view.rs:126` `live_inputs`).
    live: BTreeSet<String>,
    /// Set-based by SQL shape (`ViewFacts.set_based`) or a capped input: recomputed at the end of its inputs, never diffed (I §9.7 "capped inputs"). A system-table input does not make it set-based: a row-local view over fg.calls/fg.errors/fg.logs streams, and under `follow=True` a set-based one is refused at planning (spec 4.8).
    set_based: bool,
    /// Per live input of a set-based view: its rows in this job (`LiveLog`, ended at the input's end).
    logs: BTreeMap<String, Arc<LiveLog>>,
    /// The in-job `_parent` index of a `_parent` join between two live inputs.
    parents: Option<std::sync::Mutex<ParentIndex>>,
    follow: Option<crate::execution::follow::FollowedView>,
    /// Next `_pos` of a set-based or `UNION ALL` view (rows numbered in arrival order, `fetch_add` of the batch's row count).
    next_pos: std::sync::atomic::AtomicU64,
    rows_out: std::sync::atomic::AtomicU64,
    /// This variant's own clone, taken (dropped) by `end` (part C `Variant::end`: the variant drops its clones there).
    out: Option<Outlets>,
}

/// new (s4 §3.3; I §2.3 `classify` doc): the in-job `_id` index for a streaming LEFT/INNER JOIN of children on `_parent` = `_id` when the children are this job's 1→N output of the parent table: parents of this job by `_id`, children waiting for a parent not seen yet, and parents whose call ended (`Kind::ParentEnded`). Holds rows of the job only (OF §3.1 C-QUAL-031 rule 3). Requests: none. [est 8]
struct ParentIndex {
    parent_table: String,
    parents: HashMap<String, RecordBatch>,
    waiting: HashMap<String, Vec<RecordBatch>>,
    /// LEFT JOIN: parents that got a child (a childless parent is emitted on `ParentEnded`).
    with_children: HashSet<String>,
    left: bool,
}

impl ParentIndex {
    /// new: Adds parent rows; returns waiting children now joinable. Requests: none. [est 14]
    fn add_parents(&mut self, rows: &RecordBatch) -> Vec<RecordBatch>;
    /// new: Children rows whose parent is indexed (the others wait). Requests: none. [est 18]
    fn children(&mut self, rows: &RecordBatch) -> Result<Option<(RecordBatch, RecordBatch)>>;
    /// new: On `ParentEnded{call}` for these parents: under a LEFT JOIN the childless ones go out with NULL child columns (UA057, US070); their entries are dropped. Requests: none. [est 18]
    fn ended(&mut self, parent_ids: &StringArray) -> Option<RecordBatch>;
    /// new: Deleted parents leave the index. Requests: none. [est 6]
    fn delete(&mut self, ids: &StringArray);
}

impl ViewOp {
    /// new (from E/stages/view.rs:303): from `NodeKind::View{sql, params, store, inputs}`; `fg_store::sql::parse(sql)` once, then `classify(&stmt)` (signatures-store.md) gives the shape; a LEFT JOIN on `_parent` whose children are not this job's 1→N output of the parent is set-based (I §2.3 `classify` doc). Errors: `Planning` for a bad SQL or params (kept texts). Requests: none. [est 35]
    pub fn new(ctx: &Ctx, spec: &StageSpec, index: &GraphIndex<'_>, out: Outlets) -> Result<ViewOp>;
    /// kept: E/stages/view.rs:164. The SQL with params bound, whether it reads `now()`, the tables it names. Errors: `Planning`. [est 18]
    fn bound_sql(node: &NodeSpec) -> Result<(String, bool, Vec<String>)>;
    /// kept: E/stages/view.rs:126. [est 15]
    fn live_inputs(index: &GraphIndex<'_>, plan: &JobPlan, inputs: &[String]) -> BTreeSet<String>;
    /// new (OF §2 "Node, ViewOp"; SP 7.19): before the first row, a view whose SQL names external tables runs one `LIMIT 0` query of it through `SqlEngine::sql_over`, whose private `register_external(sql)` calls `external::register(ctx, name, &ExternalTable, snapshot)` per name (signatures-store.md:1765, :2013); delete files, deletion vectors, partitioned Delta and column mapping fail there with today's texts, before any row is read or published. Errors: `Sql` with those texts. Requests: node↔external store: Iceberg 3, Delta 2, Parquet 1 metadata requests (OF §2 numbers). [est 10]
    async fn check_externals(&self, ctx: &Ctx) -> Result<()>;
    /// new: Row-local: runs the arms whose stream is `input` over this batch (`SqlEngine::sql_over` with `{input: MemTable}`; fixed lookups resolved by the engine at their leased versions through the lease-backed `CatalogView`, I §2.3). Errors: `Sql`. Requests: lookups: node↔store reads of the needed pages (block cache first). [est 28]
    async fn run_rows(&self, ctx: &Ctx, input: &str, rows: &RecordBatch) -> Result<Option<RecordBatch>>;
    /// kept: E/stages/view.rs:555 `finish_batch`. System columns of output rows: a row-local view keeps its driving input's `_pos` and `_id`; `UNION ALL` and unordered set-based rows are numbered in order (`next_pos`); `ORDER BY` in its order; row hash with `_pos` (C5, `:618-620`). Errors: `Storage`, `TypeConflict`. [est 30]
    fn finish(&self, rows: RecordBatch, driving: Option<&RecordBatch>) -> Result<RecordBatch>;
    /// new: Set-based at the end of its inputs (s4 §3.3): `sql_over` over the ended `LiveLog` of each live input and the leased version of each other input; the result replaces the stored view (`replace_old` first, then the rows), `check_unique` before its rows are published (R5-N10); `create_empty` when it gives no rows. Errors: `Sql`, `DuplicateId`. Requests: reads of non-live inputs' pages; publishes through `NodePublisher`. [est 35]
    async fn run_set(&mut self, ctx: &Ctx) -> Result<u64>;
    /// new (OF §3.1 C-QUAL-031 rule 2): the delete part that replaces a recomputed stored view's earlier rows: `PartKind::Delete` with `PosRange{lo: [], hi: [i64::MAX], call: None}`, queued before the new rows so it resolves only against the head and earlier parts (I §5.3 step 2.3). No `_id` set is held. Requests: none (rides the next `Publish`). [est 12]
    fn replace_old(&self, ctx: &Ctx) -> Part;
    /// kept: E/stages/view.rs:1947 (C1, I §9.7). Edited rows of a listed editable table checked against the view's committed rows by row hash and `_pos` (`:1983`): unchanged ones are dropped, changed ones go on. Requests: node↔store reads of the view rows with those `_id`s (`existing_rows`). [est 25]
    async fn against_committed(&self, ctx: &Ctx, rows: RecordBatch) -> Result<RecordBatch>;
    /// new (OF §3.1 4f-A rule 1): an arm keyed on `r` (by `_id` or `_parent`) re-runs only over the driving table's rows with `<key column> IN ids` (Lance scan with that filter). Requests: node↔store reads of the matching pages. [est 18]
    async fn rerun_keyed(&self, ctx: &Ctx, arm: usize, ids: &StringArray) -> Result<Option<RecordBatch>>;
    /// new: Deleted rows of a row-local input run through the query; the view rows they gave go out as `Kind::Deleted` with full old rows (C2) and, for a stored view, as a `PosRange` delete by their `_pos`. Requests: none. [est 20]
    async fn deletes(&self, ctx: &Ctx, input: &str, rows: &RecordBatch) -> Result<()>;
    /// kept: E/stages/view.rs:2004. Only unions and arms whose `_id` is not their driving input's can repeat ids. [est 5]
    fn may_repeat_ids(&self) -> bool;
    /// kept: E/stages/view.rs:2010 (I §9.7 "view `_id` uniqueness"). The grouped query over what the view computed from (ended live logs, leased versions); refuses naming the repeated `_id`. Errors: `DuplicateId{table, ids}`. Requests: reads as `run_set`. [est 22]
    async fn check_unique(&self, ctx: &Ctx) -> Result<()>;
    /// kept: E/stages/view.rs:1886. A stored view with no rows is created empty with its schema (`Tables::declare`). Requests: none to the store (the schema rides `Part.schema` of an empty Append). [est 14]
    async fn create_empty(&self, ctx: &Ctx) -> Result<()>;
    /// new: The view's `CallRecord` (cursor names the written version, used by UA054's restore at planning, OF §4.1). Requests: none. [est 14]
    fn call_record(&self, ctx: &Ctx, status: CallStatus) -> CallRecord;
}

#[async_trait]
impl Variant for ViewOp {
    /// Not reached (`take` dispatches every message); one `Unit{kind: Rows}` of the batch for the only input. Requests: none. [est 4]
    async fn misses(&self, ctx: &Ctx, rows: &RecordBatch, keys: &[StoredKey]) -> Result<Vec<Unit>>;
    /// `run_rows` for the unit's `__fg_input`, then `finish`; through the `_parent` index (locked) when set; `Produced{rows, entries: None}`. Requests: see `run_rows`. [est 16]
    async fn call(&self, ctx: &Ctx, unit: Unit) -> Result<Produced>;
    /// Override (part C `take`): row-local rows → one `Unit{kind: Rows}` tagged with `input`; set-based rows → the input's `LiveLog`, no unit; `Deleted` → `deletes`; `ParentEnded` → `ParentIndex::ended`, the childless parents sent with `Outlets::send`. Returns `Some` for every message (views have no coverage or probes). Requests: see `deletes`. [est 16]
    async fn take(&self, ctx: &Ctx, input: &str, msg: &Msg) -> Result<Option<Vec<Unit>>>;
    /// Not overridden: views are not in the op cache, so `hits` is never called. [est 0]
    // async fn hits(&self, ctx: &Ctx, rows: &RecordBatch, probe: &Probe) -> Result<Produced>;  (default)
    /// Set-based: `run_set` (or, under `follow=True`, `FollowedView::next` → compute → `emit_diff` until cancel); stored: `call_record` via `NodePublisher::call_end` (a dependent part, I §5.4). Requests: see `run_set`. [est 25]
    async fn end(&mut self, ctx: &Ctx, out: &Outlets) -> Result<()>;
}
```

Sum: 448 lines vs budget 500 (−10%).

---

### `next/crates/node/src/execution/writers.rs`
Budget 120 (I §1.2), from the writer arms of `E/stages/view.rs:1150-1645` (`compute_sources`, `maintain_source`, `check_types`, `emit_sources`, `run_sources`, `drop_gone`). One line: several writers per table, `_source` (I §6.2 row "several writers per table").

```rust
/// new: `WritersOp` (every field read-only after `new`, so `&self` needs no lock): the `WriterRows::Table` arms of a writers table (`NodeKind::View.sources`, `SourceArm`), each writer keeping only its own rows: `_id` = `<name>:<_id>`, `_source` = name, `_pos` = [rank] ++ `_pos`, a column writer's column as `value` (design §3.3, `P/graph.rs` `SourceArm`). Requests: none (fields). [est 8]
pub struct WritersOp {
    table: String,
    arms: Vec<SourceArm>,
    /// Input table → arm index.
    by_input: BTreeMap<String, usize>,
    /// This variant's own clone, taken (dropped) by `end` (part C `Variant::end`: the variant drops its clones there).
    out: Option<Outlets>,
}

impl WritersOp {
    /// new: From the view node's `sources`. Errors: `Planning` when a node has no sources. Requests: none. [est 16]
    pub fn new(ctx: &Ctx, spec: &StageSpec, index: &GraphIndex<'_>, out: Outlets) -> Result<WritersOp>;
    /// kept rule (E/stages/view.rs:1361 `emit_sources`): a writer arm's rows: a column writer's column renamed `value`, then `expand::Scope::apply` of the arm's writer (part C). Errors: `Storage`. Requests: none. [est 15]
    fn tag(&self, arm: &SourceArm, rows: &RecordBatch) -> Result<RecordBatch>;
    /// kept: E/stages/view.rs:1335. A writer's rows must have the column types of the table's other writers. Errors: `TypeConflict{table, column}` (UA047, UD017 at run time). Requests: none (types from `LeaseSpec.outputs`). [est 15]
    fn check_types(&self, ctx: &Ctx, rows: &RecordBatch, arm: &SourceArm) -> Result<()>;
    /// new: Deleted input rows of a writer → `PosRange{lo: [rank] ++ _pos, hi: next, call: None}` deletes of its rows (`Outlets::deletes`), and `Kind::Deleted` rows with the writer's ids. Requests: none. [est 14]
    fn deleted(&self, arm: &SourceArm, rows: &RecordBatch) -> Result<(Vec<PosRange>, RecordBatch)>;
}

/// new: `[rank] ++ _pos` for every row of a `_pos` list column. Requests: none. [est 10]
pub fn writer_pos(rank: u64, pos: &ArrayRef) -> Result<ArrayRef>;

#[async_trait]
impl Variant for WritersOp {
    /// Not reached (`take` dispatches every message); the batch as one `Unit{kind: Rows}` of the first arm. Requests: none. [est 3]
    async fn misses(&self, ctx: &Ctx, rows: &RecordBatch, keys: &[StoredKey]) -> Result<Vec<Unit>>;
    /// The arm of the unit's `__fg_input` (`by_input`), `check_types`, `tag` → `Produced{rows, entries: None}`. Requests: none. [est 8]
    async fn call(&self, ctx: &Ctx, unit: Unit) -> Result<Produced>;
    /// Override (part C `take`): rows → one `Unit{kind: Rows}` tagged with `input`; `Deleted` → `deleted`, then `Outlets::deletes(ranges, Some(rows))`, no unit; other markers forwarded with `Outlets::send`. Requests: none. [est 10]
    async fn take(&self, ctx: &Ctx, input: &str, msg: &Msg) -> Result<Option<Vec<Unit>>>;
    /// Not overridden: a writers table is not in the op cache. [est 0]
    // async fn hits(&self, ctx: &Ctx, rows: &RecordBatch, probe: &Probe) -> Result<Produced>;  (default)
    /// One `CallRecord` per writer (`<table>:<writer>`, kept rule, `E/stages/view.rs` module doc). Requests: none. [est 8]
    async fn end(&mut self, ctx: &Ctx, out: &Outlets) -> Result<()>;
}
```

Sum: 107 lines vs budget 120 (−11%); the writer scope is part C's `expand::Scope` (from `yields.rs`), not repeated here.

---

### `next/crates/node/src/execution/of.rs`
Budget 100 (I §1.2), from `E/stages/of.rs` (247). One line: `t.of(T)`: the rows of a yields table whose `type` is `T`, with `T`'s fields as columns, filtered on the edge; `drop_other_calls` and sweeps are deleted (I §7.3 row `E/stages/of.rs`): withdrawn yields arrive as `Kind::Deleted` from the producer.

```rust
/// kept: E/stages/of.rs:20 (− `by`; `scope` is part C's `expand::Scope`). The `OfOp` variant; `saw_rows` is an `AtomicBool` (set in `call`, read in `end`), the rest read-only after `new`. Requests: none. [est 9]
pub struct OfOp {
    base: String,
    table: String,
    type_name: String,
    /// `None` for `dict`: every column the yields have.
    fields: Option<Vec<String>>,
    /// Columns `T` declares (from the hex Arrow IPC schema of `NodeKind::Of.schema`).
    schema: Option<SchemaRef>,
    /// The `of()` table is a writer of a writers table: selected rows go through `Scope::apply` (kept, `E/stages/of.rs:221-224`).
    scope: Option<crate::execution::expand::Scope>,
    saw_rows: std::sync::atomic::AtomicBool,
    /// For `Deleted` messages sent from `take` (`Outlets::send`).
    /// This variant's own clone, taken (dropped) by `end` (part C `Variant::end`: the variant drops its clones there).
    out: Option<Outlets>,
}

impl OfOp {
    /// kept: E/stages/of.rs:32. Errors: `Planning` "<id> is not an of()" / "<id> has no table" (kept texts); `Storage` on a bad schema hex. Requests: none. [est 20]
    pub fn new(ctx: &Ctx, spec: &StageSpec, index: &GraphIndex<'_>, out: Outlets) -> Result<OfOp>;
    /// kept: E/stages/of.rs:215. Rows whose `type` is `T`, with system columns and `T`'s fields (or every non-null column for `dict`), `type` dropped. Errors: `Storage`. [est 28]
    fn select(&self, b: &RecordBatch) -> Result<RecordBatch>;
}

#[async_trait]
impl Variant for OfOp {
    /// One `Unit{kind: Rows}` per batch with rows of type `T`. Requests: none. [est 8]
    async fn misses(&self, ctx: &Ctx, rows: &RecordBatch, keys: &[StoredKey]) -> Result<Vec<Unit>>;
    /// `select` → `Produced{rows, entries: None}`; sets `saw_rows`. Requests: none. [est 8]
    async fn call(&self, ctx: &Ctx, unit: Unit) -> Result<Produced>;
    /// Override (part C `take`): `Kind::Deleted` batches are filtered by `select` and sent with `Outlets::send`, returning `Some(vec![])`; everything else None. Requests: none. [est 7]
    async fn take(&self, ctx: &Ctx, input: &str, msg: &Msg) -> Result<Option<Vec<Unit>>>;
    /// Not overridden: `.of` is not in the op cache. [est 0]
    // async fn hits(&self, ctx: &Ctx, rows: &RecordBatch, probe: &Probe) -> Result<Produced>;  (default)
    /// With no rows and a declared `schema`, the table is created with `T`'s columns and no rows (an empty Append with `Part.schema`). Requests: none of its own. [est 12]
    async fn end(&mut self, ctx: &Ctx, out: &Outlets) -> Result<()>;
}
```

Sum: 92 lines vs budget 100 (−8%).

---


## Part C (continued): `execution/publish.rs` and `execution/cells.rs`

### `next/crates/node/src/execution/publish.rs`
Budget 470 (interfaces §1.2), from `N/commit_log.rs` (deleted) and `E/commit.rs`. The lease's
one publisher: parts and their body rows pending per table, seqs and fragment numbers, the
triggers, the publish caps, the disk spill, the ordered send to the coordinator and the acks.

Rules this file holds (interfaces §5.2-§5.3, §4.2, §3.1; spec 3.27, 5.8-5.10):
- Seqs: `Part.seq` per (job, generation, table) from 1, no gaps, given at `add` in call order
  (R7-B4). Fragment numbers: `Job{generation, n}` per table from 1 at `new_fragment`.
- When parts go: inline parts wait for the next trigger; op-cache entry parts go on `Interval`
  and `SlowRow`; a `blobs.lance` part goes at once in a publish of its own (`BlobPack`, R9-B3)
  and parts naming it carry `DependsOn::BlobPack` (US002: an N→1 value is such a part);
  `Idle`, `Cancelled`, `ReaderWaits` and `flush` set `Publish.now`.
- Caps per publish: ≤ 64 inline parts and ≤ 4 MiB of body (inline rows, `ids`, `schema`,
  `known`); the publisher closes a publish when the next part would pass either (spec 3.27).
  `Part.ids` over 4 MiB alone is PUT as `_fg/ids/<uuid>.arrow` and named `Ids::File`.
- `budget_full` in an ack: later parts that would be inline are written as files by the node
  (`write_fragment`) until an ack says false (LT037).
- Order and retries (spec 3.8): on a cluster the lease's one `Pipe<PublishLink>` (owned by
  `CoordLink`, handed to `run`) is the only queue, window and resend layer: the sender pushes
  each closed publish in creation order and reads the acks in order with `Pipe::next`; the
  pipe resends unacked publishes with their keys after a reconnect (spec 3.20, 6.29). In test
  mode the sender awaits `ControlPlane::publish` one closed publish at a time (in process).
  `PublishAck.versions[i] == None` (fenced generation) releases the part; the first fenced ack
  stops the sender and drops everything pending; the lease then ends `Moved` (spec 3.8).
- Memory ≤ 2 × part size (spec 7.15): bodies past that go to the lease's `util::SpillFile`
  within the disk budget (`BlockCache::reserve`); the pipe's requests hold references into it
  until acked. When the reserve waits, writers pause in `wait_room` with the reason "publish
  buffer full" (`PublishBufferFull`). Blob bytes waiting for their pack PUT live in the spill
  too (spec 7.23).
- Lease end (spec 7.1): `end(lease_done, error)` puts every pending part into the `lease_done`
  publish (the 64-part/4 MiB caps still apply, so it may be the last of several) and returns
  after every ack. `Moved`: `drop_all` drops the pipe reference, pending parts and the spill;
  no last publish.
- Cancel (spec 6.20): `Cancelled` sends what is written with `now`, then `end(true, None)`.
- Ids: rows of one batch are deduped by `_id` before the part is made; the later of a retry
  wins; the same job at another `_pos` is `Error::DuplicateId` (kept from
  `S/tables/handle.rs:377-420`).
- Blob hashes the part names that are not in this publish's packs go in `Part.known` (sorted
  32 B keys, zstd).

```rust
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use arrow::array::RecordBatch;
use fg_core::{Error, Key, Result};
use fg_protocol::{CallRecord, ControlPlane, Covered, DependsOn, FragmentRef, Ids, Part, PartKind,
                  PipeSend, PosRange, ProducerRange, Publish, PublishAck, Retry, WireError, Window, YieldPoint};
use fg_store::disk::{BlockCache, Reserved};
use futures::future::BoxFuture;
use tokio::sync::{Notify, watch};

/// new: one publish on the node → coordinator stream (spec links table `PublishLink`): the control message, its inline batches per part (None for file parts) and its body rows (`ids`, `schema`, `known`), in memory or as a reference into the publisher's spill file. `Clone` (cheap: `Arc`s), as `PipeSend::Req` needs (SB). Errors: none. Requests: none. [est 6]
#[derive(Clone)]
pub struct PublishReq { pub publish: Publish, pub inline: Arc<Vec<Option<RecordBatch>>>, pub body: Arc<fg_protocol::Body>,
                        pub spilled: Option<(Arc<Mutex<crate::execution::util::SpillFile>>, u64 /* offset */, u64 /* len */)> }

/// new: the `PipeSend` of publishes. `CoordLink` (host.rs) owns one `Pipe<PublishLink>` per lease with window `Bytes{CONTROL_FLOOR, MAX}` and the node's one 16 MiB publish counter, retry `Retry::PUBLISH` (no deadline) (spec links table, 3.4, 3.8). Errors: `Error::Network` (retried), `Error::Fenced` (not retried). Requests: 1 `Publish` (½ node↔coordinator, bulk when the body is over 256 KiB) per call, the `Published` ack back. [est 5]
pub struct PublishLink { peer: Arc<fg_protocol::Peer> }

impl PublishLink {
    /// new: the link over the node's coordinator connection (`Publish` names job and generation itself). Errors: none. Requests: none. [est 3]
    pub fn new(peer: Arc<fg_protocol::Peer>) -> Self;
}

/// new: reads a spilled body back, encodes each inline batch as Arrow IPC into a row of the body and sets that part's `Part.inline` (the one place inline batches are encoded: the cluster's publish link, spec 3.32), and frames `Publish` with its body; the reply is the `Published` ack. Errors: as above. Requests: as above. [est 22]
impl PipeSend for PublishLink {
    type Req = PublishReq;
    type Resp = PublishAck;
    fn bytes(&self, req: &PublishReq) -> u64;
    fn send<'a>(&'a self, key: u64, req: &'a PublishReq) -> BoxFuture<'a, Result<PublishAck>>;
}

/// `OrderedPart`, `StreamEnded`, `JobEnd` deleted (interfaces §5.2). Errors: none. Rule: §2.6. Requests: none. [est 9]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trigger {
    FragmentClosed, Interval, Cancelled,
    ReaderWaits,   // a committed-only reader waits (req §6c P3)
    Idle,          // input queue empty (P13; US046, US052, LJ044, LJ045)
    SlowRow,       // a row slower than commit_interval: its cache entry goes inline (LT039)
    BlobPack,      // a `blobs.lance` part is ready: sent at once, alone (R9-B3)
    Shrunk,        // a `Shrink` answer: a publish at once with whatever parts are pending (spec 6.31 rule 3)
}

/// new: the body rows that go with one part (what `add`'s two `Option<RecordBatch>` carry, plus a widened schema, named blob hashes and the yield point for resume). Errors: none. Rule: §2.2 `Part.inline`, `ids`, `schema`, `known`; R5 (resume from memory). Requests: none. [est 8]
pub struct PartBody {
    pub inline: Option<RecordBatch>,
    pub ids: Option<RecordBatch>,
    pub schema: Option<arrow::datatypes::SchemaRef>,
    pub known: Vec<Key>,
    /// The last yield in these rows: `(call, point)`, for `last_pending`.
    pub yielded: Option<(String, YieldPoint)>,
}

/// The lease's publisher; cheap to clone (stages, resume, loops share it). Spec §7 types: `Pipe<PublishLink>` (cluster) or `ControlPlane` (test mode), pending, next seq and next n per table, spill. Errors: none. Requests: none. [est 3]
#[derive(Clone)]
pub struct NodePublisher { inner: Arc<Inner> }

/// new: where closed publishes go (spec §7 types `NodePublisher`). Errors: none. Requests: none. [est 2]
pub enum PublishTo { Pipe(Arc<fg_protocol::pipe::Pipe<PublishLink>>), Control(Arc<dyn ControlPlane>) }

/// new: shared state of a publisher. Errors: none. Requests: none. [est 15]
struct Inner {
    job: String,
    generation: u64,
    node: String,
    to: PublishTo,
    commit_interval: Duration,
    /// `OutputHead.schema_version` per table, raised by `Committed.schema`.
    schema_versions: Mutex<BTreeMap<String, u64>>,
    state: Mutex<State>,
    /// Wakes the sender task (a trigger or a closed publish).
    wake: Notify,
    /// Wakes writers paused in `wait_room`, and `end`/`flush` waiting for acks.
    acked: Notify,
    spill: Arc<Mutex<crate::execution::util::SpillFile>>,
    disk: Arc<BlockCache>,
    /// Set by the first ack with a `None` version: the lease is fenced; nothing more goes out.
    fenced: watch::Sender<bool>,
}

/// new: what is pending and in flight. Errors: none. Rule: as the rules above. Requests: none. [est 22]
struct State {
    /// Parts not yet in a closed publish, per table, in seq order.
    pending: BTreeMap<String, TablePending>,
    /// Next `Part.seq` per table (from 1).
    next_seq: HashMap<String, u64>,
    /// Next `Job{generation, n}` number per table (from 1).
    next_n: HashMap<String, u32>,
    /// Completed producer ranges not yet sent.
    ranges: Vec<ProducerRange>,
    /// Ended calls not yet sent.
    calls: Vec<CallRecord>,
    /// Coverage rows not yet sent.
    covered: Vec<Covered>,
    /// System-table rows (`fg.errors`, `fg.logs`, `fg.calls`) not yet in a part, per table.
    records: BTreeMap<String, Vec<RecordBatch>>,
    /// Per call: yields not yet acked and the producer range end, for `last_pending` and `drop_after`.
    calls_open: HashMap<String, CallState>,
    /// Closed publishes waiting to be pushed, in order.
    closed: VecDeque<Outgoing>,
    /// Pushed, not yet acked, in push order: what each ack releases (the pipe holds the requests and resends them).
    sent: VecDeque<Vec<(String, u64)> /* part seqs */>,
    /// Last ack's `budget_full`.
    budget_full: bool,
    /// `now` asked by a trigger or `flush` for the next publish.
    now: bool,
    /// The sender's fatal error (store or publish past deadline), returned by `flush`/`end`.
    error: Option<String>,
    /// Number of publishes acked so far (`flush` waits for its own).
    acked: u64,
    /// A `Shrink` answer for the next publish (`Publish.shrunk`, spec 6.31).
    shrunk: Option<ShrunkUnits>,
    /// The `lease_done` publish is closed: a later `shrunk` is not sent (spec 6.31 rule 3).
    done_closed: bool,
}

/// new: the pending parts of one table. Errors: none. Rule: as above. Requests: none. [est 4]
struct TablePending { parts: VecDeque<PendingPart>, first_at: Option<Instant> }

/// new: one part with its body, in memory or spilled. Errors: none. Rule: memory ≤ 2 × part size. Requests: none. [est 10]
struct PendingPart {
    part: Part,
    body: PendingBody,
    /// Bytes its body adds to a publish (inline + ids + schema + known).
    bytes: u64,
    /// An op-cache entry part (goes on `Interval`/`SlowRow`).
    cache: bool,
    yielded: Option<(String, YieldPoint)>,
    at: Instant,
}

/// new: a part's body rows: in memory, or at (offset, len) of the spill file with its reservation. Errors: none. Rule: as above. Requests: none. [est 4]
enum PendingBody { Memory { inline: Option<RecordBatch>, ids: Option<RecordBatch>, schema: Option<arrow::datatypes::SchemaRef>, known: Vec<Key> },
                   Spilled { at: u64, len: u64, reserved: Reserved } }

/// new: the open state of one call: its yields not acked (seq, point, rows), and its producer range. Errors: none. Rule: R5, §2.6 `drop_after`. Requests: none. [est 6]
struct CallState {
    table: String,
    producer: String,
    unacked: VecDeque<(u64 /* seq */, YieldPoint, RecordBatch)>,
    /// End of the call's producer range (`u64` position p, spec 3.35).
    range_end: u64,
}

/// new: one closed publish: the request and the part seqs per table it holds (for the ack). Errors: none. Requests: none. [est 2]
struct Outgoing { req: PublishReq, seqs: Vec<(String, u64)> }

impl NodePublisher {
    /// new: the publisher of one lease; spawns `sender`, `acks` (pipe mode) and `ticker` (every `commit_interval`); the spill file under `BlockCache::dir("spill")`. Errors: IO creating the spill file. Requests: none. [est 22]
    pub fn new(job: &str, generation: u64, node: &str, to: PublishTo, commit_interval: Duration,
               schema_versions: BTreeMap<String, u64>, disk: Arc<BlockCache>) -> Result<NodePublisher>;
    /// new: `LeaseEnd::Moved` (spec 7.1): stops the tasks, drops the pipe reference, every pending and unacked part and the spill file; no last publish. Errors: none. Requests: none. [est 6]
    pub fn drop_all(&self);
    /// Inline parts wait for the next trigger; op-cache entry parts go on `Interval` and `SlowRow`; a `blobs.lance` part is sent at once alone (`BlobPack`); rows that bring `_id` by value get `Part.ids` after dedup (later of a retry wins; same job, other `_pos` → `DuplicateId`). Sets `Part.seq` and `schema_version`. Errors: none returned (a `DuplicateId` is the sender's lease error, `State.error`). Rule: spec 7.13, 3.27. Requests: none (a `BlobPack` part wakes the sender: 1 publish ½ node↔coordinator). [est 30]
    pub fn add(&self, part: Part, inline: Option<RecordBatch>, ids: Option<RecordBatch>);
    /// new: `add` with the whole body (widened schema, named blob hashes, yield point). Errors: `Error::DuplicateId{table, ids}` from `dedup_ids`. Rule: as `add`. Requests: as `add`. [est 26]
    pub fn add_with(&self, part: Part, body: PartBody) -> Result<()>;
    /// new (through `NodeRuntime::add_blobs`, spec 7.13, 7.23): `blobs.lance` rows (hash, pack) of a blob a worker put, as a `blobs.lance` Append part with its `pack`, sent at once alone (`Trigger::BlobPack`); later parts naming the hashes get `DependsOn::BlobPack{pack}`. Errors: none. Rule: R9-B3, US002, open-fixes LT052. Requests: 1 publish (½ node↔coordinator). [est 10]
    pub fn add_blobs(&self, rows: RecordBatch, pack: String);
    /// Spec §7 types `ranges(ProducerRange)`: a producer range this lease completes, gaps included; goes in the next publish's `Publish.ranges`. Errors: none. Rule: s4 §4.3. Requests: none. [est 4]
    pub fn ranges(&self, r: ProducerRange);
    /// An ended call's record; sent with the publish holding its last parts; its yields leave `last_pending` once acked. Errors: none. Rule: s4 §4.3, UA015. Requests: none. [est 6]
    pub fn call_end(&self, c: CallRecord);
    /// new: coverage rows of fragments this node finished with no failed row (open-fixes FRI 26). Errors: none. Rule: s1 `covered`. Requests: none. [est 4]
    pub fn covered(&self, c: Vec<Covered>);
    /// new: rows of a system table (`fg.errors`, `fg.logs`, `fg.calls`) for this job; joined per table into one inline Append part at the next trigger (table names as signatures-store.md's system tables name them). Errors: none. Rule: §5.5 step 2, invariant 39. Requests: none. [est 8]
    pub fn record(&self, table: &str, rows: RecordBatch);
    /// Sends what is pending when a trigger fires; never waits for the ack. `Idle`, `Cancelled`, `ReaderWaits` set `Publish.now`. Errors: none. Rule: §2.6, §5.3 "When a cycle starts". Requests: 0 or 1+ publishes (½ node↔coordinator each, ≤ 64 inline parts and ≤ 4 MiB body). [est 14]
    pub fn trigger(&self, why: Trigger);
    /// "Publish now": sends what is pending with `now` set and returns that publish's ack (US057). Errors: the sender's error; `Error::Fenced`. Rule: §2.6. Requests: ≥ 1 publish (½ node↔coordinator) and its ack. [est 14]
    pub async fn flush(&self) -> Result<PublishAck>;
    /// The last yield of `call` not yet acked, with its rows (R5; US011, US014, US025, US032, US036, US062). Errors: none. Rule: §2.6. Requests: none. [est 8]
    pub fn last_pending(&self, call: &str) -> Option<(YieldPoint, RecordBatch)>;
    /// Spec §7 types `drop_after(call, pos)` (spec 7.16): drops unsent rows of `call` after `pos`; when rows after `pos` were already handed on, queues and returns the withdrawal part `Delete` with `PosRange{lo: [pos + 1], hi: [range_end], call: Some(call)}` and the next seq of the call's table, after the call's sent parts; `None` when every withdrawn row was unsent. Errors: none. Rule: §2.6, US014, US015, US026, US084, §5.2 step 2. Requests: none (rides the next publish). [est 26]
    pub fn drop_after(&self, call: &str, pos: u64) -> Option<Part>;
    /// The next `FragmentRef::Job{generation, n}` for a fragment this lease starts on `table`. Errors: none. Rule: §4.2 "Base files". Requests: none. [est 6]
    pub fn new_fragment(&self, table: &str) -> FragmentRef;
    /// new: whether the coordinator's inline budget is full (last ack): base files and op files under 256 KiB are then PUT by the node. Errors: none. Rule: LT037. Requests: none. [est 3]
    pub fn budget_full(&self) -> bool;
    /// new: waits while the spill reserve is waiting (`BlockCache::full_of_pins`) or pending bodies pass the disk budget; sets the stage's wait reason "publish buffer full". Errors: `Error::Cancelled` when the lease ends while waiting. Rule: UD077, US050, UC007, UC031. Requests: none. [est 12]
    pub async fn wait_room(&self, bytes: u64) -> Result<()>;
    /// new: watch of the fence; stages stop when it turns true (`LeaseEnd::Moved`). Errors: none. Rule: §5.6, open-fixes §4.0. Requests: none. [est 3]
    pub fn fenced(&self) -> watch::Receiver<bool>;
    /// The last publish (`lease_done`, `error`, `now`): every pending part rides it (spec 7.1; more publishes before it only when the caps of spec 3.27 need them); waits for every ack. Errors: the sender's error; `Error::Fenced` is returned as Ok (the lease ends `Moved`; the new lease redoes it). Rule: spec 7.1, 6.20. Requests: ≥ 1 publish (½ node↔coordinator) and every ack. [est 18]
    pub async fn end(&self, lease_done: bool, error: Option<WireError>) -> Result<()>;
    /// new (spec 6.31 rule 3): puts `units` in `State.shrunk` and fires `Trigger::Shrunk`: the next closed publish (pending parts or none) carries it as `Publish.shrunk`, on this lease's ordered pipe, so it reaches the coordinator before any later `lease_done`. Dropped when the `lease_done` publish is already closed (`done_closed`). Errors: none. Requests: 1 publish (½ node↔coordinator). [est 8]
    pub fn shrunk(&self, units: ShrunkUnits);
}

impl Inner {
    /// new: moves pending parts into closed publishes: per trigger which parts go (inline on any trigger, cache parts on `Interval`/`SlowRow`/end, a `blobs.lance` part alone), seq order per table kept, a publish closed when the next part passes 64 inline parts or 4 MiB of body; `ids` over 4 MiB alone are PUT as `_fg/ids/<uuid>.arrow` (`Ids::File`); ranges, calls and covered go with the publish that holds their last parts. Errors: store errors of the ids PUT past `Retry::STORE`. Rule: spec 3.27, §5.2. Requests: 0 or 1 PUT (node↔store) per ids file over 4 MiB. [est 60]
    async fn close(&self, why: Trigger) -> Result<()>;
    /// new: pipe mode: `Pipe::push` of each closed publish in order (waits only for the window, spec 3.1), its seqs onto `sent`; control mode: `ControlPlane::publish(p, inline, body)` awaited one at a time, then `apply`. Errors: none returned (kept in `State.error`). Rule: spec 3.8, 7.14. Requests: 1 publish (½ node↔coordinator) per closed publish. [est 22]
    async fn sender(self: Arc<Self>);
    /// new (pipe mode): `Pipe::next` in push order → `apply`. Errors: none returned. Requests: none. [est 8]
    async fn acks(self: Arc<Self>);
    /// new: applies one ack: releases its parts and spill records, moves yields out of `last_pending`, sets `budget_full`; a `None` version sets `fenced` and drops all pending. Errors: none. Rule: spec 6.5, 7.15. Requests: none. [est 18]
    fn apply(&self, seqs: Vec<(String, u64)>, ack: Result<PublishAck>);
    /// new: every `commit_interval` fires `Trigger::Interval`. Errors: none. Rule: §5.3 trigger (a). Requests: as `trigger`. [est 8]
    async fn ticker(self: Arc<Self>);
    /// new: puts a part's body in memory while bodies in memory stay ≤ 2 × part size, else spills it (`BlockCache::reserve` first). Errors: IO; waits when the reserve waits. Rule: §2.6 "Memory holds at most 2 × part size". Requests: none. [est 18]
    async fn hold(&self, body: PendingBody, bytes: u64) -> Result<PendingBody>;
    /// new (kept rule of `S/tables/handle.rs:377-420`): dedups rows by `_id` within the batch, the later wins; a second row of this job with the same `_id` at another `_pos` is refused. Errors: `Error::DuplicateId { table, ids }` (≤ 10 ids). Rule: §4.2 "Ids and upserts", spec 5.10. Requests: none. [est 30]
    fn dedup_ids(table: &str, rows: RecordBatch, ids: RecordBatch) -> Result<(RecordBatch, RecordBatch)>;
    /// new: `Part.known` bytes: the named hashes not in this publish's packs, sorted, zstd. Errors: none. Rule: §2.2 `Part.known`, §4.4 "gc". Requests: none. [est 10]
    fn known(hashes: &mut Vec<Key>) -> Option<Vec<u8>>;
    /// new: one body batch from the pending bodies of a publish (each `BodyIdx` a row of it). Errors: `Error::Storage` (IPC). Rule: §3.1 "Envelope". Requests: none. [est 16]
    fn body(parts: &mut [PendingPart], spill: &crate::execution::util::SpillFile) -> Result<(Vec<Part>, Vec<Option<RecordBatch>>, fg_protocol::Body)>;
}

/// new: inline parts per publish. Errors: none. Rule: spec 3.27. Requests: none. [est 1]
const MAX_INLINE_PARTS: usize = 64;
/// new: body bytes per publish, and the `Part.ids` size past which ids are PUT. Errors: none. Rule: spec 3.27. Requests: none. [est 1]
const MAX_BODY: u64 = 4 << 20;
/// new: an inline part is under this. Errors: none. Rule: spec 3.27, §3.1 "Inline publish parts". Requests: none. [est 1]
const INLINE_PART: u64 = 256 << 10;
```

Sum: the `[est]` tags 545 + imports 11 = **556** lines vs budget 470 (+18%; 2026-11-25: `shrunk`, `Trigger::Shrunk` and two `State` fields +11, spec 6.31).

Why over: the rules folded in (the 64-part/4 MiB caps and `Ids::File` of spec 3.27, the fence
drop, the spill reserve of 7.15, `last_pending`/`drop_after` per call, `record` replacing the
deleted `SystemWriter`, the two publish targets of §7) add about 150 lines; the one pipe and
the shared `SpillFile` removed the resend deque and the private spill (≈ 70).

### `next/crates/node/src/execution/cells.rs`
Budget 270 (interfaces §1.2), new. `CellWriters`: per (table, fragment, op) this node writes, the
cells (own and pushed `Cells`), rows done, and when the op file is written (§4.2 "When an op file
is written", "Who writes").

Rules (§4.2):
- One writer per (fragment, op): the node `route` gives for the fragment's partition; other
  nodes send it `Cells{fragment}` batches. The combined writer of rule 3 (all ops of one
  fragment on one node) is that same route.
- Due: rows done = the fragment's rows (own rows plus `FragmentEnd{rows}` of senders); job end;
  cancel; a waiting reader; else, with new cells, at most once per T = max(commit_interval,
  10 × last write time), for every fragment size.
- Each write is a whole file: for an `Id` fragment, `merged_with_old` fills rows not done from
  the old file; a `Job` fragment's file is written only after its `FragmentEnd` (its row count
  is known then; rows not done are NULL). Types are the lease's output types. Through
  `Pipe<StorePut>` (multipart over 16 MiB); an open multipart upload is never published.
- A file under 256 KiB with `budget_full` false goes inline (spec 3.27, 7.15).
- Cache entries do not wait for op files (they go through `NodePublisher::add` at once).
- A failed cell: NULL in the file, no cache entry, no covered row (open-fixes FRI 26).

```rust
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use fg_core::Result;
use fg_protocol::{FragmentRef, Part, PartKind};
use fg_store::Store;

/// Spec §7 types `CellWriters { /* per (table, fragment, op) this node writes */ }`: one per lease, held in `Ctx.cells` and shared by its stages, so every method takes `&self` and the files sit behind one lock (never held across an await: `due` takes the due files out, writes them, and puts back their state). Errors: none. Rule: spec 5.9-5.10, 7.11. Requests: none. [est 9]
pub struct CellWriters {
    files: std::sync::Mutex<BTreeMap<(String, FragmentRef, String), CellFile>>,
    /// Output schema per table (`LeaseSpec.outputs`), the op files' types.
    outputs: BTreeMap<String, SchemaRef>,
    /// Open `Dataset` per table at the lease's version, for `merged_with_old` of `Id` fragments.
    datasets: BTreeMap<String, lance::Dataset>,
    commit_interval: Duration,
    budget_full: std::sync::atomic::AtomicBool,
}

/// new: one (table, fragment, op) this node writes. Errors: none. Rule: §4.2 "When an op file is written". Requests: none. [est 14]
struct CellFile {
    /// Cells since the fragment's start in this lease (own + pushed), each with `_pos`.
    cells: Vec<RecordBatch>,
    bytes: u64,
    rows_done: u64,
    /// The fragment's rows: from the lease for `Id`, from `FragmentEnd` for `Job` (None until then).
    rows_total: Option<u64>,
    /// First new cell not yet in a written file.
    first_new_at: Option<Instant>,
    /// Duration of the last write (T = max(commit_interval, 10 × it)).
    last_write: Duration,
    written_at: Option<Instant>,
    /// A committed-only reader waits for this fragment.
    reader_waits: bool,
    /// Rows of failed cells (no covered row for the fragment, FRI 26).
    failed: u64,
}

impl CellWriters {
    /// new: the writers of one lease: output schemas and datasets from the lease. Errors: none. Rule: spec 3.31 `LeaseSpec.outputs`. Requests: none (the datasets are opened from the lease's heads). [est 10]
    pub fn new(outputs: BTreeMap<String, SchemaRef>, datasets: BTreeMap<String, lance::Dataset>, commit_interval: Duration) -> CellWriters;
    /// Spec §7 `add`: cells of (table, fragment, op), own or pushed. Errors: none. Requests: none. [est 8]
    pub fn add(&self, table: &str, fragment: FragmentRef, op: &str, cells: RecordBatch);
    /// new: the fragment's row count is known (`FragmentEnd{fragment, rows}` from its producer or a sender). Errors: none. Rule: spec 7.11. Requests: none. [est 6]
    pub fn fragment_end(&self, table: &str, fragment: FragmentRef, rows: u64);
    /// new: a committed-only reader waits for `table`: its fragments' files are due at the next `due`. Errors: none. Rule: `Trigger::ReaderWaits`. Requests: none. [est 6]
    pub fn reader_waits(&self, table: &str);
    /// new: the last ack's `budget_full` (from `NodePublisher::budget_full`). Errors: none. Rule: spec 7.15. Requests: none. [est 3]
    pub fn set_budget_full(&self, full: bool);
    /// new: rows of failed cells of a fragment (for `covered_rows`). Errors: none. Rule: FRI 26. Requests: none. [est 4]
    pub fn failed(&self, table: &str, fragment: FragmentRef) -> u64;
    /// Spec §7 `due(store, now, end) -> Vec<Part>`, here with each part's inline rows beside it (an inline op file's rows must reach `NodePublisher::add`, spec 3.27; see the part C Needs list): files due by the rules above, each a whole `OpFiles` part. Errors: store errors past `Retry::STORE`; C8 cast refusals naming the column. Rule: §4.2 "When an op file is written". Requests: per due file: inline 0; else 1 PUT (multipart ⌈S / 16 MiB⌉ + 2 over 16 MiB) node↔store, plus for an `Id` fragment with rows not done the old file's column reads (ranged GETs, block cache first). [est 40]
    pub async fn due(&self, store: &Store, now: Instant, end: bool) -> Result<Vec<(Part, Option<RecordBatch>)>>;
    /// new: whether one file is due now. Errors: none. Rule: as `due`. Requests: none. [est 12]
    fn is_due(f: &CellFile, now: Instant, end: bool, interval: Duration) -> bool;
    /// new: the file's rows: cells concatenated, sorted by `_pos`, last cell of a row wins; for `Id` with rows not done `merged_with_old(ds, fragment, op_fields, cells)`; for `Job`, NULL rows not done; cast to the output types (`util::cast_to`). Errors: `Error::Storage`, C8 refusals. Rule: §4.2 "Data files" 2, "Types" rule 1. Requests: as `due` (old-file reads). [est 30]
    async fn whole(&self, key: &(String, FragmentRef, String), f: &CellFile) -> Result<RecordBatch>;
    /// new: writes one op file with `fg_store::write_cells(store, table, out, fragment, op, cells) -> (FileRef, Option<SchemaRef>)` (`plan/signatures-store.md:663`) and builds its `OpFiles` part with the `FileRef` (no `pos` for op files) and the widened schema. Errors: store errors; `TypeConflict`. Rule: as `due`. Requests: 1 PUT (or multipart) node↔store. [est 18]
    async fn write(store: &Store, table: &str, fragment: FragmentRef, op: &str, rows: RecordBatch) -> Result<Part>;
}
```

Sum: the `[est]` tags 160 + imports 8 = **168** lines vs budget 270 (−38%).

Why under: `route`/`writer` live in `edge.rs` (spec §7 types) and the base-file side in
`stage.rs` `Outlets`. Nothing is left out.

# Part E: signatures of `fg-ui`, `apps/fg` and `apps/py` (`_native`)

Sources: `plan/spec.md` §3 (3.7-3.12 `Pipe`, 3.31-3.36), 5.59, 5.61, §8, 9.4, §10, §12, §13;
`plan/interfaces.md` §1.2 (rows and budgets, lines 231-255), §2.7 (`Backend`, lines 1815-1870),
§3 (methods, lines 2040-2070), §6.5 (CLI); `plan/dedup.md` (H10, H16, H17, H19, H20, C1, C13-C16,
D1, D7-D14); today's code under `crates/ui/src`, `apps/fg/src`, `apps/py/src`. Short cites:
`UI/` = `crates/ui/src/`, `FG/` = `apps/fg/src/`, `PY/` = `apps/py/src/`, `py/` =
`python/fieldgraph/`.

`fg_core::`, `fg_protocol::` and `fg_store::` paths are matched against
`plan/signatures-base.md` and `plan/signatures-store.md`; `fg_coordinator::` and `fg_node::`
paths against parts A-D. An item those files do not have yet is listed under "Needs from other
files (part E)" with the exact signature this part calls.

---

### `next/crates/ui/src/lib.rs`
Budget 150 (interfaces §1.2), from `UI/lib.rs` (223). The `Backend` trait the page's routes call, and its two impls: a local store read in this process, or a cluster.

```rust
/// kept: UI/lib.rs:1-22. Module doc, `mod http;`, uses, `pub use http::{Reach, serve, token};`. Requests: none. [est 12]
mod http;
pub use http::{Reach, serve, token};

/// kept: UI/lib.rs:25. First rows of each stored table shown in its box (passed to `graph`). Requests: none. [est 2]
const SAMPLE_ROWS: usize = 3;

/// kept: UI/lib.rs:28-43. Where the page's data comes from. Every method is one read; none is O(rows) of a table (memory `ui-scale`: `sizes` is cached by version in `fg_store::tables::sizes`, `sample` reads `ROW_SAMPLE` rows by position). [est 16]
pub trait Backend: Send + Sync {
    /// The project's graph (`job` None) or what `job` ran, as `fg graph` prints it.
    fn graph(&self, job: Option<String>) -> BoxFuture<'_, fg_core::Result<serde_json::Value>>;
    /// `{"status", "error", "ops": {op: Progress}}` of a job.
    fn progress(&self, job: String) -> BoxFuture<'_, fg_core::Result<serde_json::Value>>;
    /// A read-only query, as `fg sql` runs it.
    fn sql(&self, query: String, params: serde_json::Value) -> BoxFuture<'_, fg_core::Result<Vec<RecordBatch>>>;
    /// `Tables::sizes` of `tables` (cached by version).
    fn sizes(&self, tables: Vec<String>) -> BoxFuture<'_, fg_core::Result<serde_json::Value>>;
    /// `Tables::storage`: everything the project's store holds.
    fn storage(&self) -> BoxFuture<'_, fg_core::Result<serde_json::Value>>;
    /// `Tables::sample` of `table`.
    fn sample(&self, table: String, columns: Option<Vec<String>>) -> BoxFuture<'_, fg_core::Result<serde_json::Value>>;
    /// The bytes of blob `hash` (the `/source` route reads a job's code bundle).
    fn blob(&self, hash: String) -> BoxFuture<'_, fg_core::Result<Vec<u8>>>;
}

/// kept: UI/lib.rs:51-55, + `project` (the catalog's getters take the project, interfaces §2.3 `Catalog::job(project, id)`). A local store read by this process; it never opens a `ProjectHost` (that would recover and write the catalog beside a test-mode client of the same store). [est 6]
pub struct Local {
    catalog: fg_store::catalog::Catalog,
    project: String,
    tables: Arc<fg_store::tables::Tables>,
    sql: Arc<fg_store::sql::SqlEngine>,
}

impl Local {
    /// kept: UI/lib.rs:58-64, + `project`. Requests: none. [est 3]
    pub fn new(catalog: fg_store::catalog::Catalog, project: String, tables: Arc<fg_store::tables::Tables>, sql: Arc<fg_store::sql::SqlEngine>) -> Local;
}

/// kept: UI/lib.rs:67-115. Each method reads the local store or catalog. Requests: none on the network; node↔store reads only (catalog SQLite, Lance metadata). [est 36]
impl Backend for Local {
    /// `fg_coordinator::graph(&catalog, &project, &sql, job, SAMPLE_ROWS)` (part A free fn, kept `C/diagram.rs:31`, + `project`). [est 5]
    fn graph(&self, job: Option<String>) -> BoxFuture<'_, fg_core::Result<serde_json::Value>>;
    /// `catalog.job(project, job)` (NotFound when absent) → `fg_coordinator::job_progress_json(&row, None)` (part A), the one builder of this JSON (dedup D10; `ProjectHost::progress` uses it too; a local reader has no live totals, so the row's stored progress shows). Errors: NotFound "job {job}". [est 6]
    fn progress(&self, job: String) -> BoxFuture<'_, fg_core::Result<serde_json::Value>>;
    /// `serde_json::from_value::<Params>` (signatures-base: `Params` holds `serde_json::Value`s), `SqlEngine::sql(&query, &params)`, collected. [est 9]
    fn sql(&self, query: String, params: serde_json::Value) -> BoxFuture<'_, fg_core::Result<Vec<RecordBatch>>>;
    /// `Tables::sizes(&tables)` (cached by version). [est 3]
    fn sizes(&self, tables: Vec<String>) -> BoxFuture<'_, fg_core::Result<serde_json::Value>>;
    /// `Tables::storage()`. [est 3]
    fn storage(&self) -> BoxFuture<'_, fg_core::Result<serde_json::Value>>;
    /// `Tables::sample(&table, columns)`. [est 3]
    fn sample(&self, table: String, columns: Option<Vec<String>>) -> BoxFuture<'_, fg_core::Result<serde_json::Value>>;
    /// `std::fs::read(blobs.path(&Key::from_hex(hash)))` (signatures-store `Blobs::path(&self, hash: &Key) -> Result<PathBuf>`; a local store has every blob on disk). [est 4]
    fn blob(&self, hash: String) -> BoxFuture<'_, fg_core::Result<Vec<u8>>>;
}

/// kept: UI/lib.rs:119-125. A project on a cluster: graph, counters and catalog-only SQL from the coordinator, the rest from the data node it names. [est 6]
pub struct Cluster {
    coord: Arc<fg_protocol::transport::Peer>,
    project: String,
    /// The lazy data-node connection, reopened after a drop (dedup D7: one `DataConn` for the ui, `_native` and `fg sql`).
    data: fg_protocol::transport::DataConn,
    /// `<cache>/blobs`: where `/source` bundles land (`fetch_to`, dedup D8).
    cache: PathBuf,
}

impl Cluster {
    /// kept: UI/lib.rs:128-136; `DataConn::new(coord, address, ca, project)` (Needs). Requests: none. [est 4]
    pub fn new(coord: Arc<fg_protocol::transport::Peer>, address: fg_protocol::transport::Address, ca: String, project: String, cache: PathBuf) -> Cluster;
}

/// kept: UI/lib.rs:154-223; `progress` is one request now (dedup C16, D10). Every data-node request takes its peer from `self.data.get()` (1 × client↔coordinator `data_node` + the dial when the connection is new, redialled by `Retry::run`, spec 3.7; else none). [est 39]
impl Backend for Cluster {
    /// Requests: 1 × client↔coordinator `graph {job, rows: SAMPLE_ROWS}` (spec 3.33 "draw, graph": rows sampled on a data node). [est 6]
    fn graph(&self, job: Option<String>) -> BoxFuture<'_, fg_core::Result<serde_json::Value>>;
    /// Requests: 1 × client↔coordinator `progress {job}`; the reply is `job_progress_json` with `status`, `error`, `started`, `finished`, `ops` (part A `ProjectHost::progress`, D10, C16), passed on as it is. [est 4]
    fn progress(&self, job: String) -> BoxFuture<'_, fg_core::Result<serde_json::Value>>;
    /// `fg_store::sql::catalog_only(&fg_store::sql::parse(&query)?)` (dedup D9, Needs) true → 1 × client↔coordinator `sql {query, params, recipes: []}`, rows in the reply body (so `/source`'s `fg.jobs` query reaches the catalog: a data node's `NodeCatalog` serves only `head` and `job_status`, part B `peers.rs`); else 1 × client↔data node `sql {query, params}` streaming `SqlRows` until `end` (spec 3.33). [est 14]
    fn sql(&self, query: String, params: serde_json::Value) -> BoxFuture<'_, fg_core::Result<Vec<RecordBatch>>>;
    /// Requests: 1 × client↔data node `sizes {tables}`. [est 4]
    fn sizes(&self, tables: Vec<String>) -> BoxFuture<'_, fg_core::Result<serde_json::Value>>;
    /// Requests: 1 × client↔data node `storage {}`. [est 3]
    fn storage(&self) -> BoxFuture<'_, fg_core::Result<serde_json::Value>>;
    /// Requests: 1 × client↔data node `sample {table, columns}`. [est 4]
    fn sample(&self, table: String, columns: Option<Vec<String>>) -> BoxFuture<'_, fg_core::Result<serde_json::Value>>;
    /// `fg_protocol::transport::fetch_to(peer, &hash, &self.cache)` (D8, Needs) then `std::fs::read`. Requests: 0 when cached, else ⌈size / BLOB_CHUNK⌉ × client↔data node `Fetch`/`Blob` (spec 3.34 `Fetch` client → data node; a plain request, not `Pipe<BlobFetch>`, which is node → node, interfaces.md:1979). [est 4]
    fn blob(&self, hash: String) -> BoxFuture<'_, fg_core::Result<Vec<u8>>>;
}
```

Sum: 12 + 2 + 16 + 6 + 3 + 36 + 6 + 4 + 39 = 124 lines vs budget 150 (−17%): `progress_json` and the two-request `progress` go (dedup D10, C16), `data()` moves into `DataConn` (D7), `blob` uses `fetch_to` (D8).

### `next/crates/ui/src/http.rs`
Budget 300 (interfaces §1.2), from `UI/http.rs` (449, of which 18 are tests). The page's HTTP/1.1 server: one request per connection, `Host` check, token, routes `/`, `/elk.js`, `/graph`, `/progress`, `/sql`, `/storage`, `/sample`, `/sizes`, `/source`. `page.html` is reused unchanged and not counted (§1.2).

```rust
/// kept: UI/http.rs:19. The page (reused, not counted). [est 1]
const PAGE: &str = include_str!("page.html");
/// kept: UI/http.rs:21. elkjs 0.9.3, the layout the page runs. [est 1]
const ELK: &str = include_str!("../vendor/elkjs/elk.bundled.js");
/// kept: UI/http.rs:22. [est 1]
const MAX_HEAD: usize = 16 << 10;
/// kept: UI/http.rs:23. [est 1]
const MAX_BODY: usize = 64 << 10;
/// kept: UI/http.rs:25. Rows a `/sql` answer carries at most (open-fixes F5i.9). [est 1]
const MAX_ROWS: usize = 1000;
/// kept: UI/http.rs:26. [est 1]
const CONNECTIONS: usize = 32;
/// kept: UI/http.rs:27. [est 1]
const READ_TIMEOUT: Duration = Duration::from_secs(10);

/// kept: UI/http.rs:30-34. 32 hex digits from `/dev/urandom`. Errors: Io. Requests: none. [est 5]
pub fn token() -> fg_core::Result<String>;

/// kept: UI/http.rs:38-44. Who reaches the server, which decides the `Host` names it answers. [est 5]
pub enum Reach {
    /// `Host` must be `127.0.0.1:<port>` or `localhost:<port>` (DNS rebinding).
    Loopback,
    /// Any `Host`: the token alone guards it (`fg ui --listen 0.0.0.0`).
    Network,
}

/// kept: UI/http.rs:46-78. Accepts connections until the process ends, at most `CONNECTIONS` at once, each on its own task. Errors: Io from `accept`. Requests: none (each route below names its own). [est 28]
pub async fn serve(listener: tokio::net::TcpListener, backend: Arc<dyn crate::Backend>, token: String, reach: Reach) -> fg_core::Result<()>;

/// kept: UI/http.rs:80-87. One parsed request. [est 8]
struct Request {
    method: String,
    path: String,
    query: Vec<(String, String)>,
    host: Option<String>,
    token: Option<String>,
    body: Vec<u8>,
}

impl Request {
    /// kept: UI/http.rs:90-95. The first query value named `name`. [est 5]
    fn param(&self, name: &str) -> Option<&str>;
}

/// kept: UI/http.rs:98-102. [est 5]
struct Response {
    status: &'static str,
    kind: &'static str,
    body: Vec<u8>,
}

impl Response {
    /// kept: UI/http.rs:105-111. [est 6]
    fn json(status: &'static str, v: &serde_json::Value) -> Response;
    /// kept: UI/http.rs:113-115. `{"error": message}`. [est 3]
    fn error(status: &'static str, message: &str) -> Response;
}

/// kept: UI/http.rs:118-142. Reads one request within `READ_TIMEOUT`, answers it with the fixed security headers (CSP, nosniff, no-store, `Connection: close`). Errors: Io. [est 22]
async fn connection(stream: tokio::net::TcpStream, backend: &dyn crate::Backend, token: &str, hosts: Option<&[String]>) -> fg_core::Result<()>;

/// kept: UI/http.rs:144-217. Head ≤ `MAX_HEAD`, body ≤ `MAX_BODY` by `Content-Length`; headers `Host`, `X-Fg-Token`. Errors: Definition("request head too large" | "bad Content-Length" | "request body too large" | "connection closed ..."). [est 58]
async fn read_request(stream: &mut tokio::net::TcpStream) -> fg_core::Result<Request>;

/// kept: UI/http.rs:220-244. `%XX` escapes and `+` of a query string. [est 22]
fn decode(s: &str) -> String;

/// kept: UI/http.rs:246-314. `Host` check (403), token check (`?t=` for `/`, `X-Fg-Token` otherwise; 403), then the route table; 400 when `/progress` or `/source` lack `?job=`, 404 otherwise, 500 with the error text. Requests: per route, as `Backend` (`/graph` 1, `/progress` 2 in one step, `/sql` 1 stream, `/sizes` 1, `/storage` 1, `/sample` 1, `/source` 1 + chunks). [est 56]
async fn respond(req: &Request, backend: &dyn crate::Backend, token: &str, hosts: Option<&[String]>) -> Response;

/// kept: UI/http.rs:320-344. `{"defs": [...], "files": {...}}` of `names` found in `job`'s code bundle (`fg.jobs.bundle`), or null. Requests: `Backend::sql` 1 (`SELECT bundle FROM fg.jobs WHERE id = ..`), `Backend::blob` 1 (+ chunks). [est 24]
async fn source(backend: &dyn crate::Backend, job: &str, names: &str) -> fg_core::Result<serde_json::Value>;

/// kept: UI/http.rs:349-369. The file of `files` defining `name` and the qualname in it. Requests: none. [est 20]
fn defining(files: &BTreeMap<String, &[u8]>, name: &str) -> Option<(String, String)>;

/// kept: UI/http.rs:372-395. Regular files of a ustar archive, by path. Requests: none. [est 22]
fn tar_files(tar: &[u8]) -> BTreeMap<String, &[u8]>;

/// kept: UI/http.rs:398-406. `{"query", "params"}` → `{"rows", "truncated"}`. Errors: Protocol (bad JSON), Definition("sql needs a \"query\""). Requests: `Backend::sql` 1. [est 9]
async fn sql(body: &[u8], backend: &dyn crate::Backend) -> fg_core::Result<serde_json::Value>;

/// kept: UI/http.rs:408-429. Batches → JSON rows, at most `MAX_ROWS`, with `truncated`. Errors: Storage (arrow json writer), Protocol. [est 20]
fn to_json(batches: &[RecordBatch]) -> fg_core::Result<(serde_json::Value, bool)>;
```

Sum: 325 lines vs budget 300 (+8%). (Tests `UI/http.rs:431-449` are kept and not counted.)

---

### `next/apps/fg/src/main.rs`
Budget 3 (interfaces §1.2), reused (`FG/main.rs`, 3 lines). Calls `fg::main`.

```rust
/// kept: FG/main.rs:1-3. Requests: none. [est 3]
fn main() -> anyhow::Result<()>;   // body: fg::main(std::env::args_os().collect())
```

Sum: 3 lines vs budget 3 (0%).

### `next/apps/fg/src/lib.rs`
Budget 910 (interfaces §1.2), from `FG/lib.rs` (990). The `fg` CLI: clap `Cli` and `Command` exactly as today (no command or flag added or removed, interfaces §6.5), and one handler per command that calls `Server`, `NodeHost`, `ProjectHost`, a cluster client connection, or the local store.

```rust
/// kept: FG/lib.rs:1-22. Module doc, `#![recursion_limit = "256"]`, uses, and the release-only global allocator. Requests: none. [est 16]
#[cfg(not(debug_assertions))]
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// kept: FG/lib.rs:26-35 (interfaces §6.5 "CLI"). [est 9]
#[derive(Parser)]
#[command(name = "fg", version, about = "Fieldgraph: streaming dataflow over ordered, versioned tables")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

/// kept: FG/lib.rs:37-166 (interfaces §6.5; spec §8 "no new flag"): every subcommand and flag with today's types; each variant keeps today's doc comment verbatim (they are the `--help` text). [est 128]
#[derive(Subcommand)]
enum Command {
    Server {
        #[arg(long)]
        store: Option<String>,
    },
    Node {
        #[arg(long)]
        connect: Option<String>,
        #[arg(long)]
        runtime: Option<String>,
        #[arg(long)]
        policy: Option<PathBuf>,
        #[arg(long)]
        memory: Option<String>,
        #[arg(long)]
        check: bool,
    },
    Worker {
        #[command(subcommand)]
        action: WorkerAction,
    },
    Project {
        #[command(subcommand)]
        action: ProjectAction,
    },
    Secret {
        #[command(subcommand)]
        action: SecretAction,
    },
    Sql { query: String },
    Gc { target: Option<String> },
    Graph {
        job: Option<String>,
        #[arg(long, conflicts_with = "cluster")]
        store: Option<String>,
        #[arg(long)]
        cluster: Option<String>,
        #[arg(long)]
        project: Option<String>,
        #[arg(long, default_value_t = 2)]
        rows: usize,
    },
    Wait {
        job: String,
        #[arg(long, conflicts_with = "cluster")]
        store: Option<String>,
        #[arg(long)]
        cluster: Option<String>,
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        timeout: Option<f64>,
    },
    Ui {
        #[arg(long, conflicts_with = "cluster")]
        store: Option<String>,
        #[arg(long)]
        cluster: Option<String>,
        #[arg(long)]
        project: Option<String>,
        #[arg(long, default_value_t = 7766)]
        port: u16,
        #[arg(long, default_value = "127.0.0.1")]
        listen: std::net::IpAddr,
    },
    Token {
        #[command(subcommand)]
        action: TokenAction,
    },
    Share {
        table: String,
        #[arg(long)]
        to: String,
        #[arg(long)]
        revoke: bool,
    },
    Store {
        #[command(subcommand)]
        action: StoreAction,
    },
    Update { version: String },
}

/// kept: FG/lib.rs:168-182. [est 13]
#[derive(Subcommand)]
enum WorkerAction {
    Start {
        name: String,
        #[arg(long)]
        connect: String,
    },
    Stop { name: String },
}

/// kept: FG/lib.rs:184-190. [est 6]
#[derive(Subcommand)]
enum ProjectAction {
    Rm { project: String },
}

/// kept: FG/lib.rs:192-200. [est 8]
#[derive(Subcommand)]
enum SecretAction {
    Set { name: String },
    Rm { name: String },
}

/// kept: FG/lib.rs:202-226. [est 22]
#[derive(Subcommand)]
enum TokenAction {
    Create {
        #[arg(long)]
        org: Option<String>,
        #[arg(long)]
        node: bool,
        #[arg(long)]
        owner: bool,
        #[arg(long)]
        hosts: Option<String>,
        #[arg(long)]
        policy: Option<PathBuf>,
    },
    Revoke { id: String },
}

/// kept: FG/lib.rs:228-242. [est 13]
#[derive(Subcommand)]
enum StoreAction {
    Set {
        org: String,
        #[arg(long)]
        role: String,
    },
    Unset { org: String },
}

// ---- helpers ----

/// kept: FG/lib.rs:245-249. `project`, else `FG_PROJECT`. Errors: "set FG_PROJECT to the project name". Requests: none. [est 5]
fn project_name(project: Option<String>) -> anyhow::Result<String>;

/// kept: FG/lib.rs:254-280, with signatures-store's forms: `Store::open(uri, None, BlockCache::open(<cache>, limit)?)`, `Store.local` for the directory, `Catalog::open(url)` taking only the URL, `Tables::new(Arc<Store>)`, then `Tables::load_placement(&catalog, &project)` (today `FG/lib.rs:278`: tables kept in other stores, `store=` a URI, are placed from catalog `locations`; Needs). A local project in `store`, else `FG_STORE`, else `~/.fieldgraph/<project>`; catalog at `FG_CATALOG`, else `sqlite://<store>/_catalog.sqlite`. Returns (project name, tables, catalog). Errors: "a remote store is reached through its cluster: set FG_CLUSTER" when the store is not local. Requests: none on the network (store open, catalog open). [est 28]
async fn local_project(project: Option<String>, store: Option<String>) -> anyhow::Result<(String, fg_store::tables::Tables, fg_store::catalog::Catalog)>;

/// kept: FG/lib.rs:283-288. `FG_STATE_DIR`, else `~/.fieldgraph/server`. [est 6]
fn state_dir() -> PathBuf;

/// kept: FG/lib.rs:291-296. A client connection for `project` (else `FG_PROJECT`). Requests: 1 dial + `Hello` exchange, client↔coordinator. [est 6]
async fn cluster_client(address: &str, project: Option<String>) -> anyhow::Result<Arc<fg_protocol::transport::Peer>>;

/// kept: FG/lib.rs:300-333; the `Hello` comes from `fg_protocol::transport::client_hello` (Needs) so its new fields (`graphs`, `protocol`, `process_start`, `leases`; `Message::Hello`, signatures-base.md:378) are filled in one place; `_native`'s `Cluster::open` uses the same fn. Token `FG_TOKEN`, else `~/.fieldgraph/credentials`. Requests: 1 dial + `Hello`, client↔coordinator; a `protocol` mismatch gets one `Error` (§3.2 `Hello`). [est 24]
async fn coordinator(address: &str, role: &str, project: String) -> anyhow::Result<Arc<fg_protocol::transport::Peer>>;

/// kept: FG/lib.rs:378-383. `--cluster`, else `FG_CLUSTER` unless `--store` names a local store. [est 6]
fn cluster_of(store: &Option<String>, cluster: Option<String>) -> Option<String>;

/// kept: FG/lib.rs:513-517. This machine's host name, for a URL other machines open. [est 5]
fn machine_name() -> String;
/// kept: FG/lib.rs:519-521. `$HOME`, else `/`. [est 3]
fn home() -> PathBuf;
/// kept: FG/lib.rs:523-525. An env var with a default. [est 3]
fn env_or(name: &str, default: impl Into<String>) -> String;

/// kept: FG/lib.rs:551-557. `FG_CA`, else `~/.fieldgraph/ca.pem`. Errors: "reading the cluster CA ... (set FG_CA)". [est 7]
fn cluster_ca() -> anyhow::Result<String>;

/// kept: FG/lib.rs:560-569. CPUs, GPUs and the node's memory limit. [est 10]
fn machine_resources(memory_bytes: u64) -> fg_protocol::Resources;

/// new: `LANCE_INITIAL_UPLOAD_SIZE`, `LANCE_UPLOAD_CONCURRENCY`, `LANCE_USE_VERSION_HINT=0` for `fg server` and `fg node` (spec 3.16: 8 MiB and k of the store link from the link speed and the store rtt the last run stored in the state dir, 150 ms on first start; spec §10 "Env vars"), from `fg_core::lance_settings(state_dir)` (Needs, core: the one place that reads the stored rtt), each only when the user's environment does not set it; returned so `main` can add them to its re-exec environment (Rust 2024 makes `set_var` unsafe in a threaded process). Requests: none. [est 8]
fn lance_env(args: &[std::ffi::OsString]) -> Vec<(String, String)>;

// ---- entry ----

/// kept: FG/lib.rs:674-705; the re-exec environment also gets `lance_env(&args)`. Restarts the process once when `fg_core::MEMORY_SETTINGS`, `RUST_MIN_STACK` (from `fg_core::thread_stack()`) or the Lance settings are unset; then a multi-thread tokio runtime with `max_blocking_threads = cores`. Errors: the exec error. Requests: none. [est 34]
pub fn main(args: Vec<std::ffi::OsString>) -> anyhow::Result<()>;

/// kept: FG/lib.rs:707-990 as a dispatch only: `fg_core::init_logging()`, `Cli::parse_from(args)`, one arm per command calling its handler below. Requests: none itself. [est 46]
async fn run(args: Vec<std::ffi::OsString>) -> anyhow::Result<()>;

// ---- one handler per command ----

/// kept: FG/lib.rs:531-548 (`server`). `fg server`: `fg_coordinator::Server::new(ServerOptions { store_root: store or ~/.fieldgraph/cluster, catalog: FG_CATALOG as `Option<String>` (None = SQLite in each project's store, spec §6 "Types", `C/server.rs:41-42`), listen: Address::parse(FG_LISTEN or "0.0.0.0:7333"), state_dir, cache_dir: state_dir/projects }).await`, then `start()`; prints address, store and CA path; then waits forever. Errors: from `new`/`start`. Requests: none here (the server's own). [est 22]
async fn cmd_server(store: Option<String>) -> anyhow::Result<()>;

/// kept: FG/lib.rs:574-634 (`node`). `fg node`: memory limit (`--memory` via `fg_core::parse_limit`, else the machine's), `--policy` via `fg_store::auth::Policy::load`, `--runtime` via `fg_node::Mode::parse`, `FG_HOST_ID`, `FG_HOST_LABELS`, `FG_COMMIT_INTERVAL_MS`, `FG_NODE_DIR`, `FG_NODE_LISTEN`, `FG_PYTHON`, `FG_TOKEN`, `FG_WORKER_IDLE_MS` → `fg_node::NodeOptions` (kept fields, N/node.rs:71); `fg_node::NodeHost::run(opts, ready)` with a task that prints the data address when `ready` fires (today a print callback, `FG/lib.rs:630`). Errors: "fg node needs --connect fg://host:port", parse errors. Requests: none here (the node's own join). [est 60]
async fn cmd_node(connect: Option<String>, runtime: Option<String>, policy: Option<PathBuf>, memory: Option<String>) -> anyhow::Result<()>;

/// kept: FG/lib.rs:890-900. `fg node --check`: `fg_node::check::missing(&python, gpus)` printed one per line, exit 1 when any; it also prints the socket and link values (`tcp_wmem`, `wmem_max`, `rmem_max`, `tcp_slow_start_after_idle`, `RLIMIT_NOFILE`, link speed, k) as warnings (interfaces §2.1 "Sockets", §6.5). Requests: none. [est 12]
fn cmd_node_check() -> anyhow::Result<()>;

/// kept: FG/lib.rs:642-670 (`worker`). `fg worker start NAME --connect`: exec `FG_PYTHON -m fieldgraph.workers` with `FG_WORKER_NAME`, `FG_PROJECT`, memory settings removed; `unix://` → `FG_NODE_SOCKET`; else `FG_NODE_ADDRESS` and `FG_WORKER_IDENTITY` from the coordinator. Errors: "set FG_PROJECT ...", "set FG_CLUSTER ...", the exec error. Requests: TCP case 1 × client↔coordinator `worker_cert {worker}` (role `worker`). [est 30]
async fn cmd_worker_start(name: String, connect: String) -> anyhow::Result<()>;

/// kept: FG/lib.rs:911-920. `fg worker stop NAME`. Errors: "fg worker stop needs FG_CLUSTER"; the coordinator's refusal while a job holds them. Requests: 1 × client↔coordinator `stop_worker {worker}`. [est 10]
async fn cmd_worker_stop(name: String) -> anyhow::Result<()>;

/// kept: FG/lib.rs:848-868. `fg project rm P`: with `FG_CLUSTER`, 1 × client↔coordinator `remove_project {}` (for project P); else `fg_store::gc::remove_project(&tables, &catalog, &project)` (Needs, store: the local half of `Server::remove_project`, part A nodes.rs, kept `FG/lib.rs:859` today as `fg_store::cache::remove_project`) and removes `~/.cache/fieldgraph/<P>`. Errors: the refusal while a job of P is queued or running. [est 20]
async fn cmd_project_rm(project: String) -> anyhow::Result<()>;

/// kept: FG/lib.rs:808-831. `fg secret set NAME`: value from one stdin line; with `FG_CLUSTER`, 1 × client↔coordinator `set_secret {name, value}`; else `fg_coordinator::secrets::SecretStore::open(catalog, project)?.set(name, value)` (Needs). Requests: as stated. [est 20]
async fn cmd_secret_set(name: String) -> anyhow::Result<()>;

/// kept: FG/lib.rs:832-847. `fg secret rm NAME`: with `FG_CLUSTER`, 1 × client↔coordinator `remove_secret {name}` (the coordinator pushes `SecretRevoked` to nodes holding a lease, §2.5); else `SecretStore::remove`. [est 14]
async fn cmd_secret_rm(name: String) -> anyhow::Result<()>;

/// kept: FG/lib.rs:336-375 (`query`) + FG/lib.rs:710-737. `fg sql QUERY`: `FG_SQL_FORMAT` table|csv|json (else error); local: `SqlEngine::new(tables, Arc::new(catalog) as Arc<dyn CatalogView>, &project).sql(sql, &Params::Positional(vec![]))`; cluster: `fg_store::sql::catalog_only(sql)` (spec 8.2, dedup D9) → 1 × client↔coordinator `sql {query, params: null, recipes: []}`, rows in its body; else 1 × client↔data node `sql` streaming `SqlRows` on `DataConn::get()` (D7; + `data_node` 1 × client↔coordinator when the data connection is new). Errors: "FG_SQL_FORMAT=..: use table, csv or json", SQL errors. [est 58]
async fn cmd_sql(query: String) -> anyhow::Result<()>;

/// kept: FG/lib.rs:768-807, local path changed. `fg gc [TARGET]`: `retention = std::env::var("FG_RETENTION").ok()` (kept, `FG/lib.rs:769`); with `FG_CLUSTER`, 1 × client↔coordinator `gc {target, retention}` (spec 3.33 `gc`, 5.55: the coordinator uses the window of `fg gc`'s environment, `docs/features/cache.md`); else `keep = fg_store::gc::retention(retention.as_deref())?` (None → 7 days; a bad value fails before any request), `local_project`, `store.check_not_claimed()`, `Catalog::open(url)`, `fg_coordinator::ProjectHost::open(project, store, cache, catalog, None, Budget::of_machine())` (it opens the store itself, cross-part decision 7), then `host.gc(target, keep)` and `host.close()` (spec 6.23: waits for catalog transactions in flight), so gc's commits ride the table queues (interfaces §1.2 `gc.rs`: "returns commits for the queue"). Prints the `Collected` line and each dropped column as today. Errors: the store is claimed by `fg server`; gc refusals. [est 36]
async fn cmd_gc(target: Option<String>) -> anyhow::Result<()>;

/// kept: FG/lib.rs:386-430 (`graph`), changed (dedup D10): builds the same `fg_ui::Local` or `fg_ui::Cluster` as `fg ui` and calls `Backend::graph(job)` (with `rows`), and with JOB also `Backend::progress(job)` merged in as `status`, `error`, `ops`; no second copy of the progress JSON. Cluster: `graph {job, rows}` ∥ `progress {job}`: 2 requests, 1 step (the `progress` reply carries `status` and `error`, C16). Errors: "no job {j} in this project". Returns the pretty JSON + "\n". [est 22]
async fn cmd_graph(job: Option<String>, store: Option<String>, cluster: Option<String>, project: Option<String>, rows: usize) -> anyhow::Result<String>;

/// kept: FG/lib.rs:433-465 + :752-767. `fg wait JOB` (prints `running` while a cancel is in progress, spec 8.2 / UC073: `JobStatus` already reads so): cluster → 1 × client↔coordinator `wait {job, timeout}` whose reply is the `JobStatus` (`ProjectHost::wait` returns it, §2.5), so no second `status` request (today 2, `FG/lib.rs:442-447`); local → `catalog.job(project, job)` every 100 ms until not queued/running or the deadline. Prints `{"job", "status", "error"}`; exits 0 succeeded, 1 failed or cancelled, 2 queued or running, 3 partial (§6.5). [est 40]
async fn cmd_wait(job: String, store: Option<String>, cluster: Option<String>, project: Option<String>, timeout: Option<f64>) -> anyhow::Result<()>;

/// kept: FG/lib.rs:468-510 (`ui`). `fg ui`: `fg_ui::Local::new(catalog, project, tables, engine)` or `fg_ui::Cluster::new(coord, address, ca, project, ~/.cache/fieldgraph/<project>/blobs)`; binds `(listen, port)`, makes `fg_ui::token()`, picks `Reach::Loopback` for loopback else `Network` (host name for 0.0.0.0), prints `http://{host}:{port}/?t={token}`, then `fg_ui::serve`. Errors: "cannot listen on ..: pick a port with --port". Requests: cluster: 1 dial + `Hello`; then per page request (fg-ui). [est 42]
async fn cmd_ui(store: Option<String>, cluster: Option<String>, project: Option<String>, port: u16, listen: std::net::IpAddr) -> anyhow::Result<()>;

/// kept: FG/lib.rs:921-975. `fg token create`: the `Grant` rules (`--owner` alone; `--org` without `--hosts`/`--policy`; `--node` needs `--hosts`), `fg_store::auth::check_name("organization", ..)`, prints `Registry::at(&state_dir()).create_token(grant)`. Errors: the four messages of today. Requests: none (state dir only). [est 44]
fn cmd_token_create(org: Option<String>, node: bool, owner: bool, hosts: Option<String>, policy: Option<PathBuf>) -> anyhow::Result<()>;

/// kept: FG/lib.rs:869-871. `fg token revoke ID`: `Registry::at(&state_dir()).revoke_token(&id)`. Requests: none. [est 3]
fn cmd_token_revoke(id: String) -> anyhow::Result<()>;

/// kept: FG/lib.rs:976-978. `fg store set ORG --role R`: `Registry::set_store_role(&org, &role)`. Requests: none. [est 3]
fn cmd_store_set(org: String, role: String) -> anyhow::Result<()>;

/// kept: FG/lib.rs:872-875. `fg store unset ORG`: `Registry::unset_store(&org, &fg_coordinator::known_stores(&state_dir())?)`. Requests: none. [est 4]
fn cmd_store_unset(org: String) -> anyhow::Result<()>;

/// kept: FG/lib.rs:876-888. `fg share P.T --to O [--revoke]`. Errors: "fg share P.T: name the project and its table", "fg share needs FG_CLUSTER". Requests: 1 × client↔coordinator `share {table, to, revoke}` for project P. [est 13]
async fn cmd_share(table: String, to: String, revoke: bool) -> anyhow::Result<()>;

/// kept: FG/lib.rs:979-987. `fg update VERSION`: prints `{"version", "coordinator"}`. Errors: "set FG_CLUSTER ...". Requests: 1 × client↔coordinator `update {version}` (role `client`, empty project: on a client connection whose `Hello` names no project `update` is `fg update`, spec 3.33). [est 10]
async fn cmd_update(version: String) -> anyhow::Result<()>;
```

Sum: 869 lines vs budget 910 (−5%), recounted from the `[est N]` tags of this section (the earlier 924 did not match its tags); `cmd_sql` −6 (`catalog_only`, `DataConn`) and `cmd_graph` −20 (through the ui backends, D10) are in it.

---

### `next/apps/py/src/lib.rs`
Budget 100 (interfaces §1.2), from `PY/lib.rs` (104). Module `_native`: the kept functions, the exceptions, the one guarded entry that turns panics into exceptions, and the atexit hook (interfaces §2.7, §9.1 "Python", coverage 4b, 4c.10).

```rust
/// kept: PY/lib.rs:1-14: module doc, `#![recursion_limit = "256"]`, uses. [est 6]
#![recursion_limit = "256"]
/// kept: PY/lib.rs:7. [est 1]
mod actor;
/// kept: PY/lib.rs:8; its own file (`arrow_ffi.rs`, below). [est 1]
mod arrow_ffi;
/// kept: PY/lib.rs:9. [est 1]
mod client;
/// kept: PY/lib.rs:10. [est 1]
mod link;
/// kept: PY/lib.rs:11. [est 1]
mod runtime;
/// kept: PY/lib.rs:12. [est 1]
mod workers;

/// kept: PY/lib.rs:16. [est 1]
pyo3::create_exception!(_native, RecipeConflict, pyo3::exceptions::PyException);
/// kept: PY/lib.rs:17. [est 1]
pyo3::create_exception!(_native, VersionGone, pyo3::exceptions::PyException);
/// kept: PY/lib.rs:18. [est 1]
pyo3::create_exception!(_native, PermissionDenied, pyo3::exceptions::PyException);
/// kept: PY/lib.rs:19. [est 1]
pyo3::create_exception!(_native, FieldgraphError, pyo3::exceptions::PyException);
/// kept: PY/lib.rs:20. [est 1]
pyo3::create_exception!(_native, PlanningError, pyo3::exceptions::PyValueError);
/// new (spec 2.1 `BundleMissing { hash }`): `args[0]` is the hex hash; `Project._submit` catches it, uploads the bundle and submits once more. [est 1]
pyo3::create_exception!(_native, BundleMissing, FieldgraphError);

/// kept: PY/lib.rs:23-33, + `Error::BundleMissing{hash}` → `BundleMissing(hash)` (a client's `Error{kind: "BundleMissing", ids: [hash]}` is turned back into the variant by fg-protocol, spec 2.1). Runtime error → the Python exception of the same name (NotFound → KeyError, Definition/Planning → PlanningError, else FieldgraphError). [est 12]
pub(crate) fn to_py(e: fg_core::Error) -> PyErr;

/// new (moved from PY/runtime.rs:32-73 `block`/`caught`, now used by `Backend` (both links), `ActorLink` and `WorkerLink` alike: the one guarded entry). Runs `f` on `rt` with the GIL released; a panic inside becomes `FieldgraphError("internal error (a bug in Fieldgraph): <text>; recreate the project (fg.project) instead of retrying the call")`, an `Err` goes through `to_py`; after `shutdown()` ran, it raises `FieldgraphError("the runtime has shut down")` without touching `rt`. Requests: none itself. [est 22]
pub(crate) fn guarded<T: Send>(py: Python<'_>, rt: &tokio::runtime::Runtime, f: impl std::future::Future<Output = fg_core::Result<T>> + Send) -> PyResult<T>;

/// new. A JSON value as a Python object (`json.loads`), for the `dict`/`list` returns of `Backend` (`status`, `wait`, `progress`, `stored_recipes`, `gc`). Errors: Python's. [est 4]
pub(crate) fn to_object(py: Python<'_>, v: &serde_json::Value) -> PyResult<Py<PyAny>>;

/// new. A Python value (`list | dict | None`) as JSON text (`json.dumps`) wrapped as `RawValue`, for `sql` params; the JSON text Python passes (`spec_json`, `request_json`, `op_json`) goes on as `RawValue::from_string` without a parse here (dedup C1: the coordinator parses once with the one fg-protocol helper). [est 5]
pub(crate) fn to_json(py: Python<'_>, v: Option<&Bound<'_, PyAny>>) -> PyResult<Box<serde_json::value::RawValue>>;

/// new. Live runtimes of this process, for the atexit hook. Weak, so a dropped `Backend` leaves it. [est 2]
static LIVE: std::sync::Mutex<Vec<std::sync::Weak<dyn Shutdown>>> = std::sync::Mutex::new(Vec::new());
/// new. Set by `_shutdown`; `guarded` refuses new calls once it is set. [est 1]
pub(crate) static SHUT_DOWN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// new. What the atexit hook calls on each live runtime: a test-mode `Local` waits for `ProjectHost::close` (catalog transactions in flight, spec 6.23, 8.3), a `Cluster` drops its connections; both then stop their tokio runtime so no runtime thread calls `Python::attach` after finalization (risks-fieldgraph 4c row). [est 4]
pub(crate) trait Shutdown: Send + Sync { fn shutdown(&self); }

/// new. Adds a runtime to `LIVE`. [est 3]
pub(crate) fn register(s: std::sync::Weak<dyn Shutdown>);

/// new. `_native._shutdown()`, registered with `atexit` at module init: sets `SHUT_DOWN`, calls `shutdown()` on every live entry with the GIL released. Requests: none (catalog commits are local SQLite). [est 9]
#[pyfunction]
fn _shutdown(py: Python<'_>);

/// kept: PY/lib.rs:36-39. BLAKE3-256 hex. [est 4]
#[pyfunction]
fn hash_bytes(data: &[u8]) -> String;

/// kept: PY/lib.rs:42-45. Tables a SQL query reads. `referenced_tables`, `normalized_sql` and `selects_id` each parse once with `fg_store::parse` (FgDialect) and pass the `&Statement` to the store function of the same name (dedup H15; signatures-store). Errors: PlanningError (parse errors included). [est 4]
#[pyfunction]
fn referenced_tables(sql: &str) -> PyResult<Vec<String>>;

/// kept: PY/lib.rs:48-51. The text a view's SQL is keyed by. [est 4]
#[pyfunction]
fn normalized_sql(sql: &str) -> String;

/// kept: PY/lib.rs:55-62. A column two declared row types (hex Arrow IPC schemas) give conflicting types: (column, type a, type b). [est 8]
#[pyfunction]
fn type_conflict(a: &str, b: &str) -> PyResult<Option<(String, String, String)>>;

/// kept: PY/lib.rs:65-68. Whether a view's query selects `_id` in every arm; None when it cannot tell. [est 4]
#[pyfunction]
fn selects_id(sql: &str) -> Option<bool>;

/// kept: PY/lib.rs:72-81. The `fg` CLI for the package's `fg` script: `fg::main(argv)` with the GIL released; returns the exit code (errors printed). [est 10]
#[pyfunction]
fn cli(py: Python<'_>, argv: Vec<std::ffi::OsString>) -> i32;

/// kept: PY/lib.rs:83-104, + `LANCE_USE_VERSION_HINT=0` unless the user's environment sets it (spec §10 "Env vars"; at module init no Lance call has run yet and no runtime thread exists), + `atexit.register(_native._shutdown)`, + `_shutdown`, `Backend`, `ActorLink`, `ActorReply`, `WorkerLink`, `BundleMissing`; the constructors `Runtime` and `Client` (client.rs, both return a `Backend`, so `_native.Runtime(...)`/`_native.Client(...)` keep today's call forms, `py/project.py:184-189`, `tests/test_actors.py:812`); the constants `SEED` and `HANDLES` from `fg_protocol::frame` (dedup D14: `workers/worker.py` and `tables/tensors.py` import them, no second copy); `Feed` removed (workers.rs). [est 28]
#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()>;
```

Sum: 142 lines vs budget 100 (+42%).
FLAG: the guarded entry (`guarded`, 22, moved here from `PY/runtime.rs:32-73`) and the atexit hook (`LIVE`, `Shutdown`, `register`, `_shutdown`, 19) are new to this file; `runtime.rs` loses `block`/`caught`/`InternalPanic` (42). Per pair lib.rs + runtime.rs the move is neutral: the guard must cover `Backend`, `ActorLink` and `WorkerLink` in both modes, so it lives here.

### `next/apps/py/src/arrow_ffi.rs`
Not a row of interfaces §1.2; counted in the `_native` total (spec §8: `_native` 970). Reused unchanged from `PY/arrow_ffi.rs` (63 lines). Arrow batches to and from pyarrow through the C stream interface, without copies.

```rust
/// kept: PY/arrow_ffi.rs:9-20. A reader handed to pyarrow as `pyarrow.RecordBatchReader` (`_import_from_c`). [est 11]
pub fn to_reader(py: Python<'_>, reader: Box<dyn RecordBatchReader + Send>) -> PyResult<Py<PyAny>>;
/// kept: PY/arrow_ffi.rs:22-25. One batch as a reader. [est 4]
pub fn batch_to_reader(py: Python<'_>, batch: RecordBatch) -> PyResult<Py<PyAny>>;
/// kept: PY/arrow_ffi.rs:28-53. Every batch of a pyarrow `RecordBatchReader`, `RecordBatch` or `Table` (`_export_to_c`); at least one, possibly empty. Errors: PyValueError. [est 25]
pub fn from_py(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<Vec<RecordBatch>>;
/// kept: PY/arrow_ffi.rs:56-63. One batch (several are concatenated). [est 8]
pub fn batch_from_py(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<RecordBatch>;
/// new (moved from PY/runtime.rs:636-654 and PY/client.rs:697-728, one type for both): a `RecordBatchReader` over any batch stream; each `next` blocks on `rt`. Used by `Backend.sql` in both modes (DataFusion stream in test mode, `SqlRows` replies mapped to a stream on a cluster). [est 16]
pub(crate) struct BlockingReader { pub schema: SchemaRef, pub stream: futures::stream::BoxStream<'static, fg_core::Result<RecordBatch>>, pub rt: Arc<tokio::runtime::Runtime> }
impl Iterator for BlockingReader { type Item = Result<RecordBatch, arrow::error::ArrowError>; fn next(&mut self) -> Option<Self::Item>; }
impl RecordBatchReader for BlockingReader { fn schema(&self) -> SchemaRef; }
```

Sum: 64 lines (reused 48 + moved 16), no budget row.

### `next/apps/py/src/client.rs`
Budget 330 (interfaces §1.2), from `PY/client.rs` (849). `Backend`: the one Python class of both modes (dedup D1), its constructors `Runtime` and `Client`, and the cluster link `Cluster`. Each method of the `Backend` set (interfaces §2.7, as changed by spec 8.0 and below) is one `#[pymethods]` fn here. Project-scoped methods go through `Backend::call`, which reaches `ProjectHost::call` in process in test mode and the coordinator over `Pipe<Control>` on a cluster; the coordinator's `client_call` hands the same methods to the same `ProjectHost::call` (Needs, part A), so there is one dispatch. On a cluster, queries, blobs and actor calls go to the data node the coordinator names.

```rust
/// new (dedup D1). The object `Project._runtime` holds (`py/project.py:184-189`). [est 6]
#[pyclass(name = "Backend", module = "fieldgraph._native")]
pub struct Backend {
    rt: Arc<tokio::runtime::Runtime>,
    link: Link,
    /// `$XDG_CACHE_HOME/fieldgraph/<project>`; `blobs/` holds fetched blobs (D8).
    cache: PathBuf,
}
/// new. Where `Backend::call` goes. [est 4]
enum Link { Local(Arc<crate::runtime::Local>), Cluster(Arc<Cluster>) }

/// kept: PY/client.rs:30-53 minus `deferred`, `sent`, `ended` (submit carries only the bundle hash, spec 3.33; hit-only jobs end on the coordinator), `unsettled` (no `settle`, spec 3.33) and the bundle markers (the record is Python's, dedup C14). [est 9]
pub(crate) struct Cluster {
    project: String,
    /// The coordinator `Peer`, replaced by the `Control` pipe's connect after each redial; read by `DataConn` and `ClusterRoute` for tickets.
    coord: Arc<std::sync::Mutex<Arc<fg_protocol::transport::Peer>>>,
    /// Links table row `Control` (spec §3 "Links", 3.2, 3.8): `Count(64)`; `wait`, `progress`, `cancel`, `pin` are resent with the same key after a drop; `Pipe::call` so a long `wait` never holds other calls (spec §3 `Pipe::call`).
    control: fg_protocol::pipe::Pipe<Control>,
    /// The lazy data-node connection (dedup D7, Needs).
    data: fg_protocol::transport::DataConn,
    /// A bundle `upload_bundle` holds until the next control request, which sends it first (spec 9.5).
    bundle: std::sync::Mutex<Option<(String, bytes::Bytes)>>,
}

/// kept: PY/client.rs:57-59 (UC027, spec 3.8 `Control`): the methods `Control::retryable` resends with the same key after a drop. [est 2]
const REPEATABLE: [&str; 4] = ["wait", "progress", "cancel", "pin"];
/// kept: PY/client.rs:60. How long the client redials the coordinator (spec 3.8 `Control`: 60 s). [est 1]
const REDIAL: Duration = Duration::from_secs(60);
/// new: the inline bound of an edit's rows (spec 3.28); larger edits go as an `Upload` stream first. [est 1]
const EDIT_INLINE: usize = 16 << 20;
/// new: hashes per `has_blobs` request (spec 3.33). [est 1]
const HAS_BLOBS_MAX: usize = 65_536;

/// new: one client → coordinator request; `args` is passed through as raw JSON (dedup C1). [est 4]
#[derive(Clone)] struct ControlReq { method: String, args: Box<serde_json::value::RawValue>, body: Option<RecordBatch> }
/// new: one coordinator connection of the `Control` pipe. [est 1]
struct Control { peer: Arc<fg_protocol::transport::Peer> }
/// new. `send`: `peer.call_frame(method, args, body)` (signatures-base.md:1192, with `RawValue` args, dedup C1) → (reply value, reply body); `bytes`: 1 (a `Count` window); `retryable`: `err.is_transient() && REPEATABLE.contains(method)`. The pipe's connect closure dials and sends `client_hello` inside `Retry::PUBLISH.run` with deadline `REDIAL` (spec 3.7: one retry loop; dedup C13: no second redial loop) and stores the new peer in `Cluster.coord`. Requests: 1 × client↔coordinator per request (+ 1 resend with the same key after a drop). [est 18]
impl fg_protocol::pipe::PipeSend for Control { type Req = ControlReq; type Resp = (Box<serde_json::value::RawValue>, Option<RecordBatch>); }

impl Cluster {
    /// kept: PY/client.rs:258-302 (dial part). `Pipe::new(connect, PipeOpts{window: Count(64), retry, start: None, stripe: false})`; the first connection is dialled here, inside `open`, so a wrong address fails at `fg.project` (today `PY/client.rs:258-302`), not at the first call. Errors: the dial error after `REDIAL`. Requests: 1 dial + `Hello`. [est 12]
    async fn open(project: String, address: fg_protocol::transport::Address, ca_pem: String, token: Option<String>) -> fg_core::Result<Cluster>;
    /// new: one control request. When `bundle` holds an upload: `futures::try_join(control.call(upload_bundle{hash} + bytes row), control.call(req))`; join polls the upload first, so it takes the lower key and the coordinator acts on it first (spec 3.17: a framed pipe is acted on in push order), and an upload error fails this request (spec 9.5). Else `control.call(req)`. Errors: the reply's `Error`. Requests: 1 × client↔coordinator (+ the upload in the same step). [est 14]
    async fn call(&self, method: &str, args: Box<serde_json::value::RawValue>, body: Option<RecordBatch>) -> fg_core::Result<(Box<serde_json::value::RawValue>, Option<RecordBatch>)>;
    /// new (spec 5.59, LJ023; dedup H16, H17). `hashes[i]` is the BLAKE3 of the file `paths[i]` that Python's `keys.path_hash` record holds (`py/cache/keys.py:754`), so Rust does not hash it again; `None` marks a directory value, which Python has packed as one tar file (`_put_path`, `py/tables/codec.py:630-651`): Rust hashes that tar over the bytes it reads (spec 5.59, `path_hash` of a directory hashes its files' hashes, `:750-752`) and returns the hash in its slot. `has_blobs{hashes}` per `HAS_BLOBS_MAX` on the data node → bitmap; the missing files go on one `Pipe<Upload>` (`Upload::new(data peer)`, `UploadChunk`s ≤ `BLOB_CHUNK`, small files joined into one chunk, links table row `Upload`); the stream's end reply comes after the node's `blob_rows` committed (spec 3.33), so nothing else waits (no `settle`). Errors: Storage("file changed while it was sent") from the node's check; the dial error. Requests: ⌈n / 65,536⌉ × `has_blobs` + one upload stream; after the last byte: NS PUT, `blob_rows` NC, data + manifest CS, replies (spec 5.59). [est 30]
    async fn put_blobs(&self, paths: Vec<PathBuf>, hashes: Vec<Option<fg_core::Key>>) -> fg_core::Result<Vec<fg_core::Key>>;
    /// new: an edit body over `EDIT_INLINE`: the rows' Arrow IPC as one `Pipe<Upload>` stream to the coordinator (`Upload::new(coord)`), returning the upload key the request names as `upload` (spec 3.28, 6.17). Requests: the stream. [est 10]
    async fn upload_rows(&self, ipc: bytes::Bytes) -> fg_core::Result<u64>;
}

impl Backend {
    /// new: one project-scoped request, GIL released through `crate::guarded`: `Link::Local` → `local.host.call(method, &args, body)` (part A `ProjectHost::call(&self, method, &RawValue, Option<Body>) -> (Value, Option<Body>)`, in process, no bytes); `Link::Cluster` → `Cluster::call`, its raw reply parsed once. Errors: as the reply. Requests: 0 (test mode) or 1 × client↔coordinator. [est 10]
    fn call(&self, py: Python<'_>, method: &str, args: Box<serde_json::value::RawValue>, body: Option<fg_protocol::control::Body>) -> PyResult<(serde_json::Value, Option<fg_protocol::control::Body>)>;
    /// new: `call` whose reply value becomes a Python object (`to_object`); typed args are written with `fg_protocol::to_raw` and replies read with `fg_protocol::parse_args` (signatures-base.md:481-485, dedup C1; today's `de`, `PY/client.rs:251-253`, goes). [est 4]
    fn ask(&self, py: Python<'_>, method: &str, args: Box<serde_json::value::RawValue>) -> PyResult<Py<PyAny>>;
    /// new: `append`/`update`: the batch's Arrow IPC; on a cluster over `EDIT_INLINE` it goes by `upload_rows` and the request names `upload`; else it is the request body. Returns the version (spec 8.0). Requests: 1 request (½ + data 1 + manifest 1 + ½ end to end, spec 11.2 O), + the upload stream when large. [est 12]
    fn edit(&self, py: Python<'_>, method: &str, table: String, batch: RecordBatch) -> PyResult<u64>;
}

/// new: `_native.Runtime(project, store, cache_dir, worker)`: test mode, `crate::runtime::Local::open` (runtime.rs). Kept call form (`py/project.py:189`). [est 6]
#[pyfunction]
fn Runtime(py: Python<'_>, project: String, store: String, cache_dir: String, worker: Py<PyAny>) -> PyResult<Backend>;
/// new: `_native.Client(project, address, ca_pem, token, cache_dir)`: a cluster, `Cluster::open`; registers with `crate::register` (atexit drops the connections). Kept call form (`py/project.py:184`, `tests/test_actors.py:812`). Errors: the dial error. [est 6]
#[pyfunction]
fn Client(py: Python<'_>, project: String, address: String, ca_pem: String, token: Option<String>, cache_dir: String) -> PyResult<Backend>;

/// One set of pymethods for both modes (spec 8.0, dedup D1). A method whose line names a request method is `self.call(method, args, body)`: in test mode `ProjectHost::call` in process (no bytes, no network), on a cluster 1 × client↔coordinator on `Pipe<Control>`; the "Requests" text gives the cluster cost. Every arm's behaviour lives once, in `ProjectHost::call` (part A). Methods marked "local only" or "cluster: data node" branch on `self.link`.
#[pymethods]
impl Backend {
    /// changed (spec 3.33 `declare` → `Declared{kind, disk_cache}`; part F F-1): `TableSpec` JSON → (kind or None, disk_cache). Requests: 1 × `declare {spec}` (`set_index` deleted). [est 4]
    #[pyo3(signature = (spec_json))]
    fn declare(&self, py: Python<'_>, spec_json: String) -> PyResult<(Option<String>, bool)>;
    /// changed per part F F-2: → the store root kept for `TableSpec.location`, or None. Requests: 1 × client↔coordinator `open_store {table, uri}`. [est 3]
    #[pyo3(signature = (table, uri))]
    fn open_store(&self, py: Python<'_>, table: String, uri: String) -> PyResult<Option<String>>;
    /// Requests: 1 × client↔coordinator `define_view {name, sql, params, store}`. [est 3]
    #[pyo3(signature = (name, sql, params, store))]
    fn define_view(&self, py: Python<'_>, name: String, sql: String, params: String, store: bool) -> PyResult<()>;
    /// new (dedup C15): the rows are encoded to Arrow IPC once (`ipc_bytes`); `Key::of` those bytes is the literal's hash, and the same bytes are the request body, so nothing is encoded twice and Python no longer hashes (`py/project.py:290-294`). Requests: 1 × `sync_literal {table, hash}` with the rows inline (spec 3.33; moved from the data node, UD031); → version or none. [est 7]
    #[pyo3(signature = (table, batch))]
    fn sync_literal(&self, py: Python<'_>, table: String, batch: &Bound<'_, PyAny>) -> PyResult<()>;
    /// Requests: `edit("append")`. Returns the version. [est 3]
    #[pyo3(signature = (table, batch))]
    fn append(&self, py: Python<'_>, table: String, batch: &Bound<'_, PyAny>) -> PyResult<u64>;
    /// Requests: `edit("update")`. Returns the version. [est 3]
    #[pyo3(signature = (table, batch))]
    fn update(&self, py: Python<'_>, table: String, batch: &Bound<'_, PyAny>) -> PyResult<u64>;
    /// Requests: 1 × client↔coordinator `delete {table, ids}`. Returns the version. [est 3]
    #[pyo3(signature = (table, ids))]
    fn delete(&self, py: Python<'_>, table: String, ids: Vec<String>) -> PyResult<u64>;
    /// new. Python calls it only when its on-disk record lacks the hash (spec 8.0, 9.5; the record is `project._UploadedBundles`, dedup C14: no Rust marker). Test mode: `upload_bundle {hash}` in process. Cluster: the bundle is held in `Cluster.bundle` and sent by the next `call` together with it (`submit`), back to back on the ordered `Control` pipe without waiting for its reply (UC055, spec 9.5); its failure fails that `submit`. Requests: 0 now; 1 × `upload_bundle {hash}` with the bytes as one body row in the `submit` step (spec 3.33). [est 6]
    #[pyo3(signature = (hash, bundle))]
    fn upload_bundle(&self, py: Python<'_>, hash: String, bundle: &[u8]) -> PyResult<()>;
    /// changed per part F F-3: `RunRequest` JSON naming the bundle by hash, + `call_sites` (the call-site pickle) as a control-body row (spec 3.33 `submit`, spec 9.1 "as body rows", no base64). No `settle` (spec 3.33: uploads are durable when their reply comes). Errors: Definition("bad run request: .."); `BundleMissing(hash)` when the store lacks the bundle (spec 2.1; Python uploads it and submits once more). Test mode: `crate::runtime::start(host, node, req, body)` (runtime.rs), which plans through the host and runs the lease on the local node. Requests: 1 × `submit` → job id (+ the held `upload_bundle` in the same step). [est 7]
    #[pyo3(signature = (request_json, call_sites))]
    fn submit(&self, py: Python<'_>, request_json: String, call_sites: &[u8]) -> PyResult<String>;
    /// Requests: 1 × client↔coordinator `stored_recipes {table}` → `[{column, recipe, node, call_site, job, rows}]` (K-RECIPE). [est 3]
    #[pyo3(signature = (table))]
    fn stored_recipes(&self, py: Python<'_>, table: String) -> PyResult<Py<PyAny>>;
    /// Requests: 1 × client↔coordinator `status {job}` → `{status, error}`. [est 3]
    #[pyo3(signature = (job))]
    fn status(&self, py: Python<'_>, job: String) -> PyResult<Py<PyAny>>;
    /// Requests: 1 × client↔coordinator `wait {job, timeout}` (repeatable) → `{status, error}`. [est 3]
    #[pyo3(signature = (job, timeout))]
    fn wait(&self, py: Python<'_>, job: String, timeout: Option<f64>) -> PyResult<Py<PyAny>>;
    /// Test mode (not a `ProjectHost::call` arm, part A): `host.cancel(&job)`, which sets the job's `cancelled` watch that the in-process lease reads through `ControlPlane::is_cancelled`; its workers get `Cancel` and stop in `Worker.cancel` (spec 9.4). Requests: 1 × client↔coordinator `cancel {job}` (repeatable). [est 4]
    #[pyo3(signature = (job))]
    fn cancel(&self, py: Python<'_>, job: String) -> PyResult<()>;
    /// Requests: 1 × client↔coordinator `pin {job}` (repeatable). [est 3]
    #[pyo3(signature = (job))]
    fn pin(&self, py: Python<'_>, job: String) -> PyResult<()>;
    /// Requests: 1 × `progress {job}` (repeatable) → dict `{status, error, started, finished, ops}` (dedup C16: `Job.progress` is this one request; `ProjectHost::progress` returns `job_progress_json` with `started`/`finished`, Needs). [est 3]
    #[pyo3(signature = (job))]
    fn progress(&self, py: Python<'_>, job: String) -> PyResult<Py<PyAny>>;
    /// Requests: 1 × client↔coordinator `draw {graph, rows}` → diagram JSON text (rows sampled on a data node, one query, K-COORDREAD). [est 3]
    #[pyo3(signature = (spec_json, rows))]
    fn diagram(&self, py: Python<'_>, spec_json: String, rows: usize) -> PyResult<String>;
    /// kept: PY/client.rs:506-548 and PY/runtime.rs sql. `params` (list | dict | None) as JSON (`to_json`). Test mode: `host.sql(..)` → `BlockingReader`. Cluster: `fg_store::sql::catalog_only(&fg_store::sql::parse(&query)?)` (spec 8.2, dedup D9; today's private `catalog_only`, `PY/client.rs:244-249`, goes) → 1 × client↔coordinator `sql {query, params, recipes}`, rows in the reply body; else 1 × client↔data node `sql` on `DataConn::get()` streaming `SqlRows` into a `BlockingReader` (+ `data_node` when the data connection is new). Errors: Protocol("query result without a schema"), SQL errors. [est 22]
    #[pyo3(signature = (query, params, recipes))]
    fn sql(&self, py: Python<'_>, query: String, params: Option<&Bound<'_, PyAny>>, recipes: String) -> PyResult<Py<PyAny>>;
    /// new (spec 8.0, 5.59; dedup H16): the file values one batch gathered, called once before the edit, `sync_literal` or actor call that names them; replaces the per-file `put_blob` (deleted). `hashes[i]`: the hex hash from `keys.path_hash`, or None for a packed directory (Rust hashes it). Returns every hash, in order. Test mode: one `host.put_blobs(&paths)` (part A; it hashes as it writes, so the given hashes are not used there). Cluster: `Cluster::put_blobs`. Errors: Storage("file changed while it was sent"). Requests: cluster ⌈n / 65,536⌉ × client↔data node `has_blobs` + one `Upload` stream whose reply comes after `blob_rows` commit; 0 when the batch has no files. [est 10]
    #[pyo3(signature = (paths, hashes))]
    fn put_blobs(&self, py: Python<'_>, paths: Vec<String>, hashes: Vec<Option<String>>) -> PyResult<Vec<String>>;
    /// kept: PY/client.rs:566-569 (spec 8.0 keeps it; no caller in `python/` or `tests/` today). Test mode `host.put_blob_bytes`; cluster: written to a cache file and sent as `put_blobs([file], [Key::of(data)])`. [est 5]
    #[pyo3(signature = (data))]
    fn put_blob_bytes(&self, py: Python<'_>, data: &[u8]) -> PyResult<String>;
    /// kept: PY/client.rs:577-592. Test mode: `host.blob_path(&hash)` (the local store has it). Cluster: `fg_protocol::transport::fetch_to(data peer, &hash, &<cache>/blobs)` (dedup D8, Needs: downloads into `<cache>/blobs/<hash>` once; the same fn serves the ui and `link.rs`). Errors: NotFound("not a blob hash"). Requests: 0 when cached, else ⌈size / BLOB_CHUNK⌉ × client↔data node `Fetch`/`Blob`. [est 8]
    #[pyo3(signature = (hash))]
    fn blob_path(&self, py: Python<'_>, hash: String) -> PyResult<String>;
    /// changed per part F F-5: kind name (`TableKind::as_str`: editable, op_output, view, of, actor, cache, system, blobs, external; spec.md:980-981), None for no such table. Requests: 1 × `table_kind {table}`. [est 3]
    #[pyo3(signature = (table))]
    fn table_kind(&self, py: Python<'_>, table: String) -> PyResult<Option<String>>;
    /// kept: PY/client.rs:617-638 and PY/runtime.rs actor, changed per part F F-14: `op_json` is the actor job's `RunRequest`, `idle_s` sets its `idle_ms`, `handle` is the Python handle id (one driver per actor, F5b.25). Builds a `LocalRoute` (test mode) or `ClusterRoute` (cluster) and an `ActorLink` (this process's client id). Requests: none now; the first call opens (`actor_open`). [est 10]
    /// `bundle`: the actor job's code bundle (hash, bytes); `send`: Python's record lacks the hash (spec 8.0). The route keeps both for its `open` (below), which is where the bundle is needed (`actor_open` plans the log job). [part of est 10]
    #[pyo3(signature = (name, op_json, idle_s, handle, bundle, send))]
    fn actor(&self, py: Python<'_>, name: String, op_json: String, idle_s: Option<f64>, handle: String, bundle: (String, Vec<u8>), send: bool) -> PyResult<crate::actor::ActorLink>;
    /// changed per part F F-5: None when unset. Requests: 1 × client↔coordinator `secret {name}` (kept client method, §3.3). [est 3]
    #[pyo3(signature = (name))]
    fn secret(&self, py: Python<'_>, name: String) -> PyResult<Option<String>>;
    /// Requests: 1 × client↔coordinator `set_secret {name, value}`. [est 3]
    #[pyo3(signature = (name, value))]
    fn set_secret(&self, py: Python<'_>, name: String, value: String) -> PyResult<()>;
    /// Requests: 1 × client↔coordinator `job_graph {job}` → GraphSpec JSON. [est 3]
    #[pyo3(signature = (job))]
    fn job_graph(&self, py: Python<'_>, job: String) -> PyResult<String>;
    /// Requests: 1 × client↔coordinator `job_code {job}` → CodeRef JSON. [est 3]
    #[pyo3(signature = (job))]
    fn job_code(&self, py: Python<'_>, job: String) -> PyResult<String>;
    /// kept: PY/client.rs:671-675. Reads `FG_RETENTION` of this process (`std::env::var("FG_RETENTION").ok()`) and sends `gc {target, retention}` (spec 3.33, 5.55); test mode passes the same args to the in-process `ProjectHost::call("gc", ..)`. Requests: 1 × client↔coordinator → `Collected` as a dict (R10-N6: no `now`); test mode none on a network. [est 4]
    #[pyo3(signature = (target))]
    fn gc(&self, py: Python<'_>, target: Option<String>) -> PyResult<Py<PyAny>>;
    /// Requests: 1 × client↔coordinator `drop {name}` (table, view, job id or `cache:<op>`; renamed from `drop_table`). [est 3]
    #[pyo3(signature = (name))]
    fn drop(&self, py: Python<'_>, name: String) -> PyResult<()>;
    /// Requests: 1 × client↔coordinator `delete_recipe {table, column}`. [est 3]
    #[pyo3(signature = (table, column))]
    fn delete_recipe(&self, py: Python<'_>, table: String, column: String) -> PyResult<()>;
    /// kept as a getter (`PY/client.rs:304`, `PY/runtime.rs:275`): tests read `p._runtime.store_uri` as an attribute (52 uses under `tests/`, spec 8.0). Test mode `host.store_uri()`; cluster: the `store` of the `Hello` reply, kept from `Cluster::open`. Requests: none. [est 4]
    #[getter]
    fn store_uri(&self) -> String;
    /// kept: PY/client.rs:310-313. Test mode: Errors PlanningError("store= with a client-owned bucket needs a cluster (fg store set)") (`py/project.py:185-186` calls it only with a cluster). Requests: 1 × client↔coordinator `use_store {store}`. [est 4]
    #[pyo3(signature = (store))]
    fn use_store(&self, py: Python<'_>, store: String) -> PyResult<()>;
    /// `spec_json` = `{name, process, host, env, cpu, gpu, memory, ops, transport}` (part F F-9) → `WorkerRow`. Requests: 1 × client↔coordinator `register_worker {spec}` (callers `py/project.py:201`, `:579`). [est 3]
    #[pyo3(signature = (spec_json))]
    fn register_worker(&self, py: Python<'_>, spec_json: String) -> PyResult<()>;
    /// kept: PY/client.rs:594-609 and `PY/runtime.rs` (caller `p.get` of a `Value`, `py/project.py:785`). Requests: 1 × `call_blob {key_base}` (spec 3.33 kept method) → hash or none; cluster: then `fetch_to` as `blob_path`. [est 8]
    #[pyo3(signature = (key_base))]
    fn call_result<'py>(&self, py: Python<'py>, key_base: String) -> PyResult<Option<Bound<'py, pyo3::types::PyBytes>>>;
    /// local only (open-fixes §3.1 4h row, line 259): the queries `SqlEngine` ran in this process (`queries: AtomicU64`), for tests only (not in `__init__.pyi`); a cluster returns 0. [est 3]
    fn _sql_queries(&self) -> u64;
}

/// kept: PY/client.rs:732-742 (`Cluster`). An actor on a cluster: calls go to its node on the links table's `ActorCall` pipe (spec 3.8: `Bytes{CONTROL_FLOOR, MAX}`, retry `None` within the durability window, which `actor.rs` keeps). [est 8]
struct ClusterRoute {
    cluster: Arc<Cluster>,
    name: String,
    request: Box<serde_json::value::RawValue>,
    /// The log job's bundle (hash, bytes) and whether to send it (`Backend.actor`).
    bundle: ((String, bytes::Bytes), bool),
    /// Set by `open`: the `Pipe<ActorCall>` to the actor's node; `Pipe::call` keeps calls in push order and gives each its own reply future, which replaces today's `peer`/`request` pair (`PY/client.rs:745-777`).
    pipe: std::sync::Mutex<Option<Arc<fg_protocol::pipe::Pipe<ActorCallLink>>>>,
}
/// new: one actor request on the `ActorCall` link: (method, args JSON, raw body bytes) → `fg_node::execution::Reply`; `send(key, req)` sends `Request{method, args, env: Some(Env{pipe, key, from})}` (`pipe` drawn at random per link, spec 3.18), with `encode_raw` so the args bytes go as they are; the data node's `PipeRecv` orders by that env. Errors: NotFound("actor .. is not open") when `pipe` is unset. [est 10]
struct ActorCallLink { peer: Arc<fg_protocol::transport::Peer>, pipe: u64 }
impl fg_protocol::pipe::PipeSend for ActorCallLink { type Req = (String, Box<serde_json::value::RawValue>, Option<bytes::Bytes>); type Resp = fg_node::execution::Reply; }

/// kept: PY/client.rs:780-849. [est 46]
impl crate::actor::Route for ClusterRoute {
    /// Requests: 1 × client↔coordinator `actor_open {name, request}` → node address once placement picked it (lock per (project, actor), spec 3.33), then the data-node dial and a new `Pipe<ActorCall>`. `actor_open` goes through `Cluster::call`; with `send` the route first hands its bundle to `Cluster.bundle`, so `upload_bundle` and `actor_open` go back to back as for `submit` (spec 9.5); a `BundleMissing` reply (a stale record) sends `upload_bundle` and `actor_open` once more (as UA091 for `submit`). [est 14]
    fn open(&self) -> BoxFuture<'_, fg_core::Result<()>>;
    /// `pipe.call(("actor_call", {handle, client, index, method, hash}, Some(c.args)))`: the args bytes go as the frame body as they are (`fg_protocol::encode_raw`, dedup H19: no decode and re-encode here; only `LocalRoute` decodes). Requests: 1 × client↔data node `actor_call` (per-call round trip, LT057, LJ049). [est 8]
    fn call(&self, c: crate::actor::Call) -> BoxFuture<'_, fg_core::Result<BoxFuture<'static, fg_core::Result<fg_node::execution::Reply>>>>;
    /// Requests: 1 × client↔data node `actor_stop {handle}`; NotFound counts as stopped. [est 10]
    fn stop(&self, handle: &str) -> BoxFuture<'_, fg_core::Result<()>>;
    /// Requests: 1 × client↔data node `actor_flush {}` → rows committed. [est 6]
    fn flush(&self) -> BoxFuture<'_, fg_core::Result<u64>>;
    /// Requests: ½ × client↔data node `actor_detach {name, handle}`, fire and forget. [est 8]
    fn detach(&self, handle: &str);
}
```

Sum: 377 lines vs budget 330 (+14%; review-15 B1: `gc` reads and sends `FG_RETENTION`, +1). Recount: `Backend`/`Link`/`Cluster` and the request types 47, `Cluster` impl 66, `Backend` helpers 26, constructors 12, 34 pymethods 161, `ClusterRoute` and `ActorCallLink` 64 (today's `peer`/`request` replaced by `Pipe<ActorCall>::call`, spec 3.8). It now holds both modes' pymethods (runtime.rs keeps only test-mode setup and the local actor route), so the pair client.rs + runtime.rs is the number to compare: see runtime.rs. Cut already: `settle`/`unsettled`/`settle_uploads` (spec 3.33), per-file `upload`/`put_blob` (H16), `connect` loop (C13), `de` and private `catalog_only` (C1, D9), `data`/`data_call`/`fetch` (D7, D8), bundle markers (C14), `RemoteReader` (→ `arrow_ffi::BlockingReader`), deferred blobs.

### `next/apps/py/src/runtime.rs`
Budget 190 (interfaces §1.2), from `PY/runtime.rs` (673). Test mode: `Local`, one `ProjectHost` and one `NodeRuntime` in this process, sharing one `Tables` (spec 3.36), and the in-process actor route. Its pymethods are `Backend`'s (client.rs, dedup D1): every project-scoped method reaches `ProjectHost::call` in process, so no per-method fn is here.

```rust
/// kept: PY/runtime.rs:25-30 as the `Link::Local` of a `Backend`; an `Arc` so the atexit registry can hold a `Weak` of it. [est 6]
pub(crate) struct Local {
    pub(crate) host: Arc<fg_coordinator::ProjectHost>,
    pub(crate) node: Arc<fg_node::execution::NodeRuntime>,
    rt: Arc<tokio::runtime::Runtime>,
    /// 32 random bytes drawn once per process; `lease_local(planned, seal_key)` seals the job's secrets under it and the in-process node runtime opens them with it (spec 6.47, part A).
    seal_key: [u8; 32],
}

impl Local {
    /// kept: PY/runtime.rs:233-273. `Catalog::open(FG_CATALOG or sqlite://<store>/_catalog.sqlite)`, then `ProjectHost::open(project, store, cache_dir, catalog, None, Budget::of_machine())` (it opens the store and refuses a claimed one, part A), `fail_orphans`, `retain()` (hourly gc, part A), `crate::workers::pool(worker, ..)` (the `JobPool` over `TransportKind::Direct`, workers.rs), `NodeRuntime::new(host tables, host sql, pool, budget, test_config())`; registers with `crate::register`. `worker`: the Python callable that runs `fieldgraph.workers.worker.Worker(link)` on a `WorkerLink`. Errors: store claimed, catalog errors. Requests: none on a network. [est 26]
    pub(crate) fn open(py: Python<'_>, project: String, store: String, cache_dir: String, worker: Py<PyAny>) -> PyResult<Arc<Local>>;
}

/// kept: PY/runtime.rs:77-86. `Config::test_mode()` with `FG_COMMIT_INTERVAL_MS`. [est 9]
fn test_config() -> fg_core::Config;

/// kept: PY/runtime.rs:88-97. A multi-thread tokio runtime named `fg-runtime` with the static-TLS stack size. [est 10]
pub(crate) fn new_tokio() -> PyResult<Arc<tokio::runtime::Runtime>>;

/// kept: PY/runtime.rs:100-121; `Backend::submit` calls it in test mode instead of `ProjectHost::call("submit")` (no coordinator leases out work here), changed to the lease form: `host.plan(req, body)` → `Planned`; `host.own(&job)` (owner lock held for the job's life); `planned.work` None → `host.finish(&job, Succeeded)` at once (hit-only, spec 6.22); else `host.lease_local(&planned, &local.seal_key)` (part A) → `(LeaseSpec, Body)`, and a task runs `node.run(lease, body, host.control())` then `host.finish(&job, outcome)` with `LeaseEnd::Done → Succeeded` (the host turns it into `partial` from `rows_outcome`, spec 6.21), `Cancelled → Cancelled`, `Moved` → nothing (test mode has one lease), `Err(e) → Failed(e)`. Returns the job id. Requests: none on a network; the commits are in-process `ControlPlane::publish` (interfaces §5 intro, Q12). [est 30]
async fn start(host: &Arc<fg_coordinator::ProjectHost>, node: &Arc<fg_node::execution::NodeRuntime>, req: fg_protocol::RunRequest, body: Option<RecordBatch>) -> fg_core::Result<String>;

/// kept: PY/runtime.rs:124-129 (`Local`). An actor of this process: its calls go straight to its stage. [est 7]
struct LocalRoute {
    host: Arc<fg_coordinator::ProjectHost>,
    node: Arc<fg_node::execution::NodeRuntime>,
    name: String,
    request: fg_protocol::RunRequest,
    bundle: ((String, bytes::Bytes), bool),
}

impl LocalRoute {
    /// kept: PY/runtime.rs:132-138. The running actor's queue (`node.actors.get(name)`, part D `Actors::get`). Errors: NotFound("actor .. is not running"). [est 6]
    fn sender(&self) -> fg_core::Result<tokio::sync::mpsc::Sender<fg_node::execution::ActorMsg>>;
}

/// kept: PY/runtime.rs:142. How long a starting actor may take to take calls. [est 1]
const START: Duration = Duration::from_secs(120);

/// kept: PY/runtime.rs:144-227. Requests: none (in process). [est 66]
impl crate::actor::Route for LocalRoute {
    /// With `send`, `host.upload_bundle(hash, bytes)` first (in process). Starts the actor's job (`start`) unless running; waits for its queue (`node.actors.wait(name, Some(job), timeout)`, part D `Actors::wait`) or the job's end, whichever is first. Errors: Worker("actor .. did not start within 120s" | "actor .. ended (<status>) before taking calls: <error>"). [est 22]
    fn open(&self) -> BoxFuture<'_, fg_core::Result<()>>;
    /// Sends `ActorMsg::Call` and returns the reply future. Errors: NotFound("actor .. is not running" | ".. stopped"). [est 22]
    fn call(&self, c: crate::actor::Call) -> BoxFuture<'_, fg_core::Result<BoxFuture<'static, fg_core::Result<fg_node::execution::Reply>>>>;
    /// `ActorMsg::Stop`; a missing actor counts as stopped. [est 10]
    fn stop(&self, handle: &str) -> BoxFuture<'_, fg_core::Result<()>>;
    /// `ActorMsg::Flush` → rows committed. [est 8]
    fn flush(&self) -> BoxFuture<'_, fg_core::Result<u64>>;
    /// `ActorMsg::Detach`, `try_send`. [est 4]
    fn detach(&self, handle: &str);
}

/// new: the atexit hook's call: `guarded` on `host.close()` (waits for catalog transactions in flight, spec 6.23, 8.3), then the tokio runtime is shut down in the background. [est 6]
impl crate::Shutdown for Local { fn shutdown(&self); }

/// new: dropping the last `Backend` of a test-mode project waits for `host.close()` (spec 6.23). [est 5]
impl Drop for Local { fn drop(&mut self); }
```

Sum: 6 + 26 + 9 + 10 + 30 + 7 + 6 + 1 + 66 + 6 + 5 = 172 lines vs budget 190 (−9%). With client.rs: 376 + 172 = 548 vs 520 (+5%); today 849 + 673 = 1,522.


### `next/apps/py/src/actor.rs`
Budget 200 (interfaces §1.2), from `PY/actor.rs` (441). `ActorLink`: one handle's calls to an actor, in order, with the durability window (design §3.11): kept calls until their log rows commit (≤ 64 MB), resend after a restart, give up after 8 restarts without an answer or 180 s unreachable.

```rust
/// kept: PY/actor.rs:22. Bytes of kept calls before the next call waits for a commit (design §3.11: "bounded like a commit (64 MB)"). [est 1]
const KEPT_BYTES: usize = 64 << 20;
/// kept: PY/actor.rs:25. Restarts in a row without an answer before unanswered Futures fail (design §3.11). [est 1]
const RESTARTS: u32 = 8;
/// kept: PY/actor.rs:28. How long a handle tries to reach its actor again (design §3.11: 180 s). [est 1]
const REOPEN: Duration = Duration::from_secs(180);

/// kept: PY/actor.rs:31-40, renamed from `Sent` (clearer next to `ActorReply`). One call as it travels; `args` is the caller's Arrow IPC bytes, kept as they are while the window holds it and sent as they are by `ClusterRoute` (dedup H19). [est 9]
#[derive(Clone)]
pub(crate) struct Call {
    pub handle: String,
    pub client: String,
    pub index: u64,
    pub method: String,
    pub args: bytes::Bytes,
    pub hash: fg_core::Key,
}

impl Call {
    /// kept: PY/actor.rs:43-52. The args batch; only `LocalRoute` calls it (dedup H19). Errors: Protocol("an actor call without arguments"). [est 10]
    pub fn args(&self) -> fg_core::Result<RecordBatch>;
}

/// kept: PY/actor.rs:57-69. Where a handle's calls go: `LocalRoute` (runtime.rs) or `ClusterRoute` (client.rs). [est 8]
pub(crate) trait Route: Send + Sync + 'static {
    fn open(&self) -> BoxFuture<'_, fg_core::Result<()>>;
    fn call(&self, c: Call) -> BoxFuture<'_, fg_core::Result<BoxFuture<'static, fg_core::Result<fg_node::execution::Reply>>>>;
    fn stop(&self, handle: &str) -> BoxFuture<'_, fg_core::Result<()>>;
    fn flush(&self) -> BoxFuture<'_, fg_core::Result<u64>>;
    fn detach(&self, handle: &str);
}

/// kept: PY/actor.rs:73-75. Errors after which a call is sent again: NotFound, Protocol, Io (actor stopped, restarted, or its connection dropped). [est 3]
fn gone(e: &fg_core::Error) -> bool;

/// kept: PY/actor.rs:77. [est 1]
type Answer = std::result::Result<fg_node::execution::Outcome, (String, String)>;

/// kept: PY/actor.rs:80-94. Where one call's answer arrives; `set` keeps the first. [est 13]
#[derive(Default)]
struct Slot { answer: std::sync::Mutex<Option<Answer>>, ready: std::sync::Condvar }
impl Slot { fn set(&self, a: Answer); }

/// kept: PY/actor.rs:96-104. A call in the durability window. [est 7]
struct Kept {
    sent: Call,
    bytes: usize,
    /// Dropped once answered, so the reply lives only as long as its `ActorReply`.
    slot: Option<Arc<Slot>>,
    /// Released when the call is answered (bounds `UNANSWERED`).
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

/// kept: PY/actor.rs:106-112. What wakes the driver. [est 6]
enum Wake {
    Call(u64),
    /// Calls sent under this generation failed as gone: open again and resend.
    Resend(u64),
    Stop(tokio::sync::oneshot::Sender<fg_core::Result<()>>),
    Flush,
}

/// kept: PY/actor.rs:114-125, + `next_index`, `client` (`actor_call` carries `client` and `index`, spec 3.33; Python's `call(method, args, hash)` passes neither). The durability window state. [est 14]
struct Shared {
    route: Arc<dyn Route>,
    handle: String,
    client: String,
    /// The next call index of this handle (from 0).
    next_index: AtomicU64,
    /// The durability window: calls by index until answered and their log row committed.
    kept: std::sync::Mutex<BTreeMap<u64, Kept>>,
    /// Bytes of `kept` (≤ `KEPT_BYTES`, else the next call waits).
    bytes: AtomicU64,
    room: tokio::sync::Notify,
    /// `fg_node::execution::UNANSWERED` permits.
    unanswered: Arc<tokio::sync::Semaphore>,
    /// Call indexes below this have their log rows committed (from `Reply.committed`, `flush`, `stop`).
    committed: AtomicU64,
    /// Answers so far: a restart that answers nothing counts towards `RESTARTS`.
    answers: AtomicU64,
    wake: tokio::sync::mpsc::UnboundedSender<Wake>,
}

impl Shared {
    /// kept: PY/actor.rs:128-149. Resolves call `index`, raises `committed`, prunes. [est 20]
    fn answer(&self, index: u64, r: fg_core::Result<fg_node::execution::Reply>);
    /// kept: PY/actor.rs:152-165. Forgets answered calls below `committed`; wakes waiters for room. [est 13]
    fn prune(&self, kept: &mut BTreeMap<u64, Kept>);
    /// kept: PY/actor.rs:167-176. Fails every unanswered call with `e`. [est 9]
    fn fail_unanswered(&self, e: &fg_core::Error);
}

/// kept: PY/actor.rs:180-258. The driver task: opens on the first call, sends in order, and on `Resend` of the current generation reopens through `Retry::run` (spec 3.7: the one retry loop for an actor restart; `Retry{attempts: None, first: 50 ms, max: 2 s, deadline: Some(REOPEN)}`, today's backoff, `PY/actor.rs:180-258`) and resends every kept call in index order (logged ones come back as hits); after `RESTARTS` restarts without an answer it fails the unanswered calls with Worker("the actor restarted 8 times without answering a call"). Requests: per call 1 × `Route::call`; per restart 1 × `Route::open` + one `call` per kept call. [est 64]
async fn drive(me: Arc<Shared>, rx: tokio::sync::mpsc::UnboundedReceiver<Wake>);

/// kept: PY/actor.rs:260-282. Sends kept call `index` under `generation`; a gone error wakes `Resend`. [est 21]
async fn send(me: &Arc<Shared>, index: u64, generation: u64);

/// kept: PY/actor.rs:285-290. A handle's link to its actor (`fieldgraph.streaming.Actor` holds one). [est 5]
#[pyclass(module = "fieldgraph._native")]
pub struct ActorLink {
    rt: Arc<tokio::runtime::Runtime>,
    shared: Arc<Shared>,
}

impl ActorLink {
    /// kept: PY/actor.rs:293-314. New window state and the driver task on `rt`; `handle` from Python (`Backend.actor`, part F F-14), `client` this process's id. [est 20]
    pub(crate) fn new(rt: Arc<tokio::runtime::Runtime>, route: Arc<dyn Route>, handle: String, client: String) -> ActorLink;
}

#[pymethods]
impl ActorLink {
    /// kept: PY/actor.rs:320-369, part F F-14 arguments. Takes the next index (the link numbers calls); `hash` is the caller's call-log hash (`value_hash([method, arguments])`, `py/streaming/__init__.py:108`); waits (GIL released) for an `UNANSWERED` permit and for room in the window (sends `Wake::Flush` while full), keeps the call, wakes the driver. Errors: none until the reply. Requests: as `drive`. [est 34]
    #[pyo3(signature = (method, args, hash))]
    fn call(&self, py: Python<'_>, method: String, args: &[u8], hash: String) -> PyResult<ActorReply>;
    /// kept: PY/actor.rs:373-386. Stops the actor after the calls sent before are answered (resent ones too); a later call starts it again. On success every kept call counts as committed. Requests: 1 × `Route::stop` when open. [est 14]
    fn stop(&self, py: Python<'_>) -> PyResult<()>;
    /// new (pymethod; today only the internal `Wake::Flush`): commits the actor's log now and prunes the window. Requests: 1 × `Route::flush` when open. [est 10]
    fn flush(&self, py: Python<'_>) -> PyResult<()>;
    /// new (pymethod; today only `Drop`, `PY/actor.rs:389-393`): the handle is gone, another may drive the actor. Requests: ½ × `Route::detach`. [est 3]
    fn detach(&self);
}

/// kept: PY/actor.rs:389-393. Dropping the link detaches it. [est 5]
impl Drop for ActorLink { fn drop(&mut self); }

/// kept: PY/actor.rs:396-399 (`ActorReply`, part F F-14; §2.7's "Sent" is not defined anywhere); `fieldgraph.streaming.Future` holds one. [est 4]
#[pyclass(module = "fieldgraph._native")]
pub struct ActorReply { slot: Arc<Slot> }

#[pymethods]
impl ActorReply {
    /// kept: PY/actor.rs:405-440. `("value" | "raised", pyarrow reader)`; raises the call's error, or `TimeoutError("no reply within ..s; the call keeps running")` after `timeout` seconds. [est 34]
    #[pyo3(signature = (timeout=None))]
    fn result(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<(String, Py<PyAny>)>;
}
```

Sum: 330 lines vs budget 200 (+65%) (342 − 8 reopen loop through `Retry::run`, − 4 `Call.args` as `Bytes`).
FLAG (over budget, kept with reason): the durability window is a kept feature (interfaces §1.2 row "durability window, resend"; spec 3.8 `ActorCall` "None within the durability window"); `drive` (64) and `call` + `result` (68) are today's logic with no part to drop. −25% against today (441). Cutting further would drop the 8-restart / 180 s / 64 MB rules of design §3.11.

### `next/apps/py/src/link.rs`
Budget 100 (interfaces §1.2), from `PY/link.rs` (329). `WorkerLink`: the worker process's connection to its node (shm or Unix socket; TCP with mutual TLS for a hand-started worker), and in test mode the in-process queue to this process's `NodeRuntime`. `fieldgraph.workers.worker.Worker(link)` uses the same methods over either.

```rust
/// kept: PY/link.rs:21. Exit status of a worker stopped by a `Cancel` of its running job. [est 1]
const CANCELLED_EXIT: i32 = 3;

/// kept: PY/link.rs:23-29, + `in_process` (spec 9.4: a test-mode `Cancel` only reaches `Worker.cancel`, never exits the client process). [est 7]
#[pyclass(module = "fieldgraph._native")]
pub struct WorkerLink {
    rt: Arc<tokio::runtime::Runtime>,
    peer: Arc<fg_protocol::transport::Peer>,
    frames: std::sync::Mutex<tokio::sync::mpsc::Receiver<fg_protocol::Frame>>,
    running: Arc<std::sync::Mutex<Option<String>>>,
    in_process: bool,
}

impl WorkerLink {
    /// new: the worker half of an in-process connection (test mode, `TransportKind::Direct`, spec 3.36, 9.4; `transport` reads `direct`); same frame loop as `new`, `in_process = true`. Requests: none (in memory). [est 10]
    pub(crate) fn from_conn(rt: Arc<tokio::runtime::Runtime>, conn: fg_protocol::transport::Conn, hello: fg_protocol::Message) -> WorkerLink;
    /// kept: PY/link.rs:83-106, changed per part F F-16 and spec 9.4: starts the peer and the task that forwards frames as `RawFrame`s (`Peer::recv_raw`, signatures-base.md:1088; dedup H20: the header bytes go to Python as they are, no parse and re-serialise; the task reads only `type` to spot `Cancel`). A `Cancel {calls, lease}` (spec 3.33) is queued for `recv` so Python's `Worker.cancel` stops those calls. Only in process mode, a `Cancel` with no `calls` for the running job exits with `CANCELLED_EXIT` (today `PY/link.rs:92-94`); with `in_process` it is queued like any other, so the client never exits. [est 20]
    fn start(rt: &tokio::runtime::Runtime, conn: fg_protocol::transport::Conn, hello: fg_protocol::Message, running: Arc<std::sync::Mutex<Option<String>>>, in_process: bool) -> fg_core::Result<(Arc<fg_protocol::transport::Peer>, tokio::sync::mpsc::Receiver<fg_protocol::Frame>)>;
}

#[pymethods]
impl WorkerLink {
    /// kept: PY/link.rs:36-113. Connects to the node at `address` (a Unix socket path, or `fg://host:port` with `identity` JSON: cert, key, ca) as a process of `worker` in `project`. Errors: dial, TLS, bad JSON. Requests: 1 dial + `Hello`, worker↔node. [est 30]
    #[new]
    #[pyo3(signature = (address, project, worker, token, host, ops, resources=None, identity=None))]
    fn new(py: Python<'_>, address: String, project: String, worker: String, token: Option<String>, host: String, ops: Vec<String>, resources: Option<String>, identity: Option<String>) -> PyResult<WorkerLink>;
    /// kept: PY/link.rs:116-119. `shm`, `unix`, `tcp` or `direct`. [est 3]
    #[getter]
    fn transport(&self) -> String;
    /// kept: PY/link.rs:123-134. The next message `(header JSON bytes as received, body reader | None)` (dedup H20: raw header pass-through; the body decoded by `Peer::decode` only when present), None at close. Requests: none (receive). [est 10]
    fn recv(&self, py: Python<'_>) -> PyResult<Option<(Py<pyo3::types::PyBytes>, Option<Py<PyAny>>)>>;
    /// kept: PY/link.rs:140-160. Sends a message with an optional Arrow body; `shared` buffers go as shm references. The header is sent as the JSON text Python wrote (`encode_raw`, signatures-base.md:858); Rust reads only its `type` and `seq` (dedup H20). Requests: ½ × worker→node. [est 14]
    #[pyo3(signature = (header, body=None, shared=Vec::new()))]
    fn send(&self, py: Python<'_>, header: String, body: Option<&Bound<'_, PyAny>>, shared: Vec<(usize, usize, String, u64)>) -> PyResult<()>;
    /// kept: PY/link.rs:164-167. (copied, referenced) body bytes. [est 3]
    #[staticmethod]
    fn body_bytes() -> (u64, u64);
    /// kept: PY/link.rs:172-208. `put_blob`, `secret`, `value` to the node (answered from the lease, K-R7); over TCP `put_blob` uploads the file and a `value` body lands in the worker cache. Requests: 1 × worker↔node (+ upload chunks over TCP). [est 28]
    fn request(&self, py: Python<'_>, method: String, args: String) -> PyResult<String>;
    /// kept: PY/link.rs:212-240. A blob's local path: the node's disk cache (shm/unix/in process), or over TCP `fg_protocol::transport::fetch_to(peer, &hash, worker_cache())` (dedup D8, Needs; it uses the kept `fetch_chunks`). Requests: 1 × `Fetch`/`Blob`, or ⌈size/BLOB_CHUNK⌉ over TCP. [est 12]
    fn fetch(&self, py: Python<'_>, hash: String) -> PyResult<String>;
    /// kept: PY/link.rs:244-277. Rows of stream parameter `param` of `call` from `offset` in `pass`, None at the end (`Read`/`Rows`). Requests: 1 × worker↔node. [est 22]
    #[pyo3(signature = (call, param, pass_, offset))]
    fn read(&self, py: Python<'_>, call: u64, param: String, pass_: u64, offset: u64) -> PyResult<Option<Py<PyAny>>>;
    /// kept: PY/link.rs:281-284. The job whose batch runs now. [est 4]
    #[pyo3(signature = (job=None))]
    fn running(&self, job: Option<String>);
}

/// kept: PY/link.rs:289-297. `bytes` as file `name` of the worker cache (blobs and values a node sent over TCP); a file already there is kept. [est 9]
fn cache_file(name: &str, bytes: &[u8]) -> fg_core::Result<String>;
/// kept: PY/link.rs:320-329. `$XDG_CACHE_HOME/fieldgraph/worker-blobs`, created. [est 9]
fn worker_cache() -> fg_core::Result<PathBuf>;
```

Sum: 182 lines vs budget 100 (+82%): 208 − 8 (`fetch` through `fetch_to`, D8) − 18 (`cache_chunks`, its only caller was `fetch`).
FLAG (over budget, kept with reason): every remaining method is today's and the Python worker loop calls each (`py/workers/worker.py` mirrors the messages); `new` (30), `request` (28) and `read` (22) carry the TCP worker of `fg worker start --connect fg://` (interfaces §6.5), a kept feature with no other home in this crate. Today 329 → 182 (−45%). The `_native` total (see the Part E sums) is the number held against spec §13.

### `next/apps/py/src/workers.rs`
Budget 50 (interfaces §1.2), from `PY/workers.rs` (320). Test-mode workers in the client: the node's own `JobPool` runs over in-process connections to Python `Worker` loops on threads of this process, so test mode uses the worker protocol of a cluster (one loop, interfaces §7 "`py/workers/process.py`, `inprocess.py` → `workers/worker.py`"; spec 9.4); today's direct-call `WorkerPool` impl (`PY/workers.rs:106-320`) and `Feed` are deleted.

```rust
/// new (dedup D11, H10; spec 9.4, 3.36). Starts one test-mode worker process slot on a thread of this process: `WorkerLink::from_conn(rt, conn, hello)` on the worker half of the in-process connection the node's `JobPool` made (`TransportKind::Direct`, `Frame` values over mpsc), then `worker(link)` on a Python `threading.Thread(daemon=True)` (the callable runs `fieldgraph.workers.worker.Worker(link).run()`, exceptions logged). Errors: Python's thread start. Requests: none (in memory). [est 14]
struct Threads { rt: Arc<tokio::runtime::Runtime>, worker: Py<PyAny> }
impl fg_node::pool::ThreadWorkers for Threads {
    fn start(&self, conn: fg_protocol::transport::Conn, hello: fg_protocol::Message) -> fg_core::Result<()>;
}

/// new (dedup D11): the pool test mode's `NodeRuntime` gets is the node's own `JobPool`, in its in-process form: `fg_node::pool::JobPool::in_process(Arc::new(Threads{..}), project, budget, python)` (Needs, part B), where `python` is `sys.executable`. The pool runs each worker slot through `Threads::start`, except a DDP call with ranks > 1, whose ranks it starts as `python -m fieldgraph.workers` children over a Unix socket with the rank env (`RANK`, `WORLD_SIZE`, `LOCAL_RANK`, `MASTER_ADDR`, `MASTER_PORT`) and kills with the call (spec 9.4: thread ranks hang `all_reduce`). `WorkerPool` is the kept trait, `call_costs` included (spec 3.31 `BatchMode::Costs`). No forwarding impl here. Requests: none. [est 6]
pub(crate) fn pool(py: Python<'_>, rt: Arc<tokio::runtime::Runtime>, worker: Py<PyAny>, project: &str, budget: fg_core::Budget) -> PyResult<Arc<dyn fg_node::execution::WorkerPool>>;
```

Sum: 20 lines vs budget 50 (−60%): today's direct-call pool (`PY/workers.rs:106-320`) and the forwarding impl go; the node's `JobPool` is the one pool (dedup D11).

---

# Part F: the Python package `next/python/fieldgraph/`

Sources: `plan/spec.md` §9 (9.1-9.5, the Python package, 4,082 lines), 8.0 (`Backend`), 5.59
(client uploads), 3.33 (methods), 2.1 (errors), §13; `plan/interfaces.md` §1.3 (rows, budgets),
§2.7 (internal interfaces, lines 1815-1870), §3 (messages), §6.1-§6.3 (feature map), §7.1-§7.2
(reused / rewritten); `plan/dedup.md` (H16, H17, C14-C16, D12-D14); `plan/open-fixes.md` §3.1
(C8, 4f-B, 4f-I, 4i.4, C-SYS-013, 4g table), §4.1 (UA044, UA091), §4.4 (UC055), §4.5 (LJ004,
LJ023), §4.7 (F5a.1, F5a.15, F5a.16, F5b.25, F5f.3, F5h.3); today's code `python/fieldgraph/`
(prefix `py/`), `apps/py/src/` (prefix `PY/`).

Conventions of this part:
- One `#` line before each item: what it does; errors; rule; requests; `[est N]`.
- "new:" = defined here (not in interfaces.md); "kept: py/<file>:<line>" = today's signature
  with the legacy pieces removed (README "Old data": `LEGACY_ONLY`, `legacy_*`,
  `__fg_legacy_identity__`, `Op.__setstate__` old-pickle path, `keys_v2` go, interfaces §7.3
  row K-OLD); nothing = copied from interfaces.md §2.7 / `__init__.pyi`.
- Public items carry the `__init__.pyi` text exactly (parameter names, defaults, `*`, return
  annotations, quoted forward references), with the defining file named. Where today's `.py`
  differs from the stub, the stub wins (README "API is fixed"); the item's line says so.
- Requests: "CC" = client↔coordinator, "CD" = client↔data node, "NW" = node↔worker (shm),
  counted for cluster mode; test mode is in-process (`ProjectHost::call` in process, spec 8.0),
  0 network in every case, so it is not repeated.
- `Backend` is the one `_native.Backend` class that `_native.Runtime(...)` and
  `_native.Client(...)` return (spec 8.0, dedup D1; part E owns it). The package holds it as
  `Project._runtime: Any`; it defines no Python `Backend` class.

---

### `next/python/fieldgraph/__init__.py`
Budget 40 (interfaces §1.3), from `py/__init__.py` (35). The public names, nothing else.

```python
# kept: py/__init__.py:6-10. The exceptions are created in `_native` (PY/lib.rs:16-18) and
# re-exported; every other name comes from its defining module below. [est 6]
from fieldgraph._native import PermissionDenied, RecipeConflict, VersionGone
from fieldgraph.graph.ops import Batch, Op, graph, op, secret
from fieldgraph.graph.refs import Column, Table, Value
from fieldgraph.project import Job, Project, Result, project
from fieldgraph.streaming import Actor, Future

# kept: py/__init__.py:12-30. Exactly the stub's 17 public names. [est 21]
__all__: list[str] = ["Actor", "Batch", "Column", "Future", "Job", "Op", "PermissionDenied",
                      "Project", "RecipeConflict", "Result", "Table", "Value", "VersionGone",
                      "graph", "op", "project", "secret"]

# kept: py/__init__.py:33-35. `dir(fieldgraph)` lists only `__all__`, also after a
# subpackage import bound itself on the module. [est 3]
def __dir__() -> list[str]: ...
```

Sum: 30 lines vs budget 40 (−25%).

FLAG: −25%, under budget: the file also keeps its 4-line module docstring and blank lines;
nothing to add.

Where each public item of `__init__.pyi` is defined (all signatures below are the stub's):

| Stub item (`__init__.pyi` line) | Defining file |
|---|---|
| `project` (:33) | `project.py` |
| `op` (:45), `graph` (:77), `Batch` (:88), `secret` (:94), `Op` (:300) | `graph/ops.py` |
| `Project` (:103), `Job` (:307), `Result` (:347) | `project.py` |
| `Column` (:265), `Table` (:270), `Value` (:295) | `graph/refs.py` |
| `Actor` (:325), `Future` (:339) | `streaming/__init__.py` |
| `RecipeConflict` (:355), `VersionGone` (:359), `PermissionDenied` (:363) | `_native` (part E, `PY/lib.rs:16-18`) |

---

### `next/python/fieldgraph/__init__.pyi`
Reused unchanged (interfaces §1.3 row "the stub (reused unchanged; the API is fixed)", §7.1
line 2732: 471 lines). Not counted in the budget. Nothing to define.

---

### `next/python/fieldgraph/project.py`
Budget 525 (interfaces §1.3), from `py/project.py` (947). `Project`, `Job`, `Result`,
`project()`: the client; uploaded-bundle record, name rules, `_id` check before append,
positional or named `sql` params.

Backend calls per public method (cluster; test mode is the same call in process, 0 network):

| Public method | Backend method(s) | Requests (cluster) |
|---|---|---|
| `fg.project(name, store=, cluster=)` | `_native.Client(...)` (one `Hello`); `use_store(store)` when `store` and `cluster`; test mode `_native.Runtime(...)` + `register_worker(default spec)` | 1 CC (`Hello`) + 1 CC `use_store` if `store=` |
| `p.table(name)` (None) | `declare(spec)` (+ `open_store(table, uri)` the first time a `store=` URI is used) | 1 CC (+1 per new URI) |
| `p.table(name, rows)` | one `put_blobs(paths, hashes)` for every `Path` value of the rows (spec 5.59), `declare(spec)`, `sync_literal(table, batch)` | 2 CC sequential (+ ⌈files / 65,536⌉ CD `has_blobs` and one upload stream when there are files, +1 per new URI) |
| `p.table(name, writer)` | none (rides `submit`) | 0 |
| `p.view(...)` | `store=False`: `define_view(name, sql, params, False)`; else none (rides `submit`); `store=` URI: `open_store` first time | 0 or 1 CC |
| `p.worker(...)` | none (rides `submit`) | 0 |
| `p.run(...)` | `stored_recipes(table)` per listed named table (once per process per table), `blob_path(call_site)` per job of those recipes (cached on disk), `upload_bundle(hash, bytes)` only when the on-disk record lacks the hash, `submit(request, call_sites)`; test mode: `register_worker` per worker spec | 1 CC (`upload_bundle` ∥ `submit` back to back on the ordered `Control` stream, UC055: one round trip); +1 CC per listed table with stored recipes; +1 CC on `BundleMissing` (UA091) |
| `p.diagram(...)` | `diagram(spec_json, rows=2)` | 1 CC |
| `p.job(id)` | `status(id)` | 1 CC |
| `p.drop(name)` | `drop(name)` | 1 CC |
| `p.gc(target)` | `gc(target)` (sends `{target, retention: FG_RETENTION}`) | 1 CC |
| `p.sql(...)` | `sql(query, params, recipes)` (catalog-only tables at the coordinator, the rest streamed from a data node as `SqlRows`) | 1 CC or 1 CD (+ the stream) |
| `p.get(ref)` | str: `blob_path(hash)`; Value: `call_result(key_base)` + `blob_path` per blob; Column: `sql(...)` + `blob_path` per blob | 1 + blobs |
| `p.actor(...)` | `table_kind(name)` (check) | 1 CC; the call link opens at the first call (`streaming`) |
| `Job.status` | `status(id)` | 1 CC |
| `Job.wait(timeout)` | `wait(id, timeout)`; on `partial`/`failed` the summary uses the first errors in the outcome text and `progress(id)` | 1 CC (+1 CC `progress` on failure) |
| `Job.cancel()` | `cancel(id)` | 1 CC |
| `Job.progress()` | `progress(id)`; its reply carries `started` and `finished` (dedup C16) | 1 CC |
| `Job.logs(op=, follow=)` | `sql` of `fg.logs` per poll, `wait(id, 0.2)` between polls | 1 per poll (+1 `wait`) |
| `Job.pin()` | `pin(id)` | 1 CC |
| `Table.__delitem__` | `delete_recipe(table, column)` (in `graph/refs.py`) | 1 CC |
| `Table.append/update/delete` | `append(table, batch)` / `update(table, batch)` / `delete(table, [id])` (via `Project._append/_update/_delete`), after one `put_blobs` when the rows hold files | 1 CC each (½ + data 1 + manifest 1 + ½, spec 11.2), + the upload when there are new files |

```python
# kept: py/project.py:1-30 imports, minus `workers.inprocess`; `import pyarrow` (the stub's
# annotations name `pyarrow.*`) beside `pa`. [est 22]
from __future__ import annotations
import json, os, pathlib, re, socket, sys, time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import Any
import pandas
import pyarrow
import pyarrow as pa
from fieldgraph import _native

# kept: py/project.py:33-42. Opens or creates a project; registers it in `ops._projects`
# (source ops find it there). Errors: ValueError "a project name is a non-empty string
# without '/'" (:36). Default store `~/.fieldgraph/<name>` (F5a.1). Requests: see table. [est 10]
def project(name: str, *, store: str | None = None, cluster: str | None = None) -> "Project": ...

# kept: py/project.py:45-61. A query result over a reader factory (each iteration reopens:
# `Result` is iterable twice). Requests: one `Backend.sql` per open. [est 15]
class Result:
    # kept: :48. `open_reader` returns a fresh `pa.RecordBatchReader`. [est 2]
    def __init__(self, open_reader: Callable[[], pa.RecordBatchReader]) -> None: ...
    # stub :349. [est 2]
    def __iter__(self) -> Iterator[pyarrow.RecordBatch]: ...
    # stub :350. [est 2]
    def to_arrow(self) -> pyarrow.Table: ...
    # stub :351. [est 2]
    def to_pandas(self) -> pandas.DataFrame: ...
    # stub :352. [est 2]
    def to_pylist(self) -> list[dict]: ...

# kept: py/project.py:64-167. A job handle. [est 87]
class Job:
    # stub :308. [est 1]
    id: str
    # kept: :69. `_summarized` keeps the stderr summary to one print per handle. [est 4]
    def __init__(self, project: "Project", job_id: str) -> None: ...
    # stub :309 `status: str`, as a read-only property (each read asks: "queued" | "running" |
    # "succeeded" | "partial" | "failed" | "cancelled"; a job being cancelled reads "running",
    # spec 3.33 `wait`). Backend `status(id)["status"]` (a dict `{status, error}` now, from
    # `JobStatus`; today a tuple). 1 CC. [est 3]
    @property
    def status(self) -> str: ...
    # kept: :78. The outcome text (`status(id)["error"]`): "<op>: <n> rows failed; first:
    # <error_type>: <message>" per op (open-fixes 4f-I rule 1). 1 CC. [est 3]
    @property
    def _error(self) -> str | None: ...
    # stub :313. Backend `wait(id, timeout)`; never cancels. On "partial"/"failed" prints
    # `_summarize_failures` once (F5c.6). 1 CC (+1 on failure). [est 7]
    def wait(self, timeout: float | None = None) -> "Job": ...
    # kept: :89-102. Per op with failed rows: "  <op>: <done> computed, <cached> cached,
    # <failed> failed", then the outcome text (first error per op, 4f-I), then the hint line
    # "all: SELECT op, message, count(*) FROM fg.errors WHERE job = '<id>' GROUP BY 1, 2", to
    # stderr. Backend `progress(id)` (dict). 1 CC. [est 13]
    def _summarize_failures(self, status: str) -> None: ...
    # stub :316. Backend `cancel(id)`; a cancel in progress reads "running". 1 CC. [est 2]
    def cancel(self) -> None: ...
    # stub :317; kept: :107-144. Rows op, rows_in, done, cached, pending, failed, throughput,
    # workers (schema :131-142); throughput = done / elapsed from the reply's `started` and
    # `finished` (dedup C16: no `fg.jobs` query). Backend `progress(id)`. 1 CC. [est 25]
    def progress(self) -> Result: ...
    # stub :319; kept: :146-160, changed (UC074, RF K8): each poll selects only lines with
    # `time > last seen` ("SELECT time, line FROM fg.logs WHERE job = ? [AND op = ?] AND time > ?
    # ORDER BY time"), never the whole log; follow ends after the poll that sees the job
    # final; between polls Backend `wait(id, 0.2)`. 1 CC per poll. [est 18]
    def logs(self, *, op: "Op | str | None" = None, follow: bool = False) -> Iterator[str]: ...
    # stub :321. Backend `pin(id)`. 1 CC. [est 2]
    def pin(self) -> None: ...
    # kept: :166. [est 2]
    def __repr__(self) -> str: ...

# kept: py/project.py:170-811. The project handle. [est 390]
class Project:
    # stub :104. [est 1]
    name: str
    # kept: :173-203, changed: cache dir `$XDG_CACHE_HOME/fieldgraph/<name>` (made here);
    # cluster: `_credentials()` then `_native.Client(name, cluster, ca, token, cache)`, then
    # `use_store(store)` when given; test mode: `_native.Runtime(name, store, cache,
    # worker)` where `worker(link)` runs `workers.worker.Worker(link).run()` (part E
    # `workers::pool` starts one per slot on a thread, spec 9.4) and
    # `register_worker(json of the default worker spec)` (one JSON arg, interfaces §2.7).
    # State: `_tables`, `_anonymous`, `_declared`, `_job_sites`, `_recipes` (per table name:
    # the `stored_recipes` reply, fetched once per process), `_workers`, `_bundles`
    # (`bundle.Bundles`), `_uploaded` (`_UploadedBundles`), `_locations`. Requests: 1-2 CC. [est 26]
    def __init__(self, name: str, store: str | None, *, cluster: str | None = None) -> None: ...
    # kept: :205. [est 2]
    def __repr__(self) -> str: ...
    # kept: :208-220. The store root a `store=` URI names (None: the project's own); first
    # use calls Backend `open_store(table, uri)`. Errors: ValueError "store=<uri>: on a
    # cluster a local store path is absolute" (:214); ValueError "store=<uri>: <cause>"
    # (:218). 1 CC per new URI. [est 13]
    def _location(self, store: str, table: str) -> str | None: ...
    # kept: :222. Named tables, then those a run named from their call site. [est 3]
    def _all_tables(self) -> Iterable["Table"]: ...
    # stub :106-109 (text exactly). Name rules via `_check_name("table", name)`; store=False:
    # ValueError "p.table(<name>, store=False): a named table is stored; leave an op's output
    # unnamed to keep it unstored" (:243-246, F5b.8); TypeErrors for store= and disk_cache=
    # (:248, :250); `_index_columns`, `_check_doc`; sets `_store`, `_index`, `_doc` on the
    # Table; no `set_index` request (deleted: index rides `declare`/`RunRequest`, UA049).
    # Requests: those of `_named_table`. [est 20]
    def table(self, name: str, source: "Iterable[Mapping | Any] | Table | Column | None" = None, *,
              store: bool | str | None = None,
              index: Sequence[str] = (), doc: str | None = None,
              disk_cache: bool | None = None) -> "Table": ...
    # kept: :260-298, changed: Backend `declare(spec_json)` → `(kind, disk_cache)` (UA044:
    # kind None = editable, else "op"/"view": the table opens `existing=True`); literal rows:
    # `_row_dict` each, `_encode_rows` (the `_id` check and `unfit` over all rows before the
    # request leaves, C8), `declare`, then `sync_literal(table, batch)` (the coordinator
    # hashes the IPC bytes for the `literal-<hash24>` tag, 4.5). Errors: ValueError "table
    # <name> already has a source" (:272); TypeError "p.table(name, source) takes rows, a
    # Table or a Column, not a Value" (:287). Requests: 1 or 2 CC. [est 30]
    def _named_table(self, name: str, source: "Iterable[Mapping | Any] | Table | None",
                     store: bool | str | None, disk_cache: bool | None, index: list[str]) -> "Table": ...
    # kept: :300-339. A writer of `name`; replaces one of the same writer name. Errors:
    # ValueError "p.table(<name>, …): <name> is an editable table with rows in this script;
    # give its rows a table of their own (p.table('<name>_rows', rows)) and add that" (:307);
    # "…: that reads <name> itself" (:320); "…: column <c> is defined twice" (:329); type
    # clash via `_check_types`. 0 requests. [est 32]
    def _add_writer(self, name: str, source: "Table | Column", disk_cache: bool | None) -> "Table": ...
    # kept: :341-344. `Table.append`: `_encode_rows` (id check, C8 `unfit` per column; its
    # one `_put_blobs` call sends the batch's files first), then Backend `append(table,
    # batch)`; nothing sent for no rows. 1 CC (+ the batch's uploads). [est 5]
    def _append(self, table: str, rows: Iterable[Mapping | Any]) -> None: ...
    # kept: :346-350. Errors: ValueError "update() needs at least one column value" (:348).
    # Backend `update(table, batch)`. 1 CC. [est 5]
    def _update(self, table: str, row_id: str, values: Mapping[str, Any]) -> None: ...
    # kept: :352. Backend `delete(table, [str(row_id)])` (interfaces §2.7: a list of ids). 1 CC. [est 2]
    def _delete(self, table: str, row_id: str) -> None: ...
    # kept: :355-358, changed (spec 5.59, 8.0; dedup H16, H17): the codec's one call per
    # batch. Errors: FileNotFoundError "file <p> does not exist" for the first missing path.
    # Backend `put_blobs([str(p) for p in paths], hashes)` → the hashes in order; `hashes[i]`
    # is `keys.path_hash(p)` for a file (the cached BLAKE3 of its bytes, so nothing hashes
    # it twice) or None for a packed directory (Rust hashes it). Not called for a batch with
    # no files. ⌈n / 65,536⌉ CD + one upload stream. [est 6]
    def _put_blobs(self, paths: list[pathlib.Path], hashes: list[str | None]) -> list[str]: ...
    # stub :140-142 (text exactly). Kept checks :372-391 in this order: `_check_doc`;
    # TypeError "p.view(<name>): disk_cache= is True or False"; ValueError "view <name>:
    # disk_cache= keeps stored rows; a store=False view keeps none"; TypeError store=;
    # `_location` for a URI; `_check_name("view", name)`; index on store=False ValueError;
    # ValueError "p.view needs a SQL query"; ValueError "view <name> uses now(), which is not
    # reproducible: make it store=False" (F5d.9); ValueError "view <name> must select a unique
    # _id (`*` includes it)" (`_native.selects_id`); inputs `_native.referenced_tables`.
    # store=False: Backend `define_view(name, sql, json params, False)`. 0-1 CC. [est 30]
    def view(self, name: str, sql: str, *, params: Mapping[str, Any] | None = None,
             store: bool | str = True, index: Sequence[str] = (),
             doc: str | None = None, disk_cache: bool = False) -> "Table": ...
    # stub :159-161 (text exactly: `ops: Sequence["Op | Callable | str"]`). Kept :422-452:
    # ValueError "count >= 1, cpu >= 0 and gpu >= 0 are required"; ValueError "env=<env>: a
    # docker env names its image by digest, docker://<image>@sha256:<64 hex>"; TypeError
    # "p.worker(ops=) takes Ops, graphs or op names"; sets `Op._env`. 0 requests. [est 28]
    def worker(self, name: str, *, ops: Sequence["Op | Callable | str"], env: str | None = None,
               cpu: float = 1, gpu: float = 0, memory: str = "4GB", count: int = 1,
               hosts: str | Sequence[str] = "*") -> None: ...
    # kept: :454-470. The env of the worker serving each op (narrowest listing). Errors:
    # ValueError "op <n> is served by workers <a> and <b>, whose envs differ: its key follows
    # one env". [est 15]
    def _op_envs(self) -> dict[str, str | None]: ...
    # kept: :472-494. Worker specs listing only this run's ops; graphs fused; narrowest
    # listing wins. [est 20]
    def _worker_specs(self, ops: set[str]) -> list[dict[str, Any]]: ...
    # stub :172-174 (text exactly). Kept :509-528 checks: ValueError "p.run needs at least
    # one target"; ValueError "limit= is a positive int"; TypeError "refresh={op: slice}
    # maps Ops to views of row _ids (p.view)"; TypeError "<refresh|keep>= takes Ops". Builds
    # the request with `graph.spec.spec(...)`, sends it with `_submit`. Requests: see the
    # table (1 CC on the normal path). [est 20]
    def run(self, *targets: "Column | Table | Value", follow: bool = False,
            refresh: Sequence["Op"] | Mapping["Op", "Table"] = (), keep: Sequence["Op"] = (),
            limit: int | None = None, name: str | None = None) -> "Job": ...
    # new: (spec 9.5, 8.0; UA091, UC055, LJ004; dedup C14: this record is the only one)
    # sends a run request. When `_uploaded.has(hash)` is false, Backend `upload_bundle(hash,
    # bytes)` (on a cluster `_native` holds it and sends it back to back with `submit` on the
    # ordered `Control` pipe; its failure fails `submit`); then `submit(request_json,
    # call_sites)`. Writes the record (`_uploaded.add`) only after `submit` returns a job id.
    # On `_native.BundleMissing` (spec 2.1; a stale record): `upload_bundle` + `submit` once
    # more; a second `BundleMissing` is raised. Test mode: `register_worker` per spec first.
    # Requests: 1 CC; +1 on BundleMissing. [est 16]
    def _submit(self, request: dict[str, Any], bundle: tuple[str, bytes], call_sites: bytes) -> str: ...
    # stub :208 (text exactly). ValueError "p.diagram needs at least one target"; `Builder`,
    # Backend `diagram(json spec, 2)` (2 sample rows, as today `PY/runtime.rs:442`). 1 CC. [est 7]
    def diagram(self, *targets: "Column | Table | Value") -> dict: ...
    # stub :214. Backend `status(id)` (raises when unknown). 1 CC. [est 3]
    def job(self, id: str) -> "Job": ...
    # stub :217. Backend `drop(name)` (renamed from `drop_table`; table, view, job id or
    # "cache:<op>"); forgets the local table. 1 CC. [est 4]
    def drop(self, name: str) -> None: ...
    # stub :230. Backend `gc(target)` → dict with the `Collected` keys (spec 8.0; today a
    # JSON string); the Backend sends this process's `FG_RETENTION` (spec 5.55). 1 CC. [est 2]
    def gc(self, target: str | None = None) -> dict: ...
    # stub :240. Kept :752-775: TypeError "params is a list or a dict"; params passed as a
    # list or a dict through `_sql_params` (positional or named, F5b.23); recipes JSON of the
    # script's columns: `{"<t>.<c>": {"base", "op", "key", "rest"}}` (no legacy fields) and
    # `{"<t>": {"schema", "op"}}` for single-writer tables with a declared row type. Returns a
    # `Result` over Backend `sql(query, params, recipes)`. 1 per open. [est 22]
    def sql(self, query: str, params: Sequence[Any] | Mapping[str, Any] | None = None) -> "Result": ...
    # stub :245. Kept :777-811: str → `pathlib.Path(blob_path(hash))`; Value → Backend
    # `call_result(key_base)` (part E), LookupError "that value has not been computed
    # (run the call that produces it first)", TypeError "p.get(Value) takes a call result";
    # Column → `sql('SELECT "<c>" FROM "<t>" ORDER BY _pos')`, LookupError "that column's
    # table has never run" / "unnamed columns are not stored; name it with t['col'] = ... or
    # read it in a node"; TypeError "p.get takes a Value, a Column or a blob hash". Blobs
    # via `codec.decode` with `blob_path`. 1 + blobs. [est 26]
    def get(self, ref: "Value | Column | str") -> Any: ...
    # stub :249 (text exactly). `streaming.idle_s(idle)` (F5b.25), `streaming.check(...)`,
    # returns `Actor(self, name, op, idle_s)`. 1 CC (`table_kind`). [est 5]
    def actor(self, name: str, op: "Op", *, idle: str | None = "10m") -> "Actor": ...
    # kept: :617-618, changed: Backend `actor(name, op_json, idle_s, handle, bundle,
    # not _uploaded.has(bundle[0]))` → `_native.ActorLink`; `handle` is the Actor's uuid4
    # hex (one driver, F5b.25); `_native` sends the bundle with `actor_open` when told and
    # retries once on `BundleMissing` (part E `ClusterRoute::open`). 0 requests here (the
    # link opens at the first call). [est 4]
    def _actor_link(self, name: str, op_json: str, idle_s: float | None, handle: str,
                    bundle: tuple[str, bytes]) -> Any: ...
    # kept: :625-639, changed (K-RECIPE, risks-fieldgraph R11): for each listed named table,
    # Backend `stored_recipes(table)` (cached in `_recipes`), then `_recipe_column` for every
    # current recipe whose column the script does not define. 1 CC per new table. [est 10]
    def _stored_columns(self, tables: list["Table"]) -> None: ...
    # kept: :641-651, changed: from `_recipes`, not a `fg.recipes` query. None when the
    # column has no current recipe. 0-1 CC. [est 7]
    def _stored_column(self, table: "Table", column: str) -> "Column | None": ...
    # kept: :653-694, changed: from one `stored_recipes` row (`node` = the column's NodeSpec
    # JSON, `call_site` = blob hash of the job's pickled sites, `rows`). Loads the site via
    # `_sites`; errors kept: ValueError "<t>.<c>: cannot load its op from job <j> (<e>);
    # declare the column in the script"; "<t>.<c>: its op takes init Values, which a stored
    # recipe does not rebuild; declare the column in the script (its code: job <j>)";
    # `_native.PlanningError` "<t>.<c>: op <op> changed since job <j> computed it (up to <n>
    # row[s]); define the column in the script to run the code as it is now" with n =
    # `rows` (no `fg.tables` query); compares `keys.reached` code_hash and packages (the
    # legacy-hash branch :674-678 goes). 0 requests besides `_sites`. [est 24]
    def _recipe_column(self, table: "Table", column: str, recipe: dict[str, Any]) -> "Column": ...
    # kept: :696-719. Column, rows, stream and secret arguments of a stored call; other kinds:
    # ValueError "<t>: a stored recipe reading a <kind> is not rebuilt; declare it in the
    # script (its code: job <j>)". 0 requests. [est 20]
    def _stored_arg(self, table: "Table", arg: dict[str, Any], job: str) -> Any: ...
    # kept: :721-736, changed: the call sites of a job from their blob hash: Backend
    # `blob_path(call_site)` then `bundle.load_sites` with this script's `sys.path` (the
    # stored row carries no import paths; a site that does not load gives `_recipe_column`'s
    # kept "cannot load its op from job <j>" error); cached per hash in `_job_sites`.
    # Errors: ValueError "job <j> stored no code (it ran before jobs stored their call
    # sites)" when the hash is None. 0-1 CD (blob cached on disk by hash). [est 9]
    def _sites(self, job: str, call_site: str | None) -> dict[str, Any]: ...

# new: (UA091) the on-disk record of bundle hashes this client uploaded, per place: the
# cluster address and project, or the local store path (0 requests to learn it; a record
# gone stale after `fg store set` costs one `BundleMissing` retry). File
# `<cache>/uploaded/<blake3 of where>`, one hash per line, appended. 0 requests. [est 16]
class _UploadedBundles:
    # new: reads the record file once. [est 6]
    def __init__(self, cache: pathlib.Path, where: str) -> None: ...
    # new: [est 2]
    def has(self, hash: str) -> bool: ...
    # new: appends the hash (only after `submit` returned a job id, or after an actor's first
    # answered call, which shows `actor_open` ran). [est 6]
    def add(self, hash: str) -> None: ...

# kept: py/project.py:814-832 (F5a.1). Token and CA: FG_TOKEN / FG_CA (PEM file), else
# `~/.fieldgraph/credentials` JSON {token, ca}, else `~/.fieldgraph/ca.pem`. Errors:
# FileNotFoundError "no cluster CA: set FG_CA to the cluster's ca.pem (printed by `fg
# server`)". [est 18]
def _credentials() -> tuple[str | None, str]: ...
# kept: :835-863. The writer a source is and its name. Errors: TypeError "p.table(<n>,
# column): a column, not a field of one"; ValueError "p.table(<n>, column): the column's
# table has no name; name it first"; ValueError "p.table(<n>, t): that table has no name;
# name it with p.table or p.view first". [est 28]
def _writer(name: str, source: "Table | Column") -> tuple[str, "Writer"]: ...
# kept: :866-871. [est 5]
def _writes(t: "Table", target: "Table") -> bool: ...
# kept: :874-888. `_native.type_conflict`; TypeError "<name>: column <c> is <a> in writer
# <w1> and <b> in writer <w2>". [est 13]
def _check_types(name: str, writers: dict[str, "Writer"], writer_name: str, writer: "Writer") -> None: ...
# kept: :891-903 (two functions merged into one). Graph name → op names inside its calls. [est 9]
def _graph_ops() -> dict[str, set[str]]: ...
# kept: :906-909. JSON values; a datetime or date becomes its str. [est 3]
def _sql_params(params: Any) -> Any: ...
# kept: :912-914. TypeError "<name>: doc= is a non-empty str". [est 3]
def _check_doc(name: str, doc: str | None) -> None: ...
# new: (F5b.6) one name rule for tables, views and actors, from :240-241, :381-382 and
# `py/streaming/__init__.py:39-40`: non-empty str, no '.', not starting with '_'; ValueError
# "<kind> names are non-empty, contain no '.', and do not start with '_'" (actors: "actor
# names are table names: non-empty, no '.', not starting with '_'"). [est 6]
def _check_name(kind: str, name: Any) -> None: ...
# kept: :917-924. TypeError "<t>: index= is a sequence of column names, e.g.
# index=['key']"; ValueError "<t>: index= names a column twice". [est 8]
def _index_columns(table: str, index: Sequence[str]) -> list[str]: ...
# kept: :927-929. [est 3]
def _uses_now(sql: str) -> bool: ...
# kept: :932-937. [est 5]
def _row_dict(r: Any) -> dict[str, Any]: ...
# kept: :940-947 (the "`_id` check before append"): every row needs `id`: ValueError "row
# <i> has no 'id': editable rows get their _id from their id field"; `_id` column first,
# then `codec.encode_records` (raises `codec` "column <c>: …" for an unfit int, C8, before
# any request; its one `put_blobs` call is `Project._put_blobs`). [est 8]
def _encode_rows(rows: list[dict[str, Any]],
                 put_blobs: Callable[[list[pathlib.Path], list[str | None]], list[str]]) -> pa.RecordBatch: ...
```

Sum: imports 22, `project` 10, `Result` 12, `Job` 80, `Project` 413 (− 6 `_upload_if_missing`,
− 2 `_submit`, + 2 `_put_blobs`, + 1 `_actor_link`), `_UploadedBundles` 16, helpers 109: 662
lines vs budget 525 (+26%).

FLAG (over the 20% tolerance after simplifying, kept with reason): every public check and its
error text is kept (API fixed); the budget counted today's file minus the moved request
building (`_run_request` → `graph/spec.py` `spec`) but not `_submit` (spec 9.5 record and
`BundleMissing` retry), `_UploadedBundles` (spec 8.0) and the `stored_recipes` rebuild, which
still needs the recipe → column code. Cut already: `_graph_names` merged into `_graph_ops`,
`set_index` and the legacy branch removed, name rules in one `_check_name`, `Job.progress` one
request (C16), `_upload_if_missing` folded into `_submit` and `_actor_link`. A further cut would
drop error texts.

---
### `next/python/fieldgraph/graph/__init__.py`
Not in §1.3 (outside the budget). Kept: `py/graph/__init__.py:1`, one docstring line:
"Building nodes from the API: refs, ops, graphs and the spec sent at p.run." [1 line]

### `next/python/fieldgraph/graph/refs.py`
Budget 300 (interfaces §1.3), from `py/graph/refs.py` (352). `Column`, `Table`, `Value`,
`Writer`, node types; `Node, CallNode, ViewNode, OfNode, GraphNode, Column, Value, Table,
Writer (:21-332)` as interfaces §2.7 names them.

```python
# kept: py/graph/refs.py:4-14. [est 8]
from __future__ import annotations
import itertools
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any
_ids: Iterator[int]  # itertools.count(1)

# kept: :17. Node ids "n<k>", unique per process. [est 2]
def new_id() -> str: ...

# kept: :21-27. Base node; registers itself with every open `capture`. [est 5]
class Node:
    def __init__(self, kind: str) -> None: ...

# kept: :30-64 minus `legacy_key_rest`, `legacy_key_base`, `_legacy_only` (:66-83, K-OLD).
# An op call site. Keys are computed when read (the op's env may be set after the call). [est 22]
class CallNode(Node):
    # kept: :31-49. `hashes`: the plain arguments' value hashes in the client's env;
    # `fixed_base`: an actor log's fixed key base. [est 11]
    def __init__(self, op: "Op", shape: str, args: list[tuple[str, Any]], consts: dict[str, Any],
                 row_table: "Table | None", hashes: dict[str, str], fixed_base: str | None = None) -> None: ...
    # kept: :52-56. What `key_base` hashes after the op key (`Op._key_rest(self)`); None for a
    # fixed base. [est 3]
    @property
    def key_rest(self) -> str | None: ...
    # kept: :58-64. blake3("call|<op key>|<key_rest>"), or the fixed base. [est 5]
    @property
    def key_base(self) -> str: ...

# kept: :86-92. A SQL view node. [est 7]
class ViewNode(Node):
    def __init__(self, sql: str, params: Mapping[str, Any], store: bool, inputs: list[str]) -> None: ...

# kept: :95-102. `t.of(T)`; `schema`: hex IPC schema of T's annotations (`codec.declared_schema`). [est 8]
class OfNode(Node):
    def __init__(self, base: "Table", type_name: str, fields: list[str] | None, schema: str | None) -> None: ...

# kept: :105-122. One `@fg.graph` call: inner nodes, identity key, doc, tables made inside;
# indexes itself in `_graph_index`. [est 15]
class GraphNode(Node):
    def __init__(self, name: str, inner: list[Node], key: str, doc: str | None = None,
                 tables: list["Table"] | None = None) -> None: ...

# kept: :125. Node id → the graphs containing it. [est 1]
_graph_index: dict[str, list[GraphNode]]
# kept: :128. [est 2]
def graphs_containing(node: Node) -> list[GraphNode]: ...
# kept: :132. Open captures (nested `@fg.graph` calls). [est 1]
_captures: list[list[Node | "Table"]]
# kept: :135. [est 3]
def _capture(node: Node | "Table") -> None: ...
# kept: :140-150. Collects the nodes made inside a `with` block; removal by identity. [est 9]
class capture:
    def __enter__(self) -> list[Node | "Table"]: ...
    def __exit__(self, *exc: object) -> None: ...

# stub :265-267; kept: :153-172. A typed column of some table; attribute access selects
# struct fields (dunder names raise AttributeError). [est 15]
class Column:
    # kept: :156. [est 5]
    def __init__(self, table: "Table", name: str, node: CallNode | None = None, fields: tuple[str, ...] = ()) -> None: ...
    # stub :267. [est 4]
    def __getattr__(self, field: str) -> "Column": ...
    # kept: :167. [est 3]
    def __repr__(self) -> str: ...
    # kept: :171. TypeError "a Column is a lazy reference; use p.sql or p.get to read values". [est 2]
    def __bool__(self) -> bool: ...

# stub :295-297; kept: :175-199 minus `__fg_legacy_identity__` (:191-193). [est 15]
class Value:
    # kept: :178. [est 4]
    def __init__(self, node: Node, fields: tuple[str, ...] = (), table: "Table | None" = None) -> None: ...
    # stub :297. [est 4]
    def __getattr__(self, field: str) -> "Value": ...
    # kept: :188. "value:<key_base>:<fields>", what `value_hash` keys a Value argument by. [est 2]
    def __fg_identity__(self) -> str: ...
    # kept: :195. [est 2]
    def __repr__(self) -> str: ...
    # kept: :198. TypeError "a Value is a lazy reference; use p.get to read it". [est 2]
    def __bool__(self) -> bool: ...

# stub :270-292; kept: :202-329. Attributes set through `object.__setattr__`: _project,
# _name, _anonymous, _node, _editable, _existing, _columns, _hidden, _index, _doc,
# _disk_cache, _store, _writers, _writes_into (:214-234). [est 100]
class Table:
    # kept: :205-234. [est 20]
    def __init__(self, project: "Project", *, name: str | None = None, node: Node | None = None,
                 editable: bool = False, existing: bool = False) -> None: ...
    # stub :272 `name: str | None`, as a read-only property. [est 3]
    @property
    def name(self) -> str | None: ...
    # stub :274. [est 4]
    def __getattr__(self, column: str) -> Column: ...
    # stub :275; kept: :245-250. TypeError "column names are strings". [est 6]
    def __getitem__(self, column: str) -> Column: ...
    # kept: :252. AttributeError "use t['column'] = op(...) to name a computed column". [est 2]
    def __setattr__(self, name: str, value: Any) -> None: ...
    # stub :276; kept: :255-271. TypeError "t[name] = … takes the Column returned by calling
    # a 1→1 op"; ValueError "that column is computed on table <a>, not <b>"; ValueError
    # "column names starting with '_' are reserved for system columns"; ValueError "this
    # column is already named <n>". 0 requests. [est 16]
    def __setitem__(self, column: str, value: Column) -> None: ...
    # stub :278; kept: :273-279 (UA083). KeyError for an unknown column of an unnamed table;
    # named: Backend `delete_recipe(table, column)` at once. 1 CC. [est 7]
    def __delitem__(self, column: str) -> None: ...
    # stub :280; kept: :281-294. TypeError "of() takes a type"; dict → fields None;
    # dataclass → its fields; `codec.class_name`, `codec.declared_schema`. [est 13]
    def of(self, type_: type) -> "Table": ...
    # kept: :296-299. TypeError "only editable tables (p.table with literal rows or None) can
    # be edited". [est 4]
    def _require_editable(self) -> str: ...
    # stub :284 → `Project._append`. 1 CC. [est 2]
    def append(self, rows: Iterable[Mapping | Any]) -> None: ...
    # stub :285 → `Project._update`. 1 CC. [est 2]
    def update(self, row_id: str, **values: Any) -> None: ...
    # stub :286 → `Project._delete`. 1 CC. [est 2]
    def delete(self, row_id: str) -> None: ...
    # stub :288-292; kept: :310-323. TypeError ".result exists only on a table produced by
    # one generator call"; TypeError "op <n> runs by=<c>: one call per process, so no single
    # .result". [est 13]
    @property
    def result(self) -> "Value": ...
    # kept: :325. [est 2]
    def __repr__(self) -> str: ...
    # kept: :328. [est 2]
    def __bool__(self) -> bool: ...

# kept: :332-352. One writer of a table filled with `p.table(name, X)`. [est 16]
class Writer:
    # kept: :336. [est 4]
    def __init__(self, node: CallNode | OfNode | None = None, table: "Table | None" = None,
                 column: Column | None = None) -> None: ...
    # kept: :343. The call whose yields are its rows. [est 4]
    def call(self) -> CallNode | None: ...
    # kept: :348. Hex IPC schema its rows declare (`OfNode.schema` or `Op._yield_schema`). [est 4]
    def declared(self) -> str | None: ...
```

Sum: 8 + 2 + 5 + 22 + 7 + 8 + 15 + 1 + 2 + 1 + 3 + 9 + 15 + 15 + 100 + 16 = 229 lines vs
budget 300 (−24%).

FLAG: −24%, under budget: the legacy key properties (≈ 25 lines) are gone and the module's
docstrings (≈ 40) are not counted; the spare ≈ 70 lines can go to `graph/spec.py`.

### `next/python/fieldgraph/graph/ops.py`
Budget 390 (interfaces §1.3), from `py/graph/ops.py` (657). `Op`, `op`, `graph`, `Batch`,
`secret`; − `LEGACY_ONLY`, old-pickle `__setstate__`. The definition-time checks stay here,
not as `PlanError` (open-fixes F5a.15).

```python
# kept: py/graph/ops.py:4-29 (imports; `_keyed_by_mode` import goes). [est 18]
from __future__ import annotations
import collections.abc, functools, inspect, json, numbers, sys, types, typing
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any
_STREAM_ORIGINS: set[Any]  # Iterator, Iterable, Generator, AsyncIterator, AsyncIterable

# stub :88-91; kept: :32-70. Checks (UA019-UA020): ValueError "Batch(max_items=) must be a
# positive int"; "Batch(max_cost=) must be positive"; "Batch(max_cost=) needs cost= (a column
# name or a function of the row)"; TypeError "Batch(cost=) is a column name or a function";
# ValueError "Batch(max_wait_ms=) must be >= 0". [est 33]
class Batch:
    # stub :89-91 (text exactly). [est 15]
    def __init__(self, *, max_items: int = 32, max_cost: float | None = None,
                 cost: str | Callable[..., float] | None = None,   # column name or fn(**row)
                 max_wait_ms: int = 50) -> None: ...
    # kept: :56-67. `BatchSpec` JSON: max_items, max_cost, cost ({"column"} | "callable" |
    # None), max_wait_ms. [est 12]
    def _spec(self) -> dict[str, Any]: ...
    # kept: :69. [est 2]
    def __repr__(self) -> str: ...

# kept: :73-82. Placeholder; `__fg_secret__` holds the name. ValueError "fg.secret() takes a
# non-empty name". [est 8]
class Secret:
    def __init__(self, name: str) -> None: ...
    def __repr__(self) -> str: ...

# stub :94. Returns `Secret(name)`; resolved on the worker (`Worker._secret`). [est 2]
def secret(name: str) -> Any: ...

# kept: :90-92. [est 3]
def _is_stream_annotation(a: Any) -> bool: ...
# kept: :95. Op name → (fn, definition text): two different ops with one name fail. [est 1]
_registry: dict[str, tuple[Any, str]]
# kept: :98-99. A class's `__call__`, else the function. [est 2]
def _target(fn: Any) -> Callable[..., Any]: ...

# stub :300-302; kept: :102-462 minus `__setstate__` (:234-251), `_legacy_op_key` (:289-294),
# `_legacy_env` (:296-300), the `legacy` parameters, `LEGACY_ONLY` branches (:278-287, :352).
# State (kept :124-229): _fn, _is_class, name, _params, _signature, _streams,
# _is_generator, _yield_schema, _is_async, _resume_init, _init, _init_values, _batch, _by,
# _key, _stream, _concurrency, _retries, _timeout, _resume, _hints, _reached, _code_hash,
# _reaches, _draws, _env, _init_hashes, _doc. [est 260]
class Op:
    # stub :301. [est 1]
    name: str
    # kept: :107-229 (internal; `op()` is the public entry). Checks, with today's texts:
    # TypeError "fg.op wraps a function, async function, generator or class"; ValueError
    # "op <n>: init= is only for classes"; TypeError "batch= takes an fg.Batch"; ValueError
    # "concurrency >= 1, retries >= 1 (attempts) and timeout > 0 are required"; TypeError
    # "stream= is a sequence of parameter names, e.g. stream=['rows']"; ValueError "op <n>:
    # stream= names unknown parameter <p>"; ValueError "op <n>: batch= is for 1→1 ops only (no
    # yield, no stream parameters)"; TypeError "op <n>: Batch(cost=<c>) names a parameter
    # whose values are <t>, not numbers"; ValueError "op <n>: by= needs a stream parameter"
    # (:169); "op <n>: resume= names unknown parameter <p>" / "… names <p>, which has no type
    # annotation" / "op <n>: resume= is for generators" (:179-188); "op <n>: key= names the
    # id field of yielded records; this op does not yield"; "op <n>: concurrency= is for
    # async def functions"; TypeError "op <n>: init <k> must be the result of a call";
    # ValueError "two different ops are named <n>; give one a distinct name=" (:227). The
    # code walk `keys.reached(fn, name)` (warnings for dynamic code come from it, keys.py
    # `_Walker.warn`); doc `inspect.getdoc(fn)` (F5a.16). 0 requests. [est 100]
    def __init__(self, fn: Callable[..., Any], *, name: str | None, init: Mapping[str, Any] | None,
                 batch: Batch | None, by: str | None, key: str | None, stream: Sequence[str],
                 concurrency: int, retries: int, timeout: float | None, resume: str | None) -> None: ...
    # kept: :231. [est 2]
    def __repr__(self) -> str: ...
    # kept: :253-260 without `legacy`. `value_hash(init, env=self._env)`, cached per env
    # unless init holds Values. [est 7]
    def _init_hash(self) -> str: ...
    # kept: :262-273. JSON of key, sorted streams, generator, class, resume, init hash. [est 10]
    def _shape_bits(self, init_hash: str) -> str: ...
    # kept: :275-280, changed: `keys.op_key(self, self._env).reached.packages` (D13). [est 3]
    @property
    def _packages(self) -> dict[str, str]: ...
    # kept: :282-287, changed: `keys.op_key(self, self._env).key` (one function for fg.ops
    # and fg.calls, open-fixes 4g "fg.calls.op_key omits count"). [est 3]
    @property
    def _op_key(self) -> str: ...
    # kept: :302-326 without `legacy`. Plain argument hashes (in the op's env when set),
    # argument kinds, and for "stream"/"reduce" shapes the tables read (`_site`). [est 18]
    def _key_rest(self, node: CallNode) -> str: ...
    # kept: :328-335. "module:qualname" of the resume parameter's type. [est 6]
    def _annotation(self, param: str) -> str | None: ...
    # kept: :337-341. `X | None` gives X. [est 4]
    def _resume_type(self) -> Any: ...
    # kept: :343-346. Stored when named, a DDP group, or `resume=`. [est 2]
    def _stores(self, default: bool) -> bool: ...
    # kept: :348-382 minus `legacy_op_key`. The `OpSpec` JSON: name, op_key, code_hash,
    # packages, reaches, init, doc, is_class, is_async, is_generator, params, init_values,
    # yield_schema, options {batch, by, key, store, concurrency, retries, timeout, resume}. [est 32]
    def _spec(self, store: bool) -> dict[str, Any]: ...
    # stub :302; kept: :384-462. Binds args (TypeError "op <n>: <bind error>"); TypeErrors
    # for *args, Refs in **kwargs, a non-ref stream argument; ValueError "op <n>: all columns
    # of one call come from one table (got <names>)"; TypeError "op <n>: argument <k>: <hash
    # error>". Shape from generator/stream/row table: source, stream, expand, expand_stream,
    # row, row_stream, reduce, value; returns a hidden Column (row shapes), a Value (reduce,
    # value) or a Table. 0 requests. [est 72]
    def __call__(self, *args: Any, **kwargs: Any) -> "Column | Table | Value": ...

# kept: :465-472 without `legacy`. "<table>[.<column>]" an argument reads (an unnamed
# output: `spec.anonymous_name`). [est 6]
def _site(v: Column | Table) -> str: ...
# kept: :475-485 without `legacy`. "col:<fields>" | "rows" | "value:<key_base>:<fields>". [est 8]
def _arg_kind(v: Any) -> str: ...
# kept: :488-498. Where the i-th Column of a list/dict argument goes. [est 8]
class Slot:
    def __init__(self, index: int) -> None: ...
    def __fg_identity__(self) -> str: ...
    def __repr__(self) -> str: ...
# kept: :501-517. TypeError "op <op>: argument <p>: only Columns can be nested in lists and
# dicts". [est 15]
def _template(op: str, param: str, v: Any) -> tuple[Any, list[Column]]: ...
# kept: :520-528. One row's argument from a template (used by the worker). [est 8]
def fill(template: Any, values: dict[int, Any]) -> Any: ...
# kept: :531-536. [est 5]
def _contains_ref(v: Any) -> bool: ...
# kept: :539. Projects in creation order (source ops use the last). [est 1]
_projects: list[Any]
# kept: :542-550. [est 8]
def _project_of(args: list[tuple[str, Any]]) -> Any: ...
# kept: :553-556. RuntimeError "create a project with fg.project() before calling a source op". [est 4]
def _current_project() -> Any: ...

# stub :45-56 (text exactly). Returns `Op(fn, name=…, …)`. [est 14]
def op(fn: Callable, *,
       name: str | None = None,
       init: Mapping[str, Any] | None = None,
       batch: "Batch | None" = None,
       by: str | None = None,
       key: str | None = "id",
       stream: Sequence[str] = (),
       concurrency: int = 1,
       retries: int = 3,
       timeout: float | None = None,
       resume: str | None = None,
       ) -> "Op": ...

# stub :77; kept: :589-621. TypeError "@fg.graph decorates a function"; the wrapper captures
# the nodes made inside, refuses added columns on passed tables: ValueError "@fg.graph <q>
# added columns <cols> to table <t>, which was passed in: a graph never adds columns to its
# inputs; return the Column and let the caller name it, or create and name a table inside the
# graph"; key blake3("graph|<qualname>|<inner keys>") (`_native.normalized_sql` for views);
# sets `__fg_graph__`. [est 30]
def graph(fn: Callable) -> Callable: ...

# kept: :624-633. [est 9]
def _batched_item(tp: Any) -> Any: ...
# kept: :636-638. [est 3]
def _is_number(t: type) -> bool: ...
# kept: :641-646. [est 5]
def _yielded_type(ret: Any) -> Any: ...
# kept: :649-657. [est 8]
def _tables_in(v: Any) -> Iterator[Table]: ...
```

Sum: 18 + 33 + 8 + 2 + 3 + 1 + 2 + 260 + 6 + 8 + 8 + 15 + 8 + 5 + 1 + 8 + 4 + 14 + 30 + 9 +
3 + 5 + 8 = 459 lines vs budget 390 (+18%).

### `next/python/fieldgraph/graph/spec.py`
Budget 300 (interfaces §1.3), from `py/graph/spec.py` (451). `Builder`, `spec`: the
`GraphSpec` JSON and the `RunRequest`; `_named_twin`, `_same_call` kept (W1).

```python
# kept: py/graph/spec.py:3-23. [est 12]
from __future__ import annotations
from typing import TYPE_CHECKING, Any

# kept: :26-36 without `legacy`. "_t_<op>_<key_base[:12]>" for a call, "_of_<base>_<type>"
# for `of`, "_t_<id>" otherwise: the same call site names the same table every run. [est 8]
def anonymous_name(node: Node) -> str: ...
# kept: :39-53 (W1, §9.7). The named column computing what an unnamed per-row call inside a
# graph computes; the graph lists it instead of computing every cell again. [est 12]
def _named_twin(node: Node) -> CallNode | None: ...
# kept: :56-59 (W1). Same op key, key base, shape and argument refs. [est 4]
def _same_call(a: CallNode, b: CallNode) -> bool: ...
# kept: :62-65. [est 4]
def _same_ref(a: Any, b: Any) -> bool: ...

# kept: :68-433. Walks refs into `GraphSpec` nodes, tables and ops. [est 315]
class Builder:
    # kept: :69-77. ops, nodes, node_objs, tables, table_objs, named. [est 8]
    def __init__(self, project: "Project") -> None: ...
    # kept: :79-84. Names an unnamed table from its call site (`anonymous_name`). [est 6]
    def table_name(self, t: Table) -> str: ...
    # kept: :86-149. `TableSpec` JSON: source existing | writers | editable | node; columns
    # {name, node, stored}; index, doc, disk_cache (UA049, UA050). [est 55]
    def add_table(self, t: Table) -> str: ...
    # kept: :151-155. [est 5]
    def add_hidden(self, t: Table, node: CallNode) -> None: ...
    # kept: :157-168. A column's spec name; an unnamed one is "~<node id>" (its named twin
    # first, W1). [est 12]
    def column_name(self, c: Column) -> str: ...
    # kept: :170-290 minus `_legacy_keys` (:234). `NodeSpec` JSON for call (args column,
    # stream, rows, value, secret, const with `_text`), view, of, graph (inner nodes and
    # "<table>:sources" for copying writers, F5d.7). Errors: ValueError "two different ops are
    # named <n>; give one a distinct name=". [est 108]
    def add_node(self, node: Node) -> str: ...
    # kept: :292-301. [est 10]
    def add_outputs(self, n: Node) -> None: ...
    # kept: :303-314. Stored recipes of listed tables join first (`Project._stored_columns`). [est 10]
    def targets(self, refs: Sequence[Any]) -> list[dict[str, Any]]: ...
    # kept: :316-321. [est 5]
    def stored(self, ref: Any) -> Any: ...
    # kept: :323-343. TypeError "p.run takes the Column, Table or Value an op call returned,
    # not the op <n>"; TypeError "p.run takes Columns, Tables and Values, not <type>";
    # ValueError "<ref> is not a computed column; list its table instead". [est 20]
    def target(self, ref: Any) -> dict[str, Any]: ...
    # kept: :345-361. [est 16]
    def named_ops(self) -> set[str]: ...
    # kept: :363-371. [est 8]
    def location(self, t: Table) -> str | None: ...
    # kept: :373-405. ValueError "op <n> writes to several stores (<where>): an op's outputs
    # and its cache are in one store". [est 28]
    def op_locations(self) -> dict[str, str | None]: ...
    # kept: :407-433 (method, not the module function below). {"ops", "nodes", "tables",
    # "workers"}. [est 24]
    def spec(self) -> dict[str, Any]: ...

# kept: :448-451. `ArgValue::Const.text`: repr ≤ 200 chars, else 180 + "...#<hash16>". [est 4]
def _text(v: Any, h: str) -> str: ...

# interfaces §2.7 `spec(...)`, with the parameters it lacks: `slices` (refresh={op: slice}),
# `idle_s` (actor jobs, `py/project.py:551`), and the bundle and call-site bytes `_submit`
# sends in its return. The `GraphSpec` + `RunRequest` JSON of a run, from today's
# `py/project.py:542-609` `_run_request`: builds twice when an op's env changes its key;
# registers `_t_*` names; checks "p.worker(<w>) names unknown op <o>" (ValueError); git
# state (`keys.git_state`, on-disk record, UC056); bundle (hash, tar) (`Bundles`); call-site
# pickle (`bundle.code_ref`). No `keys_v2` (spec 3.37). Gains `index`, `docs`, `stores` per
# table (UA045, UA049, UA050). Returns (request, (bundle hash, tar bytes), call-site pickle).
# 0 requests. [est 45]
def spec(project: "Project", targets: Sequence["Column | Table | Value"], *,
         refresh: Sequence["Op"] = (), keep: Sequence["Op"] = (), limit: int | None = None,
         follow: bool = False, name: str | None = None,
         slices: Mapping[str, dict] | None = None,
         idle_s: float | None = None) -> tuple[dict, tuple[str, bytes], bytes]: ...
```

Sum: 12 + 8 + 12 + 4 + 4 + 315 + 4 + 45 = 404 lines vs budget 300 (+35%).

FLAG (over the 20% tolerance, kept with reason): `spec` (45) moved in from `project.py`
`_run_request` (68 today) is counted here, and `add_node`/`add_table` (≈ 165) carry every
node and table kind of the `GraphSpec` (spec 3.37); the legacy keys (−12, already out) were
the only removable part. The two files together (project.py + spec.py: 662 + 404 = 1,066
against 825, +29%) are the number to watch.

---
### `next/python/fieldgraph/cache/__init__.py`
Not in §1.3 (outside the budget). Kept: `py/cache/__init__.py:1`, one docstring line: "Op keys
from the code each op reaches and the packages it imports." [1 line]

### `next/python/fieldgraph/cache/keys.py`
Budget 680 (interfaces §1.3), from `py/cache/keys.py` (787). Op key from reached code,
`uv.lock`, git state, on-disk cache of hashes (s4 §6); − legacy keys.

```python
# kept: py/cache/keys.py:1-36 (module docstring and imports; `LEGACY_ONLY` :39 goes). [est 30]
from __future__ import annotations
import ast, builtins, copy, dataclasses, functools, importlib.metadata, inspect, json, os
import pathlib, random, sys, sysconfig, textwrap, tomllib, types, warnings
from collections.abc import Callable
from typing import Any
import cloudpickle

# kept: :42-43. `_native.hash_bytes` (blake3 hex). [est 2]
def blake3_hex(data: bytes) -> str: ...

# new: (interfaces §2.7 `op_key(...) -> OpKey`; dedup D13: the walk's fields live once, in
# `Reached`) the key of an op in one env: `key` = blake3("<code_hash>|<sorted
# packages>|<shape bits>") as today's `Op._op_key` (py/graph/ops.py:283-287), and the walk it
# was made from, with `reached.packages` already the env's (`env_packages`). [est 4]
@dataclasses.dataclass(frozen=True)
class OpKey:
    key: str
    reached: "Reached"

# kept: :46-60 minus `legacy_code_hash`. What a walk found. [est 8]
@dataclasses.dataclass
class Reached:
    code_hash: str
    names: list[str]
    packages: dict[str, str]
    reaches: list[str]
    draws: bool

# kept: :63-68. Resolved stdlib and site directories. [est 6]
_STDLIB: set[pathlib.Path]
_SITE: set[pathlib.Path]
# kept: :71-92. "project" | "package" | "stdlib" | "builtin". [est 22]
def _module_kind(module: types.ModuleType | None) -> str: ...
# kept: :95-97. [est 3]
@functools.cache
def _distributions() -> dict[str, list[str]]: ...

# new: (s4 §6, UC056, LJ023) an on-disk record beside the blob cache:
# `$XDG_CACHE_HOME/fieldgraph/records/<kind>.json`, a dict str → JSON value, loaded once per
# process, written whole (tmp file + rename) after a `put`; a corrupt file reads as empty.
# Kinds: "lock" (parsed uv.lock), "git" (git state), "paths" (file hashes), "ops" (op keys).
# 0 requests. [est 30]
class _Records:
    # new: [est 6]
    def __init__(self, kind: str) -> None: ...
    # new: the value stored under `key`, or None. [est 4]
    def get(self, key: str) -> Any | None: ...
    # new: stores and writes the file. [est 12]
    def put(self, key: str, value: Any) -> None: ...

# kept: :100-112, changed: the per-process `lru_cache` becomes the "lock" record keyed by
# "<path>|<size>|<mtime_ns>". {} for a missing or bad lock. [est 10]
def _lock_versions(lock: str | None) -> dict[str, str]: ...
# kept: :115-134 (today's form; interfaces §2.7's `env_packages(env)` lacks the op name its
# errors need, the imported names and the client's versions). The versions an op's key
# names for the packages it imports, from its worker's env (rule 2): env None → the
# client's; "docker://…@sha256:<d>" → "image:<d>" each; a dir → its uv.lock. Errors:
# ValueError "op <op>: its worker's env <env> has no uv.lock"; ValueError "op <op> imports
# <n>, which env <env> of its worker does not have". [est 20]
def env_packages(op: str, names: list[str], env: str | None, client: dict[str, str]) -> dict[str, str]: ...
# interfaces §2.7; kept: :137-143. Each package of a lock with its version (git: +commit). [est 7]
def lock_versions(lock_path: str) -> dict[str, str]: ...
# kept: :146-149. [est 4]
def _locked_commit(package: dict[str, Any]) -> str | None: ...
# kept: :152-158 (PEP 610 direct_url.json). [est 7]
def _installed_commit(name: str) -> str | None: ...
# kept: :161-163. "<version>+git.<commit>". [est 2]
def _with_commit(version: str, commit: str | None) -> str: ...
# kept: :166-174. The client project's uv.lock, here or above (a uv workspace). [est 8]
def find_lock() -> str | None: ...
# kept: :177-187. (normalized name, version: locked, else installed, else "unknown"). [est 11]
def package_version(top_module: str, lock: str | None) -> tuple[str, str]: ...

# kept: :190-205. Drops docstrings; positions are not compared. [est 15]
class _Normalize(ast.NodeTransformer):
    def _strip(self, node: Any) -> Any: ...
# kept: :208-234. Normalized syntax of an object, parsed once per object. [est 22]
def _source_tree(obj: Any) -> ast.AST | None: ...
@functools.lru_cache(maxsize=8192)
def _parsed(obj: Any) -> ast.AST | None: ...
def _parse_source(obj: Any) -> ast.AST | None: ...
# kept: :237-245. [est 9]
def _dotted(node: ast.AST) -> list[str] | None: ...
# kept: :248. [est 1]
_DYNAMIC: set[str]  # {"eval", "exec", "__import__"}

# new: (open-fixes 4f-B) before hashing, string constants and default values equal to the
# op module's `__file__`, its directory or the project root (`bundle.project_root()`) become
# "<file>", "<dir>", "<root>", and the module's `__name__` "<module>"; nothing else is
# rewritten. Applied to the code tree (`visit_Constant`) and to constant values
# (`value`). [est 22]
class _Placeholders(ast.NodeTransformer):
    # new: the four strings of `module`. [est 8]
    def __init__(self, module: types.ModuleType | None) -> None: ...
    # new: [est 5]
    def visit_Constant(self, node: ast.Constant) -> ast.Constant: ...
    # new: a str constant's placeholder, else the value unchanged. [est 5]
    def value(self, v: Any) -> Any: ...

# kept: :259-508 minus the legacy labels (`Label` pairs become one str), `self.legacy`,
# `self.quiet`. Follows every global name the function or class uses (design §4). [est 215]
class _Walker:
    # kept: :260-274. name, lock, pieces, own, names, packages, reaches, seen, warned, random. [est 11]
    def __init__(self, name: str) -> None: ...
    # kept: :276-281. UserWarning "op <n>: <what>; code reached only this way is invisible to
    # its key" (once per what; the dynamic-code warning of F5a.15). [est 6]
    def warn(self, what: str) -> None: ...
    # kept: :283-288. [est 5]
    def package(self, module_name: str) -> str: ...
    # kept: :290-295 (one label). [est 4]
    def piece(self, p: str) -> None: ...
    # kept: :297-302. An `fg.ops.reaches` entry "<qual>=<hash16>". [est 4]
    @staticmethod
    def named(qual: str, pieces: list[str]) -> str: ...
    # kept: :304-308. [est 5]
    def package_name(self, obj: Any) -> None: ...
    # kept: :310-361. Modules, partials, `functools.cache` wrappers, project code, package and
    # stdlib names, builtins; else a constant. [est 48]
    def follow(self, obj: Any, label: str) -> None: ...
    # kept: :363-375. UserWarning "op <n>: <label> is a <type>, which cannot be hashed by
    # value; the op key covers its type only"; values pass through `_Placeholders.value`. [est 11]
    def constant(self, v: Any, label: str) -> None: ...
    # kept: :377-385. [est 9]
    def code(self, obj: Any) -> None: ...
    # kept: :387-439. The code tree with locals numbered, project imports unnamed and
    # placeholders (4f-B); warnings for eval/exec/__import__, getattr with a computed name,
    # importlib.import_module; bases, defaults, kwdefaults, `__wrapped__`. [est 50]
    def walk_code(self, obj: Any, qual: str) -> None: ...
    # kept: :441-453. [est 12]
    def imported(self, module: str, names: list[str] | None = None) -> None: ...
    # kept: :455-468. [est 13]
    def follow_value(self, v: Any, label: str, owner: Any = None, name: str = "") -> None: ...
    # kept: :470-508. [est 37]
    def globals_of(self, obj: Any, chains: list[list[str]]) -> None: ...

# kept: :511-526. The literal or `global` assignment a module/class name is keyed by. [est 15]
def _assigned(owner: Any, name: str) -> str | None: ...
# kept: :529-536. [est 8]
def _file_stamp(owner: types.ModuleType | type) -> tuple[int, int] | None: ...
# kept: :539-543. [est 3]
@functools.lru_cache(maxsize=4096)
def _owner_source(owner: types.ModuleType | type, stamp: tuple[int, int] | None) -> str: ...
# kept: :546-583. [est 36]
@functools.lru_cache(maxsize=256)
def _assignments(src: str, is_class: bool) -> tuple[dict[str, str], frozenset[str]]: ...
# kept: :586-588. [est 3]
def _code_digest(code: types.CodeType) -> str: ...
# kept: :591-596. [est 6]
def _code_names(code: types.CodeType) -> list[str]: ...
# kept: :599-618. Locals renamed by order of first use. [est 20]
def _local_names_numbered(tree: ast.AST, obj: Any) -> ast.AST: ...
# kept: :621-639. Project module names in `from … import` blanked. [est 18]
def _project_imports_unnamed(tree: ast.AST) -> ast.AST: ...
# kept: :642-646. [est 5]
def _imported(module: str) -> types.ModuleType | None: ...
# kept: :649-653. [est 5]
def _local_names(obj: Any) -> set[str]: ...
# kept: :656-663. [est 7]
_CODE: tuple[type, ...]
# `_keyed_by_mode` (:666-677) is deleted: it only decided the legacy hash.

# kept: :680-736 minus `legacy` (today's form; interfaces §2.7's `value_hash(value)` lacks
# the walker, which a callable value needs, and the env). Hash of an argument or constant by value: scalars by repr, Paths by
# content (`path_hash`), tensors by `tensors.canonical_bytes`, sequences, sets, maps,
# secrets by name, refs by `__fg_identity__`, dataclasses by fields, code by `reached`, other
# callables by class code + cloudpickle state, else cloudpickle. Errors: TypeError "a <type>
# value cannot be hashed by value (<e>)". [est 48]
def value_hash(v: Any, walker: "_Walker | None" = None, *, env: str | None = None) -> str: ...
# interfaces §2.7; kept: :739-755, changed (LJ023, spec 9.4): the "paths" record keyed by
# (absolute path, size, mtime_ns) replaces the per-process dict, so an unchanged file is never
# read again; a file's hash is the BLAKE3 of its bytes (the hash `put_blobs` sends, spec
# 5.59); a directory hashes its files' hashes. [est 15]
def path_hash(path: pathlib.Path) -> str: ...
# kept: :758-769 minus `legacy_code_hash`. [est 10]
def reached(fn: Callable[..., Any], name: str) -> Reached: ...
# interfaces §2.7 (signature copied exactly). new body: `reached(op._fn, op.name)`, then
# `env_packages` for the op's env (written into the `Reached`), then the key over code hash,
# packages and `op._shape_bits(op._init_hash())`; returns `OpKey(key, reached)` (D13). The "ops" record keyed by op name, env, the stamp of
# every project source file (`bundle.sources` paths, size, mtime_ns: the bundle walk already
# stats them) and the lock stamp holds the result, so an unchanged project does no walk
# (s4 §6; §9.5 "p.run → submit bytes" 60 µs on a rerun). An op with init Values is not
# recorded (its key reads them). 0 requests. [est 35]
def op_key(op: Op, env: str | None) -> OpKey: ...
# interfaces §2.7, typed as today; kept :772-787, changed (UC056): the "git"
# record keyed by root and the stamps of `.git/HEAD`, `.git/index` and the project source
# files holds `(commit, dirty hash)`, so a rerun runs no `git` subprocess; dirty hash also
# covers untracked files the bundle includes (open-fixes 4g "untracked-only git change"):
# blake3 of `git diff HEAD` plus each untracked bundled file's `path_hash`. (None, None)
# outside git. [est 25]
def git_state(root: str | pathlib.Path | None = None) -> tuple[str | None, str | None]: ...
```

Sum: 723 − 6 (`OpKey` holds `Reached`, D13) = 717 lines vs budget 680 (+5%).

### `next/python/fieldgraph/tables/__init__.py`
Not in §1.3 (outside the budget). Kept: `py/tables/__init__.py:1`, one docstring line: "Python
values <-> Arrow columns of tables." [1 line]

### `next/python/fieldgraph/tables/codec.py`
Budget 550 (interfaces §1.3), from `py/tables/codec.py` (804). Python values ↔ Arrow;
`unfit` range checks (C8). Rules kept with their tests (interfaces §9.7 notes-digest row:
common types native, a union of members that only pickle together declares no type, pickle
for the rest).

```python
# kept: py/tables/codec.py:1-48 (docstring, imports). [est 25]
from __future__ import annotations
import dataclasses, datetime, decimal, enum, importlib, os, pathlib, shutil, sys, tarfile
import tempfile, types, typing, uuid
from collections.abc import Callable, Mapping
from typing import Any
import cloudpickle
import pyarrow as pa

# kept: :51-58. Field metadata keys. [est 8]
CLASS: bytes; BLOB: bytes; PICKLE: bytes; MAP: bytes; ENUM: bytes; UUID: bytes; DECIMAL: bytes; SEQ: bytes
# No new kinds: `complex`, `range` and an aware `time` still pickle (spec §12 "codec common
# types, pickle fallback"; docs/features/tables.md; test
# `test_unknown_objects_and_mixed_columns_still_pickle`, tests/test_tables.py:657-663).
# kept: :60, :104. [est 2]
_INT64: tuple[int, int]
_EXACT_FLOAT: int

# kept: :63-80. A value kind: tag, fields, cls, elem, key. [est 15]
class _Kind:
    def __init__(self, tag: str, fields: dict[str, "_Kind"] | None = None, cls: str | None = None,
                 elem: "_Kind | None" = None, key: "_Kind | None" = None) -> None: ...
# kept: :82-101. [est 6]
_NULL: _Kind; _PICKLE: _Kind; _STR: _Kind
_SEQUENCES: tuple[str, ...]
_KEYS: tuple[str, ...]  # kinds a map key can have

# kept: :107-108. [est 2]
class _Unfit(ValueError): ...
# kept: :111-123 (C8, §9.7). Index → message for each int one column cannot hold exactly:
# outside int64, or beyond 2**53 next to floats. [est 13]
def unfit(values: list[Any]) -> dict[int, str]: ...
# kept: :126-127. "<v> does not fit an int64 column; store it as a str". [est 2]
def _beyond_int64(v: int) -> str: ...
# kept: :130-134. "<v> is an int beyond 2**53 in a column that also holds floats, so float64
# would not hold it exactly; give the column one type". [est 5]
def _beyond_float(v: int) -> str: ...
# kept: :137-138. "module:qualname". [est 2]
def class_name(t: type) -> str: ...
# kept: :141-195. Raises `_Unfit` for an int outside int64 (C8, :150). [est 55]
def _kind(v: Any) -> _Kind: ...
# kept: :198-205. [est 9]
def _map_kind(v: Mapping, key: _Kind, elem: _Kind) -> _Kind: ...
# kept: :208. [est 1]
_ARRAYS: tuple[str, ...]
# kept: :211-215. [est 5]
def _primitive(k: _Kind) -> _Kind: ...
# kept: :218-231. [est 14]
_SIMPLE: dict[type, str]
_hints: dict[type, dict[str, _Kind]]
# kept: :234-283. Kind from an annotation; a union whose members only pickle together gives
# no hint (35c1b82). [est 50]
def _hint(tp: Any, depth: int = 0) -> _Kind: ...
# kept: :286-292. [est 7]
def _hinted(v: Any, hint: _Kind) -> _Kind: ...
# kept: :295-302. [est 8]
def _class_hints(cls: type, depth: int = 0) -> dict[str, _Kind]: ...
# kept: :305-311. Hex IPC schema of a class's annotations (columns before first rows, 4c.6). [est 7]
def declared_schema(cls: Any) -> str | None: ...
# kept: :314-320. [est 7]
def record_hints(type_name: str) -> dict[str, _Kind]: ...
# kept: :323-354. Merge of two kinds; values that do not merge pickle. [est 32]
def _merge(a: _Kind, b: _Kind) -> _Kind: ...
# kept: :357-412. The Arrow field (type and metadata) of a kind. [est 56]
def _field(name: str, k: _Kind) -> pa.Field: ...
# kept: :415-453. A `Path` value becomes `blobs[p]`, its hash from the
# batch's one `put_blobs` call (spec 5.59). Raises `_Unfit` for an int beyond 2**53 into a
# float column (:427). [est 39]
def _to_arrow_value(v: Any, k: _Kind, blobs: Mapping[pathlib.Path, str]) -> Any: ...
# kept: :456-462. [est 7]
def _ordered(v: set | frozenset) -> list: ...
# kept: :465-473 (today's form, which interfaces §2.7's `encode(values, hint)` lacks: errors
# name the column, C8, and Paths need their blobs). One column; gathers its `Path` values,
# calls `put_blobs` once (`_gather`), then encodes; `_Unfit` re-raised as "column <name>:
# <message>" (C8). Caller: `streaming.Actor._call` (one row of `args`). [est 10]
def encode(name: str, values: list[Any],
           put_blobs: Callable[[list[pathlib.Path], list[str | None]], list[str]],
           hint: _Kind = _NULL) -> tuple[pa.Field, pa.Array]: ...
# new (spec 5.59, dedup H16, H17): the file values of `columns` (nested values walked as
# `_to_arrow_value` walks them), a directory packed by `_put_path` into `tmp`; then one
# `put_blobs(paths, hashes)` with `hashes[i] = keys.path_hash(p)` for a file and None for a
# packed directory; returns {original path: hash}. No call when there are no files. [est 14]
def _gather(columns: list[list[Any]], tmp: pathlib.Path,
            put_blobs: Callable[[list[pathlib.Path], list[str | None]], list[str]]) -> dict[pathlib.Path, str]: ...
# kept: :476-488. [est 13]
def _encode_general(name: str, values: list[Any], blobs: Mapping[pathlib.Path, str], hint: _Kind) -> tuple[pa.Field, pa.Array]: ...
# kept: :491. [est 1]
_EXACT: dict[type, str]
# kept: :494-508. [est 15]
def _uniform_tag(values: list[Any], hint: _Kind) -> str | None: ...
# kept: :511-532. Fast path for one exact scalar type. [est 22]
def _encode_uniform(name: str, values: list[Any], hint: _Kind) -> tuple[pa.Field, pa.Array] | None: ...
# kept: :535-551. [est 17]
def _uniform_dicts(values: list[Any], hint: _Kind) -> _Kind | None: ...
# kept: :554-583. [est 30]
def _uniform_struct(values: list[Any], hint: _Kind) -> _Kind | None: ...
# kept: :586-614. A batch over the union of the records' keys; `first`: ready-made leading
# columns; `hints`: kinds from annotations. One `_gather` over all columns first (one
# `put_blobs` per batch, spec 5.59), inside a `tempfile.TemporaryDirectory` that lives until
# the batch is built. `_merge` is kept as today (`py/tables/codec.py:323-356`): two unannotated
# dicts with str keys and different key sets merge into one struct over the union of the keys,
# a key one value lacks NULL there (`docs/features/tables.md` "Python values", "Types across
# commits"). Spec 9.4 "`extra` holds only given keys" is the annotated-map path only: a field
# hinted `dict[K, V]` (`_hint`, :279-283; `_hinted`, :286-292) encodes each value as the
# `list<struct<key, value>>` entries of its own items (`_to_arrow_value`, :447-451, kept), and
# decodes to a dict of exactly those keys. The reported field is annotated
# (`extra: dict[str, str]`, `examples/speech/library/types.py:63`), and the spurious
# `{type: dict}` entry is a key the value had: the `type` column of the `.of(dict)` table the
# op's input row came from (`~/fieldgraph-handoff/acceptance/C.md:109`; `as_record` names dict
# yields "dict", :622-623; `hf_recording` keeps every input key not starting with `_`,
# `examples/speech/library/sources.py:87-88`; `type` is a documented yield-table column,
# `docs/design.md:381-383`), not a codec fault. No codec change; the example skips `type`
# (spec §10 item 7). Test `test_extra_map_holds_only_given_keys`: two values of an annotated
# `dict[str, str]` field with different keys each read back with only their own keys, and an
# `.of(dict)` row passed through `hf_recording` gives an `extra` without `type`. [est 30]
def encode_records(records: list[Mapping[str, Any]],
                   put_blobs: Callable[[list[pathlib.Path], list[str | None]], list[str]],
                   first: dict[str, pa.Array] | None = None,
                   hints: Mapping[str, _Kind] | None = None) -> pa.RecordBatch: ...
# kept: :617-624. (type name, fields) of a yielded value. [est 8]
def as_record(v: Any) -> tuple[str, dict[str, Any]]: ...
# kept: :627. [est 1]
DIRECTORY: str  # ".fieldgraph-directory"
# kept: :630-651, changed: packs a directory into `tmp/<n>.tar` (led by DIRECTORY, fixed
# owners and times) and returns the tar's path; a file is returned as it is. `_gather` sends
# what it returns. [est 20]
def _put_path(p: pathlib.Path, tmp: pathlib.Path) -> pathlib.Path: ...
# kept: :654-672. A blob path; a directory blob unpacked beside it once. [est 19]
def _local_path(p: pathlib.Path) -> pathlib.Path: ...
# kept: :675-685. [est 11]
def _load_class(name: str) -> Any: ...
# kept: :688-708. [est 21]
def _needs_rebuild(f: pa.Field) -> bool: ...
# kept: :711-724 (today's form; interfaces §2.7's `decode(array)` lacks the field whose
# metadata rebuilds types and the `blob_path` that turns hashes into Paths). Python values of
# one column. [est 15]
def decode(arr: pa.Array, f: pa.Field, blob_path: Callable[[str], str]) -> list[Any]: ...
# kept: :727-782. [est 56]
def _rebuilder(f: pa.Field, blob_path: Callable[[str], str]) -> Callable[[Any], Any]: ...
# kept: :785-789. [est 5]
def _optional(f: pa.Field, blob_path: Callable[[str], str]) -> Callable[[Any], Any]: ...
# kept: :792-804 (today's form, for the reason given at `decode`). Every column; a tensor
# column with GPU handles beside it gets the originals this process can open. [est 13]
def decode_batch(batch: pa.RecordBatch, blob_path: Callable[[str], str]) -> dict[str, list[Any]]: ...
```

Sum: 705 − 21 (the three native kinds deleted) − 2 (`_put_path`) + 1 (`encode`) + 14
(`_gather`) + 1 (`encode_records`) = 698 lines vs budget 550 (+27%).

FLAG (over the 20% tolerance, kept with reason): the plan's 550 (interfaces §1.3, "rewritten at
550 lines from 804") names no item to cut; every rule of the file is kept (spec 9.3, 9.4) and
the batched upload gather (spec 5.59) adds 14. The one removable block
is the uniform fast path (`_uniform_tag`, `_encode_uniform`, `_uniform_dicts`,
`_uniform_struct`: 84 lines), a speed path; removing it is a measured decision, so it stays
until a measurement says otherwise.

### `next/python/fieldgraph/tables/tensors.py`
Budget 300 (interfaces §1.3), from `py/tables/tensors.py` (532). Tensors, devices, CUDA
handles. No plan rule changes this file; every item is kept with today's signature.

```python
# kept: py/tables/tensors.py:1-39 (docstring, imports). [est 40]
import contextlib, mmap, os, pathlib, pickle, sys, threading
from typing import Any
import numpy as np
import pyarrow as pa
# kept: :41-53. Field metadata keys; PROCESS_WORKER set by `workers.worker.main`; per-thread
# pending handles and shared files; the CUDA handle column prefix "__fg_cuda_". [est 9]
TENSOR: bytes; ARRAY: bytes; NPSCALAR: bytes
PROCESS_WORKER: bool
_pending: threading.local
from fieldgraph._native import HANDLES  # "__fg_cuda_", fg_protocol::HANDLES (dedup D14: one copy)

# kept: :56-105. GPU tensors: host copies through pinned staging buffers, CUDA IPC export,
# open, discard (kept: `N/pool.rs:75` handle release). [est 45]
class Devices:
    def is_device(self, v: Any) -> bool: ...
    def stored_dtype(self, v: Any) -> str | None: ...
    def to_host(self, values: list[Any]) -> list[tuple[np.ndarray, str]]: ...
    def export(self, v: Any) -> bytes: ...
    def open(self, handle: bytes) -> Any: ...
    def discard(self, handle: bytes) -> None: ...
# kept: :108. [est 1]
DEVICES: Devices
# kept: :111-120. Within it, encoding a tensor column in a worker exports its GPU values. [est 10]
@contextlib.contextmanager
def exporting() -> Iterator[None]: ...
# kept: :123-128. [est 7]
def take_handles() -> list[bytes | None] | None: ...
# kept: :131-141. [est 12]
def open_handles(values: list[Any], handles: pa.Array) -> None: ...
# kept: :144-148 (the `Discard` handler's work). [est 6]
def discard_handles(handles: pa.Array) -> None: ...
# kept: :151-157. Shared-memory files the columns this thread encoded are built over (the
# `shared` argument of `Link.send`). [est 8]
def take_shared() -> list[tuple[int, int, str, int]]: ...
# kept: :160-161. FG_SHM_DIR or /dev/shm. [est 2]
def _shm_dir() -> pathlib.Path: ...
# kept: :164-180. [est 17]
def _numpy_share(a: np.ndarray) -> tuple[int, int, str, int] | None: ...
# kept: :182-198. [est 17]
def _torch_share(t: Any) -> tuple[int, int, str, int] | None: ...
# kept: :200-211. [est 12]
def _mapping_of(address: int, path: pathlib.Path) -> tuple[int, int, str, int] | None: ...
# kept: :213-227. [est 15]
_NUMPY_ARROW: dict[str, pa.DataType]
_STORED: dict[str, pa.DataType]
# kept: :230-238. [est 8]
def _torch() -> Any: ...
def _torch_dtype_name(t: Any) -> str | None: ...
# kept: :240-263. (kind, detail) of an array-like value. [est 24]
def describe(v: Any) -> tuple[str, str] | None: ...
# kept: :265-284. Element type of an `npt.NDArray[X]` annotation. [est 20]
def annotated_dtype(tp: Any) -> str | None: ...
# kept: :286-293. [est 6]
_types: dict[str, pa.DataType]
def _type_id(t: pa.DataType) -> str: ...
# kept: :295-311. [est 17]
def arrow_type(kind: str, detail: str) -> tuple[pa.DataType, dict[bytes, bytes]]: ...
# kept: :313-330. [est 18]
def _host(v: Any) -> tuple[np.ndarray, str]: ...
# kept: :332-343. [est 12]
def to_value(v: Any, kind: str) -> Any: ...
# kept: :345-355. [est 11]
def _contiguous_run(arrays: list[np.ndarray]) -> int | None: ...
# kept: :357-424. A tensor column over one buffer when rows are adjacent, else one copy. [est 68]
def encode_tensors(values: list[Any], detail: str) -> pa.Array: ...
# kept: :426-437. [est 12]
def encode_arrays(values: list[Any], kind: str, detail: str) -> pa.Array: ...
# kept: :439-457. [est 19]
def _rebuild_one(data: np.ndarray, shape: list[int], name: str) -> Any: ...
# kept: :459-486. Read-only views of the column buffer. [est 28]
def decode_tensors(arr: pa.Array) -> list[Any]: ...
# kept: :488-494. [est 7]
def rebuild(v: dict[str, Any]) -> Any: ...
# kept: :496-505. [est 10]
def decode_arrays(arr: pa.Array, kind: str) -> list[Any]: ...
# kept: :507-513. [est 6]
def npscalar(dtype: str, x: Any) -> Any: ...
def decode_npscalars(arr: pa.Array, dtype: str) -> list[Any]: ...
# kept: :516-532. Bytes a tensor argument is hashed by (dtype, shape, C-order elements). [est 16]
def canonical_bytes(v: Any) -> bytes | None: ...
```

Sum: 40 + 9 + 45 + 1 + 10 + 7 + 12 + 6 + 8 + 2 + 17 + 17 + 12 + 15 + 8 + 24 + 20 + 6 + 17 + 18 +
12 + 11 + 68 + 12 + 19 + 28 + 7 + 10 + 6 + 16 = 483 lines vs budget 300 (+61%).

FLAG (over the 20% tolerance, kept with reason): no plan text names a change or cut for this
file; the same-machine shm hand-off (`take_shared`, `_numpy_share`, `_torch_share`,
`_mapping_of`) and CUDA handles are features (`docs/features/transport.md`). The file is copied
as it is (532 with docstrings; `HANDLES` now imported from `_native`, D14); spec §9's 4,082
should count it at ≈ 480 (reported).

---
### `next/python/fieldgraph/workers/__init__.py`
Not in §1.3 (outside the budget). Kept: `py/workers/__init__.py:1`, one docstring line: "The
worker loop calling user functions, generators and classes." [1 line]

### `next/python/fieldgraph/workers/worker.py`
Budget 630 (interfaces §1.3), from `py/workers/process.py` (400) + `py/workers/inprocess.py`
(1,394) (§7.2: "one loop; `InProcessWorker` and `main` become `Worker` over two links"). The
worker loop: one loop for the process and for test mode; async functions and generators,
`close()` before exit (the node kills a process still running 30 s after, docs
`workers.md:157`).

One link class, `_native.WorkerLink` (part E `link.rs`; dedup D12: no Python `Link` protocol),
in two modes:
- Process mode: dialled by `main()`, which runs `Worker(link).run()`; `run`'s receive loop
  parses each header (`json.loads` of the header bytes `recv` returns as received, dedup H20)
  and calls the handler; per-row batches run one at a time on one batch thread
  (`py/workers/process.py:320-347`); batches the node sends ahead (window `Count(n)`, n ≥ 2 per
  process, spec 3.2 and the links table row `WorkerBatch`) wait in its queue.
- Test mode (spec 9.4, 3.36): the node's `JobPool` in its in-process form makes an in-process
  connection per slot (`TransportKind::Direct`), and part E's `workers::pool` wraps its
  worker half as `WorkerLink::from_conn` and runs `Worker(link).run()` on a daemon thread of
  the client: the same loop and the same messages as a cluster. A DDP call with ranks > 1 runs
  each rank as a `python -m fieldgraph.workers` child over a Unix socket with the rank env
  (thread ranks hang `all_reduce`); a `Cancel` reaches `Worker.cancel` and never exits the
  client.

Messages (interfaces §3.2), received and sent:

| Message | Direction | Handled / sent by | Requests |
|---|---|---|---|
| `Assign` (job, op, op_key, bundle, entry, init, batch, workdir) | node → worker | `Worker.assign(msg)` | 0-2 NW `Fetch` (bundle, call sites; both cached on disk by hash) |
| `Batch` mode `rows` / `expand` / `costs` (seq, job, op, node, mode, process, stream, feed; body: input columns) | node → worker | `Worker.batch(msg, body)` → `_rows` / `_expand` / `_costs` → one `Result` or `Error` | 1 NW reply |
| `Batch` mode `stream` / `source` | node → worker | `Worker.batch` → `_start_call`: starts the call's thread, replies `Result{seq, errors: []}` | 1 NW reply |
| `Read` (seq, call, max_rows; node → worker: next yields) | node → worker | `Worker.read(msg)` → the call's queue → `_serve_call` sends `Yield`, or `Return` at the end or for `max_rows` 0, or `Error` | 1 NW reply |
| `Read` (call, param, pass, from; worker → node: stream rows) | worker → node | `_Stream.__iter__` and `_ActorRun._calls` through `Link.read` | 1 NW per batch of rows |
| `Rows` (reply to the worker's `Read`; `end`) | node → worker | returned by `Link.read` as a reader, or None at the end | — |
| `Result` (seq, errors, worker, seconds, + gpu_seconds) | worker → node | `Worker._send_result` | — |
| `Yield` (seq, call, errors, positions; + gpu_seconds) | worker → node | `Worker._serve_call` | — |
| `Return` (seq, call, errors; body: value) | worker → node | `Worker._serve_call`, `Worker._closed` | — |
| `Fetch` (hash) | worker → node | `_BlobPaths.path` through `Link.fetch` | 1 NW per uncached blob chunk run |
| `Blob` (reply to `Fetch`; path or bytes) | node → worker | returned by `Link.fetch` as a local path | — |
| `Log` (job, op, stream, line) | worker → node | `Worker._send_logs` | — |
| `Error` (seq, kind "Worker", message) | worker → node | `Worker._send_error` | — |
| `Discard` (body: handle column) | node → worker | `Worker.discard(body)` | 0 |
| `Cancel` (job; optional `calls`, `lease`; signatures-base.md:426) | node → worker | process mode without `calls`: `PY/link.rs:92-94` exits the process with status 3 when the running batch is of that job (kept, part E); with `calls`, and always in test mode (spec 9.4): `Worker.cancel(msg)` (new) closes those calls | 0 |
| `Request` `put_blob`, `value`, `secret` | worker → node | `Worker._put_blob`, `_value`, `_secret` through `Link.request` (the node answers `value`/`secret` from the lease, K-R7) | 1 NW each |

```python
# kept: py/workers/inprocess.py:1-40 + process.py:5-24 (imports; `Value` from graph.refs,
# `fill` from graph.ops, `codec`, `tensors`, `bundle`). [est 30]
from __future__ import annotations
import asyncio, collections.abc, concurrent.futures, contextlib, contextvars, dataclasses
import importlib.abc, importlib.machinery, inspect, io, json, os, pathlib, pickle, queue
import random, socket, sys, tarfile, threading, time, traceback, typing
from collections.abc import Callable, Iterator
from typing import Any
import cloudpickle
import pyarrow as pa
from fieldgraph._native import SEED  # "__fg_seed", fg_protocol::SEED (dedup D14: one copy)

# kept: inprocess.py:43-47 minus `SEED` (from `_native` above). Source chunks: 256 yields or
# 50 ms after the first (F5i.6); end marker. [est 4]
YIELD_CHUNK: int  # 256
YIELD_WAIT: float  # 0.05
_END: object

# kept: inprocess.py:50-171. Output capture: per-thread line lists (`_Capture`), stdout/stderr
# tees for in-process calls (`_Tee`, `_install_tees`), fd-level capture in a worker process
# (`_FdCapture`, `capture_fds`), `_Logged` collecting a call's lines. [est 125]
class _Capture(threading.local): ...
class _Tee(io.TextIOBase):
    def __init__(self, stream_name: str, original: Any) -> None: ...
    def write(self, s: str) -> int: ...
    def flush_partial(self) -> None: ...
    def flush(self) -> None: ...
    def fileno(self) -> int: ...
    def __getattr__(self, name: str) -> Any: ...
def _install_tees() -> list[_Tee]: ...
class _FdCapture:
    def __init__(self) -> None: ...
    def _read(self, fd: int, r: int, out: int, name: str) -> None: ...
    def push(self, lines: list[tuple[str, str]]) -> None: ...
    def pop(self, lines: list[tuple[str, str]]) -> None: ...
def capture_fds() -> None: ...
class _Logged:
    def __enter__(self) -> list[tuple[str, str]]: ...
    def __exit__(self, *exc: object) -> None: ...

# kept: inprocess.py:216-257. Blob hash → local path (fetched once, `Link.fetch`), local path
# → hash by (size, mtime) (`Link.request("put_blob")` once). [est 42]
class _BlobPaths:
    def __init__(self) -> None: ...
    def path(self, h: str, fetch: Callable[[str], str]) -> str: ...
    def hash(self, p: str, put: Callable[[str], str]) -> str: ...
def _stat(p: str) -> tuple[int, int] | None: ...

# kept: inprocess.py:260-261. Unresolved secret: fails every row of the call (docs
# secrets.md:8-9). [est 2]
class SecretNotSet(LookupError): ...
# kept: inprocess.py:264-270. A row's failure (error_type, message, traceback, oom). [est 8]
class _Failure(Exception):
    def __init__(self, error_type: str, message: str, tb: str, oom: bool) -> None: ...
    def row(self, i: int) -> tuple[int, int, str, str, str, bool]: ...
# kept: inprocess.py:342-348. OOM by type name (OutOfMemoryError, MemoryError) or text ("out
# of memory", "failed to allocate memory"; batching.md:20). [est 7]
_OOM_TEXT: tuple[str, ...]
def _failure(e: BaseException) -> _Failure: ...

# new: (open-fixes 4i.4 rule 1) each call (per-row batch, streaming call, source, actor) gets
# its own `random.Random` and, when NumPy is loaded, `numpy.random.Generator` seeded from its
# call seed; `_install` rebinds once the public functions of `random` and `numpy.random`
# (legacy API) to proxies that use the current context's generators (module globals when
# none), so two concurrent calls never share a stream. Torch keeps the seed-at-start rule
# (`torch.manual_seed`, kept inprocess.py:288-294) and the NumPy/torch import hook
# (`_SeedOnImport`, kept :297-319). Replaces `_DRAWS` (:322, deleted). The proxies are made in
# one loop over the names of each module (no per-function code). [est 45]
class _CallRng:
    def __init__(self, seed: int) -> None: ...
    @staticmethod
    def _install() -> None: ...
_rng: contextvars.ContextVar["_CallRng | None"]
@contextlib.contextmanager
def seeded(seed: int | None) -> Iterator[None]: ...
class _SeedOnImport(importlib.abc.MetaPathFinder):
    def find_spec(self, name: str, path: Any, target: Any = None) -> Any: ...
# kept: inprocess.py:325-332. The batch without `SEED`, and each row's seed (None when the op
# draws nothing, `Reached.draws`). [est 9]
def _seeds(batch: pa.RecordBatch, draws: bool) -> tuple[pa.RecordBatch, list[int | None]]: ...

# new: (open-fixes C-SYS-013, F5f.3) GPU seconds of one call on a `gpu=` worker:
# `torch.cuda.Event` elapsed time when torch is loaded and CUDA initialised, else wall time ×
# mean NVML `nvmlDeviceGetUtilizationRates` at start and end, else wall time; 0.0 on a worker
# without `gpu=` (from `FG_WORKER_RESOURCES`). [est 30]
class _GpuClock:
    def __init__(self, gpu: bool) -> None: ...
    def start(self) -> None: ...
    def stop(self) -> float: ...

# kept: process.py:67-69. `$XDG_CACHE_HOME/fieldgraph/bundles`. [est 3]
def _cache_dir() -> pathlib.Path: ...
# kept: process.py:72-129. With FG_HOST_POLICY: names from the node's env only; refuses
# DENIED modules with UnpicklingError "this host's policy runs code from its own env only:
# <module>.<name> is refused (define the op in a package installed on the host, not in the
# client script)". [est 16]
class _NodeEnvUnpickler(pickle.Unpickler):
    DENIED: tuple[str, ...]
    BUILTINS: set[str]
    def find_class(self, module: str, name: str) -> Any: ...
# kept: process.py:132-185. Import paths and call sites of the jobs this worker serves;
# `use(job)` sets the thread's sites (RuntimeError "cannot load the code of job <j>: <why>"
# for a refused job); `load(assign)` unpacks the bundle once into `_cache_dir()/<hash>`
# (`.fg-unpacked` marker) or uses the client's paths (workdir local), then `bundle.load_sites`
# of the entry blob. Test mode loads its sites from that blob too (docs workers.md:269-271). [est 45]
class _Code:
    def __init__(self, link: "_native.WorkerLink", blobs: _BlobPaths) -> None: ...
    def use(self, job: str) -> None: ...
    def sites(self) -> dict[str, Any]: ...
    def load(self, assign: dict[str, Any]) -> None: ...
# kept: process.py:188-195. Stream parameters of call `call` through `Link.read`. [est 6]
class _LinkFeed:
    def __init__(self, link: "_native.WorkerLink", call: int) -> None: ...
    def read(self, param: str, pass_: int, offset: int) -> pa.RecordBatchReader | None: ...

# interfaces §2.7 (signatures copied exactly where given). The loop; one per worker process
# (process mode) or per test-mode worker thread. [est 469]
class Worker:
    # interfaces §2.7. link: a `_native.WorkerLink` (process or in-process, part E; D12).
    # State: link, code (`_Code`), blobs, instances (class op instances by "<op>:<op_key>"),
    # calls (call seq → queue), lock, pool (timeouts, 8 threads), name
    # "<worker>@<host>:<pid>", gpu clock. [est 14]
    def __init__(self, link: "_native.WorkerLink") -> None: ...
    # interfaces §2.7. Assign: `code.load(msg)`, then a class op that is not an actor is built
    # once per process (`_callable`). Errors: printed "fieldgraph worker: cannot load job code:
    # <e>" to stderr; every batch of the job then fails with it (process.py:395-397). 0-2 NW
    # `Fetch`. [est 16]
    def assign(self, msg: dict) -> None: ...
    # interfaces §2.7. Batch modes Rows, Expand, Costs, Source, Stream; an unfit value is a row
    # error naming the op (C8). rows → `_rows`, expand → `_expand`, costs → `_costs`, then
    # `_send_result`; stream/source → `_start_call`. `link.running(job)` around a batch. Any
    # exception: `_send_error(seq)`. 1 NW reply. [est 22]
    def batch(self, msg: dict, body) -> None: ...
    # interfaces §2.7. Read: next yields of a call: puts (seq, max_rows) on the call's queue;
    # an unknown call with max_rows 0 is closed (`_closed`); else KeyError "no running call
    # <c>" (process.py:228-237). [est 14]
    def read(self, msg: dict) -> None: ...
    # interfaces §2.7. Discard: `tensors.discard_handles(column 0)` (CUDA handles no reader
    # opens). 0 requests. [est 3]
    def discard(self, body) -> None: ...
    # new: (spec 3.33 `Cancel` with `calls`, UC014; spec 9.4: every test-mode cancel lands
    # here) closes the named calls, or every call of `msg["job"]` when `calls` is absent; each
    # gets its `Return`. 0 requests. [est 10]
    def cancel(self, msg: dict) -> None: ...
    # kept: inprocess.py:375-386. Each instance's `close()`, errors printed, not raised; run at
    # link EOF (process) or by the pool (test mode). [est 13]
    def close(self) -> None: ...
    # new: (part E runs it in both modes) the receive loop: `recv()` → handler by `type` (table
    # above); `Batch` modes rows/expand/costs go to the one batch thread's queue, the rest run
    # on the receive thread; EOF → `close()` and return. Replaces process.py's dispatch
    # (:320-400). [est 25]
    def run(self) -> None: ...
    # kept: inprocess.py:368-373. KeyError "unknown node <n> in the code of job <j>". [est 6]
    def _node(self, job: str, node_id: str) -> Any: ...
    # kept: inprocess.py:388-398. A function, or the class instance built once from `init`. [est 11]
    def _callable(self, node: Any) -> Callable[..., Any]: ...
    # kept: inprocess.py:400-410. Secrets and init Values resolved. [est 11]
    def _resolve(self, values: dict[str, Any]) -> dict[str, Any]: ...
    # kept: inprocess.py:412-420 + process.py:45-46. The env var NAME, else `Link.request(
    # "secret")`; SecretNotSet "secret <n> is unresolved: set env var <n> on the worker or run
    # `fg secret set <n>`" (docs `secrets.md:8-9`, today's text) when the node answers None;
    # a node error "secret <name> not granted" (open-fixes 4g) fails the row with that
    # message. 0-1 NW. [est 9]
    def _secret(self, name: str) -> str: ...
    # kept: process.py:54-64. A `Value` argument's committed value: `Link.request("value",
    # {name, job})` (the node finds `LeaseSpec.values[name]`, spec 6.43) → IPC file path; LookupError "<ref> has not been computed (run the call
    # that produces it first)"; fields applied. 1 NW. [est 12]
    def _value(self, ref: Any) -> Any: ...
    # kept: inprocess.py:435-439. `_put_blobs` is the `put_blobs` callable the worker gives
    # `codec.encode_records`: one `link.request("put_blob")` per path through
    # `_BlobPaths.hash` (the node side, spec 7.23; the client-side batching of spec 5.59 does
    # not apply to a worker). [est 4]
    def _blob_path(self, h: str) -> str: ...
    def _put_blobs(self, paths: list[pathlib.Path], hashes: list[str | None]) -> list[str]: ...
    # kept: inprocess.py:441-456. TimeoutError "attempt exceeded timeout=<t>s" past the op's
    # `timeout=` (the attempt's thread is abandoned); user exceptions become `_Failure`. [est 18]
    def _timed(self, node: Any, fn: Callable[[], Any]) -> Any: ...
    # kept: inprocess.py:458-462, changed: runs under `seeded(seed)`; a coroutine runs with
    # `asyncio.run` (F5a.2). [est 6]
    def _call(self, fn: Callable[..., Any], kwargs: dict[str, Any], seed: int | None) -> Any: ...
    # kept: inprocess.py:485-552, changed: one `Result` body (column `value`, + CUDA handle
    # column), errors, logs, seconds, gpu seconds. `fg.Batch`: one call over lists, ValueError
    # "op <n>: batched op returned <k> values for <n> rows"; async with concurrency > 1:
    # `_async_rows`; else per row. An unfit value fails its row only (C8): message "<op>
    # returned <value>, which <is beyond int64 | is beyond 2^53 next to floats>" (the node
    # adds "<table>.<column>: " and ", for row <_id>" to make spec 9.3's text: the worker
    # knows neither table, column nor `_id`, since the `Batch` body has no `_id`). [est 62]
    def _rows(self, msg: dict, body: Any) -> tuple[pa.RecordBatch, list[tuple[int, int, str, str, str, bool]], list[tuple[str, str]], float, float]: ...
    # kept: inprocess.py:571-600, under `seeded` per row. [est 22]
    def _async_rows(self, node: Any, fn: Callable[..., Any], cols: dict[str, list[Any]],
                    consts: dict[str, Any], seeds: list[int | None]) -> tuple[list[Any], list[tuple[int, int, str, str, str, bool]]]: ...
    # kept: inprocess.py:554-569 (`Batch(cost=fn)`: fn(**row) per row) → body column `cost`
    # float64; the node sends mode `costs` through `WorkerPool::call_costs` (spec 3.31
    # `BatchMode::Costs`, kept). [est 14]
    def _costs(self, msg: dict, body: Any) -> pa.RecordBatch: ...
    # kept: inprocess.py:602-615. Sync and async generators. [est 13]
    def _yields(self, node: Any, gen: Any) -> Iterator[Any]: ...
    # kept: inprocess.py:617-631. `__fg_row`, `__fg_index`, `__fg_idval` (the op's `key=`
    # field), `type`, fields. [est 15]
    def _records(self, node: Any, items: list[Any], row: int) -> list[dict[str, Any]]: ...
    # kept: inprocess.py:633-645. [est 14]
    def _yield_batch(self, records: list[dict[str, Any]]) -> pa.RecordBatch: ...
    # kept: inprocess.py:651-680. 1→N per parent row; returns (rows, errors, logs, seconds,
    # gpu seconds). [est 30]
    def _expand(self, msg: dict, body: Any) -> tuple[pa.RecordBatch, list[tuple[int, int, str, str, str, bool]], list[tuple[str, str]], float, float]: ...
    # kept: inprocess.py:682-729 + process.py:370-388. stream: rank env into `os.environ` when
    # ranks > 1 (a worker process per rank in both modes, open-fixes 4g "test-mode DDP"),
    # parts row/values/resume of the body (`_part`), `_StreamRun` or `_ActorRun` (shape
    # "actor"); source: `_SourceRun`; starts `_serve_call` on its own thread; replies
    # `Result{seq, errors: []}`. [est 30]
    def _start_call(self, msg: dict, body: Any) -> None: ...
    # kept: process.py:242-277. Per Read: max_rows 0 closes; `run.next_chunk()` → `Yield`
    # (with positions and gpu seconds), None → `Return` with `run.result()`, exception →
    # `Error`; requests queued behind the end are answered `Return`. [est 36]
    def _serve_call(self, call: int, job: str, op: str, run: "_Run", q: queue.Queue) -> None: ...
    # kept: process.py:239-240. [est 2]
    def _closed(self, call: int, seq: int) -> None: ...
    # kept: process.py:310-318, + gpu_seconds (spec 3.34, 7.26; `Message::Result.gpu_seconds`,
    # signatures-base.md:394-396). [est 9]
    def _send_result(self, seq: int, errors: list, body: pa.RecordBatch | None = None,
                     seconds: float | None = None, gpu_seconds: float = 0.0) -> None: ...
    # kept: process.py:341-345. `Error{seq, kind: "Worker", message: traceback}`. [est 5]
    def _send_error(self, seq: int) -> None: ...
    # kept: process.py:303-305. One `Log` per line. [est 4]
    def _send_logs(self, job: str, op: str, logs: list[tuple[str, str]]) -> None: ...
    # kept: inprocess.py:731-736. Every `iter()` of a per-row op's stream is a full pass. [est 6]
    def _row_streams(self, node: Any, feed: Any) -> dict[str, "_Stream"]: ...
    # kept: inprocess.py:738-750. `Value` arguments with field access applied. [est 13]
    def _values(self, node: Any, values: pa.RecordBatchReader | None) -> dict[str, Any]: ...

# new: what the three call kinds share: index, returned value, `result()` (the return value
# as a one-row `value` batch, or None), `_wrap` (keeps a generator's return). [est 15]
class _Run:
    def result(self) -> pa.RecordBatch | None: ...
    def _wrap(self, gen: Any) -> Iterator[Any]: ...
    def next_chunk(self) -> tuple[pa.RecordBatch, list, list[tuple[str, str]], str | None] | None: ...
    def close(self) -> None: ...
# kept: inprocess.py:753-867. A source call on its own thread; a chunk is 256 yields or 50 ms
# after its first; at most one yield ahead; `result`/`_wrap` from `_Run`. [est 88]
class _SourceRun(_Run):
    def __init__(self, worker: Worker, node: Any, seed: int) -> None: ...
    def _start(self) -> None: ...
    def _produce(self) -> None: ...
    def next_chunk(self) -> tuple[pa.RecordBatch, list, list[tuple[str, str]]] | None: ...
    def close(self) -> None: ...
# kept: inprocess.py:1024-1065. Read positions per stream parameter (pass, offset) and the
# row in progress. [est 40]
class _Positions:
    def __init__(self, starts: dict[str, tuple[int, int]]) -> None: ...
    def open_pass(self, param: str) -> tuple[int, int, bool]: ...
    def consumed(self, param: str, ps: int, off: int, row_id: str | None) -> None: ...
    def json(self) -> str: ...
# kept: inprocess.py:1068-1119. A stream parameter: each `iter()` a new pass, rows in table
# order through `Link.read`. [est 50]
class _Stream:
    def __init__(self, worker: Worker, node: Any, param: str, feed: Any, positions: _Positions) -> None: ...
    def __iter__(self) -> Iterator[Any]: ...
    def __repr__(self) -> str: ...
# kept: inprocess.py:1159-1253 minus `_RankEnviron`/`_ranked` (:1122-1157, :1370-1377:
# in-process thread ranks are gone, open-fixes 4g). One yield per chunk, with positions;
# `result`/`_wrap` from `_Run` (today :1192-1193, :1240-1244). [est 68]
class _StreamRun(_Run):
    def __init__(self, worker: Worker, node: Any, kwargs: dict[str, Any], positions: _Positions, seed: int) -> None: ...
    def _start(self) -> None: ...
    def next_chunk(self) -> tuple[pa.RecordBatch, list, list[tuple[str, str]], str] | None: ...
    def close(self) -> None: ...
# kept: inprocess.py:1255-1262. What an actor rank yields when a method raised. [est 8]
@dataclasses.dataclass
class Raised:
    error_type: str
    message: str
    traceback: str
    exception: bytes
# kept: inprocess.py:1265-1337. An actor rank: instance from `init` (+ last `resume=` value),
# one call row of the feed per chunk, one reply each. [est 65]
class _ActorRun(_Run):
    def __init__(self, worker: Worker, node: Any, feed: Any, state: Any, seed: int) -> None: ...
    def _calls(self) -> Iterator[tuple[str, dict[str, Any]]]: ...
    def next_chunk(self) -> tuple[pa.RecordBatch, list, list[tuple[str, str]], None] | None: ...

# kept: inprocess.py:870-1006, 1009-1021, 1340-1394 and process.py:198-210 (argument helpers;
# today's signatures with `CallNode` typed `Any`). [est 206]
def _take_values(node: Any, cols: dict[str, list[Any]]) -> dict[str, Any]: ...
def _row_kwargs(consts: dict[str, Any], cols: dict[str, list[Any]], i: int) -> dict[str, Any]: ...
def _rows_kwargs(node: Any, consts: dict[str, Any], cols: dict[str, list[Any]], streams: dict[str, Any], n: int) -> Iterator[dict[str, Any]]: ...
def _dataclass_param(node: Any, param: str) -> bool: ...
def _annotated(node: Any, kwargs: dict[str, Any], cols: dict[str, list[Any]]) -> dict[str, Any]: ...
def _invoke(fn: Callable[..., Any], node: Any, kwargs: dict[str, Any]) -> Any: ...
def _one_batch(reader: pa.RecordBatchReader) -> pa.RecordBatch: ...
def _own(obj: Any, name: str, default: Any) -> Any: ...
def _stream_params(node: Any) -> set[str]: ...
def _element_type(node: Any, param: str) -> Any: ...
def _as_annotated(node: Any, param: str, value: Any) -> Any: ...
def _record_value(batch: pa.RecordBatch, blob_path: Callable[[str], str], annotated: Any = None) -> Any: ...
def _yielded(row: dict[str, Any], annotated: Any = None) -> Any: ...
# kept :1009-1021. RANK, LOCAL_RANK, WORLD_SIZE, LOCAL_WORLD_SIZE, MASTER_ADDR, MASTER_PORT
# (20000 + call-id hash % 20000, F5h.4).
def _rank_env(rank: int, ranks: int, call_id: str, group: dict | None = None) -> dict[str, str]: ...
def _bound_call(fn: Callable[..., Any], args: dict[str, Any]) -> Any: ...
def _pickled(e: BaseException) -> bytes: ...
@contextlib.contextmanager
def _with_env(env: dict[str, str]) -> Iterator[None]: ...
def _batch_kwargs(consts: dict[str, Any], cols: dict[str, list[Any]], n: int) -> dict[str, Any]: ...
def _errors(errors: list[tuple[int, int, str, str, str, bool]]) -> list[dict[str, Any]]: ...
def _part(batch: Any, name: str) -> pa.RecordBatchReader | None: ...

# interfaces §2.7; kept: process.py:280-400. python -m fieldgraph.workers: sets
# `tensors.PROCESS_WORKER`, `capture_fds()`, dials `_native.WorkerLink(FG_NODE_ADDRESS if
# FG_WORKER_IDENTITY else FG_NODE_SOCKET, FG_PROJECT, FG_WORKER_NAME or "default",
# FG_WORKER_TOKEN, FG_HOST_ID or hostname, FG_WORKER_OPS, FG_WORKER_RESOURCES, identity)`
# (F5h.3), then `Worker(link).run()`. [est 15]
def main() -> None: ...
```

Sum: 30 + 4 + 125 + 42 + 2 + 8 + 7 + 45 + 9 + 30 + 3 + 16 + 45 + 6 + 469 + 15 + 88 + 40 +
50 + 68 + 8 + 65 + 206 + 15 = 1,396 lines vs budget 630 (+122%): the `Link` protocol (−14,
dedup D12) and the `SEED` copy (−1, D14) are gone.

FLAG (over the 20% tolerance, kept with reason). Double counting checked: the merge shares only process.py's dispatch,
`_NodeServices` (secret, value, put_blob, fetch) and `_Calls` (≈ 250 lines), which are already
counted once (`run` 25, `_secret` 9, `_value` 12, `_put_blob`/`_blob_path` 4, `_serve_call` 36,
`main` 15); this pass removed the remaining doubles (`result`/`_wrap` in each run class −14,
`main`'s dispatch moved to `run` −25 +25, RNG proxies by loop −18). Today's two files have
1,512 code lines (1,794 with blanks and comments; `grep -cv '^\s*$\|^\s*#'`), so 1,396 is
already −8% on code and −22% on lines. Over-budget items and why each stays: output capture
125 (`fg.logs`; tees for test-mode threads, fd capture for processes); argument helpers 206
(dataclass and `Annotated` params, stream params, `Value` args, DDP env: kept code); `Worker`
469 (per-row, `fg.Batch`, async concurrency, costs, timeouts, expand, stream start, Read/Yield
serving, Value and secret requests); `_SourceRun` 88 (256-yield/50 ms chunks, F5i.6);
`_StreamRun` 68 + `_Positions` 40 + `_Stream` 50 (stream passes and resume positions);
`_ActorRun` 65 (actors, `resume=`); `_CallRng` 45 (open-fixes 4i.4, new); `_GpuClock` 30
(C-SYS-013, new). No item maps to a feature that may go (README "API is fixed"). Needs a
budget of ≈ 1,400 (reported), not a design change.

### `next/python/fieldgraph/workers/bundle.py`
Budget 200 (interfaces §1.3), from `py/workers/bundle.py` (259). Code bundles: project_root,
sources, Bundles (:80), pack (:96), code_ref (:126), load_sites (:230) as interfaces §2.7
names them.

```python
# kept: py/workers/bundle.py:1-43. SKIP_DIRS, KEEP_NAMES {"pyproject.toml", "uv.lock"},
# MAX_ENTRIES 100_000, KEEP_SUFFIXES {".py", ".pyi"}, PYTHON "<major>.<minor>". [est 26]
import io, os, pathlib, pickle, socket, sys, tarfile, types
from typing import Any
import cloudpickle
SKIP_DIRS: set[str]
KEEP_NAMES: set[str]
MAX_ENTRIES: int
KEEP_SUFFIXES: set[str]
PYTHON: str

# kept: :46-57. The nearest directory with a pyproject.toml above the script (or cwd); a
# script inside the Python installation counts as none (docs workers.md:259-261). [est 11]
def project_root() -> pathlib.Path: ...
# kept: :60-77. Source and lockfiles in bundle order. ValueError "the code bundle of <root>
# would scan more than 100000 files: no pyproject.toml is above the script, …". [est 18]
def sources(root: pathlib.Path) -> list[pathlib.Path]: ...
# kept: :80-93, changed: no `defer_blob` (deleted with the blob deferral, s4 §6). Packs again
# only when a file's path, size or mtime changes; `hash` returns (blake3 of the tar, tar
# bytes) for `Project._submit` (UA091: upload only when the record lacks it). [est 14]
class Bundles:
    def __init__(self) -> None: ...
    def hash(self, root: pathlib.Path) -> tuple[str, bytes]: ...
# kept: :96-105. A reproducible tar (USTAR, mtime 0, mode 0644). [est 10]
def pack(root: pathlib.Path, files: list[pathlib.Path]) -> bytes: ...
# kept: :108-123. The client's own sys.path entries (not the interpreter's, not
# fieldgraph's), + root. [est 16]
def _import_paths(root: pathlib.Path) -> list[str]: ...
# kept: :126-137, changed: returns the `CodeRef` JSON {entry (blake3 of the pickle), root,
# paths, host (FG_HOST_ID or hostname), python} and the call-site pickle, which rides `submit`
# inline (§3.3 `submit`: "call-site pickle inline"). [est 14]
def code_ref(nodes: dict[str, Any], root: pathlib.Path) -> tuple[dict[str, Any], bytes]: ...
# kept: :140-150. A call site as a worker needs it. [est 9]
class _Site:
    def __init__(self, op: Any, shape: str, consts: dict[str, Any], args: list[tuple[str, Any]]) -> None: ...
# kept: :153-157. A `Value`'s call: key base and id. [est 4]
class _ValueNode:
    def __init__(self, key_base: str, id: str) -> None: ...
# kept: :160-175. Values ship as their key base; `by_value` marks functions by value. [est 14]
class _Pickler(cloudpickle.Pickler):
    by_value: bool
    def reducer_override(self, obj: Any) -> Any: ...
# kept: :178-189. [est 12]
class _Ref:
    def __init__(self, ref: Any) -> None: ...
# kept: :192-201. [est 9]
def yield_type(ref: Any) -> Any: ...
# kept: :204-209. [est 6]
def producer_of(ref: Any) -> Any: ...
# kept: :212-217. [est 6]
def _attr(ref: Any, name: str) -> Any: ...
# kept: :220-227. [est 8]
def _outside(module: Any, root: pathlib.Path) -> bool: ...
# kept: :230-239. RuntimeError "the job carries functions by value, pickled by Python <v>,
# and this worker runs Python <w>: run its workers on the client's Python version" (docs
# workers.md:231). [est 10]
def load_sites(f: Any, unpickler: type[pickle.Unpickler] = pickle.Unpickler) -> Any: ...
# kept: :242-259. Modules outside the project travel by value; header line "python <v|any>". [est 18]
def _pickle_sites(sites: dict[str, Any], root: pathlib.Path) -> bytes: ...
```

Sum: 26 + 11 + 18 + 14 + 10 + 16 + 14 + 9 + 4 + 14 + 12 + 9 + 6 + 6 + 8 + 10 + 18 = 205 lines vs
budget 200 (+3%).

### `next/python/fieldgraph/workers/__main__.py`
Budget 3 (interfaces §1.3), from `py/workers/__main__.py` (3); §7.1 calls it reused, but it
imports `fieldgraph.workers.process`, which §7.2 deletes, so its one import becomes
`fieldgraph.workers.worker` (it is also the test-mode DDP rank entry, spec 9.4).

```python
# changed from py/workers/__main__.py:1: `process` → `worker`. [est 3]
from fieldgraph.workers.worker import main

main()
```

Sum: 3 lines vs budget 3 (0%).

### `next/python/fieldgraph/streaming/__init__.py`
Budget 150 (interfaces §1.3), from `py/streaming/__init__.py` (177). `Actor` (:71), `Future`
(:140) as interfaces §2.7 names them.

```python
# kept: py/streaming/__init__.py:1-24. `_HANDLE_METHODS` ("stop", "__enter__", "__exit__"),
# `_IDLE` regex, `_UNITS` now in seconds {"s": 1, "m": 60, "h": 3600}. [est 18]
import inspect, re, uuid
from collections.abc import Callable
from typing import Any
import cloudpickle
import pyarrow as pa
_HANDLE_METHODS: tuple[str, ...]
_IDLE: re.Pattern[str]
_UNITS: dict[str, int]

# kept: :27-34, renamed from `idle_ms` (open-fixes F5b.25: `idle` parsed into `idle_s`).
# ValueError "idle=<v>: a duration like '90s', '10m' or '2h', or None". [est 8]
def idle_s(idle: Any) -> float | None: ...
# kept: :37-68 (stub :257-260 errors). `_check_name("actor", name)`; TypeError "p.actor
# takes an fg.op of a class"; ValueError "op <n>: an actor's op wraps a class, not a
# function"; "op <n>: an actor's op takes no <batch=|by=|stream=|concurrency > 1>"; "op <n>:
# <cls> defines <m>, which belongs to the actor handle; rename the method"; "op <n>: method
# <m> is a generator; an actor call returns one reply"; "table <name> exists and is not an
# actor's call log: name the actor differently" (Backend `table_kind(name)` not None and not
# "actor"). 1 CC. [est 32]
def check(project: "Project", name: str, op: Any) -> None: ...

# stub :325-336; kept: :71-137. [est 61]
class Actor:
    # kept: :74-81. `_handle` uuid4 hex (one driver per actor, F5b.25). [est 8]
    def __init__(self, project: "Project", name: str, op: "Op", idle: float | None) -> None: ...
    # stub :327. AttributeError "actor <n>: <cls> has no method <m>"; the call binds its
    # arguments (TypeError "actor <n>: <m>: <bind error>") and returns `_call`'s Future; it
    # blocks only while the link's window of 64 unanswered calls is full (F5b.25). [est 18]
    def __getattr__(self, method: str) -> Callable[..., "Future"]: ...
    # kept: :104-114, changed: `codec.encode("args", [arguments], project._put_blobs)` (one
    # row of column `args`, Arrow IPC bytes; a Path argument is uploaded by that one
    # `put_blobs`, whose reply comes after its rows committed, so no settle step, spec 3.33),
    # `keys.value_hash([method, arguments])` the call-log key; opens the link at the first
    # call (`_open`); `ActorLink.call(method, args, hash)` → `ActorReply` held by the returned
    # `Future`. 1 CD `actor_call` per call, pipelined in the window (+ the upload when an
    # argument is a new file). [est 12]
    def _call(self, method: str, arguments: dict[str, Any]) -> "Future": ...
    # new: (replaces `_request` :116-123) the log job: a `CallNode(op, "actor", …,
    # fixed_base=blake3("actor|<name>"))` writing table `name`, built with `graph.spec.spec`
    # (→ request, bundle, call sites); then `Project._actor_link(name, op_json, idle_s,
    # self._handle, bundle)`, which tells `_native` to send the bundle with `actor_open` when
    # the record lacks its hash; `_bundle` keeps the hash until the first answered call
    # writes the record (`Future.result`). 0 requests here (`upload_bundle` and `actor_open`
    # go at the first call, part E). [est 12]
    def _open(self) -> None: ...
    # stub :330. `ActorLink.stop()` after the calls sent (none open: nothing). 1 CD. [est 3]
    def stop(self) -> None: ...
    # stub :334. [est 2]
    def __enter__(self) -> "Actor": ...
    # stub :335. Calls `stop()`. [est 2]
    def __exit__(self, *exc: Any) -> None: ...
    # kept: :136. [est 2]
    def __repr__(self) -> str: ...

# stub :339-344; kept: :140-163. [est 24]
class Future:
    # kept: :143-147. `reply`: the `_native.ActorReply` of `ActorLink.call`. [est 5]
    def __init__(self, actor: Actor, reply: Any) -> None: ...
    # stub :341. `reply.result(timeout)` → (kind, reader); "raised" re-raises `_exception`;
    # else the value via `workers.worker._record_value` with `blob_path` (files as Paths);
    # the first answer of the actor (value or raised) writes `Actor._bundle` into the
    # project's `_uploaded` record, since `actor_open` then ran (spec 9.5's rule for
    # `submit`, applied to the actor job); TimeoutError after `timeout`, the call left running.
    # 0 requests (+ blobs). [est 16]
    def result(self, timeout: float | None = None) -> Any: ...
    # kept: :162. [est 2]
    def __repr__(self) -> str: ...

# kept: :166-177. The method's exception unpickled, else RuntimeError "<type>: <message>\n
# <traceback>". [est 12]
def _exception(batch: pa.RecordBatch) -> BaseException: ...
```

Sum: 18 + 8 + 32 + 61 + 24 + 12 = 155 lines vs budget 150 (+3%).

### `next/python/fieldgraph/cli.py`
Budget 14 (interfaces §1.3; §7.1 line 2732: reused, "the API is fixed"), from `py/cli.py`
(14). The `fg` script entry.

```python
# kept: py/cli.py:1-7. [est 6]
"""The package's `fg` script: the CLI of the `fg` binary, run by `fieldgraph._native`."""
import os
import signal
import sys
from fieldgraph import _native

# kept: py/cli.py:10-14. FG_PYTHON defaults to this interpreter (node workers run it); SIGINT
# default handler; exits with `_native.cli(sys.argv)`. [est 5]
def main() -> None: ...
```

Sum: 11 lines vs budget 14 (−21%).

FLAG: −21%, only blank lines: the file is copied whole (14 lines).

---


---

## Open items

None (2026-11-25). Every earlier item is settled in spec.md and the signature files:
`ControlPlane` with `Notice` and `head -> (InputHead, Body)` (3.32); `Msg.fragment`,
`Declared`, `gpu_seconds`, `Cancel{calls, lease}`, `Error::{BundleMissing,
Transient}` (`Withdrawn` deleted 2026-11-25, spec 6.31), `CallPlan.{hits, replaces}`, `CallRecord.rows_cached`, `Pipe::call`,
`TransportKind::Direct`, `LeaseSpec.{sets, partitions, routes, orphans}` (signatures-base);
`TableKind` with 9 kinds, `Catalog::url`, `CatalogTx::record_leases`, JSON `jobs.inputs`,
one disk owner per kind (5.3), the client upload path through `blob_rows` and a reply after
commit (5.59), `fetch_to` over the kept `fetch_chunks` (signatures-store, -base); spec §6/§7
types; one lease liveness rule (6.26, 6.45 points there); test-mode DDP ranks as child
processes, other workers on threads (9.4); `BatchMode::Costs` kept with `call_costs` (§7); P
from `FG_PARTITIONS`, sent in `LeaseSpec.partitions` (6.30); the seal key (6.47). Files more
than 20% off their first budget carry the reason in their part's "Per-file sums" table;
spec §13 accepts the totals.

## Per-file counts (sum of the `[est N]` of each section)

Each part's "Per-file sums" table below gives the per-file numbers. The totals:

| Part | Files | First budget | Estimate | Off |
|---|---|---|---|---|
| fg-coordinator (A) | 13 | 4,220 | 4,579 | +9% |
| fg-node top level (B) | 16 | 3,905 | 5,027 | +29% |
| fg-node execution core (C) | 11 | 3,545 | 3,940 | +11% |
| fg-node execution variants (D) | 8 | 2,690 | 2,669 | −1% |
| **fg-node (B + C + D)** | 35 | **10,140** | **11,636** | **+15%** |
| fg-ui (E) | 2 (+ `page.html` reused) | 450 | 449 | 0% |
| apps/fg (E) | 2 | 913 | 872 | −4% |
| apps/py `_native` (E) | 7 (with `arrow_ffi.rs`, reused) | 970 | 1,287 | +33% |
| **Rust total** | | **16,693** | **18,823** | **+13%** |
| Python package (F) | 14 rows + 4 one-line `__init__.py` | 4,082 | 5,452 | +34% |
| **All of this file** | | **20,775** | **24,275** | **+17%** |

review-15 (B1, B3, N1): B +5 (`pool.rs` +4, `peers.rs` +1); C +70 (`stage.rs` +16, `row.rs`
+30, `expand.rs` +24); `_native` +1 (`client.rs`).

Files more than 20% off, with their reasons in the parts' "Per-file sums" tables:
- **coordinator:** `host.rs` +61%, `server.rs` +33%, `nodes.rs` +58%, `leases.rs` −23%,
  `actors.rs` −21%, `secrets.rs` −41%.
- **node, top level:** `host.rs` +73%, `peers.rs` +60%, `processes.rs` +95%, `pool.rs` +93%,
  `docker.rs` −53%, `kube.rs` −31%, `bundle.rs` −27%, `wait.rs` −27% (the last four: the
  budget counted today's tests).
- **node, execution:** `runtime.rs` +42% (`Pace`, spec 7.5), `edge.rs` +21%, `reorder.rs` −40%, `util.rs` +54%,
  `cells.rs` −38%, `loops.rs` −26%.
- **`_native`:** `lib.rs` +42%, `actor.rs` +65%, `link.rs` +82%, `workers.rs` −60%.
- **Python:** `__init__.py` −25%, `project.py` +26%, `graph/refs.py` −24%, `graph/spec.py` +35%,
  `tables/codec.py` +27%, `tables/tensors.py` +61%, `workers/worker.py` +122%, `cli.py` −21%.

## Coverage checks (grep over this file, 2026-11-25)

- **`__init__.pyi`.** Every class, function and method name of the stub (61 `def`/`class`
  lines) has a `def` or `class` in part F:
  - classes: `Actor`, `Batch`, `Column`, `Future`, `Job`, `Op`, `Project`, `Result`, `Table`,
    `Value`;
  - functions: `project`, `op`, `graph`, `secret`;
  - methods: `table`, `view`, `worker`, `run`, `diagram`, `actor`, `job`, `gc`, `drop`, `sql`,
    `get`, `append`, `update`, `delete`, `of`, `result`, `wait`, `cancel`, `progress`, `logs`,
    `pin`, `stop`, `to_arrow`, `to_pandas`, `to_pylist`;
  - dunders: `__call__`, `__getattr__`, `__getitem__`, `__setitem__`, `__delitem__`, `__iter__`,
    `__enter__`, `__exit__`, `__init__`.

  The attributes `Project.name`, `Table.name`, `Job.id`, `Job.status` and the property
  `Table.result` are present. The exceptions `RecipeConflict`, `VersionGone` and
  `PermissionDenied` are created in `_native` (`apps/py/src/lib.rs`, part E) and re-exported by
  `__init__.py` (part F). Part F's `__init__.py` section maps each name to its defining file.
- **`fg` CLI.** Part E's `Command` enum has every subcommand of today's `apps/fg/src/lib.rs:26-245`,
  each with a handler: `server`, `node`, `worker start`, `worker stop`, `project rm`, `secret set`,
  `secret rm`, `sql`, `gc`, `graph`, `wait`, `ui`, `token create`, `token revoke`, `share`,
  `store set`, `store unset` and `update`. No flag was added (interfaces §6.5).
- **interfaces.md §2.5-§2.7.** All 141 struct, enum, trait, fn, def and class names there have
  a definition here. `Msg` is defined in `fg_protocol` and re-exported by
  `execution/edge.rs`, as decision 6 says. Every variant named there also appears:
  - `JobOutcome`, `LeaseEnd`, `EdgeKind`, `Trigger`, `UnitKind` and `Output` variants;
  - the variant types `RowOp`, `ExpandOp`, `StreamOp`, `ActorOp`, `ViewOp`, `OfOp` and
    `WritersOp`;
  - the kept worker request types `RowsRequest`, `RowsResponse`, `YieldChunk`, `StreamFeed`,
    `StreamCall` (with `SourceCall` folded in, dedup D2), `StreamChunk`, `RowError` and `LogLine`.

---

# Per-part lists: needs, decisions, per-file sums

#### Needs from other files (part A)

Every item is defined in signatures-base.md or signatures-store.md in the form named here
(checked by grep, 2026-11-25).

- `fg_store::commit::{Committer, CommitBatch, UpdatePart, Records, Maintenance, RewriteGroup, Widen, IndexDelta}` — store `commit.rs` — every cycle (`build`, then `Committer::commit`; no pipe) — given.
- `fg_store::tables::{Tables, Head, TableKind}` and `Tables::{head, open, declare, tag_put, tag_delete, tag_move, versions, copy_to}` — store `tables/mod.rs`, `open.rs` — heads, tags, `store=` — given. `Tables::kind(&self, table: &str) -> Option<TableKind>` (sync) for `ProjectHost::table_kind` — given (signatures-store.md:433).
- `fg_store::tables::write::{write_fragment, write_cells, resolve_deletes, write_edit, sync_literal, Edit, DeleteRows, TakenPart, FragmentDeletes}` — store `tables/write.rs` — inline PUTs, deletes at take, edits — given.
- `fg_store::tables::read::existing_rows` — store `tables/read.rs` — id check hits — given.
- `fg_store::tables::indexes::{IdFilter, index_ids, index_column, drop_index, IndexSpec}` — store — id check, `__fg_id_idx` deltas after cycles — given.
- `fg_store::disk::IdPages::{open, refill}` — store `disk.rs` — given. For the id check: `IdPages::segments(&self, table: &str) -> Vec<(String, Arc<IdFilter>)>` and `IdPages::page(&self, table: &str, segment: &str, id: &str) -> Result<Option<Bytes>>` (one CS read per missing page), plus `add_segment` after an index delta — given (signatures-store.md:1529-1534).
- `fg_store::coverage::Coverage::{load, uncovered, record, carry, remove}` — store `coverage.rs` — planning and commits — given: `uncovered(&self, table: &str, consumer: &str, base: &Key, version: u64) -> Vec<u64>` (signatures-store.md:1273).
- `fg_store::catalog::{Catalog, CatalogTx, VersionRow, VersionKind, RecipeRow, WorkerRow, Writer, JobRow}` — store `catalog/*` — given methods. Given (signatures-store.md:1636-1637): `last_versions(&self, project) -> Result<BTreeMap<String, u64>>` (for `recover`), `job_version(&self, project, job, table) -> Result<Option<VersionRow>>`, the getters `views`, `codes`, `identities`, `job_graph`, `job_code`, and `CatalogTx::{upsert_worker, set_secret, record_leases}` (signatures-store.md, catalog) — given.
- `fg_store::gc::{collect, drop_plan, Collected, GC_INTERVAL}` — store `gc.rs` — `gc`, `drop` — given.
- `fg_store::blobs::{Blobs, PackFile}` — store `blobs.rs` — packs, `put_blob*`, known check — given.
- `fg_store::cache::{store::OpCache, keyset::KeySet}` — store — cache heads, index deltas, `live_files` — given / reused.
- `fg_store::sql::SqlEngine::{new, sql}`, `fg_store::system::{Fleet, Scope, NodeRow, ProjectRow, register_system}` — store — given (Scope, NodeRow, ProjectRow kept from `S/system/*`).
- `fg_store::layout::Store::{open, claim_commits, check_not_claimed, table_uri}` — store — given.
- `fg_protocol::control::*` (Publish, Part, Ids, PartKind, FileRef, FragmentRef, PosRange, ProducerRange, DependsOn, PublishAck, Committed, LeaseSpec, LeasedRange, LeaseReport, Peers, Sealed, InputHead, OutputHead, CacheHead, TailKeys, IndexPages, Body, BodyBuilder, BodyIdx, Progress, CallRecord, Covered, Placement, WireError, Resources, ControlPlane) — protocol — given.
- `fg_protocol::pipe::{Pipe, PipeSend, PipeRecv, PipeOpts, Window, Retry, CONTROL_FLOOR}` — protocol `pipe.rs` — `NodeControl`, publish and uplink receivers — given.
- `fg_protocol::{Message, Env, ShrunkUnits}` — protocol `message.rs` — dispatch — given (signatures-base.md:327, :348, :367-430): `Env{pipe, key, from}`, `Message::{Publish{env, publish}, Published{pipe, key, ack}, Progress{env, job, generation, node, ops, edges_down, units_left}, Shrink{env, job, generation, set, give} (answered by `Publish.shrunk`), Lease{env, lease}, Peers, Cancel{env, job, calls, lease}, JobDone, Committed, SecretRevoked, IndexPages, Ack{pipe, key}, Chunk, Request, Reply, Error}`.
- `fg_protocol::control::Declared{kind, disk_cache}` — `declare` reply — given (signatures-base.md, control).
- `fg_store::catalog::Catalog::open(url: &str) -> Result<Catalog>` (signatures-store.md:1644) — `_native` `Runtime::new` and `Server` open the catalog and pass it to `ProjectHost::open` — given.
- `fg_protocol::control::{FirstError, GpuDevice}` — protocol — first errors per op, per-device placement — given (signatures-base.md:526, :654).
- `fg_protocol::transport::peer::Peer` — protocol — `Chunk` reassembly inside `Peer` before frames reach `on_message`; replies come through `Pipe::call` — given.
- `fg_graph::{index::{GraphIndex, stage_sets}, keys::{Identities, Inputs, group_op_key}, checks::{check, PlanError, Recorded, StaleStep}, diagram::{describe, merge, Described}}` and `GraphIndex::loops()` — graph — planning and diagrams — given.
- `fg_core::{memory::Budget, config::Config, partition::fragment_class, update, error::Error::{Fenced, DuplicateId, ...}}` — core — given (core reused).
- Node part: keeps the `seal_key` from the `join` reply and unseals `LeaseSpec.secrets` with `fg_core::seal::unseal` (spec 6.47); sends cumulative per-op `Progress` (spec 3.32); in test mode reads `SecretRevoked` from the `committed()` notices.
- apps/py part: `Runtime` calls `ProjectHost::{open, fail_orphans, plan, lease_local, own, control, finish, wait, status, cancel, edit, ...}` with the signatures above; it holds the `OwnerLock` until `finish` returns.

#### Per-file sums (part A)

| File | First budget | Estimate | Off | Reason |
|---|---|---|---|---|
| `lib.rs` | 20 | 20 | 0% | |
| `host.rs` | 315 | 506 | +61% | `call` (the one project-method dispatch), `register_worker`'s declared code (7.27), diagram glue, test-mode blob/bundle/literal routes, `CounterBlock`, `close` had no row |
| `plan.rs` | 600 | 694 | +16% | lease builder and the orphan mark included |
| `streaming.rs` | 250 | 220 | −12% | |
| `jobs.rs` | 340 | 318 | −6% | |
| `publish.rs` | 805 | 900 | +12% | fence and drain (6.27), `fail_cycle` (6.13a), `Committed.added` (3.38) |
| `server.rs` | 460 | 613 | +33% | `jobs.json` log, `NodeControl`, publish/uplink receivers, notice routing, restart |
| `leases.rs` | 545 | 424 | −22% | one lease mechanism (6.26-6.27), no adoption at restart |
| `nodes.rs` | 250 | 397 | +59% | replaces 936 lines (nodes, fleet, stores) whose functions are all kept |
| `placement.rs` | 300 | 254 | −15% | `stage_sets` moved to fg-graph |
| `actors.rs` | 80 | 63 | −21% | nothing missing |
| `version.rs` | 90 | 72 | −20% | |
| `secrets.rs` | 165 | 98 | −41% | sealing moved to `fg_core::seal` |
| **Total** | **4,220** | **4,579** | **+9%** | |

#### Needs from other files (part B)

Part B uses parts C and D in the forms they define (`NodeRuntime::{new, join, run, pushed,
repoint, stop, shrink, units_left, edges_down, add_blobs}`, `Dial`, `PublishLink`,
`PublishReq`, `PublishTo`, the `WorkerPool` trait and its request types, `LeaseEnd`,
`Actors`), signatures-base.md as its header lists (with `Error::{Transient,
TypeConflict}`, `fg_core::{seal, unseal}`, `Notice`, `Msg{batch, kind, fragment}`,
`worker_specs(&GraphSpec)`), and signatures-store.md (`Blobs::new(store, peer)`,
`put_pack(&FixedSizeBinaryArray, &LargeBinaryArray)`, `put_file(path)`, `BlockCache::dir`
with "graphs" and "spill" only, `CatalogView::head -> (InputHead, Body)`), plus
`Store::page_lookup_path`, `Tables::held` and `UploadChunk.files: Vec<UploadFile>`. The
worker's `value` request carries `{name, job}` (part F `_value`). Nothing is missing.

#### Decisions (part B)

Choices the spec leaves to this file, kept so a coder does not re-decide them:
- `NodeHost::run(opts, ready: oneshot::Sender<SocketAddr>)` prints today's start line ("fg node
  {id} on {host} ({mode}): workers connect to unix://{socket}, peers to {addr}, labels {..}",
  `N/node.rs:756-763`) itself before `ready.send`; tests parse "peers to " from it
  (`tests/test_auth.py:273`, `tests/test_actors.py:807`).
- `CoordLink` is per project (`head`/`job_status` requests name a project, a node serves
  many); the node-wide `NodeLink` holds the peer, `Pipe<Control>` and the uplink.
- One `JobPool` per project (`NodeRuntime` is per project); each request names its job.
- No batch is withdrawn: a rebalance gives only rows the table reader has not handed on
  (`Pace`, runtime.rs; spec 6.31, 7.5).
- Disk: `BlockCache::sweep` keeps blocks and blobs within `FG_DISK_CACHE`; `budget::free_up`
  removes envs, images and bundles under 10% free (spec 5.3).
- Batch costs come from `WorkerPool::call_costs` (spec §7 types); only the batcher splits a
  failed batch (spec 7.3).

#### Per-file sums (part B)

| File | Budget | Estimate | Off | Flag |
|---|---|---|---|---|
| `lib.rs` | 20 | 20 | 0% | |
| `host.rs` | 495 | 857 | +73% | kept store/update/disk/identity code unbudgeted; node-control handlers of spec 3.20, 6.29, 6.31, 6.47 |
| `peers.rs` | 245 | 394 | +61% | actors.rs moved in; edge receiver, `SqlStream`, `PeerBlobs`, upload of spec 5.59 |
| `processes.rs` | 400 | 780 | +95% | today's kept worker logic ≈ 1,230 lines; only relay and coordinator calls removed; declared code (spec 7.27) |
| `pool.rs` | 450 | 874 | +94% | fused split/merge, generator calls, DDP kept; test-mode `in_process` (41); `check_declared` (14, spec 7.27) |
| `launch.rs` | 350 | 390 | +11% | |
| `env.rs` | 240 | 203 | −15% | |
| `docker.rs` | 150 | 71 | −53% | FLAG: budget counts tests |
| `kube.rs` | 120 | 83 | −31% | FLAG: budget counts tests |
| `image.rs` | 350 | 379 | +8% | |
| `check.rs` | 120 | 117 | −3% | |
| `bundle.rs` | 148 | 108 | −27% | FLAG: reused; budget counts tests |
| `batching.rs` | 400 | 365 | −9% | withdrawal deleted (spec 6.31) |
| `budget.rs` | 183 | 183 | 0% | |
| `wait.rs` | 115 | 84 | −27% | FLAG: reused; budget counts tests |
| `http.rs` | 119 | 119 | 0% | |
| **Total** | **3,905** | **5,027** | **+29%** | B + C + D = 11,636 vs 10,140 (+15%, within +20%; review-15 +75) |

#### Needs from other files (part C)
Part C uses signatures-base.md (`Msg{batch, kind, fragment}`, `LeaseSpec{sets, partitions,
routes}`, `LeaseRoute`, `ShrunkUnits`, `Notice`, the `Pipe` API with `call`/
`unacked`, `Retry::{STORE, EDGE, PUBLISH}`, `LiveLog`, `CallPlan{resume, replaces, hits}`)
and signatures-store.md (`write_fragment`, `write_cells`, `merged_with_old`, `batch_blobs`,
`cell_keys`, `pos_values`, `OpCache::open(&Arc<Store>, name, head, body)`, `BlockCache::
{reserve, dir("spill")}`, `system::{CallTimes, CallEvent, calls_rows}` (review-15 B3, present
in signatures-store.md `system.rs`)) in the forms they give, and part D in the forms Part D defines.
Settled in spec and signatures-base (no item left here): the spill header is the JSON header
of `util::SpillFile` (spec 7.3; no `RowKind::to_byte`); `fg_graph::stage_sets(&GraphSpec,
&JobPlan, &[Placement])` is in fg-graph (spec §4); spec §7 gives `NodeRuntime::stop`,
`run(lease, body, graph, control, to)`, the `Ctx` fields `body`, `node`, `graph`, `routes`,
`CellWriters::due` returning inline rows; `Shrink{set, give}` (3.34); `LeaseSpec.orphans`
(7.2); `PushBatch.msg: Option<Msg>` (links table).

#### Decisions (part C)
- Units of one stage run at once, so `Variant::{misses, call, hits, take}` take `&self`
  (variants keep state behind their own locks); `Outlets` is `Clone` with `&self` methods so
  part D's spawned tasks can emit.
- `Produced.entries` carries the op-cache entry rows built from rows that did not fail.
- Base-file state is `OpenBase` in `Outlets`; fragment numbers come from
  `NodePublisher::new_fragment` (spec §7 types).
- `NodePublisher::add` returns `()` (spec §7); a `DuplicateId` goes to the lease through
  `State.error`; `add_with(..) -> Result<()>` is for callers with ids.
- `_pos` paths are `Vec<i64>` (spec 3.35, `pos_values`); `u64` only for first-element positions.
- Node-side `worker::StreamStart` keeps its name; `pool.rs` maps it to `fg_protocol::StreamStart`.
- `rows_from_entries`, `Owner`, `Scope` live in `expand.rs` (`pub(crate)`) for part D.

#### Per-file sums (part C)
| File | Budget | Estimate | Off | Flag |
|---|---|---|---|---|
| execution/mod.rs | 20 | 22 | +10% | |
| execution/runtime.rs | 415 | 590 | +42% | remote edges, inboxes, notices; shrink/units_left/edges_down/add_blobs/stop for part B; `Pace` (spec 7.5) |
| execution/edge.rs | 435 | 526 | +21% | Inbox + ordered merge + remote edges on top of kept 411 |
| execution/reorder.rs | 200 | 121 | −40% | reused; budget counted tests; spill moved to `SpillFile` |
| execution/util.rs | 200 | 307 | +54% | kept helpers (today 296) + `scatter` + the one `SpillFile` (spec 7.3) |
| execution/worker.rs | 130 | 117 | −10% | |
| execution/stage.rs | 760 | 851 | +12% | `report_call`, `call_partition` (review-15 B3) |
| execution/row.rs | 300 | 299 | 0% | `fg.calls` row and time split of a unit (review-15 B3) |
| execution/expand.rs | 345 | 383 | +11% | `fg.calls` rows per parent (review-15 B3) |
| execution/publish.rs | 470 | 556 | +18% | caps, Ids::File, fence, spill reserve, per-call state, two targets |
| execution/cells.rs | 270 | 168 | −38% | routing in edge.rs, base files in stage.rs |
| Total | 3,545 | 3,940 | +11% | |
#### Needs from other files (part D)

Part D uses part C as Part C defines it, signatures-base.md (`CallPlan{resume, replaces,
hits}`, `CallRecord.rows_cached`, `YieldRead`, `LiveLog::epochs`, `GraphIndex::writer_of`)
and signatures-store.md (`Tables::{open, apply_delta}`, `read::{scan, by_ids, changed_ids}`
with `enum Changes{Rows{changed, deleted}, TooMany}`, `SqlEngine::sql_over`, `parse` +
`classify(&Statement)`, `Tables::read_fragment` for committed yields). Spec §7 gives
`last_resume(call, bucket)` and `drop_after -> Option<Part>`. Nothing is missing.

#### Decisions (part D)
- Variants that emit before `end` (sources, N→M, actors, followers) hold an `Outlets` clone and
  override `Variant::take`; a unit built in `take` carries its input table in the batch's
  schema metadata `__fg_input` (`Unit` has no input field).
- Variant state sits behind locks (`StreamOp.buckets`, `ActorOp.state`, `ViewOp.parents`,
  atomics for counters); `ActorOp::call` is named `take_call` so it does not shadow
  `Variant::call`. No variant overrides `hits` or fills `Produced.entries`.
- `resume::committed_yield` reads the yielded row with 1-2 ranged GETs to the store (no
  coordinator request, spec 7.17).
- A recomputed view deletes its old rows with one whole-range `PosRange` delete part queued
  before the new rows (`ViewOp::replace_old`); a node `Part` has no `DeleteRows::Job`.
- A `RowStream` outside a loop is `RowOp::with_stream`; inside a loop (`plan.loop_of(node)`)
  it is `StreamOp`.

#### Per-file sums (part D)

| File | Budget | Estimate | Off | Flag |
|---|---|---|---|---|
| `execution/stream.rs` | 550 | 611 | +11% | one shared `Group` (dedup D3) |
| `execution/resume.rs` | 310 | 271 | −13% | |
| `execution/loops.rs` | 250 | 184 | −26% | loop-key hit moved to the coordinator's planning; per-row loop calls are StreamOp |
| `execution/follow.rs` | 260 | 275 | +6% | system tables live (spec 3.38) |
| `execution/actor.rs` | 600 | 681 | +14% | features kept; group moved to stream.rs |
| `execution/view.rs` | 500 | 448 | −10% | |
| `execution/writers.rs` | 120 | 107 | −11% | |
| `execution/of.rs` | 100 | 92 | −8% | |
| **Total** | **2,690** | **2,669** | **−1%** | |
#### Needs from other files (part E)

Each row: item — file — caller here — status. "Present" means the other file has it in the form this part calls; "added" means the other file gained it in the 2026-11-25 consolidation (checked by grep). Every row is present or added.

Coordinator (part A):
- `ProjectHost::call(self: &Arc<Self>, method, args: &RawValue, body: Option<Body>) -> Result<(Value, Option<Body>)>` — host.rs — `Backend::call` in test mode — present (part A `ProjectHost::call`, spec 8.0).
- `ProjectHost::{open, close, cancel, plan, own, finish, lease_local, control, fail_orphans, retain, put_blobs, put_blob_bytes, blob_path, call_result, store_uri, gc}` — host.rs — `Local`, `start`, `Backend` local-only methods, local `fg gc` — present (part A).
- `fg_coordinator::graph(catalog, project, sql, job, rows)`, `job_progress_json(row: &JobRow, live)` — host.rs — `fg_ui::Local`, `fg graph` — present (part A, D10).
- `ProjectHost::progress` reply with `status`, `error`, `started`, `finished`, `ops` — present (part A, C16).
- `Server::new(ServerOptions{store_root, catalog: Option<String>, listen, state_dir, cache_dir})`, `Server::start`, `known_stores` — present (part A `ServerOptions`).
- `fg_coordinator::secrets::SecretStore::open(catalog, project)`, `set`, `remove` — secrets.rs — local `fg secret` — present (part A secrets.rs "Used by `apps/fg/src/lib.rs:826`, `:843`").

Node (parts B, D):
- `fg_node::pool::ThreadWorkers` trait `{ fn start(&self, conn: Conn, hello: Message) -> Result<()>; }` and `JobPool::in_process(threads: Arc<dyn ThreadWorkers>, project: &str, budget: Budget, python: PathBuf) -> Arc<dyn WorkerPool>` — pool.rs — `workers::pool` — added (beside `JobPool::new(node: Arc<NodeHost>, project)`; test mode has no `NodeHost`). The in-process form makes one `in_process_pair` per slot, hands the worker half to `ThreadWorkers::start`, and for a DDP call with ranks > 1 starts `python -m fieldgraph.workers` children over a Unix socket with the rank env, killed with the call (spec 9.4).
- Data node `has_blobs {hashes ≤ 65,536} → bitmap`, the `Upload` stream of files with `put_pack`/`put_file`, `blob_rows` to the coordinator and the reply after commit (spec 3.33, 5.59) — part B peers.rs — `Cluster::put_blobs` — present.
- `NodeHost::run`, `NodeOptions`, `NodeRuntime::{new, run}`, `LeaseEnd`, `WorkerPool` with `call_costs` (spec 3.31) — present.
- `fg_node::Mode::parse`, `cache_root`, `check::missing` — present (kept, `FG/lib.rs:589`, `:619`, `:892`).
- `Actors::{get, wait}` reachable as `NodeRuntime::actors(&self) -> &Arc<Actors>` — part D — `LocalRoute` — added (part C `NodeRuntime::actors`).
- `fg_node::execution::{ActorMsg, Reply, Outcome, UNANSWERED, reply_from_wire, ipc_bytes}` — part D, and part C's re-export of `fg_protocol::ipc_bytes` (signatures-base.md, `-> Result<Vec<u8>>`) — actor.rs, client.rs — present; callers wrap the `Vec<u8>` with `Bytes::from` (no copy).

Protocol (base):
- `parse_args`, `to_raw` (signatures-base.md:481-485), `encode_raw`/`decode_raw`/`RawFrame` (:850-860), `Peer::recv_raw`/`decode` (:1088-1090), `TransportKind::Direct` and `in_process_pair()` (:1089, :1123), `Pipe::call` with `&self` methods (:1004), `Retry::run`, `Error::BundleMissing{hash}` (:97), `Message::Cancel{calls, lease}` (:426), `gpu_seconds` (:394-396), `Upload`/`UploadChunk` — present.
- `fg_protocol::transport::DataConn { new(coord: Arc<Mutex<Arc<Peer>>>, address, ca_pem, project) -> DataConn; async get(&self) -> Result<Arc<Peer>> }` — transport/data.rs — ui `Cluster`, `_native` `Cluster`, `fg sql` — added (dedup D7: one lazy data-node connection redialled by `Retry::run`, replacing three copies).
- `fg_protocol::transport::fetch_to(peer: &Peer, hash: &Key, dir: &Path) -> Result<PathBuf>` (writes `dir/<hash>` once through `fetch_chunks`) and keeping `fetch_chunks(peer, hash) -> impl Stream<Item = Result<Bytes>>` — transport/data.rs — ui `blob`, `Backend.blob_path`/`call_result`, `WorkerLink.fetch` over TCP — added (dedup D8; `fetch_chunks` is kept, since these clients hold no `Blobs`, and spec 3.34 has `Fetch` client → data node).
- `fg_protocol::transport::client_hello(role, project, token: Option<String>, language) -> Message` — transport — `fg` and `_native` — added (fills the new `Hello` fields of signatures-base.md:378 in one place).

Store:
- `fg_store::sql::catalog_only(stmt: &Statement) -> bool` after `fg_store::sql::parse` — sql — ui `Cluster.sql`, `Backend.sql`, `fg sql` — present (spec 8.2, dedup D9; replaces today's `table_data` routing and `PY/client.rs:244-249`).
- `Tables::load_placement(&self, catalog: &Catalog, project: &str) -> Result<()>` — tables — `local_project` — present (kept `FG/lib.rs:278`: tables kept in another store are opened there).
- `fg_store::gc::remove_project(tables, catalog, project) -> Result<()>` — gc.rs — local `fg project rm` — present (today `fg_store::cache::remove_project`, `FG/lib.rs:859`).
- `Store::open`, `Store.local`, `check_not_claimed`, `BlockCache::open`, `Blobs::path`, `Catalog::{open, job}`, `Tables::{new, sizes, storage, sample}`, `SqlEngine::{new, sql}`, `TableKind` with 9 kinds, `WorkerRow` (signatures-store.md:1928, field names match `register_worker`'s JSON), `fg_store::sql::{bind, referenced_tables, normalized_sql, selects_id}`, `tables::{declared_schema, type_conflict}`, `auth::*` — present.

Core:
- `fg_core::lance_settings(state_dir: &Path) -> Vec<(&'static str, String)>` — core — `lance_env` — added (spec 3.16: 8 MiB and k from the link speed and the stored store rtt, 150 ms on first start; `LANCE_USE_VERSION_HINT=0`, spec §10).
- `fg_core::{Error, Result, Key, Budget, Config, MEMORY_SETTINGS, thread_stack, init_logging, machine_memory, machine_gpus, parse_limit}` — present.

#### Decisions (part E)

Every earlier row is settled by spec and folded into the text above (2026-11-25): `ServerOptions.catalog: Option<String>` (spec §6); one `Backend` class with `Runtime`/`Client` constructors (spec 8.0, D1); `Pipe::call` on a shared `Pipe<Control>` (spec §3); `fetch_to` over the kept `fetch_chunks` (D8, a base addition); `TransportKind::Direct` (spec 3.36, present in base); test-mode `Cancel` reaches `Worker.cancel` (spec 9.4); `gc {target, retention}` with the client's `FG_RETENTION` (spec 3.33, 5.55; review-15 B1; the hourly `retain()` alone uses the coordinator's); `arrow_ffi.rs` counted inside `_native` (spec §8); `set_index` deleted because `declare` carries `index` (spec 3.33 `declare`). What other files must add is listed under Needs.

#### Per-file sums (part E)

| File | Budget | Estimate | Off | Flag |
|---|---|---|---|---|
| `next/crates/ui/src/lib.rs` | 150 | 124 | −17% | |
| `next/crates/ui/src/http.rs` | 300 | 325 | +8% | |
| **`next/crates/ui` total** | **450** (spec §8) | **449** | 0% | |
| `next/apps/fg/src/main.rs` | 3 | 3 | 0% | |
| `next/apps/fg/src/lib.rs` | 910 | 869 | −5% | |
| **`next/apps/fg` total** | **913** (spec §8) | **872** | −4% | |
| `next/apps/py/src/lib.rs` | 100 | 142 | +42% | guard moved in from runtime.rs, atexit hook, `BundleMissing`, `SEED`/`HANDLES` |
| `next/apps/py/src/arrow_ffi.rs` | — | 64 | — | reused unchanged |
| `next/apps/py/src/client.rs` | 330 | 377 | +14% | holds both modes' pymethods (D1) |
| `next/apps/py/src/runtime.rs` | 190 | 172 | −9% | |
| `next/apps/py/src/actor.rs` | 200 | 330 | +65% | durability window kept whole |
| `next/apps/py/src/link.rs` | 100 | 182 | +82% | TCP hand-started worker kept |
| `next/apps/py/src/workers.rs` | 50 | 20 | −60% | the node's `JobPool` is the pool (D11) |
| **`next/apps/py` (`_native`) total** | **970** (spec §8) | **1,287** | **+33%** | over the 20% tolerance after simplifying; reason below |

`_native` reason: after D1, D7, D8, D11, C1, C13, C14, H16, H19, H20 and `Pipe<ActorCall>` (−310 from 1,592), the rest is features that stay: 34 Python methods (161), the actor durability window (330, design §3.11, spec 3.8 `ActorCall`), the hand-started TCP worker in `link.rs` (≈ 80, interfaces §6.5 `fg worker start --connect`), the panic guard and atexit drain (41, spec 8.0, 8.3), `arrow_ffi` (64). Today's crate is 2,779. Reaching 970 would mean dropping one of these features, which the API rule forbids; spec §8's 970 should be raised to ≈ 1,280 (reported).
#### Needs from other files (part F)

No Rust type is named by this part except through `_native` and JSON shapes. Checked against
`plan/signatures-base.md` (2026-11-25): `Message::Cancel{env, job, calls, lease}` :426,
`Result`/`Yield` with `gpu_seconds` :394-396, `Error::BundleMissing{hash}` :97, `SEED` and
`HANDLES` exported from `fg_protocol::frame` :321 match the handlers above.

- `_native.Runtime(project, store, cache_dir, worker)` and `_native.Client(project, address,
  ca_pem, token, cache_dir)`, both returning one `_native.Backend` with every method of the
  project.py table, `put_blobs(paths, hashes) -> list[str]`, `progress` with
  `started`/`finished`, `store_uri` as an attribute, `actor(name, op_json, idle_s, handle,
  bundle, send)` — part E client.rs — present.
- `_native.BundleMissing` (subclass of `FieldgraphError`, `args[0]` the hash), `SEED`,
  `HANDLES` — part E lib.rs — present.
- `_native.WorkerLink` (`recv` returning the raw header bytes, `send`, `request`, `fetch`,
  `read`, `running`, `transport`) and the in-process pool running `Worker(link).run()` per
  slot, DDP ranks > 1 as `python -m fieldgraph.workers` children — part E link.rs and
  workers.rs, part B `JobPool::in_process` and `ThreadWorkers` (pool.rs) — present.
- `_native.ActorLink.call(method, args, hash) -> ActorReply`, `stop`, `flush`, `detach`;
  `ActorReply.result(timeout=None) -> (str, reader)` — part E actor.rs — present.
- `StoredRecipe{column, recipe, node, call_site, job, rows}` with `node` the column's
  `NodeSpec` JSON (spec 3.33 "graph node") — part A host.rs:218 — present.
- Node: the C8 prefix "<table>.<column>: " and suffix ", for row <_id>" added to a worker row
  error whose text starts "<op> returned " (spec 9.3) — part C `stage.rs` `report_errors` —
  present.
- Node: `RowsResponse.gpu_seconds` and `YieldChunk.gpu_seconds` (also a stream chunk's,
  `StreamChunk.chunk`) from `Result`/`Yield` (spec 7.26) — part C `worker.rs` — present.


#### Decisions (part F)

Every earlier row (F-1 to F-32) is settled by spec and folded into the item it
concerns (2026-11-25): Backend forms by spec 8.0 and 3.33 (`declare` → `Declared`, `submit`
with call-site body rows, `put_blobs`, one-request `progress`, `store_uri` attribute);
`spec`, `codec` and `keys` signatures in today's typed forms where interfaces §2.7's lack what
their callers need; `BatchMode::Costs` kept (spec 3.31); `gpu_seconds` in `Result`/`Yield`
(spec 7.26, base present); C8 text completed by the node (spec 9.3); test-mode workers, DDP
ranks and `Worker.cancel` by spec 9.4; `extra` only given keys on the annotated `dict[K, V]` map path, `_merge` kept (union struct for unannotated str-key dicts, review-15 B2); bundle
record and `BundleMissing` retry by spec 9.5 and 2.1; `__main__.py` import; secret texts;
stub signatures win over today's `.py` (README "API is fixed").

#### Per-file sums (part F)

| File | Budget | Estimate | Off | Flag |
|---|---|---|---|---|
| `__init__.py` | 40 | 30 | −25% | FLAG (under: docstring) |
| `__init__.pyi` | — (reused, 471) | — | — | — |
| `project.py` | 525 | 662 | +26% | every public check and error text kept; `_submit`, record, recipe rebuild |
| `graph/refs.py` | 300 | 229 | −24% | under: legacy gone |
| `graph/ops.py` | 390 | 459 | +18% | – |
| `graph/spec.py` | 300 | 404 | +35% | `_run_request` moved in; every node and table kind |
| `cache/keys.py` | 680 | 717 | +5% | – |
| `tables/codec.py` | 550 | 698 | +27% | every rule kept, no new kinds, upload gather; fast path stays until measured |
| `tables/tensors.py` | 300 | 483 | +61% | copied as is (shm, CUDA handles) |
| `workers/worker.py` | 630 | 1,396 | +122% | two loops merged; −8% on today's code lines |
| `workers/bundle.py` | 200 | 205 | +3% | – |
| `workers/__main__.py` | 3 | 3 | 0% | – |
| `streaming/__init__.py` | 150 | 155 | +3% | – |
| `cli.py` | 14 | 11 | −21% | blank lines only |
| `graph/`, `cache/`, `tables/`, `workers/` `__init__.py` | — (not in §1.3) | 4 | — | — |
| **Total (spec §9: 4,082)** | **4,082** | **5,452** | **+34%** | |

Python reason: after D12-D14, C14-C16, H16/H17 the total is 5,452 against today's 6,816 (−20%).
The gap to 4,082 is worker.py (+766), tensors.py (+183), codec.py (+148), project.py (+137) and
spec.py (+104), each kept because every item is a feature or error text the API keeps (see each
FLAG); no plan text names a cut. Spec §9's 4,082 should be raised to ≈ 5,450 (reported).

