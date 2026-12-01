# Cross-crate contracts, MVPs 1–5

Status: frozen 2026-11-30 for MVPs 2–5. Read from HEAD `05cfd237`, which holds all the work that was uncommitted earlier that day. Design sources: [core-model.md](core-model.md) v4.3, [plan.md](plan.md), [tests.md](tests.md), [api/fieldgraph.pyi](api/fieldgraph.pyi), [contract/](contract/README.md).

**Rule.** Everything one package's code reads from another package is listed here. A package that needs a field this file lacks stops and asks the contracts package (C0) to amend this file and the shared code. It never adds the field in its own files.

**Markers.** `[have]` in code at `05cfd237` · `[add]` new, C0 lands it · `[chg]` exists, C0 changes it · `M1`…`M5` first MVP that needs it · **K*n*** a choice made here where the design docs are silent.

**Owner decisions applied** (2026-11-30, flags from [requests.md](requests.md)). Each is tagged **O-*x*** where it lands below:

| Tag | Decision |
| --- | --- |
| O-D1 | A round that adds only cell runs writes no Lance manifest. The catalog commit record is the durable record, so catalog version ≠ Lance version. |
| O-D3 | The blob column stores the 16-byte pack location beside the hash, so a cold range read is 1 RTT. |
| O-D4 | The first part of each lease asks for a round at once. |
| O-D5 | Rows go peer-to-peer. The writer (a client append, or a node writing a table) streams them over Link to the following nodes while it writes the file. The coordinator sends notices only, never row data. |
| O-D9 | The catalog keeps a digest of each literal table. |
| O-D11 | Restore HEADs the files of every round it re-adopts. |
| O-R9 | A node publishes before its checkpoint PUT lands. The round waits for the node's `Landed` mark. |

## 1. Conventions

- **Wire meta** is serde_json in serde's default externally tagged form, fields in struct order; Python writes the same bytes (`separators=(",", ":")`, `ensure_ascii=False`). Text forms: `Key` 32 lowercase hex; `JobId` `"job-<n>"`; `CallId` `"call-<n>"`; `GenId`, `TableId`, `FileId` JSON numbers; `Range` `{"start":…,"end":…}`; `Pos` an array of i64. Variants and fields are only appended, so golden files only grow.
- **Errors.** `fg_model::Error` (`Invalid`, `NotFound`, `Oom`, `Transient`, `Failed`, `Corrupt`, `Arrow` `[have]`) gains `[add]` M1: `Plan` → `_native.PlanningError` (a `ValueError`), `Conflict` → `RecipeConflict`, `Gone` → `VersionGone`, `Denied` → `PermissionDenied`. `Invalid` → `ValueError`, `NotFound` → `KeyError`, the rest → `_native.FieldgraphError`. On the wire an error answer is `Msg::Failed(Failure { kind: ErrorKind, message })` `[add]` M1, `ErrorKind` being the variant name; `Stream::fail(reason)` stays for transport faults.
- **Runtime config** (fg-model `config.rs`): `commit_interval`, `retention`, `disk_cache` `[have]`; `lease_deadline: Duration` `[add]` M1, from `FG_LEASE_DEADLINE`, default 120 s. It is how long a lease waits on the coordinator before failing, and it replaces the node's use of `Backoff.deadline`.
- **Placement and speed options never enter a key** (CLAUDE.md rule 5): `Exec`, `WorkerDef`, `Region`, `TableOptions.store/index/disk_cache`.

## 2. Wire messages (fg-model `frame.rs` `[have]`, `wire.rs`, `rpc.rs` `[add]`)

`wire.rs` holds `Msg`, the worker and edge messages, `Failure` and `ErrorKind`; `lease.rs` holds the node ↔ coordinator messages (§2.5); `part.rs` holds `Part` and its records; `rpc.rs` holds `Rpc`, `Reply`, `RunOptions`, `WorkerDef`, `JobMeta`, `JoinToken` and `TABLE`. `wire.rs` re-exports the others. Body variants keep their batch in a skipped field (`Call.args`, `Rows.batch`, the rest `body`); `Part` has none (its failure records are `fg.errors` fragments, `Part.errors`). `Msg::Lease` holds a `Box<Lease>` (same JSON). Each file stays ≤ 400 lines.

### 2.1 Frames and envelope `[have]` M1

The frame kinds are `Open`=1, `Data` inline=2, `Data` ref=3, `Credit`=4, `Close`=5, `Fail`=6 and `Release`=7. Each frame has a 21-byte head: kind u8, stream u64, seq/credit u64, len u32 (LE). A message is a u32 LE meta length, JSON meta, padding to 64 bytes, then the Arrow IPC stream of its batch. The batch-carrying variants are listed once in `batch_of!`; every variant below marked "body" joins that list `[chg]`. Golden files: `fg-model/src/tests/testdata/frames.hex` and `messages.jsonl`. Every new variant adds one line to `messages.jsonl` `[chg]`.

### 2.2 Stream names (K1) `[add]`

Every stream is bidirectional: the opener's messages are marked →, the peer's ←. A request stream ends with `Mark::End` or `Failed`. `Faults` match these names as prefixes.

| Stream | Opened by, on whose link | Messages | MVP |
| --- | --- | --- | --- |
| `rpc/<n>` | client, coordinator | → `Rpc`, body `Batch`*; ← `Reply`, `Batch`*, `Mark::End` | M1 |
| `notice` | node or client, coordinator | → `Subscribe`; ← `Notice`* | M1 |
| `node` | node, coordinator | → `Hello`, `Beat`*, `Reply::Json` (after `Gc`: the paths it removed); ← `Welcome`, `Drain`, `Scale`, `Gc` (M5: the node runs `fg cache gc`) | M2 (M1 embed sends `Hello` too) |
| `lease/<gen>` | coordinator, node | → `Lease`, `Fence`, `Steal`, `Followers`, and `Push`/`Ended` of a writer of its live input (§8.20); ← `Stolen`, `Ended` | M1 |
| `publish/<gen>/<table>` | node or writing client, coordinator | → `Part`*, `Landed`*; ← `Ack`*, `Refused` | M1 (`Landed` M3) |
| `edge/<writer gen>/<table>/<follower gen>` | writer (node or client), follower's node (O-D5) | → `Push`, `Rows`*, `Void`*, `Mark`*; ← nothing (credit only) | M2 (M1: in-process) |
| `feed/<producer gen>/<table>/<consumer gen>` | consumer after a relet, producer's node | → `Feed`; ← `Rows`, `Void`, `Mark` (replay from `after`) | M2 |
| `call/<node-local n>` | node, worker | → `Init`* (instances the process lacks, body: init row), then `Call` or `ActorCall`*, `Input`*, `Device`*; ← `Batch`/`Yield`/`Checkpoint`/`Return`/`Pass`/`Gave`/`Stats`/`Device`* then `Mark::End`, or `Error` | M1 |
| `blob/<n>` | client/worker, node | → `BlobGet`/`BlobPut` (+ `Batch`*); ← `BlobInfo`, `Batch`*, `Mark::End` | M2 |
| `actor/<name>/<seq>/<ticket>` | client, node (relay: coordinator) | → `ActorCall` (body); ← `Batch` or `Error`. `ticket` is `ActorRoute.ticket`; the node refuses a stream whose ticket is not its actor lease's `Region.session` | M4 |

**K2: one stream per worker call** `[chg]`. Today `procs::Caller` pipelines several calls on one `call/<op name>` stream, and a reply has no `Mark::End`. `worker.py` already serves one call per stream. Per-call streams give per-call `TMPDIR` lifetime ("removed when its stream closes", core-model §5), chunked yields and actor calls one shape. Pipelining becomes several open call streams per slot, at most the op's `concurrency` × 4. `fg-embed/tests/foreign_worker.rs` and `commit.rs` workers change with this.

### 2.3 `Msg` (wire.rs)

```rust
pub enum Msg {
    Call(Call), Batch(RecordBatch), Error { type_name: String, message: String, traceback: String }, // [have] M1
    Rows { batch: RecordBatch, file: FileId }, Void(Vec<PosRange>), Mark(Mark),                      // [have] M1
    Device(DeviceRef), Release(u64),                                                                  // [have] M5
    Rpc(Rpc), Reply(Reply), Part(Part),                                                               // [have] M1
    Ack { seq: u64, ids: Range<u64>, blocks: Range<i64> },        // [chg] M3 adds `blocks` (refill)
    Lease(Lease), Ended(Ended),                                    // [have] M1, both [chg] below
    Fence(Fence),                                                  // [chg] was Fence(GenId)
    Failed(Failure), Notice(Notice), Subscribe(Subscribe),        // [add] M1
    Hello(Hello), Welcome(Welcome), Beat(Beat),                   // [add] M2
    Feed(Feed), Steal(Steal), Stolen(Stolen), Refused(Refused),   // [add] M2
    BlobGet(BlobGet), BlobPut(BlobPut), BlobInfo(BlobInfo),       // [add] M2
    Init(Init), Input(Input), Pass(Pass), Yield(Yield),           // [add] M3 (Init/Input/Yield: body)
    Checkpoint(Checkpoint), Return(Return), Stats(CallStats),     // [add] M3 (Checkpoint/Return: body)
    ActorCall(ActorCall),                                         // [add] M4 (body)
    Drain(Drain), Scale(Scale), Gc,                               // [add] M5 (Gc: unit, JSON "Gc")
    Push(Push), Followers(Followers),                             // [add] M2 O-D5 peer-to-peer rows
    Landed(Landed),                                               // [add] M3 O-R9
    Ids(Ids),                                                     // [add] M1 body: sorted `_id` hashes of part `seq`
    Gave(u64),                                                    // [add] M3 worker → node: rows from this one on left the call
}
pub enum Mark { Advanced(Pos), End, Settled(u64), Hits(Hits) } // [have]; Hits: §8.34
pub struct DeviceRef { id: u64, device: [u8; 16], handle: Vec<u8>, offset: u64, len: u64,
                       dtype: String, shape: Vec<u64>, strides: Vec<i64> }      // [have] M5
```

### 2.4 Client RPCs (rpc.rs, moved from wire.rs `[chg]`)

There is one variant per `_rt.*` method that `python/fieldgraph` calls (S26 generates the stubs) and per CLI command (S2). `rpc.rs` also exports `pub const TABLE: &[RpcInfo]` `[add]`, holding `{variant, py: Option<&str>}`; the `_native` stubs follow it. The CLI is fg's typed `cli::Cmd` (clap derive), each command converting to one `Rpc`.

```rust
pub enum Rpc {
    Define { table: String, options: TableOptions }, // [chg] M1 literal sync (`_rt.sync`); body: rows
    Append { table: String }, Update { table: String, id: String }, Delete { table: String, ids: Vec<String> }, // [have]
                                                 // Append [chg] M2 O-D5: no rows follow; → Reply::Write, then
                                                 // the client pushes edges, writes f<id>, sends Part on publish/
                                                 // (M1 embed: the client side of fg-embed/fg-py does the same)
    Run { ir: Vec<u8> },                         // [have] → [chg] Run(Submit)
    Wait { job: JobId },                         // [have] → [chg] + timeout_ms: Option<u64>
    Sql { query: String, params: String /* JSON: null | array | object */, ir: Option<Vec<u8>> },
    Get { table: String, column: String, ir: Option<Vec<u8>> }, // `ir`: the handle's pending definitions (as Submit.ir), planned as unstored recipes for this query only
    Open { project: String, store: Option<String> },                   // [add] M1 first request of a client link
    Declare { table: String, options: TableOptions },                  // [add] M1 p.table(name) / None
    DefineWriter { table: String, source: String, column: Option<String>, options: TableOptions }, // [add] M3
    DefineView { name: String, sql: String, params: String },          // [add] M3 store=False view
    DeleteRecipe { table: String, column: String }, RenameColumn { table: String, old: String, new: String }, // [add] M1
    Rename { old: String, new: String }, Drop { name: String },        // [add] M1 (table | view | cache:<op> | job id)
    Status { job: JobId }, Cancel { job: JobId }, Pin { job: JobId },  // [add] M1 (Pin protects from M5 GC)
    GetValue { name: String, fields: Vec<String> },                    // [add] M3
    GetBlob { hash: String },                                          // [add] M2 → Reply::Blob, then blob/ stream
    Logs { job: JobId, op: Option<String>, follow: bool },             // [add] M3 rows: time, stream, line
    ActorOpen { name: String, ir: Vec<u8>, idle_s: Option<u64>, bundle: Option<String>, workers: Workers }, // [add] M4 → Reply::Actor; bundle: blob hash, as JobMeta.bundle; workers as Run's (§8 #35)
    ActorStop { name: String },                                        // [add] M4
    TokenCreate { kind: TokenKind, org: Option<String>, hosts: Vec<String>, policy: Option<String> }, // [add] M2
    TokenRevoke { id: String }, SecretSet { name: String }, SecretRm { name: String },  // [add] M2 (value: body)
    StoreSet { target: String, org: Option<String>, opts: StoreOptions }, StoreLs { org: Option<String> },
    StoreUnset { target: String, org: Option<String> }, ProjectRm { project: String },  // [add] M2
    WorkerStop { name: String }, Upgrade { version: String },          // [add] M2 (`fg update`; `Update` names the row edit)
    Gc { target: Option<String> }, Diagram { ir: Vec<u8> }, Progress { job: JobId },  // [add] M5
    Retry { job: JobId, only_errors: bool, workers: Option<u32>, filter: Option<String> }, // [add] M5
    Doctor, CacheGc, WorkerScale { name: String, count: u32 }, ClusterRm { node: String }, ClusterToken, // [add] M5
}
pub enum Reply {
    Done, Job(JobId), State(JobState),                                 // [have]
    Opened { project: u64 }, Status { state: JobState, error: Option<String> },  // [add] M1
    Write(WriteGrant),                                                 // [add] M2 O-D5 answer to Append
    Blob(BlobInfo), Token { id: String, secret: String },               // [add] M2
    Actor(Vec<ActorRoute>),                                            // [add] M4: by rank
    Gc(GcReport), Diagram(String), Doctor(Vec<Check>), Json(String),   // [add] M5 (Json: CLI-only listings)
}
pub struct Submit { ir: Vec<u8>, options: RunOptions, workers: Vec<WorkerDef>, meta: JobMeta } // [add] M1
pub struct RunOptions { follow: bool, refresh: Vec<String>, slices: Vec<Slice>, keep: Vec<String>,
                        limit: Option<u64>, name: Option<String> }   // op names; M1: name only, M3: rest, M4: follow
pub struct Slice { op: String, sql: String, params: String }       // refresh={op: view}
pub struct WorkerDef { name: String, ops: Vec<Listing>, env: Option<String>, cpu: f64, gpu: f64,
                       memory: String, count: u32, hosts: Vec<String> }   // [add] M2 (M1: carried, ignored)
pub struct Listing { op: String, graph: Option<String> }  // K3: the client expands graph listings; `graph` gives narrowness
pub struct JobMeta { bundle: Option<String>, lock: Option<Key>, git_commit: Option<String>,
                     git_dirty_hash: Option<String>, client_host: Option<String>, targets: Vec<String> } // [add] M1
pub struct TableOptions { store: Option<String>, index: Vec<String>, doc: Option<String>, disk_cache: Option<bool> }
pub struct ActorRoute { node: String, addr: String, generation: GenId, ticket: String }      // M4: one rank's
pub struct WriteGrant { table: TableId, generation: GenId, blocks: Range<i64>, ids: Range<u64>,
                        followers: Vec<Follower>, puts: Vec<(String, String)> }  // [add] M2 O-D5, O-D7
pub struct GcReport { jobs_collected: u64, jobs_forgotten: u64, versions_removed: u64, bytes_removed: u64,
    cache_entries_removed: u64, blobs_removed: u64, copies_removed: u64, workers_removed: u64,
    columns_dropped: Vec<String> }                                  // keys from storage.md, M5
pub struct JoinToken { server: String, ca_spki_sha256: String, token: String, sealed_key: Option<String> } // M5
```

- **O-D7: client writes.** A client never gets raw store credentials. `WriteGrant.puts` holds one presigned PUT URL (local mode: a plain path) per file name the grant allows, `f<id>` and `p<id>` for each id in `ids`. A presigned URL takes one whole-file PUT, so the client writes the file, then uploads it (no multipart). `Ack` refills no URLs: a client that needs more ids sends another `Append`. Nodes still get `StoreCreds` in `Welcome`.
- **Helper types** `[add]`: `TokenKind {Client, Node, Owner}`; `StoreOptions {endpoint, region, access_key, allow_http, default}` (secret key: body); `Check {name, ok, detail}`; `StoreCreds {target, endpoint, region, access_key, secret, allow_http}`; `NodeLoad {cpu, gpu, memory, budget_used}`, `LeaseLoad {generation, rows, queued}`, `WorkerState {name, process, alive, status}`. `Lease::new(job, generation, table, work, ids)` fills the rest with empties.
- **K4.** A join URI is `fg-join:` + base64url(serde_json(JoinToken)).
- **K5.** Request rows follow as `Batch` messages. Results come back as `Reply`, then `Batch`* and `Mark::End`. Large results stream with credit, and the client never collects a whole table unless it called `get` or `to_*`.

### 2.5 Node ↔ coordinator (wire.rs)

```rust
pub struct Hello { node: String, host: String, version: String, labels: Vec<String>, cpu: f64, gpu: f64,
                   memory: u64, budget: u64, data: String /* data endpoint */, runtime: String } // [add] M2
pub struct Welcome { node: String, cluster_version: String, commit_interval_ms: u64, beat_ms: u64,
                     lease_ttl_ms: u64, stores: Vec<StoreCreds> }        // [add] M2
pub struct Beat { load: NodeLoad, leases: Vec<LeaseLoad>, workers: Vec<WorkerState> } // [add] M2; M5 adds metrics
pub struct Lease {                                                   // [have] M1
    job: JobId, generation: GenId, table: TableId,                   // [have]
    work: Work,                                                      // [chg] was `ir: Vec<u8>`
    heads: Vec<(String, TableId, Option<u64>)>,                      // [have] lease version V of each input
    lance: Vec<(TableId, u64)>,                                      // [add] M1 O-D1 Lance version under each V
    state: LeaseState,                                               // [add] M1 what the stages read at V (below)
    followers: Vec<Follower>,                                        // [add] M2 O-D5 who follows `table` now
    blocks: Range<i64>,                                              // [chg] was `block: i64`; M3 refills via Ack
    ids: Range<u64>,                                                 // [have]
    region: Region, options: LeaseOptions,                           // [add] M2 / M3
    inputs: Vec<LiveInput>, env: Env, ttl_ms: u64,                   // [add] M2
}
pub enum Work { Graph(Vec<u8> /* fg-logic LeaseIr bytes */), System(SystemOp) }   // System: M5
pub struct Region { fragments: Option<Vec<FileId>>, bucket: Option<(u32, u32)>, rank: Option<(u32, u32)>, peers: Vec<String> /* with rank: each rank's node data address, by rank; fresh at relet */,
                    session: Option<String>, only: Option<String> /* spill-run path for fg retry */ }
pub struct LeaseOptions { follow: bool, limit: Option<u64>, keep: Vec<(Key, Vec<Key>)>, refresh: Vec<Key>,
                          slice: Vec<(Key, Vec<String>)>, sample: Option<String>,
                          index: Vec<String> /* the leased table's `index=` columns (Table.index_cols) */,
                          disk_cache: bool /* the leased table's `disk_cache=`: the node keeps its uploads of it whole in `FG_DISK_CACHE` and reads them from disk (`Store::keep_local`, fg-store `local.rs`) */ }
pub struct LiveInput { table: TableId, ordered: bool, producers: Vec<(GenId, String /* node addr */)> }
pub struct Env { bundle: Option<String>, bundle_at: Option<[u8; 16]> /* blob_at span, C reads it once per job */, lock: Option<Key>, workers: Vec<WorkerDef>, seed_ranks: bool }
pub enum SystemOp { Compact { fragments: Vec<FileId> }, MergeRuns { map: String, runs: Vec<FileId> },
                    BuildIndex { column: String }, Sweep { before: u64 } }       // [add] M5
pub struct Ended { generation: GenId, last: Vec<(TableId, u64)>, outcome: Outcome } // [chg] table/last → per table
pub enum Outcome { Done, Failed(Failure) }
pub struct Fence { generation: GenId, frontier: Option<Vec<(TableId, u64)>> }      // [chg] None = cancel (no frontier)
pub struct Steal { generation: GenId, take: Region }                              // [add] M2 shrink, not a fence
pub struct Stolen { generation: GenId, gave: Region, read_to: Vec<(TableId, Pos)> } // [add] M2
pub struct Refused { seq: u64, kind: ErrorKind /* Transient: write it again */, why: String } // [add] M2
pub struct Subscribe { from_round: u64, tables: Vec<TableId>, jobs: Vec<JobId> }  // [add] M1 (empty = all)
pub struct Notice { round: u64, heads: Vec<(TableId, u64)>, committed: Vec<Committed>,
                    jobs: Vec<(JobId, JobState)>, fences: Vec<Fence> }            // [add] M1
pub struct Committed { generation: GenId, table: TableId, seq: u64, low: Option<u64>, above: Vec<u64> }
// Notice.heads: (table, catalog version); Notice gains `lance: Vec<(TableId, u64)>` [add] M1 O-D1
pub struct Drain { node: String }  pub struct Scale { worker: String, count: u32 }  // [add] M5
pub struct Follower { generation: GenId, node: String, addr: String }             // [add] M2 O-D5
pub struct Followers { table: TableId, followers: Vec<Follower> }                 // [add] M2 O-D5 on lease/<gen>
pub struct Push { table: TableId, writer: GenId }                                 // [add] M2 O-D5 first message of edge/
pub struct Landed { seq: u64, files: Vec<FileId> }                                // [add] M3 O-R9
```

- **O-D5: followers.** The coordinator sends each writer its followers. A node gets them in `Lease.followers` (its table's) and in `Followers` on `lease/<gen>` (each other table the lease writes, right after the lease, and every table whenever the set changes). A client gets them in `Reply::Write`. The writer pushes `Rows` on `edge/` to every follower while its PUT runs, then publishes. Followers dedupe by position (§2.6). The rows' `file` field names the file being written, so a follower's dep waits for the commit like any live edge. A follower that joins after the push replays the rows from the store, or over `feed/`. `Notice` carries only versions and file refs, never rows. **K22: edits.** `update`, `delete` and literal sync stay coordinator-side (`edits.rs`). Followers learn them from the round's `Notice` and read the re-inserted rows and voids from the store; edits are rare, so they do not get a push path.
- **O-D4.** A gen's first `Part` (seq 1) always has `round: Now`, so no new field is needed. The intake starts a round on it.
- **O-R9: late checkpoint PUTs.** A `Part` may name files whose PUT has not landed yet: checkpoint blobs in `packs` and `links[].state`. It lists them in `pending: Vec<FileId>` `[add]` M3. The closure treats a pending file as an unmet dep until `Landed{seq, files}` names it. A gen fenced before `Landed` loses that part.
- **O-D1: cell-only rounds.** A round whose table changes are only cell runs and coverage advances `heads.version` in the catalog and writes no Lance manifest, so `heads.lance` stays as it was. Readers open Lance at `lance` and take the cell runs from the catalog `files` at `version`. Restore from a snapshot loses cell-only rounds after it. Their cells recompute as cache misses.

- **K6: one lease type.** `fg-coordinator::Grant` and `Out` are removed. The coordinator builds `wire::Lease`, and the embed passes it by value over the Mem carrier. `Work::Graph` holds fg-logic's `LeaseIr { graph: GraphSpec, run: Vec<Name>, read: Vec<Name> }` `[add]`. fg-model cannot name fg-logic types, so these are canonical bytes. Nodes have no catalog access, so everything a stage reads from the catalog at V travels in `Lease.state` `[add]` M1 (one batched F1/F2 read at planning):
    ```rust
    pub struct LeaseState {
        files: Vec<FileRow>,            // catalog `files` rows of every input table at V: fragments and cell runs with tails;
                                        // this is `engine::Lease.committed` (cell runs are not in manifests, O-D1)
        recipes: Vec<RecipeRow>,        // current recipes of input tables: overlay mask
        coverage: Vec<CoverageRow>,     // coverage of each (table, column, recipe) this lease writes
        cache: Vec<(Key, Vec<RunRef>)>, // per op_key the lease runs (and each kept key): `cache:<op>` key-map runs
        id_runs: Vec<RunRef>,           // `_id` runs of `table` at V, for the node's probe
        keeps: Vec<(Key, Vec<Key>)>,
        chains: Vec<ChainStart> }       // [add] M3 restart point of each stored chain; absent = fresh under a `Lease.blocks` block
    pub struct ChainStart { call_key: Key, block: i64, from: u64 /* decide's From(j) */, links: Vec<LinkRecord> /* stored links k >= from-1, each with its state's span `state_at` */ }
    pub struct RunRef { table: TableId, file: FileId, tail: Range<u64> }
    ```
- **K7: liveness.** Beat every `beat_ms`: 5 s, or 200 ms in test mode. With no Beat for `lease_ttl_ms` (3 beats), the node's gens are fenced. An embedded node shares its coordinator's process and is never partitioned from it, so its TTL is the cluster default (15 s) whatever the commit interval; a stalled beat on a loaded machine fences nothing. TCP keepalive (architecture §4) is only a hint; a `SIGSTOP`ped node still answers probes.
- **Fences are idempotent per generation** `[add]` M1. The intake records each fenced gen, and the coordinator sends at most one `Fence` per gen; a second failure of the same job (two parallel rounds) is a no-op. A node ignores a `Fence` for a gen it does not hold or already stopped.
- **`_id` validation without coordinator memory** `[chg]` M1 (core-model §3 step 4.2). `round::RECENT` (the last 8 rounds' `_id`s held per table) is removed: it is per-row state and is lost on restart. Instead: the node probes the `_id` key map at its lease's V (`LeaseState.id_runs`), refreshed from notices, and records that version in `Ids.probed`; each part's `_id` hashes travel sorted and deduplicated, as an Arrow batch (`Msg::Ids`, below); the round merge-joins the parts against each other, and against the `_id` runs registered after each part's `probed` version, streamed page by page through `keymap::merge_iter`. Nothing is held between rounds.
- **K8: deps.** Part deps stay `Vec<FileId>`. The coordinator classifies each id through the gen that granted it: a `[block, i]` producer, or a re-addressable region.

**Part** (one per `seq` on `publish/<gen>/<table>`):

| Field | Type | Status | MVP |
| --- | --- | --- | --- |
| `generation`, `table`, `seq`, `round` | `GenId`, `TableId`, `u64`, `Round{Interval,Now}` | have | 1 |
| `cells` | `Vec<CellFile{id, fragment, column, op_key, value_type, rows, failed, size, tail}>` | have | 1 |
| `cells[].recipe`, `cells[].refs` | `Key` recipe key (§6); `u64` entries stored as references to other runs (hits) | add | 1 |
| `cells[].reads` | `Vec<FileId>`: the fragment and cell runs read; goes to `coverage.files_read` | add | 1 |
| `files` | `Vec<DataFile{id, rows, size, tail, columns}>` | have | 1 |
| `ids` | `Vec<IdRow{id: Key, pos: Pos, at: Row}>` in JSON meta | have → removed (chg) | 1 |
| (before the part) | `Msg::Ids(Ids{seq, probed: u64})`, body `[id: fixed_size_binary(16), pos: list<int64>, file: uint64, row: uint32]` sorted by `id`, on the same publish stream just before `Part{seq}` | add | 1 |
| `voids`, `deps` | `Vec<(FileId, Vec<u32>)>`, `Vec<FileId>` | have | 1 |
| body `errors` | batch `_id, column, error_type, message, traceback` | have | 1 |
| `errors` columns `op, call, attempts, time` | appended to the body schema (fg.errors) | add | 3 |
| `files[].extra`, `cells[].extra` | `Vec<TailRun{map: MapKind, range: Range<u64>}>`: 1→N cache runs (M3), `index=` (M5) | add | 3 |
| `packs` | `Vec<PackFile{id, size, tail}>`: blob packs | add | 2 |
| `chains` | `Vec<ChainRecord>` (§4 `chains`) | add | 3 |
| `links` | `Vec<LinkRecord>` (§4 `links`) | add | 3 |
| `parents` | `Vec<ParentRecord{call_key, parent: Row, status: Partial(u64) \| Done(u64)}>` | add | 3 |
| `values` | `Vec<ValueRecord{name, op_key, call_key, blob: String}>` | add | 3 |
| `sample` | `Option<String>` provenance of a `limit=` run | add | 3 |
| `pending` | `Vec<FileId>` named here whose PUT has not landed (O-R9) | add | 3 |

**K9: system datasets** (§8 decision 15). Nodes write `errors`, `calls` and `logs` rows as fragments of an ordinary output table (`fg.errors`, `fg.calls`, `fg.logs`) in the same part as the cells they describe, which commits them in the same round (R29: a part covers several tables). No system row passes through the coordinator. `fg.errors` fragments ride `Part::errors`; `fg.calls` rows are a sibling part of the lease (one part per table, bound by mutual deps, §8.19), committed in the same round.

### 2.6 Edges (wire.rs)

```rust
pub struct Feed { table: TableId, consumer: GenId, after: Option<Pos>, columns: Vec<String> } // [add] M2
```

**Live edges are pushed by the writer** (O-D5): a node writing a table, or a client appending to one, opens `edge/` to each follower; `feed/` only replays after a relet. Followers drop positions at or below their read position, so a push racing a replay is harmless. `Rows.batch` columns: `_rowaddr` u64 (memory only), `_id`, `_pos`, `__fg_h`, then the columns read; `Rows.file` is the nearest stored file (the dep). **Retractions into a view** (M3): a deleted or updated row a view read travels as `Rows` whose batch holds the old read columns, `_pos` and `__fg_weight` = −1 (Int8), `file` = its fragment; an update is that −1 batch, then the new rows at +1. The feed builds it with one `tables::take` of the voided addresses at the old version (O(change)); upstream views send −1 rows as they are. A view retracts by `_id`. A row-local view whose rows take that input's `_pos` also takes a bare `Void(ranges)` and, without `UNION ALL`, drops its rows at the positions of −1 rows its SQL drops (an old row read without this job's own cells); another view refuses a bare void ("a void of an input the view takes no _pos from needs −1 rows"). `Mark::Advanced(pos)` goes out at least once per commit interval; `Mark::End` ends a finite producer. An input with `LiveInput.ordered = false` reads in arrival order.

### 2.7 Worker protocol (language-neutral) `[have]`/`[add]`

```rust
pub struct Call { op_key: Key, call_key: Key, seed: u64, lang: String, entry: String,      // [have] M1
                  args: RecordBatch /* body */,                                          // [have]
                  instance: Option<Key>,     // [add] M3 class op / actor: the Init it runs on
                  method: Option<String>,    // [add] M4 actor method
                  streams: Vec<String>,      // [add] M3 stream parameters the worker may Pass over
                  tmpdir: String,            // [add] M5 per-call TMPDIR ("" before M5)
                  bundle: Option<String> }   // the job's bundle file (§6); a pooled worker serves any job
pub struct Init { instance: Key, entry: String, seed: u64, bundle: Option<String> } // [add] M3 body: 1 row of init args (+ __fg_resume)
pub struct Pass { param: String }                                    // [add] M3 worker: a new iter() over `param`
pub struct Input { param: String, pass: u32, end: bool }             // [add] M3 body: rows of that pass
pub struct Yield { row: u32, read: Vec<u64> }      // [add] M3 body: records yielded for arg row; read: rows consumed so far in this pass (plus one once its end was read), per stream param in Call.streams order
pub type Checkpoint = Yield;                       // [add] M3 body: [state: large_binary]; read as in Yield: the link holds exactly these rows
pub type Return = Yield;                           // [add] M3 body: [value]; read as in Yield
pub struct CallStats { worker_s: f64, gpu_seconds: f64, blob_s: f64 } // [add] M3 (gpu_seconds > 0 from M5; blob_s: waits on blob reads, default 0)
pub struct BlobGet { hash: String, at: Option<[u8; 16]>, range: Range<u64> }    // [add] M2; `at`: O-D3, no probe
pub struct BlobInfo { hash: String, at: [u8; 16], len: u64 }                    // [add] M2
pub struct BlobPut { hash: Option<String>, len: u64 }   // body: Batch [data: binary]*; known hash: no bytes
pub struct ActorCall { seq: u64, method: String }       // [add] M4 body: args
```

**Args batch** (K10): one column per IR param, in name order, named by the parameter. The node projects `Column`/`Value` field paths and materialises a `Constant` from its `value`. A `List`/`Map` template is a struct column (fields `0,1,…` or the map keys, metadata `fg.template = list|map`) that the codec rebuilds. Reserved: `__fg_resume` (binary checkpoint, M3), `__fg_rank` (M4).

**Reply shapes.** Each call stream ends with `Mark::End`, or with a single `Error`.

| Op shape | Reply |
| --- | --- |
| 1→1 and `Batch` | `Batch` with column `value`, one row per arg row; may be split over several batches |
| Generators and sources | `Yield{row}`* |
| A resume-type yield | `Yield` (the row), then `Checkpoint` (its codec bytes; equal state gives equal bytes) |
| A generator's or reduce's return value | `Return` |
| Stream params | read with `Pass` / `Input` |

`Stats` comes last, before `Mark::End`. In a call of several rows (parents) a row running past 200 ms makes the worker give up the rows after it, which it never starts: `Gave(k)`, sent once; the node calls rows `k..` elsewhere and the call's reply covers rows `..k`. The node never hands a row on its own, so each row runs once. A call of several rows reads each stream once: later passes replay the first (each pass is the input at the lease version), and its rows send no `Return`. An actor stream gets every queued `ActorCall` at once (up to 64); the worker runs each up to the op's `retries` attempts, each ending with `Stats` (alone for a raised attempt it runs again), the last raised one with `Error`.

**Process contract.** Environment `FG_WORKER_LINK` `[have]`; `count=N` ranks add `RANK`, `WORLD_SIZE`, `LOCAL_RANK`, `PEERS`, `MASTER_ADDR`, `MASTER_PORT` (M4). Capture marks `\x1ffg <call_key> start|end\n` on fds 1 and 2 `[have]` attribute log lines (fg.logs, M3). Seeds from `Call.seed` / `Init.seed` (§6) `[have]`.

**Device refs** (M5): a tensor column holds `uint64` ref ids (field metadata `fg.device=1`); one `Device(DeviceRef)` per id precedes the batch on the same stream; the reader sends `Release(id)` when done, and closing the stream releases every ref.

## 3. Graph IR (fg-logic `ir.rs`) — the bytes of `Rpc::Run`/`Diagram`/`ActorOpen`

```rust
pub struct GraphSpec { nodes: BTreeMap<Name, Node> /* JSON: [name, node] pairs */, targets: BTreeSet<Target>, // [have]
                       groups: BTreeMap<String, BTreeSet<Name>> } // [add] M3 fg.graph groups; JSON [[name, [members…]]…] after targets, omitted when empty
pub enum Name { Column { table: String, column: String }, Writer { table: String, source: String },
                View(String), Value(String),                     // [have]
                Rows(String),                                    // [add] M3 output table of a row-producing op
                Actor(String) }                                  // [add] M4
pub enum Node {
    Column { op: OpSpec, params: BTreeMap<String, Param>, constants: Key, store: Store }, // [have] Python; Rust [chg] from args
    Writer { column: Option<String> },                           // [have] unit → [chg] M3 column writers
    View { sql: String, params: String /* canonical JSON */ },   // [have] sql → [chg] M3 params
    Value { op: OpSpec, params: BTreeMap<String, Param>, constants: Key }, // [chg] M3 was `reads`; constants as in Column
    Rows { op: OpSpec, params: BTreeMap<String, Param>, constants: Key,
           over: Option<String> /* driving table of row params */, id_field: String /* key= */,
           by: Option<String> },                                 // [add] M3 (by: M4)
    Actor { op: OpSpec, params: BTreeMap<String, Param> /* init */, constants: Key }, // [add] M4
}
pub enum Param {
    Column { column: String, fields: Vec<String> },             // [have] a column of the node's table
    Value { value: String, fields: Vec<String> },               // [have] a Value node
    List(Vec<Param>), Map(BTreeMap<String, Param>),             // [have] templates holding columns
    Constant { hash: Key, value: String /* hex codec IPC */ },   // [chg] code has Constant(Key)
    Stream { table: String, column: Option<String>, fields: Vec<String> }, // [add] M3
    Result { table: String, fields: Vec<String> },              // [add] M3 Table.result()
    Secret(String),                                             // [add] M2 fg.secret(name)
}
pub enum Store { Stored, Unstored }                             // [have]
pub enum Target { Column { table: String, column: String }, Table(String), Value(String) } // [have]
pub struct OpSpec { name: String, op_key: Key, lang: String, entry: String,  // [have]
                    exec: Exec,                                 // [add] M3
                    init: BTreeMap<String, Param> }             // [add] M3 class op init args (omitted when empty); the node sends them as `Init`, `Call.instance` = cell_key(op_key, init constants)
pub struct Exec { retries: u32, timeout_ms: Option<u64>, concurrency: u32, batch: Option<BatchSpec>,
                  profile: Option<String> }                      // never keyed
pub struct BatchSpec { max_items: u32, max_cost: Option<f64>, cost: Option<String>, max_wait_ms: u32 }
pub struct LeaseIr { graph: GraphSpec, run: Vec<Name>, read: Vec<Name> } // [add] M1
```

**Canonical bytes.** `encode` writes serde_json; `decode` refuses non-canonical bytes `[have]`. Map keys sort by UTF-8 bytes, which is the order of Python's `sorted()` on `str`. Python's `_NAMES` order is Column 0, Writer 1, View 2, Value 3, Rows 4, Actor 5, matching the derived `Ord`. An unstored column is named `"_" + hex(derive("fg-unstored", op_key, constants, canonical params JSON))` `[have]`, the params JSON taken with each `Constant` reduced to `{"Constant":{"hash":…}}` so that `value` (K11) never enters a name. P lands this with `value`; today `value` is `""` and the name hashes it. Golden: `fg-logic/src/tests/testdata/ir.json` `[have]`. A Rust test writes it, and `python/tests/test_bind.py` compares its own bytes to it; C0 adds a vector for each new variant.

**Selection** (`GraphSpec::select`) `[have]`: targets run; an unstored prerequisite runs inside its consumer; an unlisted stored producer is read. `deps` of a column: the columns and values it names; of a writer: the rows of its source; of an expansion `Rows{over: Some(t)}`: the writers and view of `t`, the columns of `t` and values it names, and its stream tables `[chg]` M3; of any other op: its stream tables. `[add]` M3 **groups**: inside the group of a selected member, its deps run even when stored, and a member column also runs its table's writers and view in the group (`view::expand_groups`); a group's other outputs do not run. `diagram` reads the groups from the IR.

**Choices.** **K11: constant values in the IR.** The worker needs the constant values: the bundle holds code, not call-site values. `value` is the codec's IPC encoding of a one-row column, and it never enters a key: `hash` does. **K12: callable `cost=`.** The client rewrites it as an unstored column, and `BatchSpec.cost` names that column. **K13: `Table.of(T)`.** The client sends `View{sql: "SELECT _id, \"<field>\", … FROM <t> WHERE __fg_type = '<codec tag>'"}` with the dataclass's fields (`*` for another type). `__fg_type` is the internal column the node fills from each yield's record type. In this view alone, a field no yield has brought yet plans as NULL (the table is the union of its types' fields); another view naming a column its input lacks is refused. **K14: rank count.** `count=N` is the `WorkerDef.count` of the op's worker when the op has stream params and no `by`. The coordinator folds N into the group key (§6).

| Op shape (definitions.md) | IR | Driver: split / region / cache / exec | MVP |
| --- | --- | --- | --- |
| 1→1 row, `Batch`, async `concurrency` | `Column` | Cell: PerRow / Cell / Cells / Worker | 1 (Batch 3) |
| 1→N expand | `Rows{over: Some}` | Cell: PerRow / Children / Entries / Worker | 3 |
| row + stream | `Column` or `Rows` with a `Stream` param | Cell: PerRow / Cell or Children / Cells + Chain | 3 |
| source | `Rows{over: None}`, no stream params | Range: Single / Range / Chain / Worker | 3 |
| N→1 reduce, N→M stream | `Value` / `Rows` with `Stream` params | Range: Single / Range / Chain / Worker | 3 |
| `by=` | `Rows{by: Some}` | Range: Bucket(by, P) / Range / Chain per bucket | 4 |
| `count=N` | `Rows`, plus `WorkerDef.count` | Range: Group(N) / Range per rank / group chain | 4 |
| row-local view, `Table.of`, writers | `View` (classified), `Writer` | Cell: PerRow / Cell or Writer / View / Sql | 3 |
| set-based view, live Z-set | `View` (classified) | Range: Bucket(group, P) / Table / View / Sql | 3 (live 4) |
| Values | `Value`; read by `Param::Value` | Range: Single / — / Chain / Worker | 3 |
| `.result` | `Param::Result` | reads `values` | 3 |
| actors | `Actor`, in `ActorOpen` | Range: Single / Range(session) / none / Actor | 4 |
| loops | none; fg-logic finds SCCs | one stage set, one chain | 4 |
| `follow`, `keep`, `refresh`, `limit` | `RunOptions` (not in `GraphSpec`) | `LeaseOptions` | 3 (follow 4) |

## 4. Catalog schema (fg-model `sql/sqlite.sql` = `sql/postgres.sql`, rows in `record.rs`)

Types: `I` is INTEGER (SQLite) or BIGINT (Postgres), `T` is TEXT, `B` is BOOLEAN; `?` marks a nullable column; times are µs `I`.

- **K15: one catalog per coordinator.** Every name is scoped by `project_id`; local mode has one project row.
- **K16: chains and links are catalog rows.** There is one row per stateful call and one per checkpoint; none is per data row. F3/F4 are then catalog queries. Per-batch call timing goes to the Lance `calls` dataset.

| Table | Columns (key **bold**) | Status | MVP |
| --- | --- | --- | --- |
| `tables` | **id** I, name T, kind T, defined I; + project_id I, store T?, doc T?, index_cols T (JSON), disk_cache B, owner T? (token id/org), definition T? (view SQL / actor op JSON), dropped I?; + literal T? (O-D9 digest `keys::literal_digest`; an equal digest makes `table()` sync 0 G) | have / add | 1 / 1–2 |
| `heads` | **table_id**, version; + lance I (O-D1 the Lance version under `version`) | have / add | 1 |
| `versions` | **table_id, version**, job T?, committed, rows; + lance I (O-D1); + kind T (job\|edit\|restore\|system), round I? | have / add | 1 / 2 |
| `recipes` | **table_id, column_name, op_key**, job T?, defined, args T (JSON); + recipe T (recipe key, §6); key becomes **table_id, column_name, recipe**; + removed I? (`del t[c]`, drop) | have / chg / add | 1 |
| `jobs` | **id** T, name?, status, submitted, started?, finished?, git_commit?, git_dirty_hash?, bundle? (blob hash, 64 hex), client_host?, pinned; + project_id I, ir T (blob hash of `Submit`), targets T, inputs T, options T, workers T (JSON), error T?, progress T? (final counts JSON, C item 5) | have / add | 1 |
| `files` | **id** (global), table_id, fragment, column_name?, op_key?, value_type? (the Arrow Field as JSON, arrow-schema `serde`: metadata at every depth; `DataFile.columns` and `CellFile.value_type` likewise; parsed by `validate::value_type`), version, rows, tail_start, tail_end; + size I, retired I? (first version without it), extra T (JSON `TailRun`s) | have / add | 1 / 2/3/5 |
| `coverage` | **table_id, fragment, column_name**, op_key, files_read, sample?; + recipe T: coverage holds for a recipe key, not an op key | have / chg | 1 |
| `counters` | **name**, next: `jobs`, `gens`, `files`, `blocks/<table id>`; + `rounds`, `calls`, `tables` | have / add | 1/2 |
| `projects` | **id** I, org T, name T, store T, created I, opened I?; unique(org, name) | add | 2 |
| `ops` | **op_key**, name, code_hash, packages?, reaches?, init?, args?, defined_in_job?, doc?, defined | add | 1 |
| `keeps` | **op_key, kept_key**, defined | add | 3 |
| `writers` | **table_id, name**, rank I (unique per table, never reused), source T, column T?, defined, dropped I? | add | 3 |
| `chains` | **call_key**, table_id, op_key, block I, kind T (source\|stream\|bucket\|group\|loop\|actor\|view), status T (open\|returned\|failed), links I, job, seed I | add | 3 |
| `links` | **call_key, k**, key, prev_state, state? (checkpoint blob), state_at? (its span, `formats::blob_at`), input_digest, read_version, read_end T (last position read), reads T (JSON `[{producer, lo, hi, end}]`), rows T (JSON `[{file,row,n}]`), job, committed; index(call_key, read_end) | add | 3 |
| `values` | **project_id, name**, op_key, call_key, blob T, job, committed | add | 3 |
| `packs` | **id** I, table_id I?, size, tail_start, tail_end, version | add | 2 |
| `runs` | **map** T (`id:<t>` \| `cache:<op>` \| `blob` \| `index:<t>.<col>`), **id**, tier I, keys I, tail_start, tail_end, retired? | add | 5 |
| `nodes` | **id** T, host, labels T, cpu R, gpu R, memory T, budget T, version, token T, started, seen, alive B | add | 2 |
| `workers` | **node_id, process**, name, env?, cpu, gpu, memory, ops T, transport, started, alive, status, reason? | add | 2 |
| `tokens` | **id** T, kind T (client\|node\|owner), org?, hosts T, policy?, secret_hash T, created, revoked? | add | 2 |
| `secrets` | **org, name**, sealed BLOB, version I, created | add | 2 |
| `stores` | **org, target**, endpoint?, region?, access_key?, secret_sealed?, allow_http B, is_default B | add | 2 |
| `edges` | **job, upstream, downstream**, op?, label T, rows_in, queued, read, starved_s, saturated_s, blocked_s | add | 5 |
| `meta` | **key** T, value T: snapshot seq, owner id, cluster version | add | 5 |

Rows of the new tables are in fg-model `fleet.rs` (`Project`, `Op`, `Keep`, `Writer`, `Chain`, `LinkRow`, `ValueRow`, `Pack`, `Run`, `Node`, `Worker`, `Token`, `Secret`, `StoreRow`, `Edge`, `Meta`). Every row type implements `record::Record {TABLE, KEY}`; `record::Query {filter, binds, order, limit}` is the generic read. New columns of the MVP-1 tables have defaults, and the MVP-1 row structs gain their fields when their owner switches behaviour.

**Lance system datasets.** Each is a table of kind `system` written through publish: `calls` (fg.calls columns minus `cursor`), M3; `logs` (fg.logs), M3; `errors` (fg.errors), M1. `errors` is read by the system provider `[add]`: `fg-embed/tests/foreign_worker.rs` already queries `fg.errors`.

System tables are generic-provider queries over these rows (`system.rs` `TABLES` `[have]` for versions/recipes/tables/jobs). Adding the rest needs no pyi change: their columns are in `contract/system-tables.md`.

**Row columns of user tables.** fg-model defines their Arrow types once `[add]`:

| Column | Arrow type |
| --- | --- |
| `_id` | utf8 |
| `_pos` | list<int64> (nullable items, as `pa.list_(pa.int64())`; values never null) |
| `_job` | utf8 |
| `_parent` | utf8 (parent `_id`) |
| `_call` | utf8 |
| `_cursor` | struct<table: utf8, version: uint64, pass: uint32, offset: uint64> **K17** |
| `_source` | utf8 (writer name) |
| `__fg_h` | fixed_size_binary(16) |
| `__fg_type` | utf8 |

`_rowaddr` (u64) and `__fg_weight` (i8) never reach storage.

## 5. Crate public APIs

### 5.1 fg-store

Modules `[have]`: `objstore`, `tables`, `cellrun_io`, `keymap`, `catalog`, `sql`, `system`, `schema`, plus the private `commit`, `overlay`, `functions`. New `[add]`: `blobs`, `keep`, `compact`, `index`, `gc`, `classify`, `auth`, `seal`, `serve`, `snapshot`, `lease`.


Kept as they are `[have]`: `Store::{new, with_disk_cache, keep_local, table_path, put, sink, get}`, `stage::retry` (writes through `Store::outage`), `window`, `pieces`, `DiskCache`; `write_fragment`, `scan`, `fragment_rows(store, t, lance, fragment, files, recipes, columns: Option<&[String]>)` (no catalog, `_rowaddr`; `None` = every column), `FileRef.extra: Vec<TailRun>` (stored as `files.extra`), `addressed`, `by_id` (wip: `_id` probes), `diff`, `id_keys`, `file_path`; `commit(&Store, &Catalog, &[Change])`, `reinsert(..., Reinsert)` (`Carry`); `CellWriter::{new, push, round}`, `cellrun_io::{write, read, cell, gather, coverage}`; `keymap::{lookup, probe, cache_runs, tiers, merge}`; `sql::{rewrite, context, query, query_with}`, `Params`; `system::{schema, rows}`; the `Catalog` methods listed in §4's MVP-1 rows.

```rust
// catalog.rs (S-cat)
impl Catalog {
    pub async fn connect(url: &str) -> Result<Catalog>;                     // [add] M2 sqlite://… | postgres://…
    pub async fn commit(&self, round: &RoundRecord) -> Result<()>;          // [chg] M2 Advance list → RoundRecord
    pub async fn chains(&self, keys: &[Key]) -> Result<Vec<Chain>>;         // [add] M3 F3, one query
    pub async fn link_at(&self, call: Key, producer: u32, pos: &Pos) -> Result<Option<LinkRow>>; // [add] M3 F4; links.read_end = records::pos_key(pos)
    pub async fn keeps(&self, op: Key) -> Result<Vec<Key>>;                 // [add] M3
    pub async fn rank(&self, t: TableId, writer: &str) -> Result<i64>;      // [add] M3 allocate-or-get
    pub async fn rows<R: records::Row>(&self, q: Query) -> Result<Vec<R>>;  // [add] M2 generic S1 read; Row = Record + Values + FromRow (both backends)
    pub async fn put<R: records::Row>(&self, rows: &[R]) -> Result<()>;     // [add] M2 generic upsert
    pub async fn delete<R: records::Row>(&self, q: Query) -> Result<u64>;    // [add] M5 generic filtered delete (secret rm, store unset, project rm); no filter = Invalid
}
pub struct RoundRecord { round: u64, advances: Vec<Advance>, chains: Vec<Chain>, links: Vec<LinkRow>,
    values: Vec<ValueRow>, packs: Vec<Pack>, swaps: Vec<Swap>, retired: Vec<(TableId, FileId)> } // [add] M2–M5
// tables.rs / commit.rs (S-data)
pub async fn take(store: &Store, t: TableId, v: u64, rows: &[RowAddr], columns: &[&str]) -> Result<RecordBatch>; // [add] M3 Z-set −1, by= routing
pub async fn scan_after(store: &Store, t: TableId, v: u64, after: Option<&Pos>, columns: &[&str])
    -> Result<BoxStream<'static, Result<RecordBatch>>>;                     // [add] M2 feeds (committed part)
pub async fn version_diff(store: &Store, t: TableId, from: u64, to: u64) -> Result<VersionDiff>; // [add] M3 F4; from/to are Lance versions
pub struct VersionDiff { deleted: Vec<(RowAddr, Pos)>, added: Vec<FileId> } // cell runs between two versions come from LeaseState.files (O-D1: not in Lance manifests)
// blobs.rs (S-data, M2)
pub struct PackWriter;  impl PackWriter { pub fn new(id: FileId) -> Self;
    pub fn push(&mut self, hash: Key, bytes: Bytes) -> Option<Bytes /* own pack if > 4 MiB */>;
    pub async fn finish(self, store: &Store) -> Result<PackFile>; }
pub async fn locate(store: &Store, runs: &[Run], hashes: &[Key]) -> Result<Vec<Option<Span>>>;
pub async fn read(store: &Store, span: Span, range: Range<u64>) -> Result<Bytes>;  // 256 KiB read-ahead
// keep.rs (S-data, M3): overlay key sets and recipe masks
pub fn mask(recipes: &[Recipe], keeps: &BTreeMap<Key, Vec<Key>>) -> Vec<(String, Vec<Key>)>;
// compact.rs, index.rs, gc.rs (S-data, M5)
pub async fn compact(store: &Store, t: TableId, v: u64, frags: &[File], ids: Range<u64>) -> Result<Compacted>; // Compacted{written: Vec<FileRef>, replaced}; C commits Change{files: written} with RoundRecord.retired = replaced, and that round's manifest is a Lance Rewrite
pub fn index_keys(col: &dyn Array) -> Result<Vec<Option<Key>>>; // None: a null, not indexed; index::find looks keys up (no range queries)
pub async fn sweep(store: &Store, catalog: &Catalog, plan: &GcPlan) -> Result<GcReport>;
pub fn merge_iter<P: Payload>(store: &Store, runs: Vec<Run>) -> BoxStream<'static, Result<(Key, P)>>;  // keymap.rs [add]
// classify.rs (S-cat, M3)
pub fn classify(plan: &LogicalPlan) -> ViewClass;  // RowLocal{driving: Vec<String> (one per UNION ALL arm), lookups: Vec<String>} | SetBased{groups} | Refused(String)
pub fn view_reads(sql: &str, ctx: &SessionContext) -> Result<BTreeSet<String>>;
// auth.rs, seal.rs, serve.rs (S-cat, M2)
pub fn authorize(grant: &Grant, req: &Access) -> Result<()>;   // Grant{id, kind, org, hosts, policy}; Access: Connect{cert, host} | Sql{org, shared} | Job{org} | Blob{org, shared} | Actor{org} | Write{org, owner} | Run{org, op} | Admin
pub fn seal(key: &[u8; 32], plain: &[u8]) -> Vec<u8>;  pub fn unseal(key: &[u8; 32], sealed: &[u8]) -> Result<Vec<u8>>;
pub async fn serve_sql(store: &Store, cat: &Catalog, grant: &Grant, q: &str, p: &Params, leases: &[NodeLease], pending: &[(TableId, String, Key)]) -> Result<BoxStream<'static, Result<RecordBatch>>>; // scopes fg.projects/fg.nodes to a non-owner grant's org; pending (table, column, op key): unstored client definitions, current for this query only
pub struct NodeLease { pub node: String, pub org: String, pub project: String, pub job: JobId, pub generation: u64, pub sets: Vec<LeaseSet> } // serve.rs: C's live leases, fill fg.nodes.leases, never stored
pub struct LeaseSet { pub set: String, pub lo: u32, pub hi: u32 }
pub async fn serve_blob(store: &Store, grant: &Grant, org: &str, at: Span, r: Range<u64>) -> Result<BoxStream<'static, Result<Bytes>>>; // at: the pack span (O-D3)
// lease.rs, snapshot.rs (S-cat, M5)
pub async fn acquire(store: &Store, holder: Holder, force: bool) -> Result<StoreLease>;  // _coordinator.lock, TTL 30 s; Holder{id, addr, clock}
pub async fn snapshot(cat: &Catalog, store: &Store, seq: u64) -> Result<()>;
pub async fn restore(store: &Store, dir: &std::path::Path) -> Result<Option<std::path::PathBuf>>;
pub async fn recover(cat: Catalog, store: &Store, newest: Option<Newest>) -> Result<Catalog>;  // an empty SQLite catalog: restore the head, then reconcile
pub async fn reconcile(store: &Store, cat: &Catalog) -> Result<u64 /* rounds re-adopted */>; // reconcile.rs; O-D11: HEADs every file of each adopted round; a missing file stops adoption at that round
impl Store { pub async fn head(&self, path: &Path) -> Result<Option<u64 /* size */>>; }   // [add] M2 objstore.rs (S-data)
```

### 5.2 fg-link

`[have]`:
- `pair(Carrier)`, `Link::{dial, open, accept}`, `Listener::{bind, accept}`;
- `Stream::{name, credit, send, recv, close, fail}`;
- `Faults::{inject, clear, held}`, `Fault::{Hold, Cut, Delay}`;
- `STREAM_CREDIT`, `WORKER_ENV`, `copied_bytes`.

```rust
pub enum Carrier { Mem(Faults), Unix, Memfd, Tcp(Tls) }                    // [chg] M2 adds Tcp
pub struct Tls { ca: Vec<u8>, cert: Vec<u8>, key: Vec<u8>, remote: bool, token: Option<String> }
impl Link { pub async fn dial_tcp(addr: &str, tls: Tls) -> Result<Link>;    // [add] M2 keepalive per architecture §4
            pub fn peer(&self) -> Peer; }                                   // [add] M2 Peer{token: Option<String>, addr}
impl Listener { pub async fn bind_tcp(addr: &str, tls: Tls) -> Result<Listener>; } // [add] M2
pub async fn relay(a: Stream, b: Stream) -> Result<()>;                     // [add] M2 coordinator relay
impl Stream { pub fn hold_device(&self, id: u64); pub async fn released(&self) -> Vec<u64>; } // [add] M5
```

### 5.3 fg-node

```rust
pub struct NodeConfig { store: Store, launchers: Vec<Launcher>, id: String, labels: Vec<String>,
    memory: Option<u64>, dir: PathBuf /* envs, bundles, tmp */, policy: Option<Policy>, backoff: Backoff } // [add] M1
impl Node {
    pub fn new(config: NodeConfig) -> Result<Node>;                                 // [chg] was (store, launchers, interval, backoff)
    pub async fn serve(self: Arc<Self>, coordinator: Link) -> Result<()>;           // [add] M1 node/, lease/, publish/, notice
    pub async fn serve_data(self: Arc<Self>, peers: Listener) -> Result<()>;        // [add] M2 edge/, blob/, actor/, rpc/ SQL
}
pub fn check() -> Vec<String>;                         // [add] M2 `fg node --check`: missing dependencies
pub struct Launcher { pub lang: String, pub argv: Vec<String> }  impl Launcher { pub fn python(i: &str) -> Launcher } // [have]
```

`Node::run(Lease, mpsc::Receiver<Msg>, Stream, mpsc::Sender<Msg>)` `[have]` becomes `pub(crate)`.

**Node writes (N-cell, `publish.rs`)** `[chg]` M1:
- `Publisher` is the only module that fills a `Part`. `Publisher::rows(store, batch)` writes a fragment with `tables::write_fragment` (its `_id` run in the tail), adds a `DataFile` to `files`, and adds the rows' `_id` hashes (`tables::id_keys`, sorted and deduplicated by `fg_logic::commit::dedupe`) to the part's `Msg::Ids` batch.
- `Publisher::write(store, run, refs)` calls `cellrun_io::write_with_refs` `[have]`. A cache hit is stored as a `Ref { table, file, row }` to the run that holds the value, never as a copy of it.
- The Cell driver (`cell.rs`) and the engine send `Computed` cells for misses and `Ref`s for hits; `Sink::cells` takes both. Hit values are read only when a downstream stage needs them.
- `Lease`'s first part has `round: Now` (O-D4).
- The lease gives up waiting on the coordinator (acks, window room, id refills) after `Config.lease_deadline` (§1), not `Backoff.deadline` `[chg]`.

**Internal contracts between node packages** (frozen like the rest):

```rust
// engine.rs (N-cell): every driver
pub(crate) trait Driver: Send {
    fn inputs(&self) -> Vec<InputSpec>;                         // tables read, ordered flag, columns
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>>; // Rows/Void/Mark
    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>>;            // commit interval
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>>;
}
pub(crate) struct Sink; // rows(batch) · cells(CellRun) · void(fragment, offsets) · link(LinkRecord) · chain(ChainRecord)
                        // · parent(ParentRecord) · value(ValueRecord) · error(batch) · downstream(Msg)
// procs.rs (N-host): calls for every driver
pub(crate) struct Slots; impl Slots { pub(crate) async fn call(&self, call: Call) -> Result<CallStream>; }
pub(crate) struct CallStream; impl CallStream { pub(crate) async fn send(&self, m: Msg) -> Result<()>;
                                                 pub(crate) async fn recv(&self) -> Result<Option<Msg>>; }
pub(crate) fn build(lease: &Lease, ir: &LeaseIr) -> Result<Vec<Box<dyn Driver>>>; // engine.rs: Cell/Range/View by OpPlan
```

### 5.4 fg-coordinator

```rust
pub struct Config { commit_interval: Duration, window: u64, beat: Duration, lease_ttl: Duration } // [chg] + beat, lease_ttl
impl Coordinator {
    pub async fn open(store: Store, catalog: Catalog, config: Config) -> Result<Coordinator>; // [chg] no Out receiver
    pub async fn serve_client(&self, link: Link) -> Result<()>;                // [add] M1 rpc/*, notice
    pub async fn serve_node(&self, link: Link) -> Result<()>;                  // [add] M1 node, lease/*, publish/*
    pub async fn control(&self, rpc: Rpc, rows: Vec<RecordBatch>) -> Result<ControlAnswer, ControlError>; // [have]
    pub async fn wait(&self, job: JobId) -> Result<JobState>;  pub async fn cancel(&self, job: JobId); // [have]
    pub async fn shutdown(self) -> Result<()>;                                 // [add] M2 releases the store lease
}
pub async fn serve(c: Coordinator, clients: Listener, nodes: Listener) -> Result<()>; // [add] M2 `fg server`
```

`publish` and `ended` become `pub(crate)` `[chg]`; `Out` and `Grant` are removed (K6).

**K22: the seal key** `[add]` M2. `Config.seal_key: [u8; 32]` seals secrets and store credentials (`seal.rs`). `fg server` and fg-embed (A) read it from the file `FG_SEAL_KEY_FILE`, default `$XDG_CONFIG_HOME/fieldgraph/seal.key` (`~/.config/…`), and create it (32 random bytes, mode 0600) when missing. It never enters the store, the catalog or a snapshot (design.md: recovery publishes no plaintext secret key); a new coordinator host gets it from the operator or a join token's encrypted bootstrap. Owner may override.

**Failure records in the round** `[chg]` M1. `round.rs` calls `jobs::errors(store, catalog, blocks, &[(JobId, &RecordBatch)], op)` `[have]` on the round's `Part.errors` bodies before `tables::commit`, and pushes the `Change` it returns (the `errors` system table) into the same commit. A round's errors become visible with its data, or not at all. `control::{retry, scale, drain, doctor}` are M5 and `pub(crate)`, reached through `control`.

### 5.5 fg-embed (pinned by `crates/fg-embed/tests/*.rs`)

```rust
pub struct Config { pub store: Store, pub catalog: Catalog, pub launchers: Vec<Launcher>,
                    pub commit_interval: Duration, pub nodes: usize /* [add] M2 fencing.rs */ }
impl Config { pub fn new(store: Store, catalog: Catalog) -> Config; }
impl Embed {
    pub async fn open(config: Config) -> Result<Embed>;                      // first opener hosts; later ones dial the socket
    pub async fn define(&self, table: &str, rows: RecordBatch) -> Result<()>;
    pub async fn update(&self, table: &str, id: &str, row: RecordBatch) -> Result<()>; // pinned by tests/commit.rs
    pub async fn sql(&self, q: &str) -> Result<Vec<RecordBatch>>;
    pub async fn get(&self, table: &str, column: &str) -> Result<ArrayRef>;
    pub async fn run(&self, g: &GraphSpec) -> Result<JobId>;
    pub async fn wait(&self, job: &JobId) -> Result<JobState>;
    pub async fn rpc(&self, rpc: Rpc, rows: Vec<RecordBatch>) -> Result<(Reply, Vec<RecordBatch>)>; // [add] M1
    pub fn faults(&self, node: usize) -> Faults;                             // [add] M2 cut one node's link
    pub fn links(&self) -> Faults;                                           // pinned by tests/commit.rs (M1 node link)
}
```

### 5.6 `fieldgraph._native` (fg-py)

All of these are `[add]` M1 unless marked otherwise. Arguments and results are Arrow (C stream interface), `str`, `bytes` or JSON-able dicts, never bind objects.

`python/fieldgraph/project.py` and `bind.py` already call 22 names: `Runtime`, `Client`, `declare`, `define_writer`, `sync`, `define_view`, `run`, `diagram`, `job_status`, `drop`, `rename`, `gc`, `sql`, `get`, `actor_call`, `actor_stop`, `wait`, `cancel`, `progress`, `logs`, `pin`, `delete_recipe`, `rename_column`, `append`/`update`/`delete` (through `_edit`), and `worker_link`.

```text
class Runtime(name: str, store: str | None)              # local; Client(name, cluster, store) M2, same methods
  declare(name, options: dict) / sync(name, rows: RecordBatch, blobs: dict[str, str], options: dict)
  define_writer(name, source: str, column: str | None, options)       # [chg] project.py passes the object
  define_view(name, sql, params: dict)
  append(name, rows: RecordBatch, blobs) / update(name, row_id, row: RecordBatch, blobs) / delete(name, row_id)
                                                                      # [chg] bind.py passes raw values; Python encodes
  delete_recipe(table, column) / rename_column(table, old, new) / rename(old, new) / drop(name)
  run(ir: bytes, workers: list[dict], options: dict, meta: dict) -> str     # [chg] workers: op names, not Op objects
  diagram(ir: bytes) -> dict                                              # M5
  job_status(id) -> str / wait(id, timeout: float | None) -> str / cancel(id) / pin(id)
  progress(id) -> Iterator[RecordBatch] / logs(id, op: str | None, follow: bool) -> Iterator[str]   # M5 / M3
  gc(target: str | None) -> dict                                          # M5
  sql(query, params) -> Iterator[RecordBatch]
  get_column(table, column) -> ChunkedArray / get_value(name, fields) -> RecordBatch / get_blob(hash) -> str
                                                                      # [chg] replaces get(ref) (M1 / M3 / M2)
  actor_call(name, ir: bytes, method, args: RecordBatch, idle_s) -> NativeFuture{result(timeout)}  # M4
  actor_stop(name)                                                        # M4
  blob_open(hash) -> BlobReader{size, read(n), seek(off)}                 # M2, used by the blob Path
worker_link() -> {accept() -> (recv() -> memoryview, send(bytes)) | None} # one pair per call stream
PlanningError(ValueError), FieldgraphError(Exception)                     # the native module defines them
```

Native code raises `fieldgraph.project.RecipeConflict`, `VersionGone` and `PermissionDenied`, and `KeyError` for not found.

## 6. File and key formats

| Format | Rule | Owner | Golden | Status |
| --- | --- | --- | --- | --- |
| Ids | `job-<n>`, `call-<n>`, `g<n>`, `f<n>`, `c<n>`; decimal, no leading zeros; blob packs `p<n>` | fg-model `ids.rs` | `tests/ids.rs` | have (`p<n>` add M2) |
| Key | first 16 B of BLAKE3(tag, parts), each framed u32 LE len | `ids.rs`, `walker.derive` | `keys.jsonl` | have |
| Domains | `fg-op`, `fg-cell`, `fg-id`, `fg-stamp`; + `fg-link`, `fg-input`, `fg-index` | `ids.rs` | `keys.jsonl` | have / add M3 |
| `op_key` | derive(Op, [code digest, lock bytes, shape bytes]) | `keys.rs`, `walker.op_key` | `keys.jsonl` | have |
| shape bytes | `[class ]row\|expand[ key=K][ stream=a,b][ resume=r]`, + ` by=<col>` **K18** (by changes results), + ` name=<name>` for an explicit `name=` (an op's identity in `fg.ops`; `name=None` is the qualname the code walk covers), so two named ops of one function are two calls with their own seeds | `bind.py` | `test_walker.py`, `keys.jsonl` | have / add M4 / add M3 |
| lock bytes | sorted `name==version\n` of reached packages, from the worker lock | `walker.lock_bytes` | `test_walker.py` | have |
| constants | `walker.value_hash([(param, marker)…])`, domain `fg-value` | `bind.py` | `test_bind.py` | have |
| argument hash | `value_keys` (logical value; module doc of `keys.rs`) | `keys.rs`, `codec.value_keys` | `keys.jsonl` `value` | have |
| `cell_key` / call key | derive(Cell, [op_key, constants, param keys in name order, template leaves in order]); `constants` is the IR node's `constants`; `Stage.constants` `[have]` exists but `Stage::new` leaves it empty, so N-cell fills it from the lease IR `[chg]` | `keys.rs` | `keys.jsonl` | have |
| recipe key | derive(Recipe `fg-recipe`, [op_key, constants]): identity of a recipe, its coverage and its cell runs (overlay mask). Changing a constant changes it; renaming an input column does not. With `keep`, the accepted set is the recipe key of each kept op key with the same constants | `keys.rs` | `keys.jsonl` | add M1 |
| stream param key | derive(Cell, [`table`, table id u64 LE, column or empty]) **K19**; a per-row or 1→N call keys each cell on it at the version read: derive(Cell, [stream key, `at`, version u64 LE]) (`stream_key_at`), and its coverage holds its recipe as read: derive(Cell, [`read`, recipe key, each such stream key]) (`recipe_at`; the recipe key itself when it reads no stream); a 1→N op's also takes, after those, the current recipe key of each computed input column it reads, by column name (`read_recipes`), so redefining one re-opens its expansion at the same Lance version; chains keep the plain key | `keys.rs` | `keys.jsonl` | add M3 |
| bucket / group key | derive(Cell, [call key, `bucket`, b u32 LE]); derive(Cell, [call key, `ranks`, N u32 LE]) **K19** | `keys.rs` | `keys.jsonl` | add M4 |
| link key | derive(Link, [op_key, state digest of k−1 (link 0: call key), input digest]) | `chain.rs` | `keys.jsonl` | add M3 |
| state digest | first 16 B of the checkpoint blob hash; no checkpoint: derive(Link, [`none`]) | `chain.rs` | `keys.jsonl` | add M3 |
| input digest | BLAKE3 under `fg-input`, in read order: per row, producer u32 ‖ `__fg_h` ‖ read cell keys; per end, `0xFFFFFFFF` ‖ producer ‖ `_pos` i64s; then `limit` u64; first 16 B **K20** | `chain.rs` | `keys.jsonl` | add M3 |
| row stamp `__fg_h` | editable/append: derive(Stamp, [block i64, i u64]); 1→N child: derive(Stamp, [parent call key, i]); chain yield: derive(Stamp, [prev link key, running input digest, i]); a 1→1 cell is named by its cell key | `keys.rs` | `keys.jsonl` | add M1 / M3 |
| `_id` hash | derive(Id, [utf8 id]) | `tables::id_keys` (move to `keys.rs`) | `keys.jsonl` | have |
| seed | first 8 B LE of BLAKE3(`fg-seed` ‖ key), unframed; rules in core-model §5 | `keys.rs`, `worker.seed_all` | `keys.jsonl` | have |
| blob column | O-D3: stored as struct<hash: utf8, name: utf8, at: fixed_size_binary(16)> (§8 #24), field metadata `fg=blob`. SQL and `get` show `hash`. `at` = pack id u32 LE ‖ offset u48 LE ‖ length u48 LE, filled by whoever packs the blob (node, or client append via `BlobInfo.at`). `value_keys` keys a blob cell as the struct `{hash, name}`: `at` never enters a key | `formats.rs`, `codec.py` | `keys.jsonl` `blob` | add M2 |
| literal digest | O-D9: derive(Cell, [`literal`, then per column in schema order: its name and the `value_keys` of its values, `_id` first]) | `keys.rs` | `keys.jsonl` | add M1 |
| blob hash | BLAKE3 hex (64) of content; key-map key = first 16 B; a directory is a canonical tar (sorted paths, mtime 0, uid/gid 0) **K21** | `codec._blob`, `blobs.rs` | `keys.jsonl` `blob` | have / add M2 |
| `index=` key | 8 B order-preserving prefix (ints sign-flipped BE, floats total-order BE, bytes zero-padded) ‖ first 8 B of the value key | `index.rs` | `keys.jsonl` | add M5 |
| cell run | Arrow `[__fg_key, <column>, __fg_failed]` + metadata `fg.cellrun`; reference columns `__fg_ref_table`, `__fg_ref_file`, `__fg_ref_row` (null where the run holds the value) `[have]`; metadata `{fragment, op_key, recipe, column, ranges}` | `formats.rs`, `cellrun_io.rs` | `cell_ab.hex` | have |
| key-map run | 16 KiB pages, Bloom, fences, trailer `FGKM` | `formats.rs` | `keymap.hex` | have (golden add) |
| link / chain / parent records | structs in `wire.rs`; catalog rows in §4 | `wire.rs`, `record.rs` | `messages.jsonl` | add M3 |
| frames, messages | §2.1 | `frame.rs`, `wire.rs` | `frames.hex`, `messages.jsonl` | have |
| catalog schema | two SQL files with equal tables and columns | `record.rs` test | `tests/record.rs` | have |
| object layout | `tables/<id>/data/f<n>.lance` and `c<n>.lance`; `blobs/p<n>.pack`; `maps/<map>/r<n>.km`; `system/<name>/`; `_catalog/snapshots/<seq>.sqlite.zst`, `_catalog/head.json`, `_coordinator.lock`, `_fieldgraph.json` | `objstore.rs` | `lance_files.rs` | have / add |
| manifest properties | `fg.job`, `fg.round`, `fg.tables` on every Lance manifest; `fg.catalog` (the round's catalog edits of the table, §8 decision 16), for reconcile | `lancefile.rs` `put_manifest` | `reconcile.rs` | add M2 |
| PlanError texts | golden | `refuse.rs` | `plan_errors.txt` | have |

**Bundle** `[add]` M2 (`blob.bundle`, `test_bundle.py`). The job's code is one blob: a tar of the project modules the job's op keys reached, the project modules those import, their packages' `__init__.py`, and the nearest `uv.lock` (as `uv.lock`). The tar is canonical (sorted paths, mtime 0, uid/gid 0, mode 0644) and zstd-compressed. Paths are module paths (`a/b.py`, `a/__init__.py`), and a `__main__` script's part is `__fg_main__.py` (§8 #12). Its BLAKE3 hex hash goes in `JobMeta.bundle` (`fg.jobs.bundle`), and the client uploads it through `run(..., blobs={hash: path})`. The node fetches it once per hash to `<dir>/bundles/<hash>.tar.zst`, and each `Call` and `Init` names that file (`bundle`), so a worker the pool keeps after a driver succeeded (never an actor's) serves the next job of the same launch. The worker unpacks it once into `<dir>/bundles/<hash>/`, staging in `.<hash>.<pid>/` and renaming (a loser of the rename drops its copy). It refuses absolute, `..` and non-file members, puts the directory first on `sys.path`, and loads `__main__:` entries from `__fg_main__`; on a call naming another bundle it drops the previous bundle's directory, modules, loaded ops and instances first.

## 7. Ownership and work packages

### 7.1 Packages

C0 lands first. The other ten run in parallel afterwards. Line budgets are core-model §7 v4.3 per crate, minus what exists (`tools/budget.py`, 2026-11-30): 10,316 product lines exist and 36,614 remain, 46,930 in total. Each file belongs to exactly one package.

C0 also creates every listed new file as a stub, and declares it in its crate's `lib.rs`. After C0 lands, each `lib.rs` belongs to the package named below.

| # | Package | Files it may touch | Consumes → produces | MVP scope | Tests (docs/tests.md) | Lines |
| --- | --- | --- | --- | --- | --- | ---: |
| C0 | **Contracts** | Owned files are listed below the table. | → §2–§6 as code; goldens | 1–5 types; no behaviour | the fg-model tests, `fg-logic` `ir.rs`/`keys.rs` tests, goldens | 1,520 |
| 1 | **L: logic** | fg-logic `refuse.rs order.rs commit.rs` + new `chain.rs view.rs shape.rs voids.rs fence.rs loops.rs follow.rs diagram.rs decide.rs`, and the tests of each | IR, keys → `decide`, closure and cascade, Z-set rules, SCCs, shape → `OpPlan` | 2–5 | fence.rs, chain.rs, view.rs, shape.rs, voids.rs, loops.rs, follow.rs, diagram.rs | 2,260 |
| 2 | **S-data: store data plane** | fg-store `objstore.rs tables.rs commit.rs cellrun_io.rs overlay.rs keymap.rs schema.rs` + new `blobs.rs keep.rs compact.rs index.rs gc.rs`; `fg-store/tests/{lance_files,edits}.rs` | formats → files, overlay, blobs, compaction, GC I/O | 1–5 | blobs.rs, keep.rs, gc.rs, compact.rs, index.rs; py `test_blobs`, `test_stores`, `test_gc` | 4,000 |
| 3 | **S-cat: catalog and serve** | fg-store `lib.rs catalog.rs sql.rs functions.rs system.rs` + new `classify.rs auth.rs seal.rs serve.rs snapshot.rs lease.rs`; `fg-store/tests/{postgres,ownership}.rs` | schema, Record → Catalog (both backends), SQL, system tables, auth, store lease, snapshots | 1–5 | auth.rs, seal.rs, serve.rs, classify.rs, snapshot.rs; py `test_auth`, `test_recovery` | 3,747 |
| 4 | **C: coordinator** | all of `crates/fg-coordinator/src/**` + new `leases.rs fence.rs groups.rs facts.rs server.rs control.rs preflight.rs metrics.rs`; `fg-embed/tests/{fencing,maintenance}.rs` | Lease/Part/Notice, Catalog, logic → `Coordinator` API | 1–5 | leases.rs, fence.rs, groups.rs, metrics.rs, preflight.rs, control.rs; py `test_cluster`, `test_writers`, `test_cache_options`, `test_admin`, `test_control`, `test_use_cases` | 6,019 |
| 5 | **N-cell: engine, Cell driver, feeds** | fg-node `engine.rs cell.rs publish.rs upload.rs` + new `feed.rs batcher.rs expand.rs stamp.rs`; `fg-embed/tests/oom.rs` | Lease, Part, edges, `Slots` → `Driver`, `Sink`, feeds | 1–3 | feed.rs, batcher.rs, expand.rs; py `test_expand`, `test_failures`, `test_batch`, `test_edits_during_runs` | 4,300 |
| 6 | **N-chain: Range driver** | fg-node new `range.rs chain.rs bucket.rs actor.rs loops.rs`; `fg-embed/tests/{streams,loops}.rs` | `Driver`, links, worker messages → sources, streams, `by=`, ranks, actors, loops | 3–4 | range.rs, actor.rs; py `test_streams`, `test_by`, `test_ranks`, `test_actors`, `test_loops` | 3,500 |
| 7 | **N-view: views and joins** | fg-node new `view.rs zset.rs aggregate.rs join.rs`; `fg-embed/tests/{joins,follow}.rs` | `Driver`, `classify`, `take` → row-local/set views, Z-sets, spill joins | 3–4 | view.rs; py `test_views`, `test_follow` | 2,600 |
| 8 | **N-host: node server and workers** | fg-node `lib.rs procs.rs` + new `host.rs env.rs serve.rs budget.rs tmpdir.rs gpu.rs control.rs` | wire node/blob/actor routing, launcher → `Node::serve`, `Slots`, budgets, CUDA IPC | 1–5 | budget.rs, tmpdir.rs, gpu.rs, procs.rs; py `test_workers`, `test_gpu` | 4,880 |
| 9 | **A: transport and apps** | all of fg-link (+ new `carrier_tcp.rs`, `relay.rs`); fg-embed `src/**`; fg-py `src/**`; `crates/fg/src/**`; `fg-embed/tests/{commit,foreign_worker}.rs`; `fg-link/tests/**` | wire, all role APIs → `Embed`, `_native`, `fg` CLI (`cli::Cmd`) | 1–5 | carrier_tcp.rs, tcp.rs, cli.rs, fg-py errors.rs; py `test_cli` | 2,835 |
| 10 | **P: Python client and worker** | `python/fieldgraph/{bind,walker,codec,project,worker,__init__}.py` + new `blob.py tensor.py stubs.py`; `python/tests/**` except the conftest | IR, worker protocol, `_native` → client, codec, worker loop | 1–5 | python/tests/*; py `test_api_surface`, `test_project`, `test_graphs` | 2,952 |

**C0 owns these files** (it lands first): all of fg-model (`ids.rs formats.rs frame.rs wire.rs record.rs config.rs sql/*.sql` and the new `rpc.rs`); fg-logic `ir.rs` and `keys.rs`; the root `Cargo.toml` and `Cargo.lock`; every crate's `Cargo.toml`; fg-deps, fg-deps-dylib and fg-testkit; `budget.toml` and `tools/budget.py`; `docs/tests.md`, `docs/contracts.md` and `python/fieldgraph/__init__.pyi`; `tests/conftest.py`, `python/tests/conftest.py` and every `testdata/` directory.

**Test budgets.** Each package owns the test files of its feature, and its budget is the sum of their budgets in docs/tests.md. Unit test files follow their product file. MVP 1 Python integration: `test_tables`, `test_sql` → S-cat; `test_ops`, `test_cache` → N-cell; `test_jobs`, `test_conformance` → C; `test_api_surface`, `test_project` → P. Shared helpers (conftests, fg-testkit) are C0's.

| Package | C0 | L | S-data | S-cat | C | N-cell | N-chain | N-view | N-host | A | P | Reserve (C0) | **Total** |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Test lines | 594 | 1,136 | 1,310 | 1,718 | 2,487 | 1,773 | 1,520 | 840 | 828 | 1,950 | 978 | 366 | **15,500** |

- Each figure is the sum of the file headers in docs/tests.md (15,071 in all), mapped by the rule above plus: store tests by product file; `test_auth`, `test_stores`, `test_gc` → S-cat; `test_blobs` → S-data; `test_cluster`, `test_failures`, `test_edits_during_runs`, `test_recovery`, `test_admin`, `fg-embed/tests/{fencing,maintenance}` → C; `test_expand`, `test_batch`, `test_cache_options`, `test_writers` → N-cell; streams, loops, `by`, ranks, actors → N-chain; views, follow, joins → N-view; `test_workers`, `test_gpu`, `test_control` and node host units → N-host; fg-link, fg-py, fg, `fg-embed/tests/{commit,foreign_worker,requests*}`, `test_cli`, `test_use_cases`, `test_requests` and `benches/speed/*` → A; `python/tests/*`, `test_graphs` → P.
- C0 took 63 lines of the reserve at landing: fg-testkit +30 (request counts, requests.md parser), `keys.rs` +29 (derived-key goldens), `wire.rs` +2, `config.rs` +1, `refuse.rs` +1.
- Reserve grants after landing (C0 steward): `refuse.rs` +14 (golden list of the MVP 2–5 `PlanError`s), `ir.rs` +11 (groups, expansion deps), `python/tests/conftest.py` +9 (`native` fixture), S-data +13 (gc, objstore, compact over its own cuts), S-cat +7 (serve, system, snapshot over its own cuts), `test_worker_streams.py` +12 (P R10, by the lead), `test_bundle.py` +16 (P R12, after 44 from P's own files), N-host +26 (fg-node `tests/serve.rs`), S-data +10 (`tables.rs`), fg-testkit +7 (S-data 14), ir +4 (P R11), `CellRun.recipe` literals +9, S-data 21 +71 (lance_files +22, gc +40, tables +8, objstore +1), n-view +30 (`fg-node` tests/view.rs), `Rpc::Sql`/`Get` ir literals +2 (C tests), `test_bundle.py` +35 (P R14, 95; a duplicate stale entry dropped), N-chain R21 +33 (`range.rs`), ir +2 (`OpSpec.init`), over the 303 by 8.
- The reserve is the only slack. C0 grants it through the change protocol (§7.3), and a package that overruns takes it from its own files first.
- C0 adds every new third-party dependency now, so `Cargo.lock` changes once: `rustls`, `tokio-rustls`, `rcgen`, `socket2`, `sha2`, `chacha20poly1305`, `zstd`, `base64`, `clap`, `pyo3`, the `object_store` `aws` feature, and optional `fuser`.

### 7.2 Mechanism → owner

Every mechanism of core-model §1.1 has one owner. The files are in §7.1.

| Package | Mechanisms it owns |
| --- | --- |
| C0 | message types, catalog rows, ids, formats, goldens (fg-model `wire.rs rpc.rs record.rs ids.rs formats.rs frame.rs config.rs sql/*`); IR, `LeaseIr` (`ir.rs`); keys, seeds, stamps, value hashes, recipe key, literal digest (`keys.rs`) |
| L | commit closure, `_id` merge-join, probe search, k-way merge, newest-per-offset (`commit.rs`, `order.rs`); fence cascade (`fence.rs`); first missing link, early cutoff, input digest (`chain.rs`); shape → `OpPlan` (`shape.rs`, `decide.rs`); voids (`voids.rs`); Z-set view plans (`view.rs`); loops/SCC (`loops.rs`); follow refusals (`follow.rs`, `refuse.rs`); diagram (`diagram.rs`) |
| S-data | object store, disk cache, `head` (`objstore.rs`); Lance files, row-address reads, re-insert with cell carry-over (`tables.rs`, `commit.rs`); cell runs with refs, overlay (`cellrun_io.rs`, `overlay.rs`); `keep` sets (`keep.rs`); key-map I/O and streamed merges (`keymap.rs`); blob packs and 1-RTT range reads (`blobs.rs`); compaction (`compact.rs`), indexes (`index.rs`), GC sweep (`gc.rs`) |
| S-cat | catalog on both backends, F1–F4 queries, round records (`catalog.rs`); DataFusion SQL, system provider (`sql.rs`, `functions.rs`, `system.rs`); view classifier (`classify.rs`); tokens, grants (`auth.rs`); sealed secrets (`seal.rs`); serve layer (`serve.rs`); store lease (`lease.rs`); snapshots, reconcile with HEAD checks (`snapshot.rs`) |
| C | intake, `Ids` validation (`intake.rs`, `round.rs`); blocks (`blocks.rs`); edits (`edits.rs`); jobs, errors change (`jobs.rs`); leases, `LeaseState`, placement, liveness, relet, steal, followers (`leases.rs`); idempotent fences (`fence.rs`); rank groups (`groups.rs`); fact phases (`facts.rs`); server, notices, relay (`server.rs`); retry, scale, drain, doctor (`control.rs`); preflight (`preflight.rs`); metrics (`metrics.rs`) |
| N-cell | stage loop, `Driver`, `lease_deadline` (`engine.rs`); Cell driver, hits as refs (`cell.rs`); batcher, OOM split (`batcher.rs`); 1→N chunks (`expand.rs`); `__fg_h` stamps (`stamp.rs`); feeds and pushes to followers (`feed.rs`); `Part`, `Ids`, `Landed` (`publish.rs`); upload window (`upload.rs`) |
| N-chain | Range driver (`range.rs`); chains (`chain.rs`); `by=` buckets (`bucket.rs`); `count=N` ranks (one lease per rank; the coordinator closes group links); actor sessions (`actor.rs`); loop components (`loops.rs`) |
| N-view | row-local views (`view.rs`); Z-sets (`zset.rs`); aggregates (`aggregate.rs`); fixed-side spill joins (`join.rs`) |
| N-host | node server: Hello, Beat, lease dispatch (`host.rs`); data endpoint (`serve.rs`); process table and launchers (`procs.rs`); uv envs and bundles (`env.rs`); cgroup budget, memory monitor, `profile=` (`budget.rs`); per-call `TMPDIR` (`tmpdir.rs`); CUDA IPC (`gpu.rs`); `fg cache gc`, scale, drain (`control.rs`) |
| A | carriers incl. TCP+TLS, stripes, device-ref accounting (fg-link `carrier_*.rs`, `stream.rs`); relay (`relay.rs`); local wiring (fg-embed `src/**`); `_native` (fg-py `src/**`); CLI and `fg update` (`crates/fg/src/**`) |
| P | walker (`walker.py`), codec with blob struct column (`codec.py`, `blob.py`), tensors and CUDA IPC (`tensor.py`), bind (`bind.py`), results and client appends with pushes (`project.py`), worker loop (`worker.py`) |

### 7.3 Landing rules

1. C0 lands first. Its exit bar:
   - every type in §2–§6 compiles;
   - `messages.jsonl`, `keys.jsonl`, `ir.json` and `keymap.hex` hold one vector per new variant or rule;
   - the workspace compiles and MVP 1 stays green. C0 may edit any file, but only to keep the build compiling: renames, new fields defaulted, `Grant` → `Lease`, the `Fence` struct, the `Ended` map.
   - Behaviour switches land as the first PR of their owner: `Msg::Ids` instead of `Part.ids` and round validation without `RECENT`, recipe-keyed `recipes`/`coverage`, idempotent fences, `jobs::errors` in the round, `Lease.state` (C); filling `Lease.state` into `Stage`, refs for hits, `Publisher` filling `files` and `Ids`, `lease_deadline` (N-cell); O-D1 cell-only rounds and O-D11 HEAD checks (S-cat, S-data `head`); client-side appends (P, A).
2. Each package then works only in its own files. The two N-* packages that drive work (N-chain, N-view) start with stub `Driver`s against `engine.rs` as frozen in §5.3.
3. **Contract change protocol.** A package that finds a gap writes one line into a "Pending" list at the end of this file and pauses that item. C0 batches the changes into one PR per day.

## 8. Owner decisions (2026-11-30)

1. No `Project.cancel`: `p.job(id).cancel()`.
2. CLI spellings: `fg worker scale NAME COUNT`, `fg cluster rm NODE`, `fg retry --filter "<SQL predicate over fg.errors>"`.
3. No line cuts now; package budgets stand under the 50,000 hard cap.
4. `profile=` is approved: `fg.op(..., profile="io" | "cpu" | "gpu")`, carried as `Exec.profile`, never keyed.
5. A call-site constant the codec cannot encode (callable, model object) is refused at bind with a `PlanningError` naming the parameter. No pickle.
6. K16 confirmed.
7. O-D7: no raw store credentials for clients; presigned per-file PUTs (§2.4).
8. (N-host, MVP 2) `fg server` listens on `FG_LISTEN` (default `0.0.0.0:7700`, nodes on the next port; port 0 binds both to free ports and prints them). `FG_HOST` names a node, so several nodes share a machine. Nodes beat every min(commit interval, 5 s) and a lease lives 3 beats, so `FG_COMMIT_INTERVAL_MS=200` gives test-mode leases with no new option.
9. (N-host, MVP 2) The coordinator answers data SQL itself (it reads row data for SQL, §1), so SQL needs no node at all: `catalog_sql_needs_no_node` checks catalog and data SQL with every node down.
10. (N-chain) Early cutoff also applies to a chain's first stored link: a stream call that starts at the state a stored link starts from checks that link before any call (not under `refresh=`). Each stored link's `state_at` places its state, so a restart after any hit reads its state.
11. (N-chain) A Range call keeps unreported reads only as `_pos`/`__fg_h`, up to 64 MiB; past that it hashes them from the store once reported (rows that reached the lease past its version fail the lease, as a restart past the hold does), and a link that closes with unread rows past the hold gets no cutoff check. The link digest is the same as in memory for one input; with several inputs, rows past the hold hash after the other inputs' rows of the same report.
12. (A) A client script never runs in a worker. Its bundle part (`__fg_main__.py`) holds the top-level names of `__main__` the job's ops reach (an op held by one ships its function) and the script's dataclasses, with the globals they read, as one cloudpickle taken at submit; a worker loads them by name. A def under `if`, an argv value an op reads and a top-level `p.run` need no `__main__` guard. A reached value that cannot be pickled (a lock, a connection) fails the run before submit, naming it.
13. (N-host, MVP 2) Several projects share one cluster: `fg server --store S` runs one coordinator per project over its own root (its own catalog and snapshots), opened on first use: `S/<project>`, or `S/_org/<org>/<project>` for a client whose token belongs to an organization, so two organizations' projects of one name stay apart. The catalog at `S` keeps the cluster's tokens and stores. Two organizations' projects are separate namespaces: a job id or blob hash of one is "not found" in the other, and SQL naming another organization's project is `PermissionDenied`. Each node gets a CA-issued certificate as it lists projects: it serves its data port with it and joins projects with it, without a token of its own. A node serves each project with a `Node` of its own, each offering the whole machine (sharing one machine's budget across projects is MVP 5 work). A link names its project in its first stream (`project/<name>`); a node listens on `projects` and joins each project as it opens, and a new project answers once the listening nodes have joined (at most a lease TTL). A client without a certificate carries `FG_TOKEN` in the TCP hello (a flag bit, so a hello without one is unchanged).
14. (A) An op's return annotation declares its column's type: the client sends it as `Op.returns` (Arrow Field JSON in `fg.ops`), workers fill null-typed parts of their replies from it, and the overlay types a column with no stored cell from it. The IR is unchanged (a type on the Column node would enter the graph hash; the op key already covers the annotation).
15. (S-cat, lead) K9: system rows (`fg.errors`, `fg.calls`, `fg.logs`) never pass through the coordinator. A node writes them as fragments of one more table of the lease's publish (R29, §8.19: a part per table, bound by mutual deps) and they commit in the round of the cells they describe. The lease names each dataset's table and a block of it (`Lease::system`); the node publishes `fg.calls` rows through one more `Publisher` of the lease (R29 siblings), `fg.errors` still in `Part::errors`. A node writes one `fg.calls` row per worker call attempt (`column.rs`, `records.rs`): `id`, `job`, `op`, `op_key`, `call_key`, `worker`, `attempt`, `started`, `finished`, `status`, `rows_in`, `rows_out`, `args` (call-site constants as text, decoded once per stage); other columns stay null until measured.
16. (S-cat, lead) Recovery replays every catalog change. A round's manifest of each table it changes carries `fg.catalog`, the ordered catalog edits (`Table` row on create, rename and drop as a tombstone; `Recipe`; recipe removal; column rename; `Op`; and, in its first written table's manifest, project rows: `Job`, `Token`, `Secret`, `Store`, client `Pack`), applied in the same catalog transaction. Edits no round carries go to the edit log, `_catalog/edits/<round>.json`, numbered from the rounds counter, so reconcile replays log objects and manifest rounds in one order; the catalog's `edits` counter is the high-water a snapshot covers, and a snapshot deletes the objects below it. Ack rule: an edit the client is told succeeded is in the store first. Admin calls (tokens, secrets, stores, `index=`, rename, drop, `del t[c]`, column rename) write before replying: with data, a metadata-only Lance version (kind `system`, hidden from `fg.versions`); without, an edit-log object. A job's terminal row is stored before `wait` hears it: in the manifest of the round that drains the job (`ending` predicts it: every gen's streams sent their final part, `Part::last`, which the node marks on the part it sends with its last files, and the round's cells), so outputs and end land in one PUT; a job that commits no round logs it. A leaseless job's rows (an all-hits rerun, requests.md `run.warm`) have no deadline: they ride the next round or log write, or a snapshot holds them (`blocks::hold`). A submit's other rows (job, ops, recipes, client packs) apply at once and ride the job's first round, else the log within 1 s (while leases run or parts wait for a round, which carries them, one commit interval more, never past 2 s) or past 256 waiting, written at the first coordinator beat after, and at shutdown: a crash inside that window, at worst 2 s plus one beat, loses only the deferred edits of that window: the submits of jobs not yet reported terminal (as if never sent), the jobs' input lists and client packs no stored row names yet. Not logged: node rows (rebuilt on rejoin), keeps and writers, and a table created with no data that is never edited.
17. (M4) `follow=True` leases follow their non-edge inputs on the node: every notice carries the Lance version under each head it moves (`Notice.lance`, edits too), and the feed turns a newer version into that table's edits (weighted −1/+1 rows for views, `Void` then `Rows` for other drivers). A node reads no catalog, so another job's new cells on a followed table reach a follower only over edges.
18. (M4) An actor's table is its call log (`Name::Actor` names a table). A session is one `actor/<name>/<n>/<ticket>` stream: its end ends the session, after the calls sent; `Actor.stop()` refuses (and keeps the actor) when calls after the last `resume=` reply would be lost.
19. (N-chain, R29) A publish covers every table its lease writes. A loop component (ops reading each other's tables) is one lease (`facts::fold_loops`); the node routes a member's rows to the members that read them inside the lease, and each publish sends one part per written table on `publish/<gen>/<table>`, each depending on the others' files, so `commit::closure` commits them in one round. The gen's streams share its file ids. Every written table has its own followers: the lease names its table's, a `Followers` per other table follows the lease on `lease/<gen>` and on every change, and the node runs one push per table. LEAD signed off N parts over one multi-table Part (same atomicity, no wire change).
20. (A) A tensor column whose rows are all 1-D is stored as `list<T>` (tag `tensor:*`), so SQL reads vectors as plain lists; other tensors stay `struct<data, shape>` (`tensor.storage`).
21. (A) `drop cache:<op>` (a name or an op key) lands in MVP 1, as `Drop` is M1: it retires the op's live cell runs at a new version of each table holding them and drops those columns' coverage; older versions still read them. 1→N child runs follow in MVP 3.
22. (A, MVP 2) Client blob reads: `GetBlob` answers `Reply::Blob(BlobInfo)` from any pack (client packs and every table's); a client's `blob/<n>` stream to the coordinator takes `BlobGet`s and answers each as a node answers its peers (`BlobInfo`, the range in ≤1 MiB pieces, `End`). `p.get(hash)` and decoded blob cells are lazy `Blob` paths over these ranged reads (cache `$XDG_CACHE_HOME/fieldgraph/fg-blobs`). A directory is a canonical tar whose first member is `./` (K21) and unpacks on first `os.fspath` or `/`. In a client's SQL result a blob column reads as its hash (utf8).
23. (REQ, requests.md) Fewer requests per run: a blob pack this process wrote is cached on disk as it is PUT, so its node reads the bundle at 0 G; a lease reads a table whose new recipe it defines at the version that recorded it; 1→N children of many small parents share one fragment (`parents::Fill`, up to 1,024 rows or 8 MiB); a part's fragment PUTs run in parallel and join the part when it is published; a SQL-only run ships no bundle; a store reads a manifest it does not hold once, by one GET (Lance parses it from memory, no HEAD), and keeps it decoded with its cell runs; a part's cell-run and record PUTs run in parallel with its fragments'. A lease carries the manifest files of its Lance versions and the run's bundle bytes (the last 8 client blobs of at most 1 MiB the coordinator received), so a node reads neither from the store; a view's schema comes from the manifest, not a read of its rows; a live input after the first is read one batch ahead, so the inputs' GETs overlap; a call's located blobs are read at once ahead of the worker (`blobs::ahead`: up to 4 MiB each, 64 MiB per call; not those the disk cache holds). A table a round changes only by cell runs and catalog edits writes no manifest: its edits ride another manifest of the round, each `fg.catalog` edit naming its table (D1). A run's or actor's bundle of at most 1 MiB, which its leases carry, uploads while they start; every commit waits for the uploads in flight (`Blocks::landed`), so none names a pack before it lands. A round's notice carries the manifest files of the new Lance versions of followed tables, so a follow lease opens them with no GET; a node gets no notice of a round whose followed tables only its follow leases' own parts or their live producers' moved (`Shared::follows`): those rows reached them. A value of at most 4 KiB of IPC is held in its record and catalog row (`ValueAt::Inline`), with no pack; a larger one is a blob. A stage's first worker starts in the background (`Slots::starting`) while the lease reads its input, and its others at the calls that find the started ones busy; a failed start fails the slot's first call with its own error. Every round, an edit's too (`blocks::commit_round`), carries the unrecorded edits, so a define's client packs ride its own manifest. A data file or cell run of at most 1 MiB that a fragment read opens is fetched by one whole-object GET (`local::read_small`, the newest 64 held), and Lance's dependent reads of it are served from those bytes. A publish never waits for its part's PUTs: one sender per publisher (`packs::sender`, up to 8 parts handed over) sends the parts in seq order, each once its files landed, so the lease reads, computes and uploads part N+1 while round N commits; a `Now` publish and `settled` return once every part is sent. An append to a table a `follow=True` lease reads names its fragments in a notice before its manifest commits (`Notice::accepted`), so the follow lease reads them while it commits; a part that read one commits only after that append, and is fenced and relet if the append fails. Rounds over one table pipeline (`pipeline`): a round builds its manifest on the staged round before it (`tables::stage` over its `Bases`) and validates against that round's parts, so its PUT overlaps the previous one's; at most 2 per table are in flight, and they record (catalog, notice, acks) in order. When one fails, the rounds after it on its tables record nothing, and their parts are refused for their writers to send again; a manifest such a round wrote is a Lance version past the catalog head, which the next round overwrites. A table an edit waits for gets no new round on its chain, which holds the table's lock until its last round ends.
20. (N-chain, R1-7) A live edge merges its writers: `serve` tags each `edge/<writer>/…` message with its writer, the follower knows its writers from `LiveInput.producers` (a writer not listed joins on its first message), an ordered input releases a row once no writer can still send a lower position (`merge::Writers`), and the edge ends after every writer's `Mark::End`. When the coordinator grants a writer, each held lease reading a table it writes gets `Push { table, writer }` on its lease stream and waits for it too; when it releases one, they get its `Ended`, which ends only an edge that never opened there (an opened edge ends by its own `Mark::End` or close, as its rows may still be on their way). A lease whose drivers keep their input positions (Cell) sends `Advanced`: the feed's committed read position, then the merged frontier of its live writers, passed on in order behind the rows in flight.
19. (M4) "Unlisted stored producers do not execute": an op output, writer or view whose table has no stored version is not a stored producer, so it runs for its consumers (a column of it runs its rows), as an unnamed one does (`GraphSpec::select_stored`).
24. (A, MVP 2) A blob cell is `struct<hash: utf8, name: utf8, at: fixed_size_binary(16)>` (`formats::is_blob`): `name` is the file it was made from, so libraries that pick a format by file name work (`blob.name`, filled at `fg-blobs/<hash>/<name>`; `p.get(hash)` has no name and uses the hash). An op can read the name, so cell keys cover `hash` and `name`, never `at` (fg-logic `keys.rs`, golden `blob` line).
25. (A, MVP 1) Stored recipes: the client IR carries this handle's definition of each named argument column as an unlisted `Stored` node (so `refuse::check` refuses changed upstream code), and a target column the handle does not define as a target alone. The coordinator fills such a target, and each current recipe of a listed table the IR lacks (a handle of a re-synced or reopened table defines none), with its recipe's node and unstored prerequisites from the defining job's IR and runs it with that job's bundle (`options::stored_recipes`); a target column that would need a second bundle is refused naming the column and job, a listed table's recipe of a second bundle is read as stored.
26. (A, MVP 1) A bundle over 64 MiB of source and lockfile (`blob.BUNDLE_LIMIT`) fails `run` before submit, naming the directory its files share. A unix link side that cannot create a memfd arena (sandboxes without shared memory) says `Inline` in its hello and sends bodies inline; each direction picks its mode (architecture.md "plain Unix sockets when shared memory is unavailable"). `BundleMissing` needs no client retry: the client sends the bundle with each run and the coordinator stores a bundle it holds once.
27. (A, MVP 1) A recipe key covers the argument binding: `recipe_key(op, constants, ir::binding(params))`, where the binding is the column or value (and field path) each argument reads. `t["a"] = f(t.x)` then `f(t.y)` is a new recipe, so coverage of the first does not hold for the second. Cell keys still hash argument values only, so equal values in two columns share cells. A call that reads no column or value keeps the earlier key; a column with arguments computed before this change recomputes once.
28. (A, MVP 1) Workers load an op by a module-level name: its qualname, or a module name that holds the op or its function. A callable no such name holds (a closure, nested function or inline lambda) ships as its cloudpickle in the entry's `pickle=` option, which a worker loads when the import by name fails; its op key still comes from the walker over its code and closure values. A closure variable that cannot be pickled fails at `fg.op`, naming it. Lambdas are found in their whole module's syntax, so one inside a statement header keys and loads. `t[c] = f(...)` that reads `t[c]`, directly or through unnamed prerequisites, an empty column name, `retries` that is not an int and `timeout` that is not a finite positive number fail at definition.
29. (A, MVP 1) One host per store: the host lock is `host.lock` in the store's catalog directory (the canonical store directory's `_catalog`, so a symlink or relative path names the same store; a remote store's cache directory), and holds the path of the socket it serves. The socket stays a short hashed name in the host's temp directory, because socket paths are limited to 108 bytes. A host that exits signals `bye` to each process that dialed it and waits (up to 10 s) until each has left or sent nothing for 200 ms. A dialer reopens the store before its next request after `bye` or a lost link, hosting it or dialing the new host. A request whose reply is lost is sent again only when repeating it is harmless (reads, `Define`, `Declare`, `Wait`); otherwise it fails saying it may have taken effect. The project registry is written under `~/.fieldgraph/projects.lock`.
27. (N-host, MVP 2) `fg worker start NAME --connect ADDR` runs a node labelled `worker:NAME` at the cluster's node port with a node token: placement (`preflight::fits`) gives it only leases that use worker NAME; it keeps one idle worker NAME up (spared by the idle reaper) so `fg.workers` lists it at once. `fg worker stop NAME` is refused while a lease (granted or queued) uses NAME, otherwise sends `Scale{NAME, 0}` to every node; a `worker:NAME` node then drains and exits. A drained node (`fg cluster rm` too) exits. A node without `FG_STORE` reads projects under the server's store, named in its identity on the `projects` stream. (cli.md says "a node data endpoint": the cluster's node port is the one address a user has.)
28. (M4) An actor runs outside the engine's stages, so the range `Sink` also offers `due` (the next commit interval, cancel safe), `flush` (publish what it holds) and `landed` (a reply's worker-put blobs packed and landed before it returns): log rows commit within an interval, idle or during a long call, and the actor's lease also writes `fg.calls` rows.
29. (M4) A rank group's `PEERS` ports are a block of 64 in 20000–31999 from a random block per grant, skipping blocks with a port in use on the coordinator's machine for ranks placed there, so concurrent groups of other jobs or stores never meet; a stream without `by` keys its worker's `count` (`Op.key(lock, ranks)`).
30. (M4) A rank's call failure ends its lease (`Failed(Transient)`, no retry in its process: collectives keep per-process state); the coordinator fences the whole group as lost and relets it in new processes with fresh `PEERS`, up to the op's `retries` attempts per job (`groups::rank_failed`). A fenced gen's failure never fails its job. A follow edit that hits rows the open link read restarts the Range call from its last link (`Range::edited`/`rewind`).
31. (M4) `by=`: bucket b runs on process b mod the worker's `count` (`Split::By(column, count)`, one host per process), each process taking its ceil(64/count) open bucket calls (`calls::calls_on`), and the worker runs each sync call on a thread of its own instead of the default pool, so no bucket waits for a thread another blocked bucket holds.
32. (M4) A chain call (stream, source, `by=` bucket, rank) writes one `fg.calls` record when it ends, none when every link hit (`Chain::ended`). Actor log rows carry `__fg_h = row_stamp(block, seq)` like client-written rows, so streams read the log. A follow edit's rows may come in their own column order (`Range::rewind`). The Python worker sends a generator's held yields before a stream waits for input and once the first was held 50 ms (`HELD_S`, checked at the next yield), and types a dataclass record yield by its field annotations.
33. (M4) A multi-rank actor (its worker's `count=N`) is a rank group like a stream op's (`groups::size`): N leases placed together, each with `RANK`, `WORLD_SIZE`, `LOCAL_RANK`, `PEERS` and `MASTER_*`; rank r above 0 hosts the actor as `<name>@<r>` (its `actor/` streams' name). `ActorOpen` answers every rank's route once all are held; the handle sends each call to every rank, rank 0 replies and alone logs (`ranks::Quiet` drops the others' writes). A rank's process opens once in its lease (`ranks::Once`): its death, even while idle (`Reply::broken`), fails the lease, and `groups::rank_failed` relets the whole group from the last checkpoint, up to the op's `retries`; a handle whose streams broke is not yet rerouted to the relet group.
34. (M4) A stream's end belongs to the link open when the worker read it, not to the one open when its last row was read: the worker counts the end it read as one more `read` and ends every stream call with `Return{row, read}` (a generator returning None sent none), and `Chain::consume` takes an End only past its rows. A checkpoint right after the last row (each `by=` bucket's) is thus a link an append continues from, not one it misses.
35. (M4) `Rpc::ActorOpen` carries the handle's worker definitions (`workers`, as `Rpc::Run`): an actor's job runs under the same `p.worker` sizing, env and `count` as a run.
36. (M4) A table declared by name only (`p.table("samples")`, Editable with no rows) that is then given a writer becomes an Op table (`indexes::define_writer` retypes its catalog row), so a feedback loop's table is an op output; one holding literal rows still takes no writer.
37. (M4) A loop component's one lease (`facts::fold_loops`) writes each member's rows to the member's own table: an unnamed op output's is its writer's (`loops::output_table`, in `facts::writes` and the node's `calls::calls`), not the lease's. A declared table later given a writer stays the client's one `Table` object, so a loop member that read it before reaches the writer (`Project.table`). A stream member's lost call (not its own raise) ends the lease as a rank's does (`ChainKind::Loop`), and the coordinator relets the loop lease whole (`groups::rank_failed`; a lease writing several tables is a group), so every member restarts from its last link. A loop member's call key hashes its streams from outside the loop and its own table's name (`calls::calls`): distinct per member (chains are keyed by call key), and a loop closed through a view keys as one closed by name. A rerun of a returned loop is a hit: `options::unchanged` looks up each member's chain under its own table and checks only its outside inputs' heads (the members' tables grow after the last read). A chain's rows go downstream with their `_rowaddr` (`bucket.rs` `Sink::rows`), as a driver's do, so a per-row stage in the same lease addresses its cells. Every chain driver gets a first round at lease start (`engine::stages` wakes them once), so a loop member that yields before reading starts without waiting a commit interval.
38. (M4) A value reading no table (`fg.op(const)(n)`) runs in its op's hidden table `_<op_key>`, created on first use like an unnamed source op's (`jobs::targets`, `options::output`); it was refused as `reads no table`. The worker answers a call of constants only with `Return` (its value), as a stream call's (`worker._call`).
39. (M4) A named view read by an op enters the graph with its SQL (`ir.table`), as a writer's table enters with its writer: an unrun view read in a job (a loop closed through SQL) is defined by that job instead of failing `the lease has no head of <view>`.
40. (M4) `keep=` reaches by=, rank-group and loop chains: a kept call key counts as stored when its buckets' or ranks' chains are (`calls::calls`), and a returned loop or stream counts as unchanged under a kept op key (`options::unchanged`).
41. (M4) A chain's yields of one round go to one fragment per chain and table (`Publisher::append`, written at publish; `Loc` = that file and the running row), not a file per yield. A fragment stays in `_pos` order: rows join the open fragment whose last row is the highest below their first, else open another, so `by=` buckets, whose positions interleave, take a fragment each, and a loop's back-and-forth shares one. Other row writers keep a fragment per call (`Publisher::rows`). The dead R26 loop-chain module (fg-node `loops.rs`) is deleted: a loop runs as its members' chains in one lease (#37).
42. (M4) A `by=` input's end reaches every bucket with stored links, not only those that got rows: a group that left the input restarts and voids its rows.
43. (M4) A driver takes a table from the feed only when no driver of the lease routes it to it (`feed::routed`, one rule for which inputs the feed reads and which feed events a driver gets): a loop member never takes the feed's scan of a sibling's table.
44. (M4) A loop component's lease takes its column target's table as the lease table (its Cell computes there), and a loop member takes a sibling's table from the sibling alone: never a column's rows of it again. A round of several tables seals and starts every table's PUT before waiting on any.
31. (N-host, MVP 5) A `profile=` op with no worker definition gets the pool `budget::size` gives on the node (its `processes`, memory and thread variables), named after the op; `fg.workers.ops` names that op (`WorkerState.ops`). `fg.calls.worker_s` and `gpu_seconds` are the call's last `Stats`, null for a failed attempt.
32. (S-cat) Counters cost one catalog transaction per refill, not per value: file ids come from chunks like jobs, gens, rounds and blocks; a miss refills every empty shared counter (jobs, gens, rounds, files) and a gen's system blocks together (`Catalog::reserve_many`); missing system tables are created together, and a table row takes its id in its own insert transaction.
33. (S-cat, lead) `fg doctor` asks the cluster's coordinator (it holds the stores) and prints one line per check: store (the project store and each configured store answer a `HEAD` in 5 s), coordinator, secret (all open with the key), tls, cgroup (nodes over budget), disk (1 GiB free in the temp dir), stale commits (60 s), orphaned caches (cache files of no op); `--json` prints the same checks; any failed check exits 1. `fg project rm NAME` goes to that project's coordinator: refused naming a running job, else the cluster drops its row, stops its coordinator and deletes its store root.
34. (S-cat, lead) `fg top`, `nodes`, `leases`, `errors [--group-by exception|dataset] [--limit N]` and `graph` are fixed SQL over the system tables (fg/src/views.rs), sent as `fg sql` and printed as columns or, with `--json`, one JSON array; a job argument defaults to the latest job; `fg top` on a terminal prints every 2 s. `fg status JOB --json` is one object: the state, error, and `ops` rows (total, 5- and 15-minute rates, ETA, stall). A job's per-op total is its output table's rows at submit (`known_rows`), so `rows_in` is known before the rows are read. `fg retry` slices are `SliceRows::Only`: the op calls only those rows, which hit cells an earlier retry stored; other uncovered rows stay as they are and their fragments stay uncovered; a `refresh={op: view}` slice (`Also`) still runs besides the rest.
35. (S-cat, lead) `fg.edges` rows are the job's diagram edges (fixed at submit) with counters: nodes report per part, per input table, the rows taken (`rows_in`, `read`) and the time an idle driver waited on the feed (`starved_s`), `Driver::event` took (`saturated_s`: waiting for an execution lane) and sends to the followers' edge took (`blocked_s`); the coordinator sums them by (input table, part table), and for a column `read` is the rows it computed (hits read stored values, not inputs). Each round carries the rows of the jobs it commits parts of as `CatalogEdit::Edge`, and the job's end carries all of them (zeros for a job that ran nothing).
36. (S-cat, lead) Restore reads in parallel: the store lease (one conditional create when released) ‖ `head.json`, one GET of the snapshot (no HEAD), the edit log LIST ‖ the `tables/` LIST, then every table's `_versions/` LIST ‖ its head manifest ‖ the edit log objects, then the new manifests together. The head's snapshot is also copied to `_catalog/snapshots/latest` (its seq first) and read beside `head.json`, so a restore needs no second GET unless the copy is of another seq. `fg server` also lists the store's top directories with the lease and restores every project root beside the cluster catalog, each claiming its `_fieldgraph.json` during its restore; `Projects::get` takes that restore. A project's opening snapshot runs in the background.
33. (THIN, lead) A Python dict is a record: a struct over the union of the keys seen, each field widened by the widening rules and a missing key null, the same in a literal and in op output at any batch size (`codec._field`). It is a map only where the op's return or a dataclass field annotation declares `dict[K, V]` / `Mapping[K, V]`, or where its keys are not strings. Values of several numeric kinds widen as numbers (a numpy scalar as its Python kind, int with float to float64; bool stays apart).
34. (N-chain, lead order) A row read committed waits for its live columns (core-model §5): every input with an ordered live edge holds each committed batch until every writer of that edge has passed its positions (`Advanced`, a later row, or `End`/`Ended`); with no writer listed yet (the reader was granted first) it waits for one announced by `Push`. A live row at a read position puts its non-NULL values into the held row instead of being dropped (`live::Edge::overlay`), and a column with no cell committed yet (no type) takes the type its live rows give, as does the view's input schema (`drivers::schema`). A live row whose position the held batch lacks waits for the batch that has it (a re-inserted row is read with its later fragment); rows at or below the read position that arrive after the committed read had their row and go no further. Live messages carry their writer and table (`inbox::Tagged`; the coordinator's `Ended` goes to every input), and each input's messages are taken at once into its spilling reorder buffer (`inbox::spool`): the edge credit in memory, the rest in Arrow IPC frames (`Msg::encode`) in the lease's temporary directory, read back in order, so a writer never fails for lag. The exception is an in-order input of one writer (or none listed yet), the lease's only live input: it never spills, and each message keeps its edge credit (`fg_link::Owed`) until the live merge takes it, which it does once the drivers took the last message's events (`live::forward`), so a slow reader holds its writer back (O-D5). Along a chain A → B the lead from A's yield to B's read stays within `STREAM_CREDIT` (64 MiB), in yield batches of at most 4 MiB (`YIELD_BYTES`): A's unsent batch, its call stream (4 MiB, `fg_link::credit_of`), its reply reader and channel and the driver's batch (`range.rs`), the push queue and the push's batch (one each for the lease's own table, `engine.rs`), the edge (8 MiB, two batches), B's batches taken from the inbox (`out`, the feed and the driver's), B's call stream (4 MiB) and the batch its worker iterates: 14 batches. A single-stream call takes no input before its worker opens its pass. A cache hit is not sent on the edge as a row: the writer sends `Mark::Hits` (the column, its cache run and each hit row's position and run row) after the batch's rows, and a held reader reads those values from the run; the notice goes no further than the feed. A view whose input column has no type yet (`stored::untyped`: all NULL, or lists and structs of only that, `[]` and `{}`) waits for rows that type it (widened by `schema::widen`), or the input's end, or 64 MiB, before it builds (`stored::LazyView`); its rows are cast in by `schema::cast`. Past the read, a live row waits until every other writer has passed its position (`inbox::Writers::ready`), and the runs of positions several writers sent (a row and its cell) go as one batch, the widest with the others' non-NULL values set in (`live::merged`). A live batch wider than a view's input type (ints, then floats) widens it (`View::widen`, by `schema::widen`): a row-local view over one live input holds none of its rows and plans again; the store widens the rows written already on commit. A round's cell runs of one column may hold an int and a float, as a literal's rows may (`fg_store::schema::merged`, `widen`; readers widen them in `interleave`). Fragment parts of one column in two types never swap file ids inside a round: the writer casts rows narrower than the widest type their column holds (stored at lease start, or written by the lease) up before it writes them, losslessly, and starts the next part at a wider batch, so a part writes each column in one type (`stored::cast_up`, `Publisher::rows`); a part wider than another of its round waits for the next round, and one wider than the stored column waits while the round widens it after its commit (`validate::types`, `compact::rewrite_all` with `Reshape::Cast`, which remaps ids as compaction does). Open: a set-based view or a join of two live inputs holds state in the old type, so there the widening fails, naming the column; a part narrower than the stored column (a writer whose lease began before another writer's widen) is refused as transient with the stored types (`Refused::cast`); the writer recasts its sent parts' fragments under the same ids (its own uncommitted files) and sends them again (`packs::refusal`, `recast`).
35. (N-host) Join URIs are `fg-join:<token>@<nodes address>/<CA pin>`: the pin is the base64url SHA-256 of the CA's SubjectPublicKeyInfo, the server presents its CA after its certificate, and `fg node join` trusts only a CA matching the pin (kept as `~/.fieldgraph/ca.pem`); the token is empty in a cluster without tokens, else a node token minted per URI. `fg cluster rm` stops admitting the node's issued certificate and revokes its join token unless another listening node joined with it (a node of the same URI that is down then loses it too). Tokens, join URIs and `fg update` need an owner token. `fg update VERSION` runs `uv tool install --force` of `fieldgraph` (`latest`), `fieldgraph==V`, or a wheel path, and answers `{"version": installed, "coordinator": running}`; on a new version the server stops cleanly and runs the installed `fg` at its own client address (the node port is always the client port + 1), and each node, told on its `projects` stream, installs the same after its links end and runs it once the server listens. `fg cluster add ssh://[user@]host[:port]` uses the user's ssh configuration, installs uv (its installer) and, when missing, a copy of the local `fg`, then a detached keeper (`FG_TUNNEL`; its log `~/.fieldgraph/cluster-add.log`) runs `fg node join` through a remote forward and reconnects until the node leaves; such a node is stateless (its data port is not reachable through the tunnel).
36. (A, lead) A leak is a resource tied to a project or job that outlives it. A Project is freed by refcount (its Tables, Jobs and Actors hold a `Conn`, never the Project) and releases its native runtime when it goes or at exit; the native tokio runtime stops with its last holder. Two process-wide singletons that dependencies create once and never free are not leaks, and the hygiene tests allow exactly them, once per process, by name: Lance's CPU pool (threads named `lance-cpu`; lance-core `utils/tokio.rs` never reclaims it) and tokio's signal registry socketpair (a static, set up when child-process reaping registers SIGCHLD). Pylance (`import lance`, used by tests to open stored tables) links its own tokio and starts a runtime on first use that it never frees (its epoll, eventfd and signal socketpair); the hygiene tests allow those descriptors once, in the first test of a process that starts it. Fieldgraph's own runtime has no such allowance. pyarrow's bundled jemalloc would start background threads that never exit; `import fieldgraph` sets `JE_ARROW_MALLOC_CONF=background_thread:false` unless the user set it. Nothing may grow on a second open/run/drop round.
37. (N-chain, lead order) A table with writers and no commit yet plans with the user columns its table writers copy (each source's at its head, or that source's own sources; a copy cycle stops), then `_parent` and `_source` (`overlay::copied`), so a view over a copy plans in the run that first writes it. A writer's rank is fixed by its definition (`DefineWriter`, as `p.table(name, source)` sends); a graph listing a writer with no definition has none.
38. (N-host, K14) A rows op's `count=N` group is one lease with a block per rank (`Lease.blocks`, kept at a relet) where one node can hold all N: it reads its input once, deals row j to rank `j mod N`, each rank a chain on its own process with its rank's environment, and commits once. Where no node can, the grant spreads it into a lease per rank across nodes (`Region.deal`: each rank's gen and node). Rank 0 reads the input and sends each other rank its rows over `edge/<rank 0>/<t>/<rank r>`, and rank r reads nothing stored. An edge that arrives before its follower's lease starts waits for it, up to 30 s. The coordinator holds each rank's final parts until every rank's are in (`Intake::group`), so the group commits its output in one round, and the group restarts whole. An actor's group stays a lease per rank.

## 8a. C0 landing notes (2026-11-30)

- **Boxed variants** (JSON unchanged, patterns change): `Msg::Call(Box<Call>)`, `Msg::Part(Box<Part>)`, `Msg::Lease(Box<Lease>)`, `Rpc::Run(Box<Submit>)`; the coordinator's internal `Out::Lease` too. They keep `Msg` small enough for clippy's `large_enum_variant`.
- **Dependencies.** `object_store` uses `aws-base`, `reqwest` and `ring` (not `aws`), so no aws-lc builds. `reqwest` 0.13 uses `rustls-no-provider` and `rustls` has only `ring`: the first TLS client in a process may need `rustls::crypto::ring::default_provider().install_default()` (A, S-data). `pyo3` 0.29 (abi3-py311) is the version `arrow-pyarrow` 59 needs; `fg-py` has the `extension-module` feature, which maturin enables. `fuser` is optional (`fuse` feature of fg-node and fg-deps). `tools/budget.py` leaves `arrow-pyarrow` out of fg-deps with pyo3.
- **Deferred `[chg]` signatures**, landed by their owner's first PR: `Coordinator::open` still returns the `Out` receiver (C); `Node::new` keeps `(store, launchers, interval, backoff)`, and `NodeConfig` sits in `host.rs` (N-host); the MVP-1 row structs lack their new columns (S-cat); `Catalog::commit` still takes `&[Advance]` beside the new `RoundRecord` (S-cat); the cell-run metadata `recipe` (§6) is not landed (S-data); `Part.ids` stays beside `Msg::Ids` (C, N-cell).
- **Choices where this file was silent:** `NodeConfig.policy: Option<String>`; `RoundRecord.swaps: Vec<fleet::Run>`; `Param::Constant.value` is `""` until P fills it; `Exec::default()` is `fg.op`'s (retries 3, concurrency 1); `Lease::new`, `OpSpec::new` and `Default` for `Part`, `CellFile`, `DataFile`; `Embed::update` and `Embed::links` (pinned by `fg-embed/tests/commit.rs`).
- **Not landed by C0:** goldens for the new IR variants (Rows, Actor, Stream/Result/Secret, `BatchSpec`, `LeaseIr`) beyond the Python-shared `ir.json`; a `keymap.hex` golden; a Link-message tally in fg-testkit (A exposes the Mem carrier's message log for `requests.rs`); the `tests/conftest.py` moto counters (MVP 2).
- **zstd in debug builds.** `libfg_deps_dylib.so` exports Rust symbols only, so zstd's generic stream API (`encode_all`, `decode_all`, `stream::*`), instantiated in a downstream crate, calls C symbols the dylib keeps local and fails to link. Use `zstd::bulk`, whose functions are compiled inside the dylib.
- **Build trap.** earlyoom kills the opt-3 `lance` compile at full parallelism on 21 GB machines: build cold with `-j 2`. Never build `fg-deps-dylib` by `--manifest-path` (it makes its own lock file and target).

- **System ops (C, MVP 5).** Compaction and index builds are `compact <table>` jobs, one `Work::System(Compact)` lease each, scheduled after every edit, round and lease end (`system::maintain`; a bounded `due` set holds tables whose leases ended).
- **Compaction keeps later voids.** A compaction that commits (no edit, restore or covering lease since it read: those still make it yield) deletes, in its own round, the rows of its rewrite that voids committed since its read Lance version void, a job's retraction or refresh included (`Shared::rebased` → `fg_store::compact::rebased`, only its own fragments mapped).
- **O-R9 gate in the closure.** A part's `pending` files are its own unmet deps, and a pack is provided (and marked committed) only once landed, so its readers wait too. `Landed` clears the files from the part.
- **Literal sync streams (R1-6).** The table is read in `_pos` order a batch at a time against the literal; only the old rows the literal covers past the first difference are held, the rest are delete addresses. An rpc's request rows are capped at 64 MiB; larger edits append through a write grant.
- **A define checks its literal before it writes.** Rows are decoded, keyed and checked for repeated ids before `index=`, placement or the table row is made, so a refused define leaves no table. A start failure's `fg.errors` row and job record are retried; a write that never lands is named in the submit error.
- **A compaction yields when it commits** if a user lease covers its fragments, a job planning on its table has claimed it, the files on its fragments changed, or an edit or restore committed since its head. Its parts are dropped and it ends Cancelled, not Failed, and is scheduled again once the table is free. The edit rule is interim, until a compaction carries later deletes (S-data). Known gap: Job-kind voids (refresh, set_view) are not yet seen.
- **Replan on stale.** `submit` checks, under the table locks after its claim, that no fragment it planned on has retired since; if one has, it plans again.
- **Ended-job progress** is the job's final counts (JSON: seconds run; per op done, cached, failed) in its catalog row, `jobs.progress` (`record::Job.progress`, both SQL files, `records.rs` columns), written with its terminal record; memory holds running jobs only. `Job.progress` leads with the 8 contract columns, then total, rates, ETA and status.
- **1→N leases (M3).** Expand takes chunks from whichever parent has one, and a lease ends only when its parents ended (`Driver::idle`); what other parents sent commits each interval while one runs. Two parents writing one `_id` in a part fail the job (O6).
- **Cells commit as soon as computed (M3).** A slice frees its work permit when computed; only its downstream release waits, in arrival order, for at most `AHEAD × n` slices behind a slow one.
- **In-lease routing (M3).** Rows a driver writes reach the lease's drivers that read that table (a column over a 1→N output in the same lease), with `_rowaddr`.
- **An op output written by `p.table(name, op(...))` is named by its input table, the table it writes and its arguments (M3),** not the op name, so a renamed function continues the same output and `keep=` applies.
- **A value (N→1) runs in the lease of the table it reads (M3);** its part's `values` become catalog `values` rows, and `GetValue` reads the last one's blob.
- **A code change replaces a stream's or source's output (M3).** `LeaseState.stale` lists the stored chains on the written tables whose op has a run op's name under an unkept other key, with their rows; the lease (rank 0 of a group) voids them at start and records each chain with no links. Rank groups' chains too.
- **A row an earlier stage of a slice computed again is probed past its fragment's coverage (M3),** so a sliced refresh reaches the readers of the refreshed column.
- **A 1→N lease probes its children's `_id`s against the table's `_id` runs at V (M3);** a committed child of another live parent fails the job naming both parents.
- **A target with nothing to do (unchanged, or its columns covered) gets no lease (M3),** and its readers in the job read it committed rather than follow it live.
- **A value's call writes no rows (M3, `Driver::emits`),** so no stage of its lease waits for it; it reads the feed.
- **A stored view's +1 rows reach the lease's column stages over the view addressed (M3);** followers get its weighted rows.
- **A value's call takes a table another driver of its lease writes from that driver (M3):** a Cell's released rows and voids, not the feed's (its cells may not be stored yet); a routed event never returns to its sender.
- **An input nothing follows live ends right after its committed rows (M3),** before the next input's: a call reading streams in turn never waits on one the feed has already passed.
- **A job whose editable target tables were edited while it ran plans again once its leases drain (M3, `groups::caught_up`),** and runs more leases of the same job over what the edits changed until no edit landed since its last plan (execution.md: a listed editable input is live).
- **A stored chain resumes per position (M3, F4):** its first input's earliest change since its last read (voided rows, added fragments' first rows) misses the links that read it; a change of another input restarts it at link 0. `keep=` continues a kept key's chain under its call key, and a stream's output names the key whose chains wrote it.
- **A lease running only values writes no rows (M3),** so its table is no live output of the job: other leases read it committed.
- **A stream chain started after its stored returning link calls nothing (M3, `Range::new`):** an unchanged rerun is a hit, not a new call over the whole input.
- **A call never holds the lease on an input it has not started (M3, `range.rs` `Run.waiting`):** rows of a stream whose pass the worker has not opened queue in the call up to `HOLD` bytes (past that it takes them in turn), so the lease's other drivers (a writer of the stream it reads first) go on.
- **An edit of rows a closed link read reopens the chain at the first such link (M3, `rewind.rs` `reopen`),** from the checkpoint before it: the rows read since come again in `_pos` order (held over the store's, edited ones out), and stored links from there on hit when they read the same rows. The reopen waits until the input ended or its writers' merged `Advanced` frontier passed the edited ranges (`Driver::takes_marks`: a stream call takes its live inputs' marks). A writer's void of rows a reader read committed drops them from the hold, and its rows sent after the void go on live though at or below the read's cursor (a re-run copy writer). A job grants its lease groups readers first (`edges::readers_first`): a writer held before its live reader started with no followers and pushed its first rows to nobody. A copy writer sends only its rows and voids downstream, never its source's marks (an `End` ended the edge before another writer's rows). A stream call's yielded record takes its `key=` field as `_id` (`Chain::place`), as an expand's child does. A lease's `ChainStart.links` carry every stored link for it.
- **A live edge that lost rows fails its reader `Gone`, never ends it (M3, O-D5):** `serve::edge` sends a failed `Ended` when the edge breaks; `inbox::Writers::take` fails the lease `Gone` on that or on the release of a writer whose edge never opened here; `upload::push` opens no edge to a follower that joins after rows were pushed; the coordinator fences a `Gone` lease `Lost` and relets it from committed state (`Shared::ended`).

## 9. Pending (contract change requests)

Waiting on the fg-model budget (2702 / 2670) and the lead's answer on literals in other packages' files:
- `LeaseState.blobs: Vec<RunRef>`: the `blob` key-map runs at V, so a node can locate a blob by hash (`Calls::blob`, `Env.bundle`) M2 (N-cell, N-host R6).
- `tests/conftest.py` `cluster` fixture (`.nodes[i].pid`, `.restart(i)`), with the MVP 2 `Cluster` helper (N-view).
