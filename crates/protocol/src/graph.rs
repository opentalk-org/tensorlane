use std::collections::{BTreeMap, BTreeSet};

use fg_core::Key;
use serde::{Deserialize, Serialize};

/// Everything the client defined that a run may need. Built by `python/fieldgraph/graph`
/// at `p.run`; defining nodes sends nothing.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct GraphSpec {
    pub ops: Vec<OpSpec>,
    pub nodes: Vec<NodeSpec>,
    pub tables: Vec<TableSpec>,
    #[serde(default)]
    pub workers: Vec<WorkerSpec>,
}

impl GraphSpec {
    pub fn op(&self, name: &str) -> Option<&OpSpec> {
        self.ops.iter().find(|o| o.name == name)
    }
    pub fn node(&self, id: &str) -> Option<&NodeSpec> {
        self.nodes.iter().find(|n| n.id == id)
    }
    pub fn table(&self, name: &str) -> Option<&TableSpec> {
        self.tables.iter().find(|t| t.name == name)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OpSpec {
    pub name: String,
    /// Op version: the code it reaches, the packages it imports, `init`, result-changing
    /// options (design §4). Computed by the client; opaque here.
    pub op_key: Key,
    /// The op key of earlier releases' walker (module paths in labels, the client's
    /// packages), for the migration of stored keys; removed the release after.
    #[serde(default)]
    pub legacy_op_key: Option<Key>,
    pub code_hash: String,
    pub packages: BTreeMap<String, String>,
    pub reaches: Vec<String>,
    /// Readable form of `init` for `fg.ops.init`.
    pub init: String,
    pub doc: Option<String>,
    pub is_class: bool,
    pub is_async: bool,
    pub is_generator: bool,
    pub params: Vec<ParamSpec>,
    pub options: OpOptions,
    /// The store root holding its cache entries: that of its outputs. Placement only.
    #[serde(default)]
    pub location: Option<String>,
    /// `init` arguments that are Values: resolved before the process loads (§3.1).
    #[serde(default)]
    pub init_values: Vec<InitValue>,
    /// Columns the yielded type declares (hex Arrow IPC schema): an output table that gets
    /// no rows still has them.
    #[serde(default)]
    pub yield_schema: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InitValue {
    pub param: String,
    /// The call node whose return value it is.
    pub node: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ParamSpec {
    pub name: String,
    pub stream: bool,
    /// The annotated type (`module:qualname`), for the `resume=` parameter: its last yielded
    /// value of this type replaces it on resume.
    #[serde(default)]
    pub annotation: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OpOptions {
    pub batch: Option<BatchSpec>,
    pub by: Option<String>,
    pub key: Option<String>,
    pub store: bool,
    pub concurrency: u32,
    pub retries: u32,
    pub timeout: Option<f64>,
    pub resume: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BatchSpec {
    pub max_items: u32,
    pub max_cost: Option<f64>,
    pub cost: Option<Cost>,
    pub max_wait_ms: u64,
}

/// Where a row's `Batch(cost=)` comes from.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Cost {
    /// A numeric argument of the op, else a column of the table.
    Column(String),
    /// The function, evaluated on the worker.
    Callable,
}

/// The shape of a call site, from the op's signature and the call's arguments (§3.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Shape {
    /// 1→1: one row in, one value out; a Column.
    Row,
    /// 1→N: one row in, yields rows; a Table with `_parent`.
    Expand,
    /// No table input, yields: one call produces the table.
    Source,
    /// N→M: a stream in, yields; a Table.
    Stream,
    /// N→1: a stream in, returns; a Value.
    Reduce,
    /// 1→1 with a stream parameter read in full per row; a Column.
    RowStream,
    /// 1→N with a stream parameter read in full per row; a Table.
    ExpandStream,
    /// One call with no table input that returns (its arguments are constants and
    /// Values); a Value.
    Value,
    /// A class instance driven by method calls from the client (`p.actor`, design §3.11):
    /// one streaming call over its call log, the table it produces.
    Actor,
}

impl Shape {
    pub fn is_per_row(self) -> bool {
        matches!(
            self,
            Shape::Row | Shape::Expand | Shape::RowStream | Shape::ExpandStream
        )
    }
    /// One call reading whole streams (or none): N→M, N→1 and value calls.
    pub fn is_single_call(self) -> bool {
        matches!(self, Shape::Stream | Shape::Reduce | Shape::Value)
    }
    pub fn has_stream(self) -> bool {
        matches!(
            self,
            Shape::Stream | Shape::Reduce | Shape::RowStream | Shape::ExpandStream
        )
    }
    pub fn yields_rows(self) -> bool {
        matches!(
            self,
            Shape::Expand | Shape::Source | Shape::Stream | Shape::ExpandStream
        )
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeSpec {
    pub id: String,
    #[serde(flatten)]
    pub kind: NodeKind,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum NodeKind {
    /// One op call site. `key_base` = hash(op key, plain args): the part of every cell or
    /// call key that does not depend on input rows.
    Call {
        op: String,
        shape: Shape,
        key_base: Key,
        /// What `key_base` hashes after the op key: `call|<op key>|<key_rest>`.
        #[serde(default)]
        key_rest: Option<String>,
        /// `key_base` and `key_rest` under earlier releases' walker, when they differ: a call
        /// whose data exists only under it runs under it (`kept_calls`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        legacy_key_base: Option<Key>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        legacy_key_rest: Option<String>,
        args: Vec<ArgSpec>,
        /// The table whose rows a per-row call iterates.
        row_table: Option<String>,
    },
    /// A SQL node (`p.view`).
    View {
        sql: String,
        params: BTreeMap<String, serde_json::Value>,
        store: bool,
        inputs: Vec<String>,
        /// The writers of a table that copy another table's rows (`p.table(name, t)`, of a
        /// table, a view or a column), in rank order; `sql` is their union
        /// (`fg_store::sql::sources_sql`). Empty for every other view.
        #[serde(default)]
        sources: Vec<SourceArm>,
    },
    /// `t.of(T)`: yields of one type, its fields as columns (`fields` = None for `dict`:
    /// every column the yields have).
    Of {
        table: String,
        type_name: String,
        fields: Option<Vec<String>>,
        /// Columns `T` declares (hex Arrow IPC schema): the table has them with no rows.
        #[serde(default)]
        schema: Option<String>,
    },
    /// An `@fg.graph` call: one node in lineage; a listed inner node lists the inner nodes it
    /// reads.
    Graph {
        name: String,
        key: Key,
        inner: Vec<String>,
        #[serde(default)]
        doc: Option<String>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ArgSpec {
    pub param: String,
    #[serde(flatten)]
    pub value: ArgValue,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "arg", rename_all = "snake_case")]
pub enum ArgValue {
    /// A plain value, hashed by value on the client; the worker holds the value itself.
    /// `text`: a string as itself, any other value as its Python repr; past 200 characters
    /// cut, ending with the start of `hash` so that two long values never read the same.
    Const { hash: Key, text: String },
    /// Per-row values of a column (named, or the hidden name of an unnamed computed column),
    /// with struct field access.
    Column {
        table: String,
        column: String,
        fields: Vec<String>,
    },
    /// A table passed to a plain parameter: each row as one record.
    Rows { table: String },
    /// A table (or one column of it) passed to a stream parameter: its rows (values) in
    /// table order.
    Stream {
        table: String,
        #[serde(default)]
        column: Option<String>,
        #[serde(default)]
        fields: Vec<String>,
    },
    /// A single value (an N→1 output or a `.result`).
    Value { node: String },
    /// Resolved on the worker; only the name is hashed.
    Secret { name: String },
}

impl ArgValue {
    /// The table it reads, if it reads one.
    pub fn table(&self) -> Option<&str> {
        match self {
            ArgValue::Column { table, .. }
            | ArgValue::Rows { table }
            | ArgValue::Stream { table, .. } => Some(table),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TableSpec {
    pub name: String,
    #[serde(flatten)]
    pub source: TableSource,
    pub columns: Vec<ColumnSpec>,
    /// Named with `p.table` / `p.view`; anonymous tables get internal names.
    pub named: bool,
    /// Columns with a BTREE (`index=`). A speed option: it enters no key.
    #[serde(default)]
    pub index: Vec<String>,
    /// The store root holding it (`store=` a URI); `None`: the project's store. Placement
    /// only: in no key.
    #[serde(default)]
    pub location: Option<String>,
    /// `doc=`: what the table holds, for `fg.tables`. In no key.
    #[serde(default)]
    pub doc: Option<String>,
    /// `disk_cache=`: machines keep its data files and the blobs it names in their disk
    /// cache (design §7). Placement only: in no key.
    #[serde(default)]
    pub disk_cache: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum TableSource {
    /// Literal rows or `None`: editable with append/update/delete.
    Editable,
    /// A table this client did not define (e.g. another team's, named in SQL): always read
    /// as committed.
    Existing,
    /// The output of a node (a yielding call, a view or an `of`).
    Node { node: String },
    /// Rows several nodes write (`p.table(name, X)` once per writer, design §3.3): each
    /// writer's rows are `<writer>:<id>` with `_source = <writer>`, at `[rank] ++ _pos`.
    /// Writers other scripts defined are not here; their rows stay as committed.
    Writers { writers: Vec<Writer> },
}

impl TableSource {
    /// The nodes producing the table's rows: its node, or each writer's.
    pub fn nodes(&self) -> Vec<&str> {
        match self {
            TableSource::Node { node } => vec![node],
            TableSource::Writers { writers } => writers
                .iter()
                .filter_map(|w| match &w.rows {
                    WriterRows::Node { node } => Some(node.as_str()),
                    WriterRows::Table { .. } => None,
                })
                .collect(),
            TableSource::Editable | TableSource::Existing => Vec::new(),
        }
    }
}

/// One writer of a table, named by the table it reads.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Writer {
    pub name: String,
    #[serde(flatten)]
    pub rows: WriterRows,
    /// Given by the coordinator when the writer is first added; never reused for another
    /// writer of the table. `None` until the coordinator resolves the job's writers.
    #[serde(default)]
    pub rank: Option<u64>,
}

/// What a writer writes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "rows", rename_all = "snake_case")]
pub enum WriterRows {
    /// The rows a yielding call yields, committed by the call itself.
    Node { node: String },
    /// The rows of a table, with `column` of it as `value` when the writer is a column.
    /// The coordinator turns these into arms of one view node (`NodeKind::View` `sources`).
    Table {
        table: String,
        #[serde(default)]
        column: Option<String>,
    },
}

/// A writer copying a table's rows, resolved: rows of `table` become rows `name:<_id>`, at
/// positions `[rank] ++ _pos` (design §3.3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceArm {
    pub name: String,
    pub table: String,
    /// Its column written as `value`, for a writer that is a column.
    #[serde(default)]
    pub column: Option<String>,
    pub rank: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ColumnSpec {
    pub name: String,
    pub node: String,
    /// Named columns (`t["c"] = …`) are recipes stored in the table; unnamed ones, and
    /// those of a view that stores no rows, live only in their op's cache.
    pub stored: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkerSpec {
    pub name: String,
    pub ops: Vec<String>,
    pub env: Option<String>,
    pub cpu: f64,
    pub gpu: f64,
    pub memory: String,
    pub count: u32,
    pub hosts: Vec<String>,
    /// Listed through an `@fg.graph`: every step of a row runs in the same process.
    #[serde(default)]
    pub fused: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "target", rename_all = "snake_case")]
pub enum Target {
    Table { table: String },
    Column { table: String, column: String },
    Node { node: String },
}

/// A slice: a view of row `_id`s, evaluated when the job is planned.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SliceSpec {
    pub sql: String,
    #[serde(default)]
    pub params: serde_json::Value,
}

/// `p.run(...)` as sent to the coordinator.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RunRequest {
    pub graph: GraphSpec,
    pub targets: Vec<Target>,
    pub follow: bool,
    pub refresh: Vec<String>,
    /// `p.run(refresh={op: slice})`: op name → the slice view's SQL and parameters, whose
    /// rows' cells of the op are computed again (rule 8).
    #[serde(default)]
    pub slices: BTreeMap<String, SliceSpec>,
    /// Ops whose code keeps the cells of their previous code (`p.run(keep=)`).
    #[serde(default)]
    pub keep: Vec<String>,
    pub limit: Option<u64>,
    pub name: Option<String>,
    pub git_commit: Option<String>,
    pub git_dirty_hash: Option<String>,
    /// The hash of the job's code bundle (`fg.jobs.bundle`): the packed project source.
    pub bundle: String,
    /// The run's new small blobs (its code bundle, small literal files), sent with it:
    /// no upload round trips before the submit.
    #[serde(default, with = "base64_files")]
    pub blobs: BTreeMap<String, Vec<u8>>,
    pub client_host: String,
    /// The code workers run: test mode loads its call sites from it too.
    pub code: CodeRef,
    /// An actor's job (`p.actor`): it stops after this many ms without a call; `None`
    /// never stops on idle. Placement only.
    #[serde(default)]
    pub idle_ms: Option<u64>,
    /// Keyed by this release's walker: the first such run marks the store
    /// (`keys_v2_since`); calls whose data predates it keep their earlier keys.
    #[serde(default)]
    pub keys_v2: bool,
}

/// What process workers need besides the job's bundle (design §6, "code moves as a blob").
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CodeRef {
    /// The pickled call sites of the job: op functions, options and constant arguments.
    pub entry: String,
    /// The client's project root, and the import paths under it.
    pub root: String,
    pub paths: Vec<String>,
    /// The client's host id: workers on that host import from `root` directly.
    pub host: String,
    /// The client's Python version (`3.12`): workers run it, so code it pickled by value
    /// runs as it was written.
    pub python: String,
}

/// What a node runtime executes: the coordinator's resolution of a `RunRequest` under the
/// run rule (design §3.4).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobPlan {
    pub job_id: String,
    pub graph: GraphSpec,
    /// Node ids that run in this job.
    pub listed: BTreeSet<String>,
    /// Editable tables listed in this job: read live.
    pub live_tables: BTreeSet<String>,
    /// Unlisted inputs: table name → Lance version committed when the job started.
    pub fixed: BTreeMap<String, u64>,
    /// Recipe version per `table.column`, pinned at submit.
    pub recipes: BTreeMap<String, String>,
    pub refresh: BTreeSet<String>,
    /// Op → the `_id`s of the rows whose cells of it are computed again (`refresh={op:
    /// slice}`, evaluated at planning). A per-row op refreshes only them; any other whole.
    #[serde(default)]
    pub slices: BTreeMap<String, Vec<String>>,
    pub limit: Option<u64>,
    /// The code key (hex) of each part its listed nodes write, by table then part ("" its
    /// rows, else a column): commit logs carry them for a catalog rebuilt from the logs.
    #[serde(default)]
    pub codes: BTreeMap<String, BTreeMap<String, String>>,
    pub follow: bool,
    /// Calls that read whole streams or Values (N→M, N→1, value calls, and per-row calls
    /// with a stream parameter), keyed by node id: their keys are known before the run.
    #[serde(default)]
    pub calls: BTreeMap<String, CallPlan>,
    /// Feedback loops: each runs as one node (design §3.10).
    #[serde(default)]
    pub loops: Vec<LoopPlan>,
    /// The packed project source (its `pyproject.toml` and `uv.lock` included).
    pub bundle: String,
    #[serde(default)]
    pub code: Option<CodeRef>,
    /// The code version each op served by a worker in another language is keyed by: the last
    /// one a process of the op's worker declared before the job was planned.
    #[serde(default)]
    pub declared: BTreeMap<String, String>,
    /// The partitions this run covers (a partition lease, design §7); `None`: every row.
    #[serde(default)]
    pub partition: Option<fg_core::PartitionRange>,
    /// How a split job divides its tables (design §7): by fragment (each lease reads only
    /// its own fragments), or, for tables with fewer than two fragments per node, by row
    /// (each lease reads them all and keeps the rows whose root `_id` hashes into it).
    #[serde(default)]
    pub split_rows: bool,
    /// Op name → the version of its cache the job probes, taken when it was planned
    /// (`fg_store::cache::snapshot`): never the entries the job writes itself.
    #[serde(default)]
    pub cache_versions: BTreeMap<String, u64>,
    /// Table → its latest version when the job was planned (the coordinator's heads): a
    /// node opens a stored table there without listing its versions.
    #[serde(default)]
    pub heads: BTreeMap<String, u64>,
    /// Table or `cache:<op>` → (version, its manifest's size) for the versions in `heads`
    /// and `cache_versions` the coordinator committed: a node opens them with no HEAD.
    #[serde(default)]
    pub sizes: BTreeMap<String, (u64, u64)>,
    /// Table → (version, its manifest, protobuf-encoded) for small manifests of `heads` the
    /// coordinator holds: a node opens the table there with no request.
    #[serde(default)]
    pub manifests: BTreeMap<String, (u64, Vec<u8>)>,
    /// Files a node opens first (the op caches' manifests and index files), by path under
    /// the project's store, as the coordinator holds them: the node reads them from memory.
    #[serde(default, with = "base64_files")]
    pub files: BTreeMap<String, Vec<u8>>,
    /// The run's blobs its client sent with it (`RunRequest::blobs`), by hash: a node reads
    /// them from here, before they are in the store.
    #[serde(default, with = "base64_files")]
    pub blobs: BTreeMap<String, Vec<u8>>,
    /// Table → its coverage rows when the job was planned: (consumer, fragment, base,
    /// digest). A node reading the table at its planned head checks them, with no query.
    #[serde(default)]
    pub coverage: BTreeMap<String, Vec<(String, u64, String, String)>>,
    /// The project's partition count when the job was planned (design §7).
    pub partitions: u32,
    /// Tables of the graph with no version when the job was planned: nothing of an earlier
    /// run can be stale in them (no orphan sweeps, no replaced children).
    #[serde(default)]
    pub new_tables: BTreeSet<String>,
    /// Set when the job's per-row part runs in partition leases on several node runtimes
    /// while its other steps run on the home node and read its rows as they come (design §7).
    #[serde(default)]
    pub split: Option<SplitPlan>,
    /// An actor's job: its idle stop (`RunRequest::idle_ms`).
    #[serde(default)]
    pub idle_ms: Option<u64>,
    /// The store roots other than the project's that its datasets are in, by URI: who may
    /// run which step (design §7).
    #[serde(default)]
    pub stores: BTreeMap<String, StoreUse>,
}

/// A store root a job's datasets are in.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct StoreUse {
    /// Its `store_id`: a node runtime may touch it only where it sees this one.
    pub id: String,
    /// The job's tables and op caches (`cache:<op>`) there.
    pub datasets: BTreeSet<String>,
}

/// How a split job crosses machines: the node runtimes running its partition leases push
/// the rows of `tables` to the home node, which merges them in table order for its steps.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SplitPlan {
    /// The node runtime running the steps that are not per-row.
    pub home: String,
    /// Its data port, where the leases push their rows.
    pub home_addr: String,
    /// The listed per-row nodes: they run in the partition leases, not on the home node.
    pub producers: BTreeSet<String>,
    /// The tables whose listed columns the partition leases compute.
    pub tables: BTreeSet<String>,
    /// Those of `tables` whose source runs on the home node in this job: the leases read
    /// their rows as they commit, until the home node reports the source's last version.
    #[serde(default)]
    pub tailed: BTreeSet<String>,
    /// The partition leases, each one ordered stream of rows into the home node.
    pub ranges: Vec<fg_core::PartitionRange>,
}

impl JobPlan {
    /// Whether `op`'s cells are computed again on some or all rows (`refresh=`).
    pub fn refreshes(&self, op: &str) -> bool {
        self.refresh.contains(op) || self.slices.contains_key(op)
    }
}

impl JobPlan {
    /// What a partition lease of a split job runs: its per-row nodes only.
    pub fn producer_part(&self) -> Option<JobPlan> {
        let split = self.split.as_ref()?;
        let mut part = self.clone();
        part.listed = split.producers.clone();
        Some(part)
    }
}

/// Fixed number of `by=` buckets: changing `count` moves buckets, never their keys.
pub const BY_BUCKETS: u32 = 4096;

/// How one streaming node runs (design §3.5).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CallPlan {
    /// hash(op key, plain args, identity of each input).
    pub call_key: Key,
    /// The node's `key_base` (op key and plain args): calls of one call site share it, so
    /// a call can continue an earlier one and `.result` finds the committed value.
    pub base: Key,
    /// `count` of a streaming op without `by=`: one call with this many ranks (DDP).
    pub ranks: u32,
    /// `count` of a `by=` op: its processes. Keys hash to `BY_BUCKETS` buckets, each one
    /// call with its own state; bucket `b` runs on process `b mod count` (design §7).
    pub by: Option<u32>,
    /// Identity of each stream parameter's input, in parameter order: part of the cell
    /// keys of a per-row op with a stream parameter.
    #[serde(default)]
    pub streams: Vec<Key>,
}

/// The key `fg.ops` and `fg.calls` show for an op whose calls run as groups of `ranks`: a
/// DDP group size is part of it (design §1 rule 5).
pub fn group_op_key(op_key: Key, ranks: u32) -> Key {
    if ranks <= 1 {
        return op_key;
    }
    let mut h = fg_core::Hasher::new("fg-group");
    h.raw(&op_key.0).field(&ranks.to_le_bytes());
    h.finish()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LoopPlan {
    /// hash(the loop's op keys and args, identities of its inputs from outside the loop).
    pub key: Key,
    pub nodes: BTreeSet<String>,
}

impl JobPlan {
    /// The actor this job runs (`p.actor`): the name of its call log.
    pub fn actor(&self) -> Option<&str> {
        let node = self.graph.nodes.iter().find(|n| {
            matches!(
                n.kind,
                NodeKind::Call {
                    shape: Shape::Actor,
                    ..
                }
            )
        })?;
        self.graph.tables.iter().find_map(|t| match &t.source {
            TableSource::Node { node: n } if *n == node.id => Some(t.name.as_str()),
            _ => None,
        })
    }

    /// The loop a node belongs to.
    pub fn loop_of(&self, node: &str) -> Option<&LoopPlan> {
        self.loops.iter().find(|l| l.nodes.contains(node))
    }
    pub fn is_listed(&self, node: &str) -> bool {
        self.listed.contains(node)
    }
    pub fn recipe(&self, table: &str, column: &str) -> Option<&str> {
        self.recipes
            .get(&format!("{table}.{column}"))
            .map(String::as_str)
    }
    /// The rows this job reads of `table`, when `limit=` caps it: a root it reads (design
    /// §3.9), whose first rows in `_pos` order every reader sees.
    pub fn cap(&self, table: &str) -> Option<u64> {
        self.limit.filter(|_| self.live_tables.contains(table))
    }
}

/// The implicit CPU worker serving every op no `p.worker` names (design §3.8).
pub const DEFAULT_WORKER: &str = "default";

/// Worker definitions of a plan plus the implicit `default` worker for unassigned ops.
pub fn worker_specs(plan: &JobPlan) -> Vec<WorkerSpec> {
    let mut specs = plan.graph.workers.clone();
    let assigned: std::collections::BTreeSet<&str> = specs
        .iter()
        .flat_map(|w| w.ops.iter().map(String::as_str))
        .collect();
    let unassigned: Vec<String> = plan
        .graph
        .ops
        .iter()
        .filter(|o| !assigned.contains(o.name.as_str()))
        .map(|o| o.name.clone())
        .collect();
    specs.retain(|w| !w.ops.is_empty() && w.name != DEFAULT_WORKER);
    specs.push(WorkerSpec {
        name: DEFAULT_WORKER.into(),
        ops: unassigned,
        env: None,
        cpu: 1.0,
        gpu: 0.0,
        memory: "4GB".into(),
        count: 1,
        hosts: vec!["*".into()],
        fused: false,
    });
    specs
}

/// File bytes as they travel in a frame's JSON header: zstd-compressed, as base64 text
/// (a message within a connection's first send window costs one trip).
pub fn encode_file(bytes: &[u8]) -> String {
    use base64::Engine;
    let packed = zstd::encode_all(bytes, 3).expect("zstd compresses bytes in memory");
    base64::engine::general_purpose::STANDARD.encode(packed)
}

/// The bytes `encode_file` made `text` from.
pub fn decode_file(text: &str) -> Result<Vec<u8>, String> {
    use base64::Engine;
    let packed = base64::engine::general_purpose::STANDARD
        .decode(text)
        .map_err(|e| e.to_string())?;
    zstd::decode_all(&packed[..]).map_err(|e| e.to_string())
}

/// File bytes in a frame's JSON header (`encode_file`).
mod base64_files {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::collections::BTreeMap;

    pub fn serialize<S: Serializer>(
        m: &BTreeMap<String, Vec<u8>>,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        let text: BTreeMap<&String, String> =
            m.iter().map(|(k, v)| (k, super::encode_file(v))).collect();
        text.serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<BTreeMap<String, Vec<u8>>, D::Error> {
        let text = BTreeMap::<String, String>::deserialize(d)?;
        text.into_iter()
            .map(|(k, v)| Ok((k, super::decode_file(&v).map_err(serde::de::Error::custom)?)))
            .collect()
    }
}
