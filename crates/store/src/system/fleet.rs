use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::catalog::Catalog;
use arrow::array::{
    ArrayRef, BooleanArray, Float64Array, ListBuilder, RecordBatch, StringBuilder, StructBuilder,
    UInt32Builder, UInt64Array, UInt64Builder,
};
use arrow::datatypes::{DataType, Field, Fields, Schema};
use fg_core::{Error, Result};
use fg_protocol::{GraphSpec, Progress};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};

use crate::system::catalog_tables::{string_list, strings, times, ts};

/// System tables of what the coordinator holds in memory: the graph of each job with its
/// live counters, the projects and the node runtimes. Built only for a query naming them.
pub const FLEET_TABLES: [&str; 3] = ["edges", "nodes", "projects"];

/// Whose rows `fg.projects` and `fg.nodes` show: one organization's (an organization
/// token), or every organization's (a cluster without tokens, an owner token).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Scope {
    #[default]
    Org,
    Cluster,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProjectRow {
    pub org: String,
    /// Its name within the organization.
    pub name: String,
    pub store: String,
    pub created: i64,
    /// When a client last connected.
    pub opened: Option<i64>,
}

/// A job lease a node holds: the job's own (`lo`, `hi` None) or a partition lease.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LeaseRow {
    pub org: String,
    pub project: String,
    pub job: String,
    pub generation: Option<u64>,
    pub lo: Option<u32>,
    pub hi: Option<u32>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeRow {
    pub id: String,
    pub host: String,
    pub labels: Vec<String>,
    pub cpu: f64,
    pub gpu: f64,
    /// The machine's memory (its cgroup limit, if lower), in bytes.
    pub memory: u64,
    /// The node's memory limit (`fg node --memory`), in bytes.
    pub budget: u64,
    pub started: i64,
    pub alive: bool,
    pub leases: Vec<LeaseRow>,
    /// The fieldgraph version it runs.
    #[serde(default)]
    pub version: Option<String>,
}

/// Per job, per op: the counters of a project's running jobs.
pub type Running = BTreeMap<String, BTreeMap<String, Progress>>;

/// Where the fleet tables come from: the coordinator, or the in-process runtime of test mode.
pub trait Fleet: Send + Sync {
    fn projects(&self, scope: Scope) -> BoxFuture<'_, Result<Vec<ProjectRow>>>;
    fn nodes(&self, scope: Scope) -> BoxFuture<'_, Result<Vec<NodeRow>>>;
    fn running(&self) -> BoxFuture<'_, Result<Running>>;
}

/// `12.3 GB`.
pub fn gigabytes(bytes: u64) -> String {
    format!("{:.1} GB", bytes as f64 / (1u64 << 30) as f64)
}

fn u64s(v: Vec<Option<u64>>) -> ArrayRef {
    Arc::new(UInt64Array::from(v))
}

fn lease_fields() -> Fields {
    Fields::from(vec![
        Field::new("org", DataType::Utf8, false),
        Field::new("project", DataType::Utf8, false),
        Field::new("job", DataType::Utf8, false),
        Field::new("generation", DataType::UInt64, true),
        Field::new("lo", DataType::UInt32, true),
        Field::new("hi", DataType::UInt32, true),
    ])
}

fn list_of(item: DataType) -> DataType {
    DataType::List(Arc::new(Field::new("item", item, true)))
}

/// One fleet table (`edges`, `nodes`, `projects`). Without a `fleet` (`fg sql` on a store),
/// `fg.edges` has the counters jobs recorded at their last commit, and the others are empty.
pub async fn fleet_table(
    catalog: &Catalog,
    fleet: Option<&dyn Fleet>,
    scope: Scope,
    name: &str,
) -> Result<RecordBatch> {
    match name {
        "edges" => {
            let running = match fleet {
                Some(f) => f.running().await?,
                None => Running::new(),
            };
            edges(catalog, &running).await
        }
        "projects" => {
            let ps = match fleet {
                Some(f) => f.projects(scope).await?,
                None => vec![],
            };
            projects(&ps)
        }
        "nodes" => {
            let ns = match fleet {
                Some(f) => f.nodes(scope).await?,
                None => vec![],
            };
            nodes(&ns)
        }
        other => Err(Error::NotFound(format!("system table fg.{other}"))),
    }
}

/// One row per input of each table and value box of each job's graph (`fg_graph::Flow`),
/// with the counters of the op or view writing it.
async fn edges(catalog: &Catalog, running: &Running) -> Result<RecordBatch> {
    let mut job = vec![];
    let mut upstream = vec![];
    let mut downstream = vec![];
    let mut op = vec![];
    let mut label = vec![];
    let mut rows_in = vec![];
    let mut queued = vec![];
    let mut read = vec![];
    let (mut starved, mut saturated, mut blocked) = (vec![], vec![], vec![]);
    let mut stored = catalog.job_progresses().await?;
    for (id, graph) in catalog.job_graphs().await? {
        let spec: GraphSpec =
            serde_json::from_str(&graph).map_err(|e| Error::Protocol(e.to_string()))?;
        let progress: BTreeMap<String, Progress> = match running.get(&id) {
            Some(p) => p.clone(),
            None => stored
                .remove(&id)
                .and_then(|s| serde_json::from_str(&s).ok())
                .unwrap_or_default(),
        };
        // Rows are the inputs of tables and values: neither a view's shape nor the columns
        // its SQL reads changes them.
        let d = fg_graph::describe(
            &spec,
            &|_, _, _| false,
            &|_| BTreeSet::new(),
            &fg_graph::Counts::new(),
            None,
        )?;
        for f in d.flows {
            let p = f.op.as_ref().and_then(|o| progress.get(o));
            job.push(Some(id.clone()));
            upstream.push(f.upstream);
            downstream.push(Some(f.downstream));
            rows_in.push(p.map(|p| p.rows_in));
            queued.push(p.map(|p| p.rows_in.saturating_sub(p.done + p.cached + p.failed)));
            read.push(p.map(|p| p.read));
            let s = |us: u64| us as f64 / 1e6;
            starved.push(p.map(|p| s(p.starved_us)));
            saturated.push(p.map(|p| s(p.saturated_us)));
            blocked.push(p.map(|p| s(p.blocked_us)));
            op.push(f.op);
            label.push(f.label);
        }
    }
    let schema = Schema::new(vec![
        Field::new("job", DataType::Utf8, false),
        Field::new("upstream", DataType::Utf8, true),
        Field::new("downstream", DataType::Utf8, false),
        Field::new("op", DataType::Utf8, true),
        Field::new("label", list_of(DataType::Utf8), true),
        Field::new("rows_in", DataType::UInt64, true),
        Field::new("queued", DataType::UInt64, true),
        Field::new("read", DataType::UInt64, true),
        Field::new("starved_s", DataType::Float64, true),
        Field::new("saturated_s", DataType::Float64, true),
        Field::new("blocked_s", DataType::Float64, true),
    ]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            strings(job),
            strings(upstream),
            strings(downstream),
            strings(op),
            string_list(label),
            u64s(rows_in),
            u64s(queued),
            u64s(read),
            Arc::new(Float64Array::from(starved)),
            Arc::new(Float64Array::from(saturated)),
            Arc::new(Float64Array::from(blocked)),
        ],
    )
    .map_err(Error::storage)
}

fn projects(ps: &[ProjectRow]) -> Result<RecordBatch> {
    let schema = Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("org", DataType::Utf8, false),
        Field::new("store", DataType::Utf8, false),
        Field::new("created", ts(), true),
        Field::new("opened", ts(), true),
    ]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            strings(ps.iter().map(|p| Some(p.name.clone())).collect()),
            strings(ps.iter().map(|p| Some(p.org.clone())).collect()),
            strings(ps.iter().map(|p| Some(p.store.clone())).collect()),
            times(ps.iter().map(|p| Some(p.created)).collect()),
            times(ps.iter().map(|p| p.opened).collect()),
        ],
    )
    .map_err(Error::storage)
}

fn nodes(ns: &[NodeRow]) -> Result<RecordBatch> {
    let mut leases = ListBuilder::new(StructBuilder::from_fields(lease_fields(), ns.len()));
    for n in ns {
        for l in &n.leases {
            let s = leases.values();
            s.field_builder::<StringBuilder>(0)
                .unwrap()
                .append_value(&l.org);
            s.field_builder::<StringBuilder>(1)
                .unwrap()
                .append_value(&l.project);
            s.field_builder::<StringBuilder>(2)
                .unwrap()
                .append_value(&l.job);
            s.field_builder::<UInt64Builder>(3)
                .unwrap()
                .append_option(l.generation);
            s.field_builder::<UInt32Builder>(4)
                .unwrap()
                .append_option(l.lo);
            s.field_builder::<UInt32Builder>(5)
                .unwrap()
                .append_option(l.hi);
            s.append(true);
        }
        leases.append(true);
    }
    let schema = Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("host", DataType::Utf8, false),
        Field::new("labels", list_of(DataType::Utf8), true),
        Field::new("cpu", DataType::Float64, true),
        Field::new("gpu", DataType::Float64, true),
        Field::new("memory", DataType::Utf8, true),
        Field::new("budget", DataType::Utf8, true),
        Field::new("started", ts(), true),
        Field::new("alive", DataType::Boolean, false),
        Field::new("leases", list_of(DataType::Struct(lease_fields())), true),
        Field::new("version", DataType::Utf8, true),
    ]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            strings(ns.iter().map(|n| Some(n.id.clone())).collect()),
            strings(ns.iter().map(|n| Some(n.host.clone())).collect()),
            string_list(ns.iter().map(|n| n.labels.clone()).collect()),
            Arc::new(Float64Array::from(
                ns.iter().map(|n| n.cpu).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                ns.iter().map(|n| n.gpu).collect::<Vec<_>>(),
            )),
            strings(ns.iter().map(|n| Some(gigabytes(n.memory))).collect()),
            strings(ns.iter().map(|n| Some(gigabytes(n.budget))).collect()),
            times(ns.iter().map(|n| Some(n.started)).collect()),
            Arc::new(BooleanArray::from(
                ns.iter().map(|n| n.alive).collect::<Vec<_>>(),
            )),
            Arc::new(leases.finish()),
            strings(ns.iter().map(|n| n.version.clone()).collect()),
        ],
    )
    .map_err(Error::storage)
}
