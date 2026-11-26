//! System tables (spec 5.48, 5.62, 8.2): the catalog-backed `fg.jobs`, `fg.ops`,
//! `fg.recipes`, `fg.workers`, `fg.versions`, `fg.tables`, and the coordinator-memory
//! `fg.edges`, `fg.projects`, `fg.nodes`, registered by `register_system` on the
//! coordinator's engine only. `fg.calls`, `fg.errors`, `fg.logs` are Lance tables every
//! engine reads (`engine.rs`); their schemas are here.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, ListBuilder, MapBuilder, RecordBatch,
    StringArray, StringBuilder, StructBuilder, TimestampMicrosecondArray, UInt32Array,
    UInt32Builder, UInt64Array, UInt64Builder,
};
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use fg_core::{Error, Result};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};

use crate::auth::registry::Access;
use crate::catalog::db::{Catalog, VersionKind};
use crate::catalog::records::{RecipeRow, ViewRow};
use crate::tables::{TableKind, Tables};

/// The `fg.*` tables served from the catalog or coordinator memory (spec 8.2).
pub const CATALOG_TABLES: [&str; 9] = [
    "fg.jobs",
    "fg.ops",
    "fg.recipes",
    "fg.workers",
    "fg.versions",
    "fg.tables",
    "fg.edges",
    "fg.projects",
    "fg.nodes",
];

/// Each method takes the caller's `Access` (UC058). A job being cancelled shows as
/// `running` in `fg.jobs`; there is no `cancelling` status.
pub trait Fleet: Send + Sync {
    fn edges(&self, who: &Access) -> RecordBatch;
    fn projects(&self, who: &Access) -> RecordBatch;
    fn nodes(&self, who: &Access) -> RecordBatch;
    /// The coordinator's in-memory definitions of `project` (spec 5.62).
    fn definitions(&self, who: &Access, project: &str) -> Arc<Definitions>;
}

/// What `Fleet::definitions` returns (spec 5.62).
#[derive(Clone, Debug, Default)]
pub struct Definitions {
    pub recipes: Vec<RecipeRow>,
    pub views: Vec<ViewRow>,
    /// table → every writer (op and table writers) with its rank.
    pub writers: BTreeMap<String, Vec<(fg_protocol::Writer, u64)>>,
}

/// Whose rows `fg.projects` and `fg.nodes` show (kept, `S/system/fleet.rs:21-29`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Scope {
    #[default]
    Org,
    Cluster,
}

/// One `fg.projects` row (kept).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProjectRow {
    pub org: String,
    pub name: String,
    pub store: String,
    pub created: i64,
    pub opened: Option<i64>,
}

/// One `fg.nodes` row (kept).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeRow {
    pub id: String,
    pub host: String,
    pub labels: Vec<String>,
    pub cpu: f64,
    pub gpu: f64,
    pub memory: u64,
    pub budget: u64,
    pub started: i64,
    pub alive: bool,
    pub leases: Vec<NodeLease>,
    #[serde(default)]
    pub version: Option<String>,
}

/// A lease a node holds (`fg.nodes.leases`).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeLease {
    pub org: String,
    pub project: String,
    pub job: String,
    pub generation: u64,
    pub sets: Vec<fg_protocol::SetRange>,
}

// ---- Arrow helpers

const S: DataType = DataType::Utf8;
const F: DataType = DataType::Float64;
const U64: DataType = DataType::UInt64;
const U32: DataType = DataType::UInt32;
const B: DataType = DataType::Boolean;

fn ts() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}
fn list_of(item: DataType) -> DataType {
    DataType::List(Arc::new(Field::new("item", item, true)))
}
/// A nullable field.
fn n(name: &str, ty: DataType) -> Field {
    Field::new(name, ty, true)
}
/// A non-null field.
fn nn(name: &str, ty: DataType) -> Field {
    Field::new(name, ty, false)
}
fn strings(v: Vec<Option<String>>) -> ArrayRef {
    Arc::new(StringArray::from(v))
}
fn s<T>(rows: &[T], f: impl Fn(&T) -> Option<String>) -> ArrayRef {
    strings(rows.iter().map(f).collect())
}
fn times<T>(rows: &[T], f: impl Fn(&T) -> Option<i64>) -> ArrayRef {
    Arc::new(
        TimestampMicrosecondArray::from(rows.iter().map(f).collect::<Vec<_>>())
            .with_timezone("UTC"),
    )
}
fn floats<T>(rows: &[T], f: impl Fn(&T) -> Option<f64>) -> ArrayRef {
    Arc::new(Float64Array::from(rows.iter().map(f).collect::<Vec<_>>()))
}
fn u64s<T>(rows: &[T], f: impl Fn(&T) -> Option<u64>) -> ArrayRef {
    Arc::new(UInt64Array::from(rows.iter().map(f).collect::<Vec<_>>()))
}
fn bools<T>(rows: &[T], f: impl Fn(&T) -> bool) -> ArrayRef {
    Arc::new(BooleanArray::from(rows.iter().map(f).collect::<Vec<_>>()))
}
fn string_list(values: impl Iterator<Item = Vec<String>>) -> ArrayRef {
    let mut b = ListBuilder::new(StringBuilder::new());
    for v in values {
        b.append_value(v.into_iter().map(Some));
    }
    Arc::new(b.finish())
}
fn json_strings(s: &str) -> Vec<String> {
    let Ok(serde_json::Value::Array(a)) = serde_json::from_str::<serde_json::Value>(s) else {
        return Vec::new();
    };
    a.into_iter()
        .map(|v| {
            v.as_str()
                .map(str::to_string)
                .unwrap_or_else(|| v.to_string())
        })
        .collect()
}
fn gigabytes(bytes: u64) -> Option<String> {
    Some(format!("{:.1} GB", bytes as f64 / (1u64 << 30) as f64))
}

/// System tables get `_id` and `_pos` like every table (kept rule): `schema` + the two.
fn with_row_fields(mut fields: Vec<Field>) -> SchemaRef {
    fields.extend([n("_id", S), n("_pos", list_of(DataType::Int64))]);
    Arc::new(Schema::new(fields))
}
/// The columns of a `with_row_fields` batch: `columns`, then `_id` from `ids`, `_pos` = [row].
fn with_row_columns(
    schema: SchemaRef,
    mut columns: Vec<ArrayRef>,
    ids: Vec<String>,
) -> Result<RecordBatch> {
    let mut pos = ListBuilder::new(arrow::array::Int64Builder::new());
    for i in 0..ids.len() {
        pos.append_value([Some(i as i64)]);
    }
    columns.push(Arc::new(StringArray::from(ids)));
    columns.push(Arc::new(pos.finish()));
    RecordBatch::try_new(schema, columns).map_err(Error::storage)
}

// ---- fleet rows

fn lease_fields() -> Fields {
    let set = Fields::from(vec![nn("set", S), nn("lo", U32), nn("hi", U32)]);
    let sets = n("sets", list_of(DataType::Struct(set)));
    Fields::from(vec![
        nn("org", S),
        nn("project", S),
        nn("job", S),
        n("generation", U64),
        sets,
    ])
}

/// The Arrow rows of `Fleet::projects` (today's builder, `S/system/fleet.rs`).
pub fn projects_batch(rows: &[ProjectRow]) -> RecordBatch {
    let schema = with_row_fields(vec![
        nn("name", S),
        nn("org", S),
        nn("store", S),
        n("created", ts()),
        n("opened", ts()),
    ]);
    let columns = vec![
        s(rows, |p| Some(p.name.clone())),
        s(rows, |p| Some(p.org.clone())),
        s(rows, |p| Some(p.store.clone())),
        times(rows, |p| Some(p.created)),
        times(rows, |p| p.opened),
    ];
    let ids = rows
        .iter()
        .map(|p| format!("{}.{}", p.org, p.name))
        .collect();
    with_row_columns(schema, columns, ids).expect("projects columns match their schema")
}

/// The Arrow rows of `Fleet::nodes` (today's builder, leases with their `SetRange`s).
pub fn nodes_batch(rows: &[NodeRow]) -> RecordBatch {
    let mut leases = ListBuilder::new(StructBuilder::from_fields(lease_fields(), rows.len()));
    for node in rows {
        for l in &node.leases {
            let b = leases.values();
            b.field_builder::<StringBuilder>(0)
                .expect("org")
                .append_value(&l.org);
            b.field_builder::<StringBuilder>(1)
                .expect("project")
                .append_value(&l.project);
            b.field_builder::<StringBuilder>(2)
                .expect("job")
                .append_value(&l.job);
            b.field_builder::<UInt64Builder>(3)
                .expect("generation")
                .append_value(l.generation);
            let sets = b
                .field_builder::<ListBuilder<Box<dyn arrow::array::ArrayBuilder>>>(4)
                .expect("sets");
            for r in &l.sets {
                let st = sets
                    .values()
                    .as_any_mut()
                    .downcast_mut::<StructBuilder>()
                    .expect("set struct");
                st.field_builder::<StringBuilder>(0)
                    .expect("set")
                    .append_value(&r.set);
                st.field_builder::<UInt32Builder>(1)
                    .expect("lo")
                    .append_value(r.lo);
                st.field_builder::<UInt32Builder>(2)
                    .expect("hi")
                    .append_value(r.hi);
                st.append(true);
            }
            sets.append(true);
            b.append(true);
        }
        leases.append(true);
    }
    let schema = with_row_fields(vec![
        nn("id", S),
        nn("host", S),
        n("labels", list_of(S)),
        n("cpu", F),
        n("gpu", F),
        n("memory", S),
        n("budget", S),
        n("started", ts()),
        nn("alive", B),
        n("leases", list_of(DataType::Struct(lease_fields()))),
        n("version", S),
    ]);
    let columns = vec![
        s(rows, |r| Some(r.id.clone())),
        s(rows, |r| Some(r.host.clone())),
        string_list(rows.iter().map(|r| r.labels.clone())),
        floats(rows, |r| Some(r.cpu)),
        floats(rows, |r| Some(r.gpu)),
        s(rows, |r| gigabytes(r.memory)),
        s(rows, |r| gigabytes(r.budget)),
        times(rows, |r| Some(r.started)),
        bools(rows, |r| r.alive),
        Arc::new(leases.finish()),
        s(rows, |r| r.version.clone()),
    ];
    let ids = rows.iter().map(|r| r.id.clone()).collect();
    with_row_columns(schema, columns, ids).expect("nodes columns match their schema")
}

// ---- Lance system tables (spec §6.4; today `S/system/writer.rs:252`, `:364`, `:395`)

/// `fg.calls` (and `calls_recent`) columns, including `_id` and `_pos`.
pub fn calls_schema() -> SchemaRef {
    let args = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new())
        .finish()
        .data_type()
        .clone();
    with_row_fields(vec![
        n("id", S),
        n("job", S),
        n("op", S),
        n("op_key", S),
        n("call_key", S),
        n("partition", U32),
        n("worker", S),
        n("attempt", U32),
        n("started", ts()),
        n("finished", ts()),
        n("status", S),
        n("rows_in", U64),
        n("rows_out", U64),
        n("rows_cached", U64),
        n("cursor", S),
        n("gpu_seconds", F),
        n("wait_s", F),
        n("blob_s", F),
        n("worker_s", F),
        n("transfer_s", F),
        n("bytes_in", U64),
        n("bytes_out", U64),
        n("args", args),
    ])
}

/// Where the time of one per-row batch went, in seconds, and the Arrow bytes it moved
/// (kept, `S/system/writer.rs:52-66`): `fg.calls` `wait_s` .. `bytes_out`. `wait`: for a free
/// worker process (or the op's `batch=` queue); `blob`: fetching its input blobs; `worker`: in
/// the worker (`None`, and so `transfer`, when the worker does not report it); `transfer`:
/// sending the batch and its reply.
#[derive(Clone, Copy, Debug, Default)]
pub struct CallTimes {
    pub wait: f64,
    pub blob: f64,
    pub worker: Option<f64>,
    pub transfer: Option<f64>,
    pub bytes_in: u64,
    pub bytes_out: u64,
}

/// One `fg.calls` row as a node builds it (kept, `S/system/writer.rs:25-47`). `times`: where a
/// per-row call's time went, `None` for other calls (the six columns NULL); `args`: each
/// argument of the call site as text, `None` for a call of no call site (a feedback loop).
#[derive(Clone, Debug)]
pub struct CallEvent {
    pub id: String,
    pub job: String,
    pub op: String,
    pub op_key: String,
    pub call_key: Option<String>,
    pub partition: u32,
    pub worker: String,
    pub attempt: u32,
    pub started: i64,
    pub finished: Option<i64>,
    pub status: String,
    pub rows_in: u64,
    pub rows_out: u64,
    pub rows_cached: u64,
    pub cursor: Option<String>,
    pub gpu_seconds: f64,
    pub times: Option<CallTimes>,
    pub args: Option<Arc<Vec<(String, String)>>>,
}

/// The rows of `events` in `calls_schema()` (kept, `S/system/writer.rs:252-300`).
pub fn calls_rows(events: &[CallEvent]) -> Result<RecordBatch> {
    let c = events;
    let mut args = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    for e in c {
        for (k, v) in e.args.iter().flat_map(|a| a.iter()) {
            args.keys().append_value(k);
            args.values().append_value(v);
        }
        args.append(e.args.is_some()).map_err(Error::storage)?;
    }
    let u32s = |f: fn(&CallEvent) -> u32| {
        Arc::new(UInt32Array::from(c.iter().map(f).collect::<Vec<_>>())) as ArrayRef
    };
    let columns: Vec<ArrayRef> = vec![
        s(c, |e| Some(e.id.clone())),
        s(c, |e| Some(e.job.clone())),
        s(c, |e| Some(e.op.clone())),
        s(c, |e| Some(e.op_key.clone())),
        s(c, |e| e.call_key.clone()),
        u32s(|e| e.partition),
        s(c, |e| Some(e.worker.clone())),
        u32s(|e| e.attempt),
        times(c, |e| Some(e.started)),
        times(c, |e| e.finished),
        s(c, |e| Some(e.status.clone())),
        u64s(c, |e| Some(e.rows_in)),
        u64s(c, |e| Some(e.rows_out)),
        u64s(c, |e| Some(e.rows_cached)),
        s(c, |e| e.cursor.clone()),
        floats(c, |e| Some(e.gpu_seconds)),
        floats(c, |e| e.times.map(|t| t.wait)),
        floats(c, |e| e.times.map(|t| t.blob)),
        floats(c, |e| e.times.and_then(|t| t.worker)),
        floats(c, |e| e.times.and_then(|t| t.transfer)),
        u64s(c, |e| e.times.map(|t| t.bytes_in)),
        u64s(c, |e| e.times.map(|t| t.bytes_out)),
        Arc::new(args.finish()),
    ];
    let ids = c.iter().map(|e| e.id.clone()).collect();
    with_row_columns(calls_schema(), columns, ids)
}

/// `fg.errors` user columns: one row per failed row or call after its last attempt; the
/// failed row's id is the row's `_id`. The traceback is stored inline (no `fg.tracebacks`).
pub fn errors_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        n("job", S),
        n("op", S),
        n("call", S),
        n("attempts", U32),
        n("error_type", S),
        n("message", S),
        n("traceback", S),
        n("time", ts()),
    ]))
}

/// `fg.logs` user columns.
pub fn logs_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        n("job", S),
        n("op", S),
        n("worker", S),
        n("process", S),
        n("time", ts()),
        n("stream", S),
        n("line", S),
    ]))
}

/// `system/<name>.lance` names: `fg.calls` → "calls", `calls_recent`, "errors", "logs".
pub fn system_table(name: &str) -> Option<&'static str> {
    match name {
        "fg.calls" => Some("calls"),
        "calls_recent" => Some("calls_recent"),
        "fg.errors" => Some("errors"),
        "fg.logs" => Some("logs"),
        _ => None,
    }
}

// ---- providers

type Rows = Arc<dyn Fn() -> BoxFuture<'static, Result<RecordBatch>> + Send + Sync>;

/// One `fg.*` table, catalog-backed (the query runs at scan) or from coordinator memory.
// plan gap: `rows` is a closure over the catalog, project and definitions (the plan's
// `fn(&Catalog, &str)` cannot carry `fg.tables`' `Definitions` and `Tables`); the plan's
// `FleetTable` is the same provider over a closure that asks the fleet.
struct CatalogTable {
    schema: SchemaRef,
    rows: Rows,
}

impl std::fmt::Debug for CatalogTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CatalogTable")
    }
}

#[async_trait]
impl TableProvider for CatalogTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let b = (self.rows)()
            .await
            .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;
        Ok(MemorySourceConfig::try_new_exec(
            &[vec![b]],
            self.schema.clone(),
            projection.cloned(),
        )?)
    }
}

/// Registers the catalog- and memory-backed `fg.*` tables under schema `fg` of `ctx`.
// plan gap: the plan's `(ctx, catalog: &Catalog, tables: &Tables, fleet)` has no project and
// no caller `Access`, and lazy providers must own the catalog and tables: this takes
// `Arc`s, the project and `who`.
pub fn register_system(
    ctx: &SessionContext,
    catalog: &Arc<Catalog>,
    tables: &Arc<Tables>,
    fleet: Arc<dyn Fleet>,
    project: &str,
    who: &Access,
) -> Result<()> {
    let fg = datafusion::catalog::MemorySchemaProvider::new();
    let reg = |name: &str, schema: SchemaRef, rows: Rows| -> Result<()> {
        let t = Arc::new(CatalogTable { schema, rows });
        datafusion::catalog::SchemaProvider::register_table(&fg, name.to_string(), t)
            .map_err(Error::sql)?;
        Ok(())
    };
    let lazy = |f: fn(Arc<Catalog>, String) -> BoxFuture<'static, Result<RecordBatch>>| -> Rows {
        let (c, p) = (catalog.clone(), project.to_string());
        Arc::new(move || f(c.clone(), p.clone()))
    };
    reg(
        "jobs",
        jobs_schema(),
        lazy(|c, p| Box::pin(async move { jobs_rows(&c, &p).await })),
    )?;
    reg(
        "ops",
        ops_schema(),
        lazy(|c, p| Box::pin(async move { ops_rows(&c, &p).await })),
    )?;
    reg(
        "recipes",
        recipes_schema(),
        lazy(|c, p| Box::pin(async move { recipes_rows(&c, &p).await })),
    )?;
    reg(
        "workers",
        workers_schema(),
        lazy(|c, p| Box::pin(async move { workers_rows(&c, &p).await })),
    )?;
    reg(
        "versions",
        versions_schema(),
        lazy(|c, p| Box::pin(async move { versions_rows(&c, &p).await })),
    )?;
    let defs = fleet.definitions(who, project);
    let (c, t, p) = (catalog.clone(), tables.clone(), project.to_string());
    reg(
        "tables",
        tables_schema(),
        Arc::new(move || {
            let (c, t, p, d) = (c.clone(), t.clone(), p.clone(), defs.clone());
            Box::pin(async move { tables_rows(&d, &c, &t, &p).await })
        }),
    )?;
    let (fleet_e, who_e, c_e, p_e) = (
        fleet.clone(),
        who.clone(),
        catalog.clone(),
        project.to_string(),
    );
    reg(
        "edges",
        edges_schema(),
        Arc::new(move || {
            let (fleet, who, c, p) = (fleet_e.clone(), who_e.clone(), c_e.clone(), p_e.clone());
            Box::pin(async move {
                let live = fleet.edges(&who);
                if live.num_rows() > 0 {
                    return Ok(live);
                }
                edges_rows(&c, &p).await
            })
        }),
    )?;
    for name in ["projects", "nodes"] {
        let (fleet, who) = (fleet.clone(), who.clone());
        let rows = move || match name {
            "projects" => fleet.projects(&who),
            _ => fleet.nodes(&who),
        };
        let schema = rows().schema();
        reg(
            name,
            schema,
            Arc::new(move || {
                let b = rows();
                Box::pin(async move { Ok(b) })
            }),
        )?;
    }
    let default = ctx
        .catalog("datafusion")
        .ok_or_else(|| Error::Sql("no default catalog".into()))?;
    default
        .register_schema("fg", Arc::new(fg))
        .map_err(Error::sql)?;
    Ok(())
}

// ---- catalog row builders

fn input_fields() -> Fields {
    Fields::from(vec![
        n("node", S),
        n("table", S),
        n("version", U64),
        n("value", S),
    ])
}

fn jobs_schema() -> SchemaRef {
    let input = input_fields();
    with_row_fields(vec![
        nn("id", S),
        n("name", S),
        nn("status", S),
        n("submitted", ts()),
        n("started", ts()),
        n("finished", ts()),
        n("git_commit", S),
        n("git_dirty_hash", S),
        n("bundle", S),
        n("client_host", S),
        n("targets", list_of(S)),
        nn("pinned", B),
        n("inputs", list_of(DataType::Struct(input))),
    ])
}

/// fg.jobs. `inputs` is JSON table → version (or `{"value", "blob"}` for a value, which has
/// no table version: version NULL, spec 6.43).
async fn jobs_rows(c: &Catalog, p: &str) -> Result<RecordBatch> {
    let jobs = c.jobs(p, 1_000_000).await?;
    let mut inputs = ListBuilder::new(StructBuilder::from_fields(input_fields(), jobs.len()));
    for j in &jobs {
        let parsed: BTreeMap<String, serde_json::Value> =
            serde_json::from_str(&j.inputs).unwrap_or_default();
        for (table, v) in parsed {
            if let Some(val) = v.get("value").and_then(|x| x.as_str()) {
                let b = inputs.values();
                b.field_builder::<StringBuilder>(0)
                    .expect("node")
                    .append_value(&table);
                b.field_builder::<StringBuilder>(1)
                    .expect("table")
                    .append_null();
                b.field_builder::<UInt64Builder>(2)
                    .expect("version")
                    .append_null();
                b.field_builder::<StringBuilder>(3)
                    .expect("value")
                    .append_value(val);
                b.append(true);
            } else if let Some(arr) = v.as_array() {
                for item in arr {
                    let b = inputs.values();
                    b.field_builder::<StringBuilder>(0)
                        .expect("node")
                        .append_null();
                    b.field_builder::<StringBuilder>(1)
                        .expect("table")
                        .append_value(&table);
                    b.field_builder::<UInt64Builder>(2)
                        .expect("version")
                        .append_option(item.as_u64());
                    b.field_builder::<StringBuilder>(3)
                        .expect("value")
                        .append_null();
                    b.append(true);
                }
            } else {
                let b = inputs.values();
                b.field_builder::<StringBuilder>(0)
                    .expect("node")
                    .append_null();
                b.field_builder::<StringBuilder>(1)
                    .expect("table")
                    .append_value(&table);
                b.field_builder::<UInt64Builder>(2)
                    .expect("version")
                    .append_option(v.as_u64());
                b.field_builder::<StringBuilder>(3)
                    .expect("value")
                    .append_null();
                b.append(true);
            }
        }
        inputs.append(true);
    }
    let j = &jobs;
    let columns = vec![
        s(j, |j| Some(j.id.clone())),
        s(j, |j| j.name.clone()),
        s(j, |j| Some(j.status.clone())),
        times(j, |j| Some(j.submitted)),
        times(j, |j| j.started),
        times(j, |j| j.finished),
        s(j, |j| j.git_commit.clone()),
        s(j, |j| j.git_dirty_hash.clone()),
        s(j, |j| j.bundle.clone()),
        s(j, |j| j.client_host.clone()),
        string_list(j.iter().map(|j| json_strings(&j.targets))),
        bools(j, |j| j.pinned),
        Arc::new(inputs.finish()),
    ];
    with_row_columns(
        jobs_schema(),
        columns,
        jobs.iter().map(|j| j.id.clone()).collect(),
    )
}

fn ops_schema() -> SchemaRef {
    with_row_fields(vec![
        nn("name", S),
        nn("op_key", S),
        nn("code_hash", S),
        n("packages", S),
        n("reaches", list_of(S)),
        n("init", S),
        n("args", S),
        n("defined_in_job", S),
        n("doc", S),
        nn("current", B),
        n("keeps", S),
    ])
}

/// fg.ops; `current`: the latest version of its name (catalog order) whose op_key a current
/// recipe still names, or that no recipe names (a yielding op).
async fn ops_rows(c: &Catalog, p: &str) -> Result<RecordBatch> {
    let ops = c.ops(p).await?;
    let recipes = c.recipes(p).await?;
    let current_recipes = recipes_current(&recipes, &c.drops(p).await?);
    let live: BTreeSet<&str> = recipes
        .iter()
        .zip(&current_recipes)
        .filter(|(_, c)| **c)
        .map(|(r, _)| r.op_key.as_str())
        .collect();
    let named: BTreeSet<&str> = recipes.iter().map(|r| r.op_key.as_str()).collect();
    let latest: BTreeMap<&str, &str> = ops
        .iter()
        .map(|o| (o.name.as_str(), o.op_key.as_str()))
        .collect();
    let o = &ops;
    let columns = vec![
        s(o, |o| Some(o.name.clone())),
        s(o, |o| Some(o.op_key.clone())),
        s(o, |o| Some(o.code_hash.clone())),
        s(o, |o| Some(o.packages.clone())),
        string_list(o.iter().map(|o| json_strings(&o.reaches))),
        s(o, |o| Some(o.init.clone())),
        s(o, |o| Some(o.args.clone())),
        s(o, |o| o.defined_in_job.clone()),
        s(o, |o| o.doc.clone()),
        bools(o, |o| {
            latest[o.name.as_str()] == o.op_key
                && (live.contains(o.op_key.as_str()) || !named.contains(o.op_key.as_str()))
        }),
        s(o, |o| o.keeps.clone()),
    ];
    let ids = ops
        .iter()
        .map(|o| format!("{}:{}", o.name, o.op_key))
        .collect();
    with_row_columns(ops_schema(), columns, ids)
}

/// Whether each recipe is its column's current one: the latest, not removed, its table not
/// dropped since (kept, `S/system/definitions.rs:181`).
fn recipes_current(recipes: &[RecipeRow], drops: &BTreeMap<String, i64>) -> Vec<bool> {
    let mut latest: BTreeMap<(&str, &str), usize> = BTreeMap::new();
    for (i, r) in recipes.iter().enumerate() {
        let k = (r.table_name.as_str(), r.column.as_str());
        if latest
            .get(&k)
            .is_none_or(|l| recipes[*l].defined <= r.defined)
        {
            latest.insert(k, i);
        }
    }
    let current = |(i, r): (usize, &RecipeRow)| {
        !r.removed()
            && drops.get(&r.table_name).is_none_or(|d| *d < r.defined)
            && latest.get(&(r.table_name.as_str(), r.column.as_str())) == Some(&i)
    };
    recipes.iter().enumerate().map(current).collect()
}

fn recipes_schema() -> SchemaRef {
    with_row_fields(vec![
        nn("table_name", S),
        nn("column", S),
        n("op_key", S),
        n("job", S),
        n("defined", ts()),
        nn("current", B),
    ])
}

async fn recipes_rows(c: &Catalog, p: &str) -> Result<RecordBatch> {
    let rs = c.recipes(p).await?;
    let current = recipes_current(&rs, &c.drops(p).await?);
    let columns = vec![
        s(&rs, |r| Some(r.table_name.clone())),
        s(&rs, |r| Some(r.column.clone())),
        s(&rs, |r| (!r.op_key.is_empty()).then(|| r.op_key.clone())),
        s(&rs, |r| r.job.clone()),
        times(&rs, |r| Some(r.defined)),
        Arc::new(BooleanArray::from(current)),
    ];
    let ids = rs
        .iter()
        .enumerate()
        .map(|(i, r)| format!("{}.{}:{}", r.table_name, r.column, i + 1))
        .collect();
    with_row_columns(recipes_schema(), columns, ids)
}

fn workers_schema() -> SchemaRef {
    with_row_fields(vec![
        nn("name", S),
        nn("process", S),
        n("host", S),
        n("env", S),
        n("cpu", F),
        n("gpu", F),
        n("memory", S),
        n("ops", list_of(S)),
        n("transport", S),
        n("started", ts()),
        nn("alive", B),
        nn("status", S),
        n("reason", S),
    ])
}

async fn workers_rows(c: &Catalog, p: &str) -> Result<RecordBatch> {
    let ws = c.workers(p).await?;
    let w = &ws;
    let columns = vec![
        s(w, |w| Some(w.name.clone())),
        s(w, |w| Some(w.process.clone())),
        s(w, |w| Some(w.host.clone())),
        s(w, |w| w.env.clone()),
        floats(w, |w| Some(w.cpu)),
        floats(w, |w| Some(w.gpu)),
        s(w, |w| Some(w.memory.clone())),
        string_list(w.iter().map(|w| json_strings(&w.ops))),
        s(w, |w| Some(w.transport.clone())),
        times(w, |w| Some(w.started)),
        bools(w, |w| w.alive),
        s(w, |w| Some(w.status.as_str().to_string())),
        s(w, |w| w.reason.clone()),
    ];
    let ids = ws
        .iter()
        .map(|w| format!("{}:{}", w.name, w.process))
        .collect();
    with_row_columns(workers_schema(), columns, ids)
}

fn versions_schema() -> SchemaRef {
    let int = DataType::Int64;
    with_row_fields(vec![
        nn("table_name", S),
        nn("version", int.clone()),
        n("job", S),
        n("committed", ts()),
        nn("rows", int),
    ])
}

/// fg.versions: `table_versions` rows of kinds job and edit only (spec 5.48), project tables
/// only. `job` is the first of `fg.jobs` (NULL for an edit outside a job): the public column
/// stays a string (`__init__.pyi:391-393`) where signatures-store asks for a list.
async fn versions_rows(c: &Catalog, p: &str) -> Result<RecordBatch> {
    let shown = |v: &crate::catalog::db::VersionRow| {
        matches!(
            v.kind,
            VersionKind::Job | VersionKind::Edit | VersionKind::Restore
        )
            && !v.table.starts_with("fg.")
            && !v.table.starts_with("cache:")
            && v.table != "calls_recent"
    };
    let vs: Vec<_> = c
        .versions(p, None)
        .await?
        .into_iter()
        .filter(shown)
        .collect();
    let columns = vec![
        s(&vs, |v| Some(v.table.clone())),
        Arc::new(Int64Array::from_iter_values(
            vs.iter().map(|v| v.version as i64),
        )) as ArrayRef,
        s(&vs, |v| v.jobs.first().cloned()),
        times(&vs, |v| Some(v.time)),
        Arc::new(Int64Array::from_iter_values(
            vs.iter().map(|v| v.rows as i64),
        )),
    ];
    let ids = vs
        .iter()
        .map(|v| format!("{}@{}", v.table, v.version))
        .collect();
    with_row_columns(versions_schema(), columns, ids)
}

fn column_fields() -> Fields {
    Fields::from(vec![nn("name", S), n("type", S), n("op", S), n("doc", S)])
}

fn tables_schema() -> SchemaRef {
    with_row_fields(vec![
        nn("name", S),
        nn("kind", S),
        n("doc", S),
        n("op", S),
        n("columns", list_of(DataType::Struct(column_fields()))),
        n("rows", U64),
        n("bytes", U64),
        n("defined_in_job", S),
        n("defined", ts()),
        nn("project", S),
        nn("org", S),
        Field::new("shared", list_of(S), false),
    ])
}

/// fg.tables from `Fleet::definitions` (spec 5.62): every named table of the catalog and
/// every view, with the user columns of its held head (types) and of its current recipes
/// (ops), rows and bytes from the head's manifest (no store request).
// plan gap: `doc` of a table: its writing op's doc (the plan's "last TableSpec.doc of the
// stored job graphs" needs every job graph per query); `tables` is passed for rows and bytes.
async fn tables_rows(d: &Definitions, c: &Catalog, t: &Tables, p: &str) -> Result<RecordBatch> {
    let ops = c.ops(p).await?;
    let op_by_key: BTreeMap<&str, (&str, Option<&str>)> = ops
        .iter()
        .map(|o| (o.op_key.as_str(), (o.name.as_str(), o.doc.as_deref())))
        .collect();
    let op_doc = |name: &str| {
        ops.iter()
            .rev()
            .find(|o| o.name == name)
            .and_then(|o| o.doc.clone())
    };
    // name → (kind, defined)
    let mut names: BTreeMap<String, (String, i64)> = BTreeMap::new();
    for row in c.tables(p).await? {
        let kind = match row.kind {
            TableKind::Editable => "editable",
            TableKind::View => "view",
            TableKind::Output | TableKind::Of | TableKind::Actor => "op",
            _ => continue,
        };
        names.insert(row.name.clone(), (kind.to_string(), row.created));
    }
    for v in &d.views {
        names
            .entry(v.name.clone())
            .or_insert(("view".to_string(), 0));
    }
    let shares = c.shares(p).await?;
    let table_docs = c.table_docs(p).await?;
    let mut columns = ListBuilder::new(StructBuilder::from_fields(column_fields(), 0));
    let mut shared = ListBuilder::new(StringBuilder::new());
    let (mut rows, mut bytes, mut doc, mut op, mut job) = (vec![], vec![], vec![], vec![], vec![]);
    for name in names.keys() {
        let head = t.held(name);
        let disk = match &head {
            Some(_) => t.disk_bytes(name).await.ok().flatten(),
            None => None,
        };
        rows.push(head.as_ref().map(|h| h.rows));
        bytes.push(disk.map(|d| d.bytes));
        let recipes: Vec<&RecipeRow> = d
            .recipes
            .iter()
            .filter(|r| &r.table_name == name && !r.removed())
            .collect();
        job.push(
            recipes
                .iter()
                .max_by_key(|r| r.defined)
                .and_then(|r| r.job.clone()),
        );
        let writer = d
            .writers
            .get(name)
            .and_then(|w| w.first())
            .map(|(w, _)| w.name.clone());
        doc.push(
            table_docs
                .get(name)
                .cloned()
                .or_else(|| writer.as_deref().and_then(op_doc)),
        );
        op.push(writer);
        let user = head
            .iter()
            .flat_map(|h| h.schema.fields().iter())
            .filter(|f| !f.name().starts_with('_'));
        let mut cols: Vec<(String, Option<String>)> = user
            .map(|f| (f.name().clone(), Some(f.data_type().to_string())))
            .collect();
        for r in &recipes {
            if !cols.iter().any(|(n, _)| n == &r.column) {
                cols.push((r.column.clone(), None));
            }
        }
        for (column, ty) in cols {
            let by = recipes
                .iter()
                .find(|r| r.column == column)
                .and_then(|r| op_by_key.get(r.op_key.as_str()));
            let b = columns.values();
            b.field_builder::<StringBuilder>(0)
                .expect("name")
                .append_value(&column);
            b.field_builder::<StringBuilder>(1)
                .expect("type")
                .append_option(ty);
            b.field_builder::<StringBuilder>(2)
                .expect("op")
                .append_option(by.map(|b| b.0));
            b.field_builder::<StringBuilder>(3)
                .expect("doc")
                .append_option(by.and_then(|b| b.1));
            b.append(true);
        }
        columns.append(true);
        shared.append_value(shares.get(name).into_iter().flatten().map(Some));
    }
    // A project of test mode is named without its organization.
    let (org, project) = match p.split_once('.') {
        Some(_) => (
            crate::auth::registry::org_of(p),
            crate::auth::registry::project_name(p),
        ),
        None => (crate::auth::registry::LOCAL_ORG, p),
    };
    let k: Vec<_> = names.iter().collect();
    let cols: Vec<ArrayRef> = vec![
        s(&k, |(k, _)| Some(k.to_string())),
        s(&k, |(_, (kind, _))| Some(kind.clone())),
        strings(doc),
        strings(op),
        Arc::new(columns.finish()),
        Arc::new(UInt64Array::from(rows)),
        Arc::new(UInt64Array::from(bytes)),
        strings(job),
        times(&k, |(_, (_, d))| Some(*d)),
        s(&k, |_| Some(project.to_string())),
        s(&k, |_| Some(org.to_string())),
        Arc::new(shared.finish()),
    ];
    with_row_columns(tables_schema(), cols, names.keys().cloned().collect())
}

/// The frozen columns of `fg.edges`, plus `_id` and `_pos`.
pub fn edges_schema() -> SchemaRef {
    with_row_fields(vec![
        nn("job", S),
        n("upstream", S),
        nn("downstream", S),
        n("op", S),
        n("label", list_of(S)),
        n("rows_in", U64),
        n("queued", U64),
        n("read", U64),
        n("starved_s", F),
        n("saturated_s", F),
        n("blocked_s", F),
    ])
}

#[derive(PartialEq, Eq)]
struct EdgeFlow {
    upstream: Option<String>,
    downstream: String,
    op: Option<String>,
    label: Vec<String>,
}

fn edge_shape_label(shape: fg_protocol::Shape, result_read: bool) -> String {
    use fg_protocol::Shape;
    let base = match shape {
        Shape::Row => "1→1 (return)",
        Shape::Expand => "1→N (yield)",
        Shape::Source => "0→N (yield)",
        Shape::Stream => "N→M (yield)",
        Shape::Reduce => "N→1 (return)",
        Shape::RowStream => "1→1 (return) + stream in",
        Shape::ExpandStream => "1→N (yield) + stream in",
        Shape::Value => "0→1 (return)",
        Shape::Actor => "actor (method calls)",
    };
    if result_read && shape.yields_rows() {
        format!("{base} + .result")
    } else {
        base.to_string()
    }
}

fn edge_short_type(t: &str) -> &str {
    t.rsplit([':', '.']).next().unwrap_or(t)
}

fn graph_flows(spec: &fg_protocol::GraphSpec) -> Vec<EdgeFlow> {
    use fg_protocol::{ArgValue, NodeKind, Shape, TableSource, WriterRows};
    let mut table_of: BTreeMap<&str, &str> = BTreeMap::new();
    let mut column_of: BTreeMap<&str, (&str, &str)> = BTreeMap::new();
    for t in &spec.tables {
        for n in t.source.nodes() {
            table_of.insert(n, t.name.as_str());
        }
        for c in &t.columns {
            column_of.insert(c.node.as_str(), (t.name.as_str(), c.name.as_str()));
        }
    }
    let result_read: BTreeSet<&str> = spec
        .nodes
        .iter()
        .flat_map(|n| match &n.kind {
            NodeKind::Call { args, .. } => args
                .iter()
                .filter_map(|a| match &a.value {
                    ArgValue::Value { node } => Some(node.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        })
        .chain(
            spec.ops
                .iter()
                .flat_map(|o| o.init_values.iter().map(|iv| iv.node.as_str())),
        )
        .collect();
    let op_name = |node_id: &str| -> &str {
        spec.node(node_id)
            .and_then(|n| match &n.kind {
                NodeKind::Call { op, .. } => Some(op.as_str()),
                _ => None,
            })
            .unwrap_or("?")
    };
    let column_writer = |table: &str, col: &str| -> Option<String> {
        if !col.starts_with('~') {
            return None;
        }
        let writes_arm = |a: &fg_protocol::SourceArm| {
            a.table == table && a.column.as_deref() == Some(col)
        };
        if let Some(t) = spec.nodes.iter().find_map(|n| match &n.kind {
            NodeKind::View { sources, .. } if sources.iter().any(writes_arm) => {
                table_of.get(n.id.as_str()).map(|s| (*s).to_string())
            }
            _ => None,
        }) {
            return Some(t);
        }
        spec.tables.iter().find_map(|t| match &t.source {
            TableSource::Writers { writers }
                if writers.iter().any(|w| match &w.rows {
                    WriterRows::Table {
                        table: wt,
                        column: wc,
                    } => wt == table && wc.as_deref() == Some(col),
                    _ => false,
                }) =>
            {
                Some(t.name.clone())
            }
            _ => None,
        })
    };
    let placement = |op: &str| -> String {
        let w = spec
            .workers
            .iter()
            .find(|w| w.ops.iter().any(|o| o == op));
        match w {
            Some(w) if !w.hosts.is_empty() => format!("on {} ({})", w.name, w.hosts.join(", ")),
            Some(w) => format!("on {}", w.name),
            None => format!("on {}", fg_protocol::DEFAULT_WORKER),
        }
    };
    let format_arg = |a: &fg_protocol::ArgSpec| -> String {
        let col_name = |c: &str| match c.strip_prefix('~') {
            Some(id) => format!("~{}", op_name(id)),
            None => c.to_string(),
        };
        match &a.value {
            ArgValue::Const { text, .. } => format!("{}={text}", a.param),
            ArgValue::Secret { name } => format!("{}=secret({name:?})", a.param),
            ArgValue::Column { column, fields, .. } => {
                if fields.is_empty() {
                    col_name(column)
                } else {
                    format!("{}.{}", col_name(column), fields.join("."))
                }
            }
            ArgValue::Rows { table } => table.clone(),
            ArgValue::Stream {
                table,
                column,
                fields,
            } => match column {
                Some(c) if fields.is_empty() => format!("{table}.{}", col_name(c)),
                Some(c) => format!("{table}.{}.{}", col_name(c), fields.join(".")),
                None => table.clone(),
            },
            ArgValue::Value { node } => format!("{}={}", a.param, op_name(node)),
        }
    };
    let mut flows: Vec<EdgeFlow> = Vec::new();
    let mut push = |upstream: Option<String>,
                    downstream: String,
                    op: Option<String>,
                    label: Vec<String>| {
        let f = EdgeFlow {
            upstream,
            downstream,
            op,
            label,
        };
        if !flows.contains(&f) {
            flows.push(f);
        }
    };
    for n in &spec.nodes {
        match &n.kind {
            NodeKind::Call {
                op,
                shape,
                args,
                row_table,
                ..
            } => {
                let target = match shape {
                    Shape::Row | Shape::RowStream => {
                        let Some(&(t, c)) = column_of.get(n.id.as_str()) else {
                            continue;
                        };
                        column_writer(t, c).unwrap_or_else(|| t.to_string())
                    }
                    Shape::Reduce | Shape::Value => format!("val:{}", n.id),
                    _ => {
                        let Some(&t) = table_of.get(n.id.as_str()) else {
                            continue;
                        };
                        t.to_string()
                    }
                };
                let call = format!(
                    "{op}({})",
                    args.iter().map(format_arg).collect::<Vec<_>>().join(", ")
                );
                let place = placement(op);
                let label = vec![
                    edge_shape_label(*shape, result_read.contains(n.id.as_str())),
                    call.clone(),
                    place.clone(),
                ];
                let mut sources: Vec<String> = row_table.iter().cloned().collect();
                for a in args {
                    if let Some(t) = a.value.table() {
                        sources.push(t.to_string());
                    }
                }
                let mut uniq = BTreeSet::new();
                if sources.is_empty() {
                    push(None, target.clone(), Some(op.clone()), label.clone());
                } else {
                    for s in sources {
                        if uniq.insert(s.clone()) {
                            push(Some(s), target.clone(), Some(op.clone()), label.clone());
                        }
                    }
                }
                for a in args {
                    if let ArgValue::Value { node } = &a.value {
                        let from = table_of
                            .get(node.as_str())
                            .map(|t| (*t).to_string())
                            .unwrap_or_else(|| format!("val:{node}"));
                        let line = format!("value in ({}=)", a.param);
                        push(
                            Some(from),
                            target.clone(),
                            Some(op.clone()),
                            vec![line, call.clone(), place.clone()],
                        );
                    }
                }
            }
            NodeKind::View { inputs, .. } => {
                let Some(&name) = table_of.get(n.id.as_str()) else {
                    continue;
                };
                for t in inputs {
                    push(
                        Some(t.clone()),
                        name.to_string(),
                        Some(name.to_string()),
                        vec!["SQL".to_string()],
                    );
                }
            }
            NodeKind::Of {
                table, type_name, ..
            } => {
                let Some(&target) = table_of.get(n.id.as_str()) else {
                    continue;
                };
                push(
                    Some(table.clone()),
                    target.to_string(),
                    None,
                    vec![format!(".of({})", edge_short_type(type_name))],
                );
            }
            NodeKind::Graph { .. } => {}
        }
    }
    flows
}

async fn edges_rows(c: &Catalog, p: &str) -> Result<RecordBatch> {
    let jobs = c.jobs(p, 1_000_000).await?;
    let mut job_col: Vec<Option<String>> = Vec::new();
    let mut upstream: Vec<Option<String>> = Vec::new();
    let mut downstream: Vec<Option<String>> = Vec::new();
    let mut op_col: Vec<Option<String>> = Vec::new();
    let mut label: Vec<Vec<String>> = Vec::new();
    let mut rows_in: Vec<Option<u64>> = Vec::new();
    let mut queued: Vec<Option<u64>> = Vec::new();
    let mut read_col: Vec<Option<u64>> = Vec::new();
    let mut starved: Vec<Option<f64>> = Vec::new();
    let mut saturated: Vec<Option<f64>> = Vec::new();
    let mut blocked: Vec<Option<f64>> = Vec::new();
    let mut ids: Vec<String> = Vec::new();
    for j in jobs.iter().rev() {
        let Some(graph_text) = c.job_graph(p, &j.id).await? else {
            continue;
        };
        let Ok(spec) = serde_json::from_str::<fg_protocol::GraphSpec>(&graph_text) else {
            continue;
        };
        let progress: BTreeMap<String, fg_protocol::Progress> = c
            .job_progress(p, &j.id)
            .await?
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();
        for (idx, f) in graph_flows(&spec).into_iter().enumerate() {
            let pr = f.op.as_ref().and_then(|o| progress.get(o));
            let sec = |us: u64| us as f64 / 1e6;
            ids.push(format!("{}:{idx}", j.id));
            job_col.push(Some(j.id.clone()));
            upstream.push(f.upstream);
            downstream.push(Some(f.downstream));
            op_col.push(f.op);
            label.push(f.label);
            rows_in.push(pr.map(|p| p.rows_in));
            queued.push(pr.map(|p| p.rows_in.saturating_sub(p.done + p.cached + p.failed)));
            read_col.push(pr.map(|p| p.read));
            starved.push(pr.map(|p| sec(p.starved_us)));
            saturated.push(pr.map(|p| sec(p.saturated_us)));
            blocked.push(pr.map(|p| sec(p.blocked_us)));
        }
    }
    let cols: Vec<ArrayRef> = vec![
        strings(job_col),
        strings(upstream),
        strings(downstream),
        strings(op_col),
        string_list(label.into_iter()),
        Arc::new(UInt64Array::from(rows_in)),
        Arc::new(UInt64Array::from(queued)),
        Arc::new(UInt64Array::from(read_col)),
        Arc::new(Float64Array::from(starved)),
        Arc::new(Float64Array::from(saturated)),
        Arc::new(Float64Array::from(blocked)),
    ];
    with_row_columns(edges_schema(), cols, ids)
}
