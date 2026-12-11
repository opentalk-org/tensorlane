//! Full `fg.*` catalog-backed system tables (`fg.tables`, `fg.ops`, `fg.jobs`, `fg.versions`,
//! `fg.leases`, `fg.nodes`, `fg.workers`, `fg.edges`, `fg.values`, `fg.projects`)
//! and delegation to stored system datasets (`fg.errors`, `fg.calls`, `fg.logs`).

use crate::catalog::Catalog;
use crate::sql_srv::NodeLease;
use crate::sql_tbl::{parse_schema as sc, register_system_datasets};
use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
    UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use df::catalog::streaming::StreamingTable;
use df::common::TableReference;
use df::physical_plan::streaming::PartitionStream;
use df::prelude::SessionContext;
use fg_model::fleet::{Edge, Node, Op, Project, ValueRow, Worker};
use fg_model::ids::{Key, TableId};
use fg_model::record::{File, Head, Job, Query, Recipe, Table, TableKind, Version};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use lance::deps::datafusion as df;
use std::collections::HashMap;
use std::sync::Arc;

pub(crate) fn str_col<S: AsRef<str>>(it: impl IntoIterator<Item = S>) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(it))
}
pub(crate) fn opt_str<S: AsRef<str>>(it: impl IntoIterator<Item = Option<S>>) -> ArrayRef {
    Arc::new(StringArray::from_iter(it))
}
pub(crate) fn ts_col(it: impl IntoIterator<Item = Option<i64>>) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from_iter(it).with_timezone("UTC"))
}
pub(crate) fn arr<A: arrow_array::Array + FromIterator<T> + 'static, T>(
    it: impl IntoIterator<Item = T>,
) -> ArrayRef {
    Arc::new(it.into_iter().collect::<A>())
}

pub(crate) fn reg(ctx: &SessionContext, name: &str, spec: &str, cols: Vec<ArrayRef>) -> Result<()> {
    reg_sc(ctx, name, sc(spec), cols)
}
fn reg_sc(ctx: &SessionContext, name: &str, schema: SchemaRef, cols: Vec<ArrayRef>) -> Result<()> {
    let b = RecordBatch::try_new(schema.clone(), cols)?;
    let st: Arc<dyn PartitionStream> = Arc::new(BatchStream(schema.clone(), vec![b]));
    let p = Arc::new(StreamingTable::try_new(schema, vec![st]).map_err(|e| Error::Failed(e.to_string()))?);
    ctx.register_table(TableReference::partial("fg", name), p).map_err(|e| Error::Failed(e.to_string()))?;
    Ok(())
}

pub(crate) async fn register_system_tables(
    ctx: &SessionContext,
    store: &Store,
    catalog: &Catalog,
    leases: &[NodeLease],
    want: Option<&std::collections::BTreeSet<String>>,
) -> Result<()> {
    let need = |n: &str| want.is_none_or(|w| w.contains(&format!("fg.{n}")));
    let any = |ns: &[&str]| ns.iter().any(|n| need(n));
    let tables = if any(&["tables", "ops", "versions"]) { catalog.tables().await? } else { vec![] };
    let names: HashMap<TableId, String> = tables.iter().map(|t| (t.id, t.name.clone())).collect();
    let recipes = if need("ops") { catalog.all_recipes() } else { vec![] };
    let versions = if any(&["tables", "versions"]) { catalog.all_versions() } else { vec![] };
    if need("tables") {
        let heads = catalog.all_heads().into_iter().map(|h| (h.table_id, h)).collect();
        reg_tables(ctx, &tables, &heads, &versions, &catalog.all_files())?;
    }
    if need("ops") {
        reg_ops(ctx, catalog, &recipes, &names).await?;
    }
    if need("jobs") {
        reg_jobs(ctx, catalog).await?;
    }
    if need("versions") {
        crate::tables::reg_versions(ctx, &versions, &names)?;
    }
    if any(&["nodes", "workers", "leases"]) {
        reg_nodes_workers(ctx, catalog, leases).await?;
    }
    if any(&["edges", "values", "projects"]) {
        reg_edges_values_projects(ctx, catalog).await?;
    }
    if any(&["calls", "errors", "logs"]) {
        register_system_datasets(ctx, store, catalog).await?;
    }
    if need("refs") {
        reg_refs(ctx, catalog).await?;
    }
    Ok(())
}

pub(crate) use crate::sql_srv::BatchStream;

pub(crate) async fn ref_table_pins(
    catalog: &Catalog,
    t: TableId,
    job_id: Option<fg_model::ids::JobId>,
) -> Result<Option<(u64, Vec<(String, Key)>)>> {
    let vers = catalog.versions_after(t, 0).await?;
    let ver = job_id
        .and_then(|j| {
            vers.iter()
                .rev()
                .find(|v| v.job == Some(j))
                .or_else(|| vers.iter().rev().find(|v| v.job.is_none_or(|vj| vj <= j)))
                .map(|v| v.version)
        })
        .or(catalog.head(t).await?);
    let Some(v) = ver else { return Ok(None) };
    let mut pins: std::collections::BTreeMap<String, (fg_model::ids::FileId, Key)> = Default::default();
    for f in catalog.files(t, v).await?.iter().filter(|f| f.id != f.fragment) {
        if let (Some(col), Some(k)) = (f.column_name.as_deref(), f.op_key) {
            pins.entry(col.to_owned())
                .and_modify(|e| {
                    if f.id > e.0 {
                        *e = (f.id, k);
                    }
                })
                .or_insert((f.id, k));
        }
    }
    Ok(Some((v, pins.into_iter().map(|(c, (_, k))| (c, k)).collect())))
}

async fn reg_refs(ctx: &SessionContext, catalog: &Catalog) -> Result<()> {
    let refs = catalog.ve().list_refs(None).await?;
    reg(
        ctx,
        "refs",
        "name utf8, run_id utf8, kind utf8, updated_ms i64",
        vec![
            str_col(refs.iter().map(|r| &r.name)),
            str_col(refs.iter().map(|r| &r.run_id)),
            str_col(refs.iter().map(|r| &r.kind)),
            arr::<Int64Array, _>(refs.iter().map(|r| r.updated_ms)),
        ],
    )
}

fn reg_tables(
    ctx: &SessionContext,
    tables: &[Table],
    heads: &HashMap<TableId, Head>,
    versions: &[Version],
    files: &[File],
) -> Result<()> {
    let vis: Vec<_> =
        tables.iter().filter(|t| t.kind != TableKind::System && !t.name.starts_with('_')).collect();
    let (mut rows_by, mut bytes_by, mut upd): (
        HashMap<TableId, u64>,
        HashMap<TableId, u64>,
        HashMap<TableId, i64>,
    ) = Default::default();
    for f in files.iter().filter(|f| f.retired.is_none()) {
        *bytes_by.entry(f.table_id).or_default() += f.size;
        if f.id == f.fragment {
            *rows_by.entry(f.table_id).or_default() += f.rows;
        }
    }
    for v in versions {
        let e = upd.entry(v.table_id).or_insert(v.committed.0);
        *e = (*e).max(v.committed.0);
    }
    reg(
        ctx,
        "tables",
        "name utf8, kind utf8, version u64?, rows u64?, bytes u64?, created ts?, updated ts?, \
         dropped ts?, doc utf8?, options utf8?, defined ts?, project utf8, org utf8",
        vec![
            str_col(vis.iter().map(|t| t.name.as_str())),
            str_col(vis.iter().map(|t| format!("{:?}", t.kind).to_lowercase())),
            arr::<UInt64Array, _>(vis.iter().map(|t| heads.get(&t.id).map(|h| h.version))),
            arr::<UInt64Array, _>(vis.iter().map(|t| rows_by.get(&t.id).copied())),
            arr::<UInt64Array, _>(vis.iter().map(|t| bytes_by.get(&t.id).copied())),
            ts_col(vis.iter().map(|t| Some(t.defined.0))),
            ts_col(vis.iter().map(|t| Some(upd.get(&t.id).copied().unwrap_or(t.defined.0)))),
            ts_col(vis.iter().map(|t| t.dropped.map(|d| d.0))),
            opt_str(vis.iter().map(|t| t.doc.as_deref())),
            opt_str(vis.iter().map(|t| t.definition.as_deref())),
            ts_col(vis.iter().map(|t| Some(t.defined.0))),
            str_col(std::iter::repeat_n("local", vis.len())),
            str_col(std::iter::repeat_n("local", vis.len())),
        ],
    )
}

fn max_recipe_defined<'a>(rs: &'a [Recipe]) -> HashMap<(TableId, &'a str), i64> {
    let mut out: HashMap<(TableId, &'a str), i64> = HashMap::new();
    for r in rs {
        let e = out.entry((r.table_id, r.column_name.as_str())).or_insert(r.defined.0);
        *e = (*e).max(r.defined.0);
    }
    out
}

async fn reg_ops(
    ctx: &SessionContext,
    catalog: &Catalog,
    recipes: &[Recipe],
    names: &HashMap<TableId, String>,
) -> Result<()> {
    let ops = catalog.rows::<Op>(Query { order: Some("name, defined".into()), ..Default::default() }).await?;
    let keep_by: HashMap<Key, String> =
        catalog.ve().keep_map().await?.0.into_iter().map(|(n, o)| (n, o.to_string())).collect();
    let max_rec = max_recipe_defined(recipes);
    let (mut active, mut seen_rec): (HashMap<Key, (String, String)>, HashMap<Key, bool>) = Default::default();
    for r in recipes {
        seen_rec.insert(r.op_key, true);
        if r.removed.is_none() && max_rec.get(&(r.table_id, r.column_name.as_str())) == Some(&r.defined.0) {
            active.insert(
                r.op_key,
                (names.get(&r.table_id).cloned().unwrap_or_default(), r.column_name.clone()),
            );
        }
    }
    let mut max_op: HashMap<&str, i64> = HashMap::new();
    for o in &ops {
        let e = max_op.entry(o.name.as_str()).or_insert(o.defined.0);
        *e = (*e).max(o.defined.0);
    }
    reg(
        ctx,
        "ops",
        "name utf8, op_key utf8, current bool, kind utf8?, table_name utf8?, column_name utf8?, \
         args utf8?, doc utf8?, code_hash utf8, packages utf8?, reaches utf8?, init utf8?, \
         defined_in_job utf8?, keeps utf8?",
        vec![
            str_col(ops.iter().map(|o| o.name.as_str())),
            str_col(ops.iter().map(|o| o.op_key.to_string())),
            arr::<BooleanArray, _>(ops.iter().map(|o| {
                Some(
                    active.contains_key(&o.op_key)
                        || (!seen_rec.contains_key(&o.op_key)
                            && max_op.get(o.name.as_str()) == Some(&o.defined.0)),
                )
            })),
            opt_str(ops.iter().map(|o| Some(if active.contains_key(&o.op_key) { "column" } else { "op" }))),
            opt_str(ops.iter().map(|o| active.get(&o.op_key).map(|x| x.0.as_str()))),
            opt_str(ops.iter().map(|o| active.get(&o.op_key).map(|x| x.1.as_str()))),
            opt_str(ops.iter().map(|o| o.args.as_deref())),
            opt_str(ops.iter().map(|o| o.doc.as_deref())),
            str_col(ops.iter().map(|o| o.code_hash.as_str())),
            opt_str(ops.iter().map(|o| o.packages.as_deref())),
            opt_str(ops.iter().map(|o| o.reaches.as_deref())),
            opt_str(ops.iter().map(|o| o.init.as_deref())),
            opt_str(ops.iter().map(|o| o.defined_in_job.map(|j| j.to_string()))),
            opt_str(ops.iter().map(|o| keep_by.get(&o.op_key).map(String::as_str))),
        ],
    )
}

async fn reg_jobs(ctx: &SessionContext, catalog: &Catalog) -> Result<()> {
    let js = catalog.rows::<Job>(Query { order: Some("submitted".into()), ..Default::default() }).await?;
    reg(
        ctx,
        "jobs",
        "id utf8, name utf8?, description utf8?, status utf8, submitted ts, started ts?, finished ts?, project utf8, \
         bundle utf8?, error utf8?, pinned bool, options utf8, targets utf8, git_commit utf8?, \
         git_dirty_hash utf8?, client_host utf8?, inputs utf8, tlane utf8?, trun utf8?, tvar utf8?",
        vec![
            str_col(js.iter().map(|j| j.id.to_string())),
            opt_str(js.iter().map(|j| j.name.as_deref())),
            opt_str(js.iter().map(|j| j.description.as_deref())),
            str_col(js.iter().map(|j| format!("{:?}", j.status).to_lowercase())),
            ts_col(js.iter().map(|j| Some(j.submitted.0))),
            ts_col(js.iter().map(|j| j.started.map(|t| t.0))),
            ts_col(js.iter().map(|j| j.finished.map(|t| t.0))),
            str_col(std::iter::repeat_n("local", js.len())),
            opt_str(js.iter().map(|j| j.bundle.as_deref())),
            opt_str(js.iter().map(|j| j.error.as_deref())),
            arr::<BooleanArray, _>(js.iter().map(|j| Some(j.pinned))),
            str_col(js.iter().map(|j| j.options.as_str())),
            str_col(js.iter().map(|j| j.targets.as_str())),
            opt_str(js.iter().map(|j| j.git_commit.as_deref())),
            opt_str(js.iter().map(|j| j.git_dirty_hash.as_deref())),
            opt_str(js.iter().map(|j| j.client_host.as_deref())),
            str_col(js.iter().map(|j| j.inputs.as_str())),
            opt_str(js.iter().map(|j| j.tlane.as_deref())),
            opt_str(js.iter().map(|j| j.trun.as_deref())),
            opt_str(js.iter().map(|j| j.tvar.as_deref())),
        ],
    )
}

async fn reg_nodes_workers(ctx: &SessionContext, catalog: &Catalog, leases: &[NodeLease]) -> Result<()> {
    reg(
        ctx,
        "leases",
        "node utf8, org utf8, project utf8, job utf8, generation i64",
        vec![
            str_col(leases.iter().map(|l| l.node.as_str())),
            str_col(leases.iter().map(|l| l.org.as_str())),
            str_col(leases.iter().map(|l| l.project.as_str())),
            str_col(leases.iter().map(|l| l.job.to_string())),
            arr::<Int64Array, _>(leases.iter().map(|l| Some(l.generation as i64))),
        ],
    )?;
    let ns = catalog.rows::<Node>(Query { order: Some("id".into()), ..Default::default() }).await?;
    let host_by: HashMap<&str, &str> = ns.iter().map(|n| (n.id.as_str(), n.host.as_str())).collect();
    let (item, list) = crate::frag_cache::leases_list(&ns, leases)?;
    let s = "id utf8, host utf8, labels utf8, cpu f64, gpu f64, memory utf8, \
             budget utf8, started ts, alive bool, version utf8";
    let mut nfs: Vec<Field> = sc(s).fields().iter().map(|f| (**f).clone()).collect();
    nfs.insert(9, Field::new("leases", DataType::List(item), false));
    reg_sc(
        ctx,
        "nodes",
        Arc::new(Schema::new(nfs)),
        vec![
            str_col(ns.iter().map(|n| n.id.as_str())),
            str_col(ns.iter().map(|n| n.host.as_str())),
            str_col(ns.iter().map(|n| n.labels.as_str())),
            arr::<Float64Array, _>(ns.iter().map(|n| Some(n.cpu))),
            arr::<Float64Array, _>(ns.iter().map(|n| Some(n.gpu))),
            str_col(ns.iter().map(|n| n.memory.as_str())),
            str_col(ns.iter().map(|n| n.budget.as_str())),
            ts_col(ns.iter().map(|n| Some(n.started.0))),
            arr::<BooleanArray, _>(ns.iter().map(|n| Some(n.alive))),
            list,
            str_col(ns.iter().map(|n| n.version.as_str())),
        ],
    )?;
    let ws =
        catalog.rows::<Worker>(Query { order: Some("name, process".into()), ..Default::default() }).await?;
    reg(
        ctx,
        "workers",
        "name utf8, process utf8, host utf8?, env utf8?, cpu f64, gpu f64, memory utf8, \
         ops utf8, transport utf8, started ts, alive bool, status utf8, reason utf8?",
        vec![
            str_col(ws.iter().map(|w| w.name.as_str())),
            str_col(ws.iter().map(|w| w.process.to_string())),
            opt_str(ws.iter().map(|w| host_by.get(w.node_id.as_str()).copied())),
            opt_str(ws.iter().map(|w| w.env.as_deref())),
            arr::<Float64Array, _>(ws.iter().map(|w| Some(w.cpu))),
            arr::<Float64Array, _>(ws.iter().map(|w| Some(w.gpu))),
            str_col(ws.iter().map(|w| w.memory.as_str())),
            str_col(ws.iter().map(|w| w.ops.as_str())),
            str_col(ws.iter().map(|w| w.transport.as_str())),
            ts_col(ws.iter().map(|w| Some(w.started.0))),
            arr::<BooleanArray, _>(ws.iter().map(|w| Some(w.alive))),
            str_col(ws.iter().map(|w| w.status.as_str())),
            opt_str(ws.iter().map(|w| w.reason.as_deref())),
        ],
    )
}

async fn reg_edges_values_projects(ctx: &SessionContext, catalog: &Catalog) -> Result<()> {
    let es = catalog
        .rows::<Edge>(Query { order: Some("job, upstream, downstream".into()), ..Default::default() })
        .await?;
    reg(
        ctx,
        "edges",
        "job utf8, upstream utf8, downstream utf8, op utf8?, label utf8, rows_in u64, \
         queued u64, read u64, starved_s f64, saturated_s f64, blocked_s f64",
        vec![
            str_col(es.iter().map(|e| e.job.to_string())),
            str_col(es.iter().map(|e| e.upstream.as_str())),
            str_col(es.iter().map(|e| e.downstream.as_str())),
            opt_str(es.iter().map(|e| e.op.as_deref())),
            str_col(es.iter().map(|e| e.label.as_str())),
            arr::<UInt64Array, _>(es.iter().map(|e| Some(e.rows_in.max(0) as u64))),
            arr::<UInt64Array, _>(es.iter().map(|e| Some(e.queued.max(0) as u64))),
            arr::<UInt64Array, _>(es.iter().map(|e| Some(e.read.max(0) as u64))),
            arr::<Float64Array, _>(es.iter().map(|e| Some(e.starved_s))),
            arr::<Float64Array, _>(es.iter().map(|e| Some(e.saturated_s))),
            arr::<Float64Array, _>(es.iter().map(|e| Some(e.blocked_s))),
        ],
    )?;
    let vs = catalog.rows::<ValueRow>(Query::default()).await?;
    reg(
        ctx,
        "values",
        "name utf8, op_key utf8, call_key utf8, blob utf8?, job utf8, committed ts",
        vec![
            str_col(vs.iter().map(|v| v.edge_hash.as_str())),
            str_col(vs.iter().map(|v| v.op_key.to_string())),
            str_col(vs.iter().map(|v| v.call_key.to_string())),
            opt_str(vs.iter().map(|v| v.blob.as_deref())),
            str_col(vs.iter().map(|v| v.job.to_string())),
            ts_col(vs.iter().map(|v| Some(v.committed.0))),
        ],
    )?;
    let ps = catalog.rows::<Project>(Query { order: Some("org, name".into()), ..Default::default() }).await?;
    reg(
        ctx,
        "projects",
        "name utf8, org utf8, store utf8, created ts, opened ts?",
        vec![
            str_col(ps.iter().map(|p| p.name.as_str())),
            str_col(ps.iter().map(|p| p.org.as_str())),
            str_col(ps.iter().map(|p| p.store.as_str())),
            ts_col(ps.iter().map(|p| Some(p.created.0))),
            ts_col(ps.iter().map(|p| p.opened.map(|t| t.0))),
        ],
    )
}
