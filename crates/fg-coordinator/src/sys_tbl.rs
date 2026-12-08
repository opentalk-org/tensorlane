//! Full `fg.*` catalog-backed system tables (`fg.tables`, `fg.ops`, `fg.jobs`, `fg.versions`,
//! `fg.recipes`, `fg.leases`, `fg.nodes`, `fg.workers`, `fg.edges`, `fg.values`, `fg.projects`)
//! and delegation to stored system datasets (`fg.errors`, `fg.calls`, `fg.logs`).

use crate::catalog::Catalog;
use crate::sql_srv::NodeLease;
use crate::sql_tbl::{BatchStream, parse_schema as sc, register_system_datasets};
use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, ListArray, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use df::catalog::streaming::StreamingTable;
use df::common::TableReference;
use df::physical_plan::streaming::PartitionStream;
use df::prelude::SessionContext;
use fg_model::fleet::{Edge, Keep, Node, Op, Project, ValueRow, Worker};
use fg_model::ids::{Key, TableId};
use fg_model::record::{File, Head, Job, Query, Recipe, Table, TableKind, Version};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use lance::deps::datafusion as df;
use std::collections::HashMap;
use std::sync::Arc;

fn str_col<S: AsRef<str>>(it: impl IntoIterator<Item = S>) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(it))
}
fn opt_str<S: AsRef<str>>(it: impl IntoIterator<Item = Option<S>>) -> ArrayRef {
    Arc::new(StringArray::from_iter(it))
}
fn ts_col(it: impl IntoIterator<Item = Option<i64>>) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from_iter(it).with_timezone("UTC"))
}
fn arr<A: arrow_array::Array + FromIterator<T> + 'static, T>(it: impl IntoIterator<Item = T>) -> ArrayRef {
    Arc::new(it.into_iter().collect::<A>())
}

fn reg(ctx: &SessionContext, name: &str, spec: &str, cols: Vec<ArrayRef>) -> Result<()> {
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
) -> Result<()> {
    let tables = catalog.tables().await?;
    let names: HashMap<TableId, String> = tables.iter().map(|t| (t.id, t.name.clone())).collect();
    let recipes = catalog.rows::<Recipe>(Query::default()).await?;
    let heads: HashMap<TableId, Head> =
        catalog.rows::<Head>(Query::default()).await?.into_iter().map(|h| (h.table_id, h)).collect();
    let versions = catalog.rows::<Version>(Query::default()).await?;
    let files = catalog.rows::<File>(Query::default()).await?;
    reg_tables(ctx, &tables, &heads, &versions, &files)?;
    reg_ops(ctx, catalog, &recipes, &names).await?;
    reg_jobs(ctx, catalog).await?;
    reg_versions(ctx, &versions, &names)?;
    reg_recipes(ctx, &recipes, &names)?;
    reg_nodes_workers(ctx, catalog, leases).await?;
    reg_edges_values_projects(ctx, catalog).await?;
    register_system_datasets(ctx, store, catalog).await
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
    let keeps =
        catalog.rows::<Keep>(Query { order: Some("defined ASC".into()), ..Default::default() }).await?;
    let keep_by: HashMap<Key, String> =
        keeps.into_iter().map(|k| (k.op_key, k.kept_key.to_string())).collect();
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
        "id utf8, name utf8?, status utf8, submitted ts, started ts?, finished ts?, project utf8, \
         bundle utf8?, error utf8?, pinned bool, options utf8, targets utf8, git_commit utf8?, \
         git_dirty_hash utf8?, client_host utf8?, inputs utf8",
        vec![
            str_col(js.iter().map(|j| j.id.to_string())),
            opt_str(js.iter().map(|j| j.name.as_deref())),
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
        ],
    )
}

fn reg_versions(ctx: &SessionContext, vs: &[Version], names: &HashMap<TableId, String>) -> Result<()> {
    reg(
        ctx,
        "versions",
        "table_name utf8, version i64, job utf8?, committed ts?, rows i64, kind utf8",
        vec![
            str_col(vs.iter().map(|v| names.get(&v.table_id).map_or("", String::as_str))),
            arr::<Int64Array, _>(vs.iter().map(|v| Some(v.version as i64))),
            opt_str(vs.iter().map(|v| v.job.map(|j| j.to_string()))),
            ts_col(vs.iter().map(|v| Some(v.committed.0))),
            arr::<Int64Array, _>(vs.iter().map(|v| Some(v.rows as i64))),
            str_col(vs.iter().map(|v| format!("{:?}", v.kind).to_lowercase())),
        ],
    )
}

fn reg_recipes(ctx: &SessionContext, rs: &[Recipe], names: &HashMap<TableId, String>) -> Result<()> {
    let max_d = max_recipe_defined(rs);
    let ks: Vec<String> = rs.iter().map(|r| r.op_key.to_string()).collect();
    reg(
        ctx,
        "recipes",
        "table_name utf8, column utf8, column_name utf8, op_key utf8, key utf8, job utf8?, \
         defined ts?, args utf8, current bool",
        vec![
            str_col(rs.iter().map(|r| names.get(&r.table_id).map_or("", String::as_str))),
            str_col(rs.iter().map(|r| r.column_name.as_str())),
            str_col(rs.iter().map(|r| r.column_name.as_str())),
            str_col(ks.iter().map(String::as_str)),
            str_col(ks.iter().map(String::as_str)),
            opt_str(rs.iter().map(|r| r.job.map(|j| j.to_string()))),
            ts_col(rs.iter().map(|r| Some(r.defined.0))),
            str_col(rs.iter().map(|r| serde_json::to_string(&r.args.0).unwrap_or_else(|_| "[]".into()))),
            arr::<BooleanArray, _>(rs.iter().map(|r| {
                Some(
                    r.removed.is_none()
                        && max_d.get(&(r.table_id, r.column_name.as_str())) == Some(&r.defined.0),
                )
            })),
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
    let lf = sc("generation i64, job utf8, org utf8, project utf8").fields().clone();
    let item = Arc::new(Field::new("item", DataType::Struct(lf.clone()), true));
    let (mut offs, mut gens, mut nj, mut orgs, mut projs) = (vec![0i32], vec![], vec![], vec![], vec![]);
    for n in &ns {
        for l in leases.iter().filter(|l| l.node == n.id || l.node.starts_with(&format!("{}:", n.id))) {
            gens.push(l.generation as i64);
            nj.push(l.job.to_string());
            orgs.push(l.org.clone());
            projs.push(l.project.clone());
        }
        offs.push(gens.len() as i32);
    }
    let st = StructArray::try_new(
        lf,
        vec![arr::<Int64Array, _>(gens.into_iter().map(Some)), str_col(nj), str_col(orgs), str_col(projs)],
        None,
    )?;
    let list = ListArray::try_new(
        item.clone(),
        df::arrow::buffer::OffsetBuffer::new(offs.into()),
        Arc::new(st),
        None,
    )?;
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
            Arc::new(list),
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
            str_col(vs.iter().map(|v| v.name.as_str())),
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
