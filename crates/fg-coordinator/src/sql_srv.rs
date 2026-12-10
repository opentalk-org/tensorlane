//! Value-Edge SQL serving over `StoreCatalog`, `fg_store::sqltext`, `fg_store::functions`,
//! and DataFusion streaming table providers.
use crate::{
    catalog::Catalog,
    literal::Frames,
    sql_tbl::{table_provider, table_schema_with},
    sys_tbl::register_system_tables,
};
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use df::{common::TableReference, prelude::SessionContext};
use fg_logic::ir::{GraphSpec, Name, Node};
use fg_model::{
    Error, Result,
    ids::{JobId, Key, TableId},
    record::TableKind,
};
pub(crate) use fg_store::sqltext::Params;
use fg_store::{auth::Grant, functions, objstore::Store, sqltext};
use futures::StreamExt;
use lance::deps::datafusion as df;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
#[derive(Clone, Debug, Default)]
pub(crate) struct Pending {
    pub(crate) columns: Vec<(TableId, String, Key)>,
    pub(crate) views: Vec<(String, String, String)>,
    pub(crate) ve_tables: BTreeMap<String, fg_model::edge::VeTableDef>,
}
pub use crate::tables::Fleet;
pub(crate) use crate::tables::{LeaseSet, NodeLease};
pub(crate) async fn org(_catalog: &Catalog) -> Result<String> {
    Ok("local".into())
}
pub(crate) fn table_ref(name: &str) -> TableReference {
    match name.strip_prefix("fg.") {
        Some(t) => TableReference::partial("fg", t),
        None => TableReference::bare(name),
    }
}
pub(crate) fn canonical(sql: &str, params: &Params) -> Result<String> {
    sqltext::rewrite(sql, params)
}
pub(crate) async fn version(catalog: &Catalog, t: TableId, table: &str, v: &str) -> Result<u64> {
    let trimmed = v.strip_prefix('v').unwrap_or(v);
    if let Ok(n) = trimmed.parse::<u64>() {
        return Ok(n);
    }
    if let Some(job_str) = catalog.ve().tag_job(v).await?
        && let Ok(jid) = job_str.parse::<JobId>()
    {
        let vs = catalog.versions(t).await?;
        if let Some(found) = vs.iter().rev().find(|x| x.job == Some(jid)) {
            return Ok(found.version);
        }
    }
    Err(Error::NotFound(format!("{table}@{v}")))
}

pub(crate) async fn table_schema(store: &Store, catalog: &Catalog, t: TableId, v: u64) -> Result<SchemaRef> {
    table_schema_with(store, catalog, t, v, &[]).await
}
pub(crate) async fn context_with(
    store: &Store,
    catalog: &Catalog,
    pending: &Pending,
    leases: &[NodeLease],
) -> Result<SessionContext> {
    context_for(store, catalog, pending, leases, None).await
}
async fn context_for(
    store: &Store,
    catalog: &Catalog,
    pending: &Pending,
    leases: &[NodeLease],
    want: Option<&BTreeSet<String>>,
) -> Result<SessionContext> {
    let ctx = fg_store::sql::new_ctx();
    let (mut names, views) = if !pending.ve_tables.is_empty() {
        register_system_tables(&ctx, store, catalog, leases, want).await?;
        fg_store::schema::register_ve_tables(&ctx, store, catalog.ve(), &pending.ve_tables, want).await?
    } else {
        let tables = catalog.tables().await?;
        let mut views: Vec<(String, String, String)> = tables
            .iter()
            .filter(|t| t.kind == TableKind::View)
            .filter_map(|t| {
                serde_json::from_str::<classify::StoredView>(t.definition.as_deref()?)
                    .ok()
                    .map(|v| (t.name.clone(), v.sql, v.params))
            })
            .chain(pending.views.iter().cloned())
            .collect();
        let needed = want.map(|w| sqltext::expand_views(w, &views));
        let wants = |n: &str| needed.as_ref().is_none_or(|s| s.contains(n) || s.contains(&n.to_lowercase()));
        register_system_tables(&ctx, store, catalog, leases, needed.as_ref()).await?;
        let mut names = Vec::new();
        for t in tables.iter().filter(|t| t.kind != TableKind::System && wants(&t.name)) {
            if let Some(h) = catalog.head(t.id).await? {
                let pc: Vec<_> =
                    pending.columns.iter().filter(|x| x.0 == t.id).map(|x| (x.1.clone(), x.2)).collect();
                let p = table_provider(store, catalog, t.id, h, &pc).await?;
                let _ = ctx.register_table(table_ref(&t.name), p);
                names.push(t.name.clone());
                views.retain(|(n, _, _)| n != &t.name);
            } else if t.kind != TableKind::View || t.definition.is_none() {
                let _ = ctx.register_table(table_ref(&t.name), crate::sql_tbl::empty_provider()?);
                names.push(t.name.clone());
            }
        }
        views.retain(|(n, _, _)| wants(n));
        (names, views)
    };
    let reg_dots = |ns: &[String]| {
        if let Some(sc) = ctx.catalog("datafusion").and_then(|c| c.schema("public")) {
            functions::register_dotted_catalogs(&ctx, &sc, ns);
        }
    };
    reg_dots(&names);
    let mut left = views;
    for _ in 0..8 {
        if left.is_empty() {
            break;
        }
        let (before, mut next_left) = (left.len(), Vec::new());
        for (name, sql, params) in left {
            let p = Params::from_json(&params).unwrap_or(Params::None);
            let _ = register_pinned(&ctx, store, catalog, &pending.ve_tables, &sql, &p).await;
            let ok = match sqltext::rewrite(&sql, &p) {
                Ok(rw) => {
                    let q = format!("CREATE OR REPLACE VIEW \"{}\" AS {rw}", name.replace('"', "\"\""));
                    ctx.sql(&q).await.is_ok()
                }
                Err(_) => false,
            };
            if ok {
                names.push(name);
                reg_dots(&names);
            } else {
                next_left.push((name, sql, params));
            }
        }
        left = next_left;
        if left.len() == before {
            break;
        }
    }
    for (name, _, _) in left {
        let _ = ctx.register_table(table_ref(&name), crate::sql_tbl::empty_provider()?);
        names.push(name);
    }
    reg_dots(&names);
    Ok(ctx)
}
pub(crate) async fn context(store: &Store, catalog: &Catalog) -> Result<SessionContext> {
    context_with(store, catalog, &Pending::default(), &[]).await
}
async fn gate_sql(ctx: &SessionContext, sql: &str, hide: bool) -> Result<String> {
    let mut stmts = df::sql::parser::DFParser::parse_sql(sql).map_err(|e| Error::Invalid(e.to_string()))?;
    if stmts.len() != 1 {
        return Err(Error::Invalid("expected a single SQL statement".into()));
    }
    let mut stmt = stmts.pop_front().unwrap();
    if let Some(inner) = sqltext::gate(&mut stmt)?
        && hide
    {
        sqltext::hide_system(ctx, inner).await;
    }
    Ok(stmt.to_string())
}

async fn register_pinned(
    ctx: &SessionContext,
    store: &Store,
    catalog: &Catalog,
    ve: &BTreeMap<String, fg_model::edge::VeTableDef>,
    sql: &str,
    params: &Params,
) -> Result<()> {
    for (tbl, ver) in sqltext::pinned(sql, params)? {
        if let Some(vt) = ve.get(&tbl)
            && let Some(spec) = fg_store::schema::build_ve_run_spec(store, catalog.ve(), vt, &ver).await?
        {
            let p = Arc::new(fg_store::sql::GroupTableProvider { store: store.clone(), spec });
            let _ = ctx.register_table(TableReference::bare(format!("{tbl}@{ver}")), p);
            continue;
        }
        let Some(tid) = catalog.table_id(&tbl).await? else { continue };
        let vnum = version(catalog, tid, &tbl, &ver).await?;
        let p = table_provider(store, catalog, tid, vnum, &[]).await?;
        let _ = ctx.register_table(TableReference::bare(format!("{tbl}@{ver}")), p);
    }
    Ok(())
}
pub(crate) async fn query_with(
    store: &Store,
    catalog: &Catalog,
    sql: &str,
    params: &Params,
) -> Result<Vec<RecordBatch>> {
    let ctx = context(store, catalog).await?;
    register_pinned(&ctx, store, catalog, &BTreeMap::new(), sql, params).await?;
    let text = gate_sql(&ctx, &sqltext::rewrite(sql, params)?, false).await?;
    ctx.sql(&text)
        .await
        .map_err(|e| Error::Invalid(e.to_string()))?
        .collect()
        .await
        .map_err(|e| Error::Failed(e.to_string()))
}
pub(crate) async fn query(store: &Store, catalog: &Catalog, sql: &str) -> Result<Vec<RecordBatch>> {
    query_with(store, catalog, sql, &Params::None).await
}
fn ensure_schema(
    sc: arrow_schema::SchemaRef,
    stream: df::execution::SendableRecordBatchStream,
) -> Frames<'static> {
    let s = stream.map(|r| r.map_err(|e| Error::Failed(e.to_string())));
    futures::stream::unfold((Some(s), Some(sc), false), |(st, sc, saw)| async move {
        let mut st = st?;
        match st.next().await {
            Some(item) => Some((item, (Some(st), sc, true))),
            None if !saw => Some((Ok(RecordBatch::new_empty(sc?)), (None, None, true))),
            None => None,
        }
    })
    .boxed()
}
async fn serve_inner(
    (store, catalog): (&Store, &Catalog),
    sql: &str,
    params: &Params,
    leases: &[NodeLease],
    pending: &Pending,
    gate: bool,
) -> Result<Frames<'static>> {
    let rw = sqltext::rewrite(sql, params)?;
    let ctx = context_for(store, catalog, pending, leases, sqltext::referenced_tables(&rw).as_ref()).await?;
    register_pinned(&ctx, store, catalog, &pending.ve_tables, sql, params).await?;
    let text = if gate { gate_sql(&ctx, &rw, true).await? } else { rw };
    let df = ctx.sql(&text).await.map_err(|e| Error::Invalid(e.to_string()))?;
    let sc = Arc::new(df.schema().as_arrow().clone());
    Ok(ensure_schema(sc, df.execute_stream().await.map_err(|e| Error::Failed(e.to_string()))?))
}
pub(crate) async fn serve_sql(
    sc: (&Store, &Catalog),
    _: &Grant,
    sql: &str,
    p: &Params,
    ls: &[NodeLease],
    pe: &Pending,
    _: Option<&Arc<dyn Fleet>>,
) -> Result<Frames<'static>> {
    serve_inner(sc, sql, p, ls, pe, true).await
}
pub(crate) async fn serve_raw(
    sc: (&Store, &Catalog),
    _: &Grant,
    sql: &str,
    p: &Params,
    ls: &[NodeLease],
    pe: &Pending,
    _: Option<&Arc<dyn Fleet>>,
) -> Result<Frames<'static>> {
    serve_inner(sc, sql, p, ls, pe, false).await
}

pub(crate) async fn define_view_as(
    store: &Store,
    catalog: &Catalog,
    pending: &Pending,
    name: &str,
    sql: &str,
    params: &str,
) -> Result<(TableId, crate::catalog_put::CatalogEdit)> {
    let p = Params::from_json(params)?;
    let ctx = context_with(store, catalog, pending, &[]).await?;
    let text = gate_sql(&ctx, &sqltext::rewrite(sql, &p)?, false).await?;
    if let Err(e) = ctx.sql(&text).await {
        let msg = e.to_string();
        let unpop = msg.contains("not found")
            && (catalog.tables().await?.iter().any(|t| msg.contains(&t.name))
                || pending.views.iter().any(|(n, _, _)| msg.contains(n)));
        if !unpop {
            return Err(Error::Invalid(msg));
        }
    }
    let def = classify::StoredView { sql: sql.into(), params: params.into() };
    let definition = serde_json::to_string(&def).map_err(|e| Error::Invalid(e.to_string()))?;
    catalog.viewed(name, definition).await
}
pub(crate) async fn view_pins(catalog: &Catalog) -> Result<BTreeSet<(TableId, u64)>> {
    let mut out = BTreeSet::new();
    for t in catalog.tables().await?.into_iter().filter(|t| t.kind == TableKind::View) {
        let Some(def) = t.definition.as_deref() else { continue };
        let Ok(v) = serde_json::from_str::<classify::StoredView>(def) else { continue };
        let p = Params::from_json(&v.params).unwrap_or(Params::None);
        for (tbl, ver) in sqltext::pinned(&v.sql, &p).unwrap_or_default() {
            if let Ok(Some(tid)) = catalog.table_id(&tbl).await
                && let Ok(vnum) = version(catalog, tid, &tbl, &ver).await
            {
                out.insert((tid, vnum));
            }
        }
    }
    Ok(out)
}
pub(crate) mod classify {
    use super::*;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    pub(crate) struct StoredView {
        pub(crate) sql: String,
        pub(crate) params: String,
    }
    pub(crate) fn view_reads(sql: &str, params: &Params) -> Result<BTreeSet<String>> {
        let text = sqltext::rewrite(sql, params)?;
        let stmts = df::sql::sqlparser::parser::Parser::parse_sql(
            &df::sql::sqlparser::dialect::GenericDialect {},
            &text,
        )
        .map_err(|e| Error::Invalid(e.to_string()))?;
        let mut out = BTreeSet::new();
        for stmt in &stmts {
            let _ = df::sql::sqlparser::ast::visit_relations(stmt, |rel| {
                let n: Vec<_> = rel.0.iter().map(|i| i.to_string().trim_matches('"').to_owned()).collect();
                let name = n.join(".");
                if !name.is_empty() {
                    out.insert(name);
                }
                std::ops::ControlFlow::<()>::Continue(())
            });
        }
        Ok(out)
    }

    pub(crate) async fn check_views(
        store: &Store,
        catalog: &Catalog,
        graph: &GraphSpec,
        heads: &(dyn Fn(&str) -> Option<TableId> + Sync),
    ) -> Result<BTreeMap<String, BTreeSet<(String, String)>>> {
        if !graph.nodes.values().any(|n| matches!(n, Node::View { .. })) {
            return Ok(BTreeMap::new());
        } else if let Some(fast) = crate::placement::fast_check_view(store, catalog, graph).await? {
            return Ok(fast);
        }
        let (mut pending, mut want, mut n_views) = (Pending::default(), BTreeSet::new(), 0usize);
        for (name, node) in &graph.nodes {
            match (name, node) {
                (Name::View(v), Node::View { sql, params }) => {
                    n_views += 1;
                    pending.views.push((v.clone(), sql.clone(), params.clone()));
                    if let Ok(rw) = Params::from_json(params).and_then(|p| sqltext::rewrite(sql, &p)) {
                        want.extend(sqltext::referenced_tables(&rw).unwrap_or_default());
                    }
                }
                (Name::Column { table, column }, Node::Column { op, .. }) => {
                    if let Some(tid) = catalog.table_id(table).await? {
                        pending.columns.push((tid, column.clone(), op.op_key));
                    }
                }
                _ => {}
            }
        }
        (n_views <= 1).then(|| pending.views.clear());
        let ctx = context_for(store, catalog, &pending, &[], (!want.is_empty()).then_some(&want)).await?;
        let mut out = BTreeMap::new();
        for (name, node) in &graph.nodes {
            if let (Name::View(v), Node::View { sql, params }) = (name, node) {
                let p = Params::from_json(params)?;
                let _ = register_pinned(&ctx, store, catalog, &BTreeMap::new(), sql, &p).await;
                let reads = view_reads(sql, &p)?;
                let produced = |r: &str| {
                    graph.nodes.keys().any(|n| {
                        matches!(n, Name::Rows(t) | Name::Actor(t) | Name::View(t) | Name::Writer { table: t, .. } if t == r)
                    })
                };
                let unborn = reads.iter().any(|r| {
                    r != v
                        && produced(r)
                        && (heads(r).is_none() || ctx.table_exist(table_ref(r)).ok() == Some(false))
                });
                let text = gate_sql(&ctx, &sqltext::rewrite(sql, &p)?, false).await?;
                let cols = match ctx.sql(&text).await {
                    Ok(df) => df
                        .logical_plan()
                        .schema()
                        .iter()
                        .filter_map(|(q, f)| Some((q?.table().to_owned(), f.name().clone())))
                        .collect(),
                    Err(_) if unborn => BTreeSet::new(),
                    Err(e) => return Err(Error::Invalid(e.to_string())),
                };
                out.insert(v.clone(), cols);
            }
        }
        Ok(out)
    }
}
