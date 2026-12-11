//! Control RPC handler for local mode and `rpc/<n>` streams.

use crate::jobs::ControlError;
use crate::literal::Frames;
use crate::sql_srv::{self as sql, Fleet, Params, Pending};
use crate::tables::{self as tables};
use crate::{ControlAnswer, Shared};
use arrow_array::RecordBatch;
use fg_logic::ir::{GraphSpec, Name, Node};
use fg_model::fleet::{Secret, StoreRow};
use fg_model::ids::{JobId, TableId};
use fg_model::record::Record as Row;
use fg_model::record::{JobState, TableKind};
use fg_model::rpc::TableOptions;
use fg_model::wire::{Reply, Rpc};
use fg_model::{Error, Result};
use fg_store::auth::Grant;
use futures::TryStreamExt;
use std::sync::Arc;
use std::time::Duration;

pub(crate) type Answer = Result<ControlAnswer, ControlError>;

#[derive(Clone, Copy, Debug)]
pub(crate) enum Wait {
    Now,
    End,
    AtMost(Duration),
}

fn reply(reply: Reply) -> Answer {
    Ok(ControlAnswer { reply, rows: vec![] })
}

fn fleet(s: &Shared) -> Result<&Arc<dyn Fleet>> {
    s.projects.get().ok_or_else(|| Error::Invalid("this needs a cluster (`fg server`)".into()))
}

fn done(res: Result<()>) -> Answer {
    res?;
    reply(Reply::Done)
}

async fn edit(s: &Shared, name: &str, f: impl Future<Output = Result<()>>) -> Answer {
    let t = s.table(name).await?;
    let _lock = s.locks.lock([t]).await;
    tables::deferring(f).await?;
    s.edited(t).await;
    rows(vec![])
}

fn rows(rows: Vec<RecordBatch>) -> Answer {
    Ok(ControlAnswer { reply: Reply::Done, rows })
}

pub(crate) fn query_of(rpc: &Rpc) -> Option<Result<Query>> {
    match rpc {
        Rpc::Sql { query, params: p, ir } => {
            Some(Params::from_json(p).map(|p| Query { sql: query.clone(), p, ir: ir.clone(), raw: false }))
        }
        Rpc::Get { table, column, ir } => {
            let sql = format!("SELECT {} FROM {} ORDER BY _pos", quote(column), quote(table));
            Some(Ok(Query { sql, p: Params::None, ir: ir.clone(), raw: true }))
        }
        Rpc::Logs { job, op, .. } => Some(Ok(logs_query(*job, op.as_deref(), None))),
        _ => None,
    }
}

pub(crate) struct Query {
    pub(crate) sql: String,
    pub(crate) p: Params,
    pub(crate) ir: Option<Vec<u8>>,
    pub(crate) raw: bool,
}

async fn pending(s: &Shared, ir: Option<&[u8]>) -> Result<Pending> {
    let Some(ir) = ir else { return Ok(Pending::default()) };
    let graph = GraphSpec::decode(ir)?;
    let mut out = Pending::default();
    if !graph.ve_tables.is_empty() {
        out.ve_tables = graph.ve_tables;
        return Ok(out);
    }
    for (name, node) in graph.nodes {
        match (name, node) {
            (Name::Column { table, column }, Node::Column { op, .. }) => {
                out.columns.extend(s.catalog.table_id(&table).await?.map(|t| (t, column, op.op_key)));
            }
            (Name::View(v), Node::View { sql, params }) if s.catalog.table_id(&v).await?.is_none() => {
                out.views.push((v, sql, params));
            }
            _ => {}
        }
    }
    Ok(out)
}

pub(crate) fn logs_query(job: JobId, op: Option<&str>, after: Option<i64>) -> Query {
    let op = op.map_or(String::new(), |o| format!(" AND op = '{}'", o.replace('\'', "''")));
    let after = after.map_or(String::new(), |t| format!(" AND CAST(time AS BIGINT) > {t}"));
    let sql = format!("SELECT line, CAST(time AS BIGINT) AS t FROM fg.logs WHERE job = '{job}'{op}{after}");
    Query { sql: sql + " ORDER BY time, _id", p: Params::None, ir: None, raw: false }
}

fn quote(n: &str) -> String {
    format!("\"{}\"", n.replace('"', "\"\""))
}

pub(crate) async fn control(s: &Arc<Shared>, rpc: Rpc, batches: Vec<RecordBatch>) -> Answer {
    let cx = crate::edits::Ctx { store: &s.store, catalog: &s.catalog, blocks: &s.blocks };
    match rpc {
        Rpc::Append { source_id, options, replace } if batches.is_empty() => {
            if options != TableOptions::default() {
                s.place(&source_id, options.store.as_deref()).await?;
                s.table_options(&source_id, &options, &batches).await?;
            }
            if !replace && s.catalog.table_id(&source_id).await?.is_some() {
                reply(Reply::Write(s.write_grant(&source_id).await?))
            } else {
                if s.catalog.table_id(&source_id).await?.is_none() {
                    s.blocks.table(&source_id, TableKind::Editable).await?;
                }
                reply(Reply::Done)
            }
        }
        Rpc::Append { source_id, options, replace } => {
            let exists = s.catalog.table_id(&source_id).await?.is_some();
            if options.create_only && exists {
                return Err(Error::Conflict(format!("table {source_id:?} already exists")).into());
            }
            if replace || !exists {
                let frames = futures::stream::iter(batches.into_iter().map(Ok));
                crate::literal::define(s, &source_id, &options, Box::pin(frames)).await?;
                return rows(vec![]);
            }
            let (batch, t) = (crate::rows::edit_rows(s, batches).await?, s.table(&source_id).await?);
            {
                let _lock = s.locks.lock([t]).await;
                tables::deferring(s.append(&cx, &source_id, &batch)).await?;
            }
            if (s.notices.receiver_count() > 0 || s.follows(t, None, &[]))
                && let Ok(Some(head)) = s.catalog.head_row(t).await
            {
                s.notify_round([(t, head.version)].into(), vec![]).await;
            }
            rows(vec![])
        }
        Rpc::Update { source_id, id } => {
            let r = crate::rows::edit_rows(s, batches).await?;
            edit(s, &source_id, crate::edits::update(&cx, &source_id, &id, &r)).await
        }
        Rpc::Upsert { source_id } => {
            if s.catalog.table_id(&source_id).await?.is_none() && !batches.is_empty() {
                let frames = futures::stream::iter(batches.into_iter().map(Ok));
                crate::literal::define(s, &source_id, &TableOptions::default(), Box::pin(frames)).await?;
                return rows(vec![]);
            }
            let r = crate::rows::edit_rows(s, batches).await?;
            edit(s, &source_id, crate::edits::upsert(&cx, &source_id, &r)).await
        }
        Rpc::Delete { source_id, ids } => {
            let del = async { crate::edits::delete(&cx, &source_id, &ids).await.map(|()| true) };
            s.delete_and_notify(&source_id, del).await?;
            rows(vec![])
        }
        Rpc::DeleteWhere { source_id, predicate } => {
            s.delete_and_notify(&source_id, crate::edits::delete_where(&cx, &source_id, &predicate)).await?;
            rows(vec![])
        }
        Rpc::Run(submit) => {
            s.put_blobs(&batches, true).await?;
            reply(Reply::Job(s.submit(None, &submit).await?))
        }
        Rpc::Wait { job, timeout_ms } => {
            let wait = timeout_ms.map_or(Wait::End, |ms| Wait::AtMost(Duration::from_millis(ms)));
            reply(Reply::State(s.status(job, wait).await?.0))
        }
        Rpc::Status { job } => {
            let (state, error) = s.status(job, Wait::Now).await?;
            Ok(ControlAnswer { reply: Reply::Status { state, error }, rows: vec![s.status_rows(job)] })
        }
        Rpc::Cancel { job } => (s.stop(job, crate::jobs::Event::Cancel).await, reply(Reply::Done)).1,
        Rpc::Pin { job } => done(s.pin_job(job, None).await),
        Rpc::Unpin { job } => done(s.unpin_job(job).await),
        Rpc::PinEdge { pin_key, kind, label } => done(s.pin_edge(&pin_key, &kind, label.as_deref()).await),
        Rpc::UnpinEdge { pin_key } => done(s.unpin_edge(&pin_key).await),
        Rpc::CacheDrop { target, dry_run, force } => {
            reply(Reply::Json(s.cache_drop(&target, dry_run, force).await?))
        }
        Rpc::CacheSummary { pricing_json } => {
            reply(Reply::Json(s.cache_summary_json(pricing_json.as_deref()).await?))
        }
        Rpc::CacheSimulate { spec_json } => reply(Reply::Json(s.cache_simulate_json(&spec_json).await?)),
        Rpc::CacheDollarGc { spec_json } => reply(Reply::Json(s.cache_dollar_gc_json(&spec_json).await?)),
        Rpc::Tag { job, tag } => done(s.pin_job(job, Some(&tag)).await),
        rpc @ (Rpc::Sql { .. } | Rpc::Get { .. } | Rpc::Logs { .. }) => {
            let q = query_of(&rpc).expect("a query")?;
            rows(s.serve_query(&q, &crate::server::LOCAL).await?.try_collect().await?)
        }
        Rpc::Open { project, .. } => {
            fg_store::lease::claim(&s.store, &project).await?;
            reply(Reply::Opened { project: 1 })
        }
        Rpc::GetValue { name, fields } => rows(vec![crate::values::value(s, &name, &fields).await?]),
        Rpc::GetBlob { hash } => reply(Reply::Blob(s.blob_info(&hash).await?)),
        Rpc::ActorOpen { name, ir, bundle, workers, .. } => {
            s.put_blobs(&batches, true).await?;
            reply(Reply::Actor(s.open_actor(&name, &ir, bundle, workers).await?))
        }
        Rpc::ActorStop { name } => done(s.stop_actor(&name).await),
        Rpc::TokenCreate { kind, org, hosts, policy } => {
            let (id, secret) = s.create_token(kind, org.as_deref(), &hosts, policy.as_deref()).await?;
            reply(Reply::Token { id, secret })
        }
        Rpc::TokenRevoke { id } => done(s.revoke_token(&id).await),
        Rpc::SecretSet { name } => done(s.set_secret(&name, &batches).await),
        Rpc::StoreSet { target, org, opts } => {
            done(s.set_store(&target, org.as_deref(), opts, &batches).await)
        }
        Rpc::StoreLs { org } => reply(Reply::Json(s.list_stores(org.as_deref()).await?)),
        Rpc::SecretRm { name } => done(s.unset::<Secret>("name", &name, None).await),
        Rpc::StoreUnset { target, org } => done(s.unset::<StoreRow>("target", &target, org.as_deref()).await),
        Rpc::ProjectRm { project } => reply(s.remove_project(&project).await?),
        Rpc::WorkerStop { name } => done(s.scale_workers(&name, 0).await),
        Rpc::Upgrade { version } => reply(Reply::Json(fleet(s)?.update(&version).await?)),
        Rpc::Progress { job } => rows(vec![s.progress(job).await]),
        Rpc::Check { ir } => {
            crate::facts::plan(&s.store, &s.catalog, &s.facts, &ir, None).await?;
            rows(vec![])
        }
        Rpc::Diagram { ir } => {
            let sub = fg_model::rpc::Submit { ir: ir.clone(), ..Default::default() };
            let filled = crate::indexes::stored_recipes(&s.catalog, &sub).await?;
            let ir = filled.as_ref().map_or(&ir[..], |f| &f.ir[..]);
            let plan =
                crate::facts::plan(&s.store, &s.catalog, &s.facts, ir, Some(&Default::default())).await?;
            let tables = s.catalog.tables().await?.into_iter().map(|t| t.name).collect();
            let d = fg_logic::diagram::diagram(
                &plan.graph,
                &plan.selection,
                &plan.views,
                &tables,
                &plan.graph.groups,
            );
            reply(Reply::Diagram(crate::pipeline::drawn(s, &plan, d).await?.to_string()))
        }
        Rpc::Gc { target: Some(t) } if t.starts_with("cache:") => {
            s.drop_cache(&t[6..]).await?;
            reply(Reply::Gc(Default::default()))
        }
        Rpc::Gc { target } => reply(Reply::Gc(s.gc(target).await?)),
        Rpc::Retry { job, only_errors, workers, filter } => {
            reply(Reply::Job(s.retry(job, only_errors, workers, filter.as_deref()).await?))
        }
        Rpc::Doctor => reply(Reply::Doctor(s.doctor().await)),
        Rpc::ClusterRm { node } => done(s.remove_node(&node).await),
        Rpc::CacheGc => reply(Reply::Json(s.cache_gc().await?)),
        Rpc::WorkerScale { name, count } => done(s.scale_workers(&name, count).await),
        Rpc::ClusterToken => reply(Reply::Json(fleet(s)?.join().await?)),
    }
}

impl Shared {
    pub(crate) async fn serve_query(&self, q: &Query, grant: &Grant) -> Result<Frames<'static>> {
        let org = sql::org(&self.catalog).await?;
        let leases = self.fleet.lock().unwrap().node_leases(&org, "local");
        let pending = pending(self, q.ir.as_deref()).await?;
        let at = (&self.store, &self.catalog);
        match q.raw {
            true => sql::serve_raw(at, grant, &q.sql, &q.p, &leases, &pending, self.projects.get()).await,
            false => sql::serve_sql(at, grant, &q.sql, &q.p, &leases, &pending, self.projects.get()).await,
        }
    }

    pub(crate) async fn table(&self, name: &str) -> Result<TableId> {
        self.catalog.table_id(name).await?.ok_or_else(|| Error::NotFound(format!("table {name:?}")))
    }

    pub(crate) async fn idle(&self, name: &str) -> Result<TableId> {
        let t = self.table(name).await?;
        match self.claims.lock().unwrap().iter().find(|((c, _), _)| *c == t) {
            Some((_, (job, _))) => Err(Error::Conflict(format!("running job {job} writes {name}"))),
            None => Ok(t),
        }
    }

    pub(crate) async fn status(&self, job: JobId, wait: Wait) -> Result<(JobState, Option<String>)> {
        let status = match wait {
            Wait::Now => self.jobs.status(job),
            Wait::End => self.jobs.wait(job).await,
            Wait::AtMost(limit) => tokio::time::timeout(limit, self.jobs.wait(job))
                .await
                .unwrap_or_else(|_| self.jobs.status(job)),
        };
        if let Some(s) = status {
            return Ok((s.state, s.reason));
        }
        let record = self.catalog.job(job).await?;
        Ok((record.ok_or_else(|| Error::NotFound(format!("{job}")))?.status, None))
    }

    pub(crate) async fn unset<R: Row>(&self, column: &str, name: &str, org: Option<&str>) -> Result<()> {
        let org = if let Some(o) = org { o.to_owned() } else { sql::org(&self.catalog).await? };
        let (filter, binds) = (Some(format!("org = ? AND {column} = ?")), vec![org.into(), name.into()]);
        let q = fg_model::record::Query { filter, binds, ..Default::default() };
        match self.catalog.delete::<R>(q).await? {
            0 => Err(Error::NotFound(format!("{name:?} is not set"))),
            _ => Ok(()),
        }
    }
}

pub(crate) async fn fill_ve_done_coverage(
    catalog: &crate::catalog::Catalog,
    graph: &fg_logic::ir::GraphSpec,
    t: TableId,
    names: &[fg_logic::ir::Name],
    columns: &[(String, fg_model::ids::Key)],
    state: &mut fg_model::wire::LeaseState,
) -> Result<()> {
    use fg_logic::ir::{Name, Node};
    let done = crate::placement::ve_done_fragments(catalog, graph, t, names, columns).await?;
    for (col, rec) in columns {
        let opk = names
            .iter()
            .find_map(|n| match (n, graph.nodes.get(n)) {
                (Name::Column { column, .. }, Some(Node::Column { op, .. })) if column == col => {
                    Some(op.op_key)
                }
                _ => None,
            })
            .unwrap_or(*rec);
        for &fid in done.get(col).into_iter().flatten() {
            let has_cell_file = state.files.iter().any(|f| {
                f.table_id == t
                    && f.fragment == fid
                    && f.id != f.fragment
                    && f.retired.is_none()
                    && f.column_name.as_deref() == Some(col.as_str())
                    && f.op_key == Some(opk)
            });
            if has_cell_file && !state.coverage.iter().any(|c| c.fragment == fid && c.column_name == *col) {
                let files_read = crate::gc::keep::reads(col, fid, &state.recipes, &state.files);
                state.coverage.push(fg_model::record::Coverage {
                    table_id: t,
                    fragment: fid,
                    column_name: col.clone(),
                    op_key: opk,
                    files_read,
                    sample: None,
                    recipe: *rec,
                });
            }
        }
    }
    Ok(())
}

pub fn terminal(state: JobState) -> bool {
    matches!(state, JobState::Succeeded | JobState::Partial | JobState::Failed | JobState::Cancelled)
}

pub fn next(state: JobState, event: &crate::jobs::Event) -> JobState {
    use crate::jobs::Event;
    use JobState::*;
    match (state, event) {
        (s, _) if terminal(s) => s,
        (Queued, Event::Start) => Running,
        (Running, Event::End(ops)) if ops.iter().any(|c| c.failed > 0 && c.done | c.cached == 0) => Failed,
        (Running, Event::End(ops)) if ops.iter().any(|c| c.failed > 0) => Partial,
        (Running, Event::End(_)) => Succeeded,
        (_, Event::Fail(..)) => Failed,
        (_, Event::Cancel) => Cancelled,
        (s, _) => s,
    }
}

pub fn now() -> fg_model::record::Time {
    let dur = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    fg_model::record::Time(dur.as_micros() as i64)
}

#[cfg(test)]
#[path = "tests/control.rs"]
mod tests;
