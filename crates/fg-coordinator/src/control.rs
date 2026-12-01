//! The one control handler: every client `Rpc`, from local mode and from `rpc/<n>` streams.
//! Edits run under their table's commit lock; SQL, `get` and job requests read the catalog and
//! the store. Requests of later MVPs answer with an `Invalid` error naming the MVP.

use crate::jobs::ControlError;
use crate::{ControlAnswer, Shared};
use arrow_array::RecordBatch;
use fg_model::ids::{JobId, TableId};
use fg_model::record::{JobState, TableKind};
use fg_model::rpc::TokenKind;
use fg_model::wire::{Reply, Rpc};
use fg_model::{Error, Result};
use fg_store::sql::{self, Params};
use fg_store::{auth::Grant, reconcile::CatalogEdit};
use futures::TryStreamExt;
use futures::stream::BoxStream;
use lance::deps::datafusion::arrow::compute::concat_batches;
use std::sync::Arc;
use std::time::Duration;

pub(crate) type Answer = Result<ControlAnswer, ControlError>;

/// How long a status request waits for the job to end.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Wait {
    Now,
    End,
    AtMost(Duration),
}

fn reply(reply: Reply) -> Answer {
    Ok(ControlAnswer { reply, rows: vec![] })
}

fn rows(rows: Vec<RecordBatch>) -> Answer {
    Ok(ControlAnswer { reply: Reply::Done, rows })
}

/// A request this MVP does not serve yet.
fn later(what: &str, mvp: u8) -> Answer {
    Err(Error::Invalid(format!("{what} comes with MVP {mvp}")).into())
}

/// The rows of a request as one batch.
/// An edit's rows, after storing the blobs its `Path` values name (the `rpc::BLOBS` batches).
async fn edit_rows(s: &Shared, batches: Vec<RecordBatch>) -> Result<RecordBatch> {
    let blobs = |b: &RecordBatch| b.schema().metadata().contains_key(fg_model::rpc::BLOBS);
    let (blobs, rows): (Vec<_>, Vec<_>) = batches.into_iter().partition(blobs);
    s.put_blobs(&blobs).await?;
    let first = rows.first().ok_or_else(|| Error::Invalid("the request has no rows".into()))?;
    s.located(concat_batches(&first.schema(), &rows)?).await
}

/// SQL parameters: JSON `null`, an array (positional) or an object (named).
pub fn params(json: &str) -> Result<Params> {
    let bad = |e: &dyn std::fmt::Display| Error::Invalid(format!("SQL parameters {json:?}: {e}"));
    match serde_json::from_str(if json.is_empty() { "null" } else { json }).map_err(|e| bad(&e))? {
        serde_json::Value::Null => Ok(Params::None),
        serde_json::Value::Array(a) => Ok(Params::Positional(a)),
        serde_json::Value::Object(o) => Ok(Params::Named(o)),
        other => Err(bad(&format!("{other} is not an array or object"))),
    }
}

/// The SQL and parameters of a client query (`Rpc::Sql`, `Rpc::Get`); `None` for other requests.
pub(crate) fn query_of(rpc: &Rpc) -> Option<Result<Query>> {
    match rpc {
        Rpc::Sql { query, params: p, ir } => {
            Some(params(p).map(|p| Query { sql: query.clone(), p, ir: ir.clone() }))
        }
        Rpc::Get { table, column, ir } => {
            let sql = format!("SELECT {} FROM {} ORDER BY _pos", quote(column), quote(table));
            Some(Ok(Query { sql, p: Params::None, ir: ir.clone() }))
        }
        _ => None,
    }
}

/// A client query: its SQL, parameters, and the client handle's pending definitions (`ir`).
pub(crate) struct Query {
    pub(crate) sql: String,
    pub(crate) p: Params,
    pub(crate) ir: Option<Vec<u8>>,
}

/// The pending column definitions of `ir`, `(table, column, op key)`, on tables that exist: read
/// as current recipes by one query only.
async fn pending(
    catalog: &fg_store::catalog::Catalog,
    ir: Option<&[u8]>,
) -> Result<Vec<(TableId, String, fg_model::ids::Key)>> {
    let Some(ir) = ir else { return Ok(vec![]) };
    let graph = fg_logic::ir::GraphSpec::decode(ir)?;
    let mut out = vec![];
    for (name, node) in &graph.nodes {
        let (fg_logic::ir::Name::Column { table, column }, fg_logic::ir::Node::Column { op, .. }) =
            (name, node)
        else {
            continue;
        };
        if let Some(t) = catalog.table_id(table).await? {
            out.push((t, column.clone(), op.op_key));
        }
    }
    Ok(out)
}

fn quote(n: &str) -> String {
    format!("\"{}\"", n.replace('"', "\"\""))
}

pub(crate) async fn control(s: &Arc<Shared>, rpc: Rpc, batches: Vec<RecordBatch>) -> Answer {
    let cx = crate::edits::Ctx { store: &s.store, catalog: &s.catalog, blocks: &s.blocks };
    if let Rpc::Define { table, options } | Rpc::Declare { table, options } = &rpc {
        s.place(table, options.store.as_deref()).await?;
        s.index(table, &options.index, &batches).await?;
    }
    match rpc {
        Rpc::Define { table, .. } => {
            let t = s.catalog.table(&table, TableKind::Editable).await?;
            let _lock = s.locks.lock([t]).await;
            crate::edits::define(&cx, &table, &edit_rows(s, batches).await?).await?;
            s.edited(t).await;
            rows(vec![])
        }
        Rpc::Append { table } if batches.is_empty() => reply(Reply::Write(s.write_grant(&table).await?)),
        Rpc::Append { table } => {
            let t = s.table(&table).await?;
            let _lock = s.locks.lock([t]).await;
            crate::edits::append(&cx, &table, &edit_rows(s, batches).await?).await?;
            s.edited(t).await;
            rows(vec![])
        }
        Rpc::Update { table, id } => {
            let t = s.table(&table).await?;
            let _lock = s.locks.lock([t]).await;
            crate::edits::update(&cx, &table, &id, &edit_rows(s, batches).await?).await?;
            s.edited(t).await;
            rows(vec![])
        }
        Rpc::Delete { table, ids } => {
            let t = s.table(&table).await?;
            let _lock = s.locks.lock([t]).await;
            crate::edits::delete(&cx, &table, &ids).await?;
            s.edited(t).await;
            rows(vec![])
        }
        Rpc::Run(submit) => {
            s.put_blobs(&batches).await?;
            reply(Reply::Job(s.submit(&submit).await?))
        }
        Rpc::Wait { job, timeout_ms } => {
            let wait = timeout_ms.map_or(Wait::End, |ms| Wait::AtMost(Duration::from_millis(ms)));
            let (state, _) = s.status(job, wait).await?;
            reply(Reply::State(state))
        }
        Rpc::Status { job } => {
            let (state, error) = s.status(job, Wait::Now).await?;
            reply(Reply::Status { state, error })
        }
        Rpc::Cancel { job } => {
            s.stop(job, crate::jobs::Event::Cancel).await;
            reply(Reply::Done)
        }
        Rpc::Pin { job } => {
            let mut record = s.catalog.job(job).await?.ok_or_else(|| Error::NotFound(format!("{job}")))?;
            record.pinned = true;
            s.catalog.put_job(&record).await?;
            reply(Reply::Done)
        }
        rpc @ (Rpc::Sql { .. } | Rpc::Get { .. }) => {
            let q = query_of(&rpc).expect("a query")?;
            rows(s.serve_query(&q, &crate::server::LOCAL).await?.try_collect().await?)
        }
        // K15: local mode has one project.
        Rpc::Open { project, .. } => {
            fg_store::lease::claim(&s.store, &project).await?;
            reply(Reply::Opened { project: 1 })
        }
        Rpc::Declare { table, .. } => {
            if s.catalog.table_id(&table).await?.is_none() {
                s.catalog.table(&table, TableKind::Editable).await?;
            }
            reply(Reply::Done)
        }
        Rpc::DeleteRecipe { table, column } => {
            let t = s.idle(&table).await?;
            match s.computed(t, &table, &column).await {
                Err(Error::NotFound(_)) => crate::edits::drop_column(&cx, &table, &column).await?,
                found => {
                    found?;
                    let edit = CatalogEdit::RemoveRecipe { column, at: crate::jobs::now() };
                    crate::blocks::edit(s, vec![(t, edit)]).await?
                }
            }
            s.facts.forget(t);
            reply(Reply::Done)
        }
        Rpc::RenameColumn { table, old, new } => {
            let t = s.idle(&table).await?;
            if old != new {
                s.computed(t, &table, &old).await?;
                let heads = s.catalog.head(t).await?;
                let ctx = sql::context(&s.store, &s.catalog).await?;
                let taken = s.facts.columns(&ctx, t, &table, heads).await?.contains(&new)
                    || s.catalog.recipes(t).await?.iter().any(|r| r.column_name == new);
                if taken || new.starts_with('_') {
                    return Err(Error::Invalid(format!("column {table}.{new} exists or is reserved")).into());
                }
                crate::blocks::edit(s, vec![(t, CatalogEdit::RenameColumn { old, new })]).await?;
                s.facts.forget(t);
            }
            reply(Reply::Done)
        }
        Rpc::Rename { old, new } => {
            let t = s.idle(&old).await?;
            crate::blocks::edit(s, vec![s.catalog.renamed(&old, &new).await?]).await?;
            s.facts.forget(t);
            reply(Reply::Done)
        }
        Rpc::Drop { name } if name.parse::<u64>().is_ok() => later("dropping a job", 5),
        Rpc::Drop { name } if name.starts_with("cache:") => reply(s.drop_cache(&name[6..]).await?),
        Rpc::Drop { name } => {
            let t = s.idle(&name).await?;
            crate::blocks::drop_writers(&cx, &name).await?;
            crate::blocks::edit(s, vec![s.catalog.dropped(&name).await?]).await?;
            s.facts.forget(t);
            reply(Reply::Done)
        }
        Rpc::DefineWriter { table, source, column, options } => {
            crate::blocks::define_writer(&s.catalog, &table, source, column).await?;
            s.place(&table, options.store.as_deref()).await?;
            reply(Reply::Done)
        }
        Rpc::DefineView { .. } => later("stored views", 3),
        Rpc::GetValue { .. } | Rpc::Logs { .. } => later("values and logs", 3),
        Rpc::GetBlob { hash } => reply(Reply::Blob(s.blob_info(&hash).await?)),
        Rpc::ActorOpen { name, ir, bundle, .. } => {
            s.put_blobs(&batches).await?;
            reply(Reply::Actor(s.open_actor(&name, &ir, bundle).await?))
        }
        Rpc::ActorStop { name } => {
            s.stop_actor(&name).await?;
            reply(Reply::Done)
        }
        Rpc::TokenCreate { kind, org, hosts, policy } => {
            let (id, secret) = s.create_token(kind, org.as_deref(), &hosts, policy.as_deref()).await?;
            reply(Reply::Token { id, secret })
        }
        Rpc::TokenRevoke { id } => {
            s.revoke_token(&id).await?;
            reply(Reply::Done)
        }
        Rpc::SecretSet { name } => {
            s.set_secret(&name, &batches).await?;
            reply(Reply::Done)
        }
        Rpc::StoreSet { target, org, opts } => {
            s.set_store(&target, org.as_deref(), opts, &batches).await?;
            reply(Reply::Done)
        }
        Rpc::StoreLs { org } => reply(Reply::Json(s.list_stores(org.as_deref()).await?)),
        Rpc::SecretRm { name } => {
            s.unset::<fg_model::fleet::Secret>("name", &name, None).await?;
            reply(Reply::Done)
        }
        Rpc::StoreUnset { target, org } => {
            s.unset::<fg_model::fleet::StoreRow>("target", &target, org.as_deref()).await?;
            reply(Reply::Done)
        }
        Rpc::ProjectRm { .. } => later("removing projects", 2),
        Rpc::WorkerStop { .. } | Rpc::Upgrade { .. } => later("worker control and updates", 2),
        Rpc::Progress { job } => rows(s.progress(job).into_iter().collect()),
        Rpc::Diagram { ir } => {
            let plan = crate::facts::plan(&s.store, &s.catalog, &s.facts, &ir, &Default::default()).await?;
            let tables = s.catalog.tables().await?.into_iter().map(|t| t.name).collect();
            let groups = Default::default();
            let d = fg_logic::diagram::diagram(&plan.graph, &plan.selection, &plan.views, &tables, &groups);
            reply(Reply::Diagram(d.to_json()))
        }
        Rpc::Gc { target }
            if target.as_deref().is_some_and(|t| t.starts_with("cache:") || t.parse::<u64>().is_ok()) =>
        {
            later("collecting a cache or a job", 5)
        }
        Rpc::Gc { target } => reply(Reply::Gc(s.gc(target).await?)),
        Rpc::Retry { job, only_errors, workers, filter } => {
            reply(Reply::Job(s.retry(job, only_errors, workers, filter.as_deref()).await?))
        }
        Rpc::Doctor => reply(Reply::Doctor(s.doctor().await)),
        Rpc::ClusterRm { node } => {
            s.remove_node(&node).await?;
            reply(Reply::Done)
        }
        Rpc::CacheGc | Rpc::WorkerScale { .. } | Rpc::ClusterToken => {
            later("cache gc, scaling and cluster membership", 5)
        }
    }
}

impl Shared {
    /// A client query through the serve layer, authorized and scoped by the link's `grant`, as a
    /// stream; other projects of the cluster resolve through `Coordinator::set_projects`.
    pub(crate) async fn serve_query(
        &self,
        q: &Query,
        grant: &Grant,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let org = fg_store::serve::org(&self.catalog).await?;
        let leases = self.fleet.lock().unwrap().node_leases(&org, "local");
        let pending = pending(&self.catalog, q.ir.as_deref()).await?;
        let (sql, projects) = (&q.sql, self.projects.get());
        fg_store::serve::serve_sql(&self.store, &self.catalog, grant, sql, &q.p, &leases, &pending, projects)
            .await
    }

    pub(crate) async fn table(&self, name: &str) -> Result<TableId> {
        self.catalog.table_id(name).await?.ok_or_else(|| Error::NotFound(format!("table {name:?}")))
    }

    /// Table `name`, which no running job writes.
    pub(crate) async fn idle(&self, name: &str) -> Result<TableId> {
        let t = self.table(name).await?;
        match self.claims.lock().unwrap().iter().find(|((c, _), _)| *c == t) {
            Some((_, (job, _))) => Err(Error::Conflict(format!("running job {job} writes {name}"))),
            None => Ok(t),
        }
    }

    /// Fails unless `column` of `t` is a computed column (system and input columns live in the
    /// Lance schema, which these edits do not change).
    async fn computed(&self, t: TableId, table: &str, column: &str) -> Result<()> {
        if column.starts_with('_') {
            return Err(Error::Invalid(format!("{table}.{column} is a system column")));
        }
        match self.catalog.recipes(t).await?.iter().any(|r| r.column_name == column) {
            true => Ok(()),
            false => Err(Error::NotFound(format!("computed column {table}.{column}"))),
        }
    }

    /// `fg progress` rows of a running job, one per op; no rows once it ended.
    fn progress(&self, job: JobId) -> Option<RecordBatch> {
        let runs = self.runs.lock().unwrap();
        let Some(run) = runs.get(&job) else { return Some(crate::metrics::rows(Default::default(), &[])) };
        let (now, idle) = (run.since.elapsed(), crate::metrics::Meter::default());
        let ops = run.ops.iter().map(|(column, op)| {
            let (count, meter) =
                (run.counts.get(column).copied().unwrap_or_default(), run.meters.get(column));
            let meter = meter.unwrap_or(&idle);
            let stalled = meter.stalled(now, std::time::Duration::ZERO, run.open > 0);
            crate::metrics::Progress {
                op,
                done: count.done,
                failed: count.failed,
                total: None,
                meter,
                stalled,
            }
        });
        Some(crate::metrics::rows(now, &ops.collect::<Vec<_>>()))
    }

    /// A job's state and why it failed, after waiting as `wait` says for a terminal state.
    pub(crate) async fn status(&self, job: JobId, wait: Wait) -> Result<(JobState, Option<String>)> {
        let status = match wait {
            Wait::Now => self.jobs.status(job),
            Wait::End => self.jobs.wait(job).await,
            Wait::AtMost(limit) => match tokio::time::timeout(limit, self.jobs.wait(job)).await {
                Ok(status) => status,
                Err(_) => self.jobs.status(job),
            },
        };
        if let Some(s) = status {
            return Ok((s.state, s.reason));
        }
        let record = self.catalog.job(job).await?;
        Ok((record.ok_or_else(|| Error::NotFound(format!("{job}")))?.status, None))
    }

    /// `fg secret rm` (column `name`) and `fg store unset` (`target`): the rows go, bucket data stays.
    pub(crate) async fn unset<R: fg_store::records::Row>(
        &self,
        column: &str,
        name: &str,
        org: Option<&str>,
    ) -> Result<()> {
        let org = match org {
            Some(o) => o.to_owned(),
            None => fg_store::serve::org(&self.catalog).await?,
        };
        let (filter, binds) = (Some(format!("org = ? AND {column} = ?")), vec![org.into(), name.into()]);
        let q = fg_model::record::Query { filter, binds, ..Default::default() };
        match self.catalog.delete::<R>(q).await? {
            0 => Err(Error::NotFound(format!("{name:?} is not set"))),
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
#[path = "tests/control.rs"]
mod tests;
