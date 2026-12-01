//! The one control handler: every client `Rpc`, from local mode and from `rpc/<n>` streams.
//! Edits run under their table's commit lock; SQL, `get` and job requests read the catalog and
//! the store. Requests of later MVPs answer with an `Invalid` error naming the MVP.

use crate::jobs::ControlError;
use crate::literal::Frames;
use crate::{ControlAnswer, Shared};
use arrow_array::RecordBatch;
use fg_logic::ir::{GraphSpec, Name, Node};
use fg_model::fleet::{Secret, StoreRow};
use fg_model::ids::{JobId, TableId};
use fg_model::record::{JobState, TableKind};
use fg_model::wire::{Reply, Rpc};
use fg_model::{Error, Result};
use fg_store::sql::{self, Params};
use fg_store::{auth::Grant, reconcile::CatalogEdit, records::Row, serve::Pending, tables};
use futures::TryStreamExt;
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

/// The cluster of `fg server`: join URIs and updates are its.
fn fleet(s: &Shared) -> Result<&Arc<dyn fg_store::serve::Fleet>> {
    s.projects.get().ok_or_else(|| Error::Invalid("this needs a cluster (`fg server`)".into()))
}

/// `Reply::Done` once `done` succeeded.
fn done(done: Result<()>) -> Answer {
    done?;
    reply(Reply::Done)
}

/// Edit `edit` of table `name` under its commit lock; then the table's followers hear of it.
async fn edit(s: &Shared, name: &str, edit: impl Future<Output = Result<()>>) -> Answer {
    let t = s.table(name).await?;
    let _lock = s.locks.lock([t]).await;
    fg_store::objstore::deferring(edit).await?;
    s.edited(t).await;
    rows(vec![])
}

fn rows(rows: Vec<RecordBatch>) -> Answer {
    Ok(ControlAnswer { reply: Reply::Done, rows })
}

/// The SQL and parameters of a client query (`Rpc::Sql`, `Rpc::Get`); `None` for other requests.
pub(crate) fn query_of(rpc: &Rpc) -> Option<Result<Query>> {
    match rpc {
        Rpc::Sql { query, params: p, ir } => {
            Some(Params::from_json(p).map(|p| Query { sql: query.clone(), p, ir: ir.clone() }))
        }
        Rpc::Get { table, column, ir } => {
            let sql = format!("SELECT {} FROM {} ORDER BY _pos", quote(column), quote(table));
            Some(Ok(Query { sql, p: Params::None, ir: ir.clone() }))
        }
        Rpc::Logs { job, op, .. } => Some(Ok(logs_query(*job, op.as_deref(), None))),
        _ => None,
    }
}

/// A client query: its SQL, parameters, and the client handle's pending definitions (`ir`).
pub(crate) struct Query {
    pub(crate) sql: String,
    pub(crate) p: Params,
    pub(crate) ir: Option<Vec<u8>>,
}

/// The pending definitions of `ir`, read by one query only: its columns on tables that exist and
/// its views (`Table.of`) that do not.
async fn pending(s: &Shared, ir: Option<&[u8]>) -> Result<Pending> {
    let Some(ir) = ir else { return Ok(Pending::default()) };
    let mut out = Pending::default();
    for (name, node) in GraphSpec::decode(ir)?.nodes {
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

/// `Job.logs`: the job's `fg.logs` lines (of `op`) in time order, after time `after` (µs), with it as `t`.
pub(crate) fn logs_query(job: JobId, op: Option<&str>, after: Option<i64>) -> Query {
    let op = op.map_or(String::new(), |o| format!(" AND op = '{}'", o.replace('\'', "''")));
    let after = after.map_or(String::new(), |t| format!(" AND CAST(time AS BIGINT) > {t}"));
    let sql = format!("SELECT line, CAST(time AS BIGINT) AS t FROM fg.logs WHERE job = '{job}'{op}{after}");
    Query { sql: sql + " ORDER BY time, _id", p: Params::None, ir: None }
}

fn quote(n: &str) -> String {
    format!("\"{}\"", n.replace('"', "\"\""))
}

pub(crate) async fn control(s: &Arc<Shared>, rpc: Rpc, batches: Vec<RecordBatch>) -> Answer {
    let cx = crate::edits::Ctx { store: &s.store, catalog: &s.catalog, blocks: &s.blocks };
    if let Rpc::Declare { table, options } = &rpc {
        s.place(table, options.store.as_deref()).await?;
        s.table_options(table, options, &batches).await?;
    }
    match rpc {
        Rpc::Define { table, options } => {
            let frames = futures::stream::iter(batches.into_iter().map(Ok));
            crate::literal::define(s, &table, &options, Box::pin(frames)).await?;
            rows(vec![])
        }
        Rpc::Append { table } if batches.is_empty() => reply(Reply::Write(s.write_grant(&table).await?)),
        Rpc::Append { table } => {
            let rows = crate::rows::edit_rows(s, batches).await?;
            edit(s, &table, s.append(&cx, &table, &rows)).await
        }
        Rpc::Update { table, id } => {
            let rows = crate::rows::edit_rows(s, batches).await?;
            edit(s, &table, crate::edits::update(&cx, &table, &id, &rows)).await
        }
        Rpc::Delete { table, ids } => edit(s, &table, crate::edits::delete(&cx, &table, &ids)).await,
        Rpc::Run(submit) => {
            s.put_blobs(&batches, true).await?;
            reply(Reply::Job(s.submit(None, &submit).await?))
        }
        Rpc::Wait { job, timeout_ms } => {
            let wait = timeout_ms.map_or(Wait::End, |ms| Wait::AtMost(Duration::from_millis(ms)));
            let (state, _) = s.status(job, wait).await?;
            reply(Reply::State(state))
        }
        Rpc::Status { job } => {
            let (state, error) = s.status(job, Wait::Now).await?;
            Ok(ControlAnswer { reply: Reply::Status { state, error }, rows: vec![s.status_rows(job)] })
        }
        Rpc::Cancel { job } => (s.stop(job, crate::jobs::Event::Cancel).await, reply(Reply::Done)).1,
        Rpc::Pin { job } => {
            let mut record = s.catalog.job(job).await?.ok_or_else(|| Error::NotFound(format!("{job}")))?;
            record.pinned = true;
            s.runs.lock().unwrap().get_mut(&job).into_iter().for_each(|r| r.record.pinned = true);
            done(crate::blocks::edit(s, vec![(fg_store::reconcile::PROJECT, CatalogEdit::Job(record))]).await)
        }
        rpc @ (Rpc::Sql { .. } | Rpc::Get { .. } | Rpc::Logs { .. }) => {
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
                s.blocks.table(&table, TableKind::Editable).await?;
            }
            reply(Reply::Done)
        }
        Rpc::DeleteRecipe { table, column } => {
            let t = s.idle(&table).await?;
            match s.computed(t, &table, &column).await {
                Err(Error::NotFound(_)) => {
                    let _lock = s.locks.lock([t]).await; // an input column's drop writes t's next version
                    crate::edits::drop_column(&cx, &table, &column).await?
                }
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
                let computed = s.computed(t, &table, &old).await;
                let ctx = sql::context(&s.store, &s.catalog).await?;
                let schema = s.facts.schema(&ctx, t, &table, s.catalog.head(t).await?).await?;
                let taken = schema.field_with_name(&new).is_ok()
                    || s.catalog.recipes(t).await?.iter().any(|r| r.column_name == new);
                if taken || new.starts_with('_') {
                    return Err(Error::Invalid(format!("column {table}.{new} exists or is reserved")).into());
                }
                match computed {
                    // An input column: its Lance field, renamed in place at t's next version, after
                    // fresh fragment ids (a crash between costs a recompute) so every reader recomputes.
                    Err(Error::NotFound(_)) if schema.field_with_name(&old).is_ok() => {
                        let _lock = s.locks.lock([t]).await;
                        let recipes = s.catalog.recipes(t).await?;
                        let args = recipes.iter().map(|r| (r.column_name.as_str(), &r.args.0[..]));
                        let kept = crate::rows::carried(args, &[old.clone(), new.clone()].into());
                        let stale =
                            recipes.iter().map(|r| &r.column_name).filter(|c| !kept.contains(&c.as_str()));
                        let stale: Vec<String> = stale.cloned().collect();
                        crate::literal::rewrite(&cx, t, &tables::Reshape::Recompute(&stale)).await?;
                        let rename =
                            async |lance| tables::rename_field(&s.store, t, lance, &old, Some(&new)).await;
                        crate::edits::schema_edit(&s.catalog, t, rename).await?;
                        s.edited(t).await;
                    }
                    computed => {
                        computed?;
                        crate::blocks::edit(s, vec![(t, CatalogEdit::RenameColumn { old, new })]).await?;
                    }
                }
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
        Rpc::Drop { name } if let Ok(job) = name.parse::<JobId>() => {
            done(fg_store::gc::drop_job(&s.store, &s.catalog, job).await)
        }
        Rpc::Drop { name } if name.starts_with("cache:") => reply(s.drop_cache(&name[6..]).await?),
        Rpc::Drop { name } => {
            let t = s.idle(&name).await?;
            crate::indexes::drop_writers(&cx, &name).await?;
            crate::blocks::edit(s, vec![s.catalog.dropped(&name).await?]).await?;
            s.facts.forget(t);
            reply(Reply::Done)
        }
        Rpc::DefineWriter { table, source, column, options, ir } => {
            let all =
                crate::indexes::with_writers(&s.catalog, (&table, &source, column.clone()), &ir).await?;
            crate::facts::plan(&s.store, &s.catalog, &s.facts, &all, None).await?;
            s.put_blobs(&batches, false).await?; // the source's code bundle (none for a copy of stored rows)
            let bundle = crate::rows::blob_rows(&batches)?.first().map(|b| b.0.to_owned());
            crate::indexes::define_writer(&s.catalog, &table, source, column, (&ir, bundle)).await?;
            s.place(&table, options.store.as_deref()).await?;
            reply(Reply::Done)
        }
        Rpc::DefineView { name, sql, params } => reply(s.define_view(&name, &sql, &params).await?),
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
            let plan =
                crate::facts::plan(&s.store, &s.catalog, &s.facts, &ir, Some(&Default::default())).await?;
            let tables = s.catalog.tables().await?.into_iter().map(|t| t.name).collect();
            let groups = Default::default();
            let d = fg_logic::diagram::diagram(&plan.graph, &plan.selection, &plan.views, &tables, &groups);
            reply(Reply::Diagram(crate::edges::drawn(s, &plan, d).await?.to_string()))
        }
        Rpc::Gc { target: Some(t) } if t.starts_with("cache:") => {
            s.drop_cache(&t[6..]).await?; // its runs are retired now and swept with their versions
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
    /// A client query through the serve layer, authorized and scoped by the link's `grant`, as a
    /// stream; other projects of the cluster resolve through `Coordinator::set_projects`.
    pub(crate) async fn serve_query(&self, q: &Query, grant: &Grant) -> Result<Frames<'static>> {
        let org = fg_store::serve::org(&self.catalog).await?;
        let leases = self.fleet.lock().unwrap().node_leases(&org, "local");
        let pending = pending(self, q.ir.as_deref()).await?;
        let (sql, projects, at) = (&q.sql, self.projects.get(), (&self.store, &self.catalog));
        fg_store::serve::serve_sql(at, grant, sql, &q.p, &leases, &pending, projects).await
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
    pub(crate) async fn unset<R: Row>(&self, column: &str, name: &str, org: Option<&str>) -> Result<()> {
        let org = if let Some(o) = org { o.to_owned() } else { fg_store::serve::org(&self.catalog).await? };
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
