//! Control RPC handler for local mode and `rpc/<n>` streams.

use crate::catalog_put::CatalogEdit;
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
            let (batch, t) = (crate::rows::edit_rows(s, batches).await?, s.table(&table).await?);
            {
                let _lock = s.locks.lock([t]).await;
                tables::deferring(s.append(&cx, &table, &batch)).await?;
            }
            if (s.notices.receiver_count() > 0 || s.follows(t, None, &[]))
                && let Ok(Some(head)) = s.catalog.head_row(t).await
            {
                s.notify_round([(t, head.version)].into(), vec![]).await;
            }
            rows(vec![])
        }
        Rpc::Update { table, id } => {
            let r = crate::rows::edit_rows(s, batches).await?;
            edit(s, &table, crate::edits::update(&cx, &table, &id, &r)).await
        }
        Rpc::Upsert { table } => {
            let r = crate::rows::edit_rows(s, batches).await?;
            edit(s, &table, crate::edits::upsert(&cx, &table, &r)).await
        }
        Rpc::Delete { table, ids } => {
            let del = async { crate::edits::delete(&cx, &table, &ids).await.map(|()| true) };
            s.delete_and_notify(&table, del).await?;
            rows(vec![])
        }
        Rpc::DeleteWhere { table, predicate } => {
            s.delete_and_notify(&table, crate::edits::delete_where(&cx, &table, &predicate)).await?;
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
        Rpc::Tag { job, tag } => done(s.pin_job(job, Some(&tag)).await),
        rpc @ (Rpc::Sql { .. } | Rpc::Get { .. } | Rpc::Logs { .. }) => {
            let q = query_of(&rpc).expect("a query")?;
            rows(s.serve_query(&q, &crate::server::LOCAL).await?.try_collect().await?)
        }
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
                    let _lock = s.locks.lock([t]).await;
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
                    Err(Error::NotFound(_)) if schema.field_with_name(&old).is_ok() => {
                        let _lock = s.locks.lock([t]).await;
                        let recipes = s.catalog.recipes(t).await?;
                        let args = recipes.iter().map(|r| (r.column_name.as_str(), &r.args.0[..]));
                        let kept = crate::rows::carried(args, &[old.clone(), new.clone()].into());
                        let stale: Vec<_> = recipes
                            .iter()
                            .map(|r| &r.column_name)
                            .filter(|c| !kept.contains(&c.as_str()))
                            .cloned()
                            .collect();
                        crate::literal::rewrite(&cx, t, &tables::Reshape::Recompute(&stale)).await?;
                        let ren = async |l| {
                            crate::scan::rename_field(&s.store, &s.catalog, t, l, &old, Some(&new)).await
                        };
                        crate::edits::schema_edit(&s.catalog, t, ren).await?;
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
            done(crate::gc::gc::drop_job(&s.store, &s.catalog, job).await)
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
            s.put_blobs(&batches, false).await?;
            let bundle = crate::rows::blob_rows(&batches)?.first().map(|b| b.0.to_owned());
            crate::indexes::define_writer(&s.catalog, &table, source, column, (&ir, bundle)).await?;
            s.place(&table, options.store.as_deref()).await?;
            s.table_options(&table, &options, &[]).await?;
            reply(Reply::Done)
        }
        Rpc::DefineView { name, sql, params, ir } => {
            let pending = pending(s, ir.as_deref()).await?;
            reply(s.define_view(&name, &sql, &params, &pending).await?)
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
            let filled = crate::options::stored_recipes(&s.catalog, &sub).await?;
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

    async fn computed(&self, t: TableId, table: &str, column: &str) -> Result<()> {
        if column.starts_with('_') {
            return Err(Error::Invalid(format!("{table}.{column} is a system column")));
        }
        match self.catalog.recipes(t).await?.iter().any(|r| r.column_name == column) {
            true => Ok(()),
            false => Err(Error::NotFound(format!("computed column {table}.{column}"))),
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

#[cfg(test)]
#[path = "tests/control.rs"]
mod tests;
