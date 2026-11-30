//! The one control handler: every client `Rpc`, from local mode and from `rpc/<n>` streams.
//! Edits run under their table's commit lock; SQL, `get` and job requests read the catalog and
//! the store. Requests of later MVPs answer with an `Invalid` error naming the MVP.

use crate::jobs::ControlError;
use crate::{ControlAnswer, Shared};
use arrow_array::RecordBatch;
use fg_model::ids::{JobId, TableId};
use fg_model::record::{JobState, TableKind};
use fg_model::wire::{Reply, Rpc};
use fg_model::{Error, Result};
use fg_store::sql::{self, Params};
use lance::deps::datafusion::arrow::compute::concat_batches;
use std::sync::Arc;
use std::time::Duration;

type Answer = Result<ControlAnswer, ControlError>;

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
fn one(rows: Vec<RecordBatch>) -> Result<RecordBatch> {
    let first = rows.first().ok_or_else(|| Error::Invalid("the request has no rows".into()))?;
    Ok(concat_batches(&first.schema(), &rows)?)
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

fn quote(n: &str) -> String {
    format!("\"{}\"", n.replace('"', "\"\""))
}

pub(crate) async fn control(s: &Arc<Shared>, rpc: Rpc, batches: Vec<RecordBatch>) -> Answer {
    let cx = crate::edits::Ctx { store: &s.store, catalog: &s.catalog, blocks: &s.blocks };
    match rpc {
        Rpc::Define { table } => {
            let t = s.catalog.table(&table, TableKind::Editable).await?;
            let _lock = s.locks.lock([t]).await;
            crate::edits::define(&cx, &table, &one(batches)?).await?;
            s.facts.forget(t);
            rows(vec![])
        }
        Rpc::Append { table } if batches.is_empty() => {
            later(&format!("appending to {table} by write grant"), 2)
        }
        Rpc::Append { table } => {
            let t = s.table(&table).await?;
            let _lock = s.locks.lock([t]).await;
            crate::edits::append(&cx, &table, &one(batches)?).await?;
            s.facts.forget(t);
            rows(vec![])
        }
        Rpc::Update { table, id } => {
            let t = s.table(&table).await?;
            let _lock = s.locks.lock([t]).await;
            crate::edits::update(&cx, &table, &id, &one(batches)?).await?;
            s.facts.forget(t);
            rows(vec![])
        }
        Rpc::Delete { table, ids } => {
            let t = s.table(&table).await?;
            let _lock = s.locks.lock([t]).await;
            crate::edits::delete(&cx, &table, &ids).await?;
            s.facts.forget(t);
            rows(vec![])
        }
        Rpc::Run(submit) => reply(Reply::Job(s.submit(&submit.ir).await?)),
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
        Rpc::Sql { query, params: p } => {
            rows(sql::query_with(&s.store, &s.catalog, &query, &params(&p)?).await?)
        }
        Rpc::Get { table, column } => {
            let q = format!("SELECT {} FROM {} ORDER BY _pos", quote(&column), quote(&table));
            rows(sql::query(&s.store, &s.catalog, &q).await?)
        }
        // K15: local mode has one project.
        Rpc::Open { .. } => reply(Reply::Opened { project: 1 }),
        Rpc::Declare { table, .. } => {
            if s.catalog.table_id(&table).await?.is_none() {
                s.catalog.table(&table, TableKind::Editable).await?;
            }
            reply(Reply::Done)
        }
        Rpc::DeleteRecipe { table, .. } => later(&format!("deleting a column of {table}"), 1),
        Rpc::RenameColumn { table, .. } => later(&format!("renaming a column of {table}"), 1),
        Rpc::Rename { old, .. } => later(&format!("renaming {old}"), 1),
        Rpc::Drop { name } => later(&format!("dropping {name}"), 1),
        Rpc::DefineWriter { .. } | Rpc::DefineView { .. } => later("writers and stored views", 3),
        Rpc::GetValue { .. } | Rpc::Logs { .. } => later("values and logs", 3),
        Rpc::GetBlob { .. } => later("blobs", 2),
        Rpc::ActorOpen { .. } | Rpc::ActorStop { .. } => later("actors", 4),
        Rpc::TokenCreate { .. } | Rpc::TokenRevoke { .. } | Rpc::SecretSet { .. } | Rpc::SecretRm { .. } => {
            later("tokens and secrets", 2)
        }
        Rpc::StoreSet { .. } | Rpc::StoreLs { .. } | Rpc::StoreUnset { .. } | Rpc::ProjectRm { .. } => {
            later("stores and projects", 2)
        }
        Rpc::WorkerStop { .. } | Rpc::Upgrade { .. } => later("worker control and updates", 2),
        Rpc::Gc { .. } | Rpc::Diagram { .. } | Rpc::Progress { .. } | Rpc::Retry { .. } | Rpc::Doctor => {
            later("gc, diagrams, progress, retry and doctor", 5)
        }
        Rpc::CacheGc | Rpc::WorkerScale { .. } | Rpc::ClusterRm { .. } | Rpc::ClusterToken => {
            later("cache gc, scaling and cluster membership", 5)
        }
    }
}

impl Shared {
    pub(crate) async fn table(&self, name: &str) -> Result<TableId> {
        self.catalog.table_id(name).await?.ok_or_else(|| Error::NotFound(format!("table {name:?}")))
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
}

#[cfg(test)]
#[path = "tests/control.rs"]
mod tests;
