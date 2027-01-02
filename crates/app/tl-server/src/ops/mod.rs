//! What each operation does. Handlers call the engine directly, and keep nothing that another replica needs.
mod actor;
pub use actor::{named_actor, raised};
mod commands;
mod continuous;
pub(crate) use continuous::Continuous;
mod edit;
mod feed;
pub(crate) use feed::Feeds;
mod launch;
mod manage;
mod observe;
mod query;
mod tables;

use std::sync::Arc;

use bytes::Bytes;
use tl_api::{BranchChange, Operation, Permission, Reply, Source};
use tl_core::{Error, Result, invalid};
use tl_run::{Caller, Once, Preview};

use crate::auth::Entry;
use crate::http::{Answer, lines, record};
use crate::lifecycle::Admitted;
use crate::server::Server;

/// Versions of one answer.
const HISTORY: u32 = 1000;
/// Tags and failures of one page.
const TAGS: usize = 100;
const FAILURES: usize = 50;

/// One request of a known sender.
pub(crate) struct Task {
    pub server: Arc<Server>,
    pub entry: Entry,
    /// Of a change that may be sent again.
    pub key: Option<String>,
    /// Where the sender reached the server.
    pub address: String,
    /// The other site whose page sent the request. The token names it.
    pub page: Option<String>,
    /// Keeps the data of the project from being removed. `None` for the removal itself, and for what only watches.
    pub admitted: Option<Arc<Admitted>>,
}

/// What a route needs that is no operation of `tl-api`, or `None` for an unknown one.
pub(crate) fn needs(command: &str) -> Option<&'static [Permission]> {
    commands::needs(command)
}

/// The host of this server does not have what an operation needs.
fn unavailable(what: &str) -> Error {
    invalid(format!("{what} is not available on this server"))
}

/// Whether a caller may name any Git object, and so bring code that no branch has.
fn brings(caller: &Caller) -> Result<()> {
    let denied = |message: &str| Err(Error::PermissionDenied(message.into()));
    match &caller.scope.branches {
        _ if !caller.scope.code => denied("this token does not allow code"),
        Some(_) => denied("this token allows some branches only: read them by name, not by commit"),
        None => Ok(()),
    }
}

impl Task {
    /// The same sender again, for work that goes on after the answer.
    fn again(&self) -> Self {
        Self {
            server: self.server.clone(),
            entry: self.entry.clone(),
            key: None,
            address: String::new(),
            page: None,
            admitted: None,
        }
    }

    /// The code of a version is read with the rights of the server, so ask the engine first whether the caller may
    /// see that version. Nothing may freeze a source of a request before this.
    async fn check_source(&self, caller: &Caller, source: &Source) -> Result<()> {
        match source {
            Source::Recorded(commit) => self.entry.project.engine.log(caller, commit, 1).await.map(drop),
            // No engine knows whose branch a Git object is on, or whether somebody only staged it.
            Source::Commit(_) | Source::Tree(_) => brings(caller),
            Source::Current => Ok(()),
        }
    }

    /// The caller as the engine has to take it for what is already in a store and may get to `branch`.
    async fn bound(&self, caller: &Caller, branch: &str) -> Result<Caller> {
        let project = &self.entry.project;
        let strict = project.hosted && project.sources.protects(branch).await?;
        Ok(if strict { caller.committing(branch) } else { caller.clone() })
    }

    /// The name of a change. A sender with several projects may use one key in each.
    pub fn once(&self, caller: &Caller, key: &str, name: &str, body: &[u8]) -> Once {
        Once::new(&caller.principal, &format!("{} {key}", self.entry.project.store.0), name, body)
    }

    /// Work that goes on when its sender leaves, during which nobody removes the data of the project.
    pub(crate) fn admitted<T>(
        &self,
        work: impl Future<Output = Result<T>> + Send + 'static,
    ) -> impl Future<Output = Result<T>> + Send + 'static {
        let admitted = self.admitted.clone();
        async move {
            let _admitted = admitted;
            work.await
        }
    }

    /// Do a change to its end, also when its sender leaves, and once for each key.
    async fn change(
        &self,
        caller: &Caller,
        work: impl Future<Output = Result<Bytes>> + Send + 'static,
    ) -> Result<Answer> {
        let work = self.admitted(work);
        Ok(Answer::complete(self.server.repeats.run(caller.once.as_ref(), work).await?))
    }

    /// Answer an operation that `caller` may do. `rows` follow it in an edit, and the bytes of a file or a pack in an upload.
    pub async fn answer(
        self,
        caller: Caller,
        operation: Operation,
        rows: Bytes,
        arrow: bool,
    ) -> Result<Answer> {
        use Operation as Op;
        let engine = self.entry.project.engine.clone();
        match operation {
            Op::Permissions => {
                Answer::one(Reply::Permissions(self.entry.access.allow.keys().copied().collect()))
            }
            Op::Sql { branch, query, pin } => self.sql(&caller, branch, &query, pin, arrow).await,
            Op::Inspect { branch, query, read } => self.inspect(&caller, &branch, &query, &read).await,
            Op::Schema { branch, commit } => self.schema(&caller, branch, commit).await,
            Op::Branches => Answer::many(engine.branches(&caller).await?.into_iter().map(Reply::Branch)),
            Op::BranchHeads { branch } => {
                Answer::one(Reply::BranchHeads(engine.branch_heads(&caller, &branch).await?))
            }
            Op::Log { branch, start, limit } => {
                let reference = start.as_ref().unwrap_or(&branch);
                let mut entries = engine.log(&caller, reference, limit.min(HISTORY) as usize).await?;
                entries.iter_mut().for_each(|entry| entry.branch.clone_from(&branch));
                Answer::many(entries.into_iter().map(|entry| Reply::History(Box::new(entry))))
            }
            Op::Tags { after } => {
                let after = after.as_ref().map(|(_, name)| name.as_str());
                Answer::one(Reply::Tags(Box::new(engine.tags(&caller, after, TAGS).await?)))
            }
            Op::ChangeTag { name, commit, change } => {
                let (by, work) = (caller.clone(), async move {
                    engine.change_tag(&caller, &name, &commit, &change).await?;
                    Ok(Bytes::new())
                });
                self.change(&by, work).await
            }
            Op::ChangeBranch { branch, change } => {
                let caller = match change {
                    BranchChange::FastForward(_) => self.bound(&caller, &branch).await?,
                    _ => caller,
                };
                let (by, work) = (caller.clone(), async move {
                    lines(&[Reply::Moved(engine.change_branch(&caller, &branch, &change).await?)])
                });
                self.change(&by, work).await
            }
            Op::Plan(plan) => self.plan(&caller, *plan).await,
            Op::Run(run) => self.run(caller, *run).await,
            Op::Retry(retry) => self.retry(caller, retry).await,
            Op::CancelRun(run) => {
                if let Some(running) = self.server.continuous.stop(&caller, &run).await? {
                    return Answer::one(Reply::Cancelled(running));
                }
                let (by, work) = (caller.clone(), async move {
                    Ok(record("Cancelled", &engine.cancel(&caller, &run).await?)?.into())
                });
                self.change(&by, work).await
            }
            Op::Observe { branch, run, mode } => self.observe(&caller, branch, run, mode).await,
            Op::Failures { branch, prefix, after } => {
                let page = engine.failures(&caller, &branch, &prefix, after.as_ref(), FAILURES).await?;
                Answer::one(Reply::Failures(Box::new(page)))
            }
            Op::Subscribe(table) => self.subscribe(&caller, table).await,
            Op::RunContinuous(run) => self.run_on(caller, *run).await,
            Op::BlobPut(put) => self.put_blob(caller, put, rows).await,
            Op::BlobSign(sign) => self.sign_blob(&caller, sign, None).await,
            Op::BlobSignAt { request, commit } => self.sign_blob(&caller, request, Some(commit)).await,
            Op::Watch(watched) => self.watch(&caller, watched),
            Op::Health { watch } => self.health(&caller, watch),
            Op::Edit(edit) => self.edit(caller, *edit, rows).await,
            Op::OpenActor(open) => self.open_actor(&caller, *open).await,
            Op::Maintenance(work) => self.maintain(caller, work).await,
            Op::Secrets(secrets) => self.secrets(caller, secrets).await,
            Op::Tokens(tokens) => self.tokens(caller, tokens).await,
            Op::App(request) => crate::app::attach(self, *request).await,
            Op::PlanInputs(plan) => Answer::one(Reply::Sources(
                self.order(&caller, *plan, Permission::Read).await?.dependencies(),
            )),
            Op::StageSource(source) => self.stage(&caller, source, rows).await,
            // Reads and changes of what only the host has, such as a checkout or its processes.
            Op::SnapshotTables { .. }
            | Op::PlanFiles { .. }
            | Op::PlanFingerprint { .. }
            | Op::Editor { .. }
            | Op::Changes(_)
            | Op::Storage(_)
            | Op::Service { .. }
            | Op::Program(_)
            | Op::Remove(_)
            | Op::Doctor { .. }
            | Op::Resources
            | Op::Telemetry
            | Op::OnlineServices => self.host(caller, operation).await,
            // Steps between two `tl` processes, and those of a session that HTTP does not have.
            Op::Delegate { .. }
            | Op::Receive { .. }
            | Op::ExportSource(_)
            | Op::Tracked(_)
            | Op::Pull(_)
            | Op::Federated(..)
            | Op::Offer(_)
            | Op::Import(..)
            | Op::Promote(_)
            | Op::Track { .. }
            | Op::Ui { .. }
            | Op::Cancel
            | Op::StepDown => Err(Error::NotFound("this operation has no route".into())),
        }
    }

    /// Take the Git pack of a source, or without one say whether it is needed.
    async fn stage(&self, caller: &Caller, source: Preview, pack: Bytes) -> Result<Answer> {
        brings(caller)?;
        if !caller.scope.granted("run") {
            return Err(Error::PermissionDenied("this token does not allow run".into()));
        }
        let host = self.entry.project.extension.clone().ok_or_else(|| unavailable("source staging"))?;
        let uploads = self.server.counts(&self.entry.project.name).map(|counts| counts.upload());
        let work = async move {
            let _upload = uploads;
            let needed = host.stage(source, (!pack.is_empty()).then_some(pack)).await?;
            lines(&[Reply::Source { needed }])
        };
        self.change(caller, work).await
    }

    async fn host(&self, caller: Caller, operation: Operation) -> Result<Answer> {
        let extension = self.entry.project.extension.clone();
        let extension = extension.ok_or_else(|| unavailable("this operation"))?;
        let (by, changes) = (caller.clone(), tl_api::changes(&operation));
        let removes = match &operation {
            Operation::Remove(removal) => removal.confirmed()?.is_some(),
            _ => false,
        };
        let (server, project) = (self.server.clone(), self.entry.project.clone());
        let life = if removes { Some(server.life(&project.name)?) } else { None };
        let work = async move {
            let idle = || match removes && server.continuous.runs_in(&project.store) {
                true => Err(invalid("a continuous run uses this project, stop it first")),
                false => Ok(()),
            };
            idle()?;
            let closed = match life {
                Some(life) => Some(life.close(&project.name).await?),
                None => None,
            };
            // One may have started just before.
            idle()?;
            let replies = extension.answer(&caller, operation).await?;
            let mut replies = replies.ok_or_else(|| unavailable("this operation"))?;
            server.complete(&project.name, &mut replies);
            if let Some(closed) = closed {
                closed.removed();
            }
            lines(&replies)
        };
        if changes { self.change(&by, work).await } else { Ok(Answer::complete(work.await?)) }
    }
}
