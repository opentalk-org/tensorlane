//! What a caller may do here. `authorize` refuses every caller limited to
//! some tables, branches or one commit. A call that keeps to those limits
//! itself says so by using `known` or `admit` instead, so a call that
//! forgets them refuses rather than reveals.
use super::Project;
use tl_api::{Failure, FailurePage, HistoryEntry, PlanSummary, RunInfo};
use tl_core::{Error, Result};
use tl_pack::ArtifactReader;
use tl_run::{Caller, Scope};
use tl_store::Store;
use tokio::sync::watch;

impl<S> Project<S>
where
    Store<S>: ArtifactReader + Clone + Send + 'static,
{
    pub(super) fn authorize(&self, caller: &Caller) -> Result<()> {
        self.known(caller)?;
        if caller.scope.reads_all() {
            return Ok(());
        }
        Err(Error::PermissionDenied("this token is limited, and this shows or changes more".into()))
    }

    /// Any caller of this store. The call checks the caller's scope itself.
    pub(super) fn known(&self, caller: &Caller) -> Result<()> {
        if caller.principal.is_empty() || &caller.store != self.store() {
            return Err(Error::PermissionDenied("wrong project scope".into()));
        }
        Ok(())
    }

    /// A caller that may use this branch. The call checks its tables itself.
    pub(super) fn admit(&self, caller: &Caller, branch: &str) -> Result<()> {
        self.known(caller)?;
        caller.scope.branch(branch)
    }
}

/// The caller for a read the owner makes for itself, such as the default
/// branch's code for a run on a new branch.
pub(super) fn internal(caller: &Caller) -> Caller {
    Caller { scope: Scope::everything(), ..caller.clone() }
}

/// The kind of an error. Its text may quote rows of another table.
fn kind(error: Error) -> Error {
    let hidden = || "this token cannot see the message".to_owned();
    match error {
        Error::Definition(_) => Error::Definition(hidden()),
        Error::Schema(_) => Error::Schema(hidden()),
        Error::Planning(_) => Error::Planning(hidden()),
        Error::NotFound(_) => Error::NotFound(hidden()),
        Error::VersionGone(_) => Error::VersionGone(hidden()),
        Error::PermissionDenied(_) => Error::PermissionDenied(hidden()),
        Error::PlanStale | Error::RateLimited(_) => error,
        Error::Runtime(_) | Error::Call(_) => Error::Runtime(hidden()),
    }
}

/// A run without messages, for a caller limited to some tables. The number
/// of failed rows stays in its progress.
fn quiet(mut info: RunInfo) -> RunInfo {
    info.error = info.error.map(kind);
    info.run_message.clear();
    for failure in info.failures.values_mut().flatten() {
        *failure = Failure { rows: Vec::new(), worker: None, ..failure.clone() };
    }
    info
}

pub(super) fn run(scope: &Scope, info: RunInfo) -> RunInfo {
    if scope.tables.is_some() { quiet(info) } else { info }
}

/// A run's changes as this caller may see them.
pub(super) fn updates(scope: &Scope, mut from: watch::Receiver<RunInfo>) -> watch::Receiver<RunInfo> {
    if scope.tables.is_none() {
        return from;
    }
    let (to, updates) = watch::channel(quiet(from.borrow_and_update().clone()));
    tokio::spawn(async move {
        loop {
            tokio::select! {
                changed = from.changed() => if changed.is_err() { return },
                () = to.closed() => return,
            }
            let next = from.borrow_and_update().clone();
            to.send_replace(quiet(next));
        }
    });
    updates
}

pub(super) fn history(scope: &Scope, mut entry: HistoryEntry) -> HistoryEntry {
    if scope.tables.is_some() {
        entry.run_message.clear();
        entry.targets.clear();
        entry.keeps.clear();
    }
    entry
}

pub(super) fn failures(scope: &Scope, mut page: FailurePage) -> FailurePage {
    if scope.tables.is_some() {
        for entry in page.latest.iter_mut().chain(&mut page.entries) {
            entry.run_message.clear();
            entry.error = None;
        }
    }
    page
}

/// The part of a plan that makes this caller's tables. `name.field` is the
/// producer of one column.
pub(super) fn plan(scope: &Scope, mut plan: PlanSummary) -> PlanSummary {
    let Some(tables) = &scope.tables else { return plan };
    let seen = |name: &str| {
        tables.iter().any(|t| name == t || name.strip_prefix(t.as_str()).is_some_and(|r| r.starts_with('.')))
    };
    plan.targets.retain(|name| seen(name));
    plan.stages.retain(|stage| seen(&stage.name));
    plan.nodes.retain(|node| seen(&node.name));
    for node in &mut plan.nodes {
        node.outputs.retain(|name| seen(name));
        node.origin = None;
    }
    plan.warnings.clear();
    plan.refused = plan.refused.map(|_| "this plan cannot run".into());
    plan
}
