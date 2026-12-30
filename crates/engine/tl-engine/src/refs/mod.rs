//! Moves of branches, and the histories that decide whether they may happen.
mod failures;
mod leftovers;
mod log;
pub(crate) mod names;
pub(crate) mod once;
mod pins;
mod runs;
mod tags;

pub(crate) use runs::Trace;

use bytes::Bytes;
use tl_api::{BranchChange, Permission};
use tl_core::{Error, Result, invalid};
use tl_refs::{RefKeys, RefState, Refs};
use tl_run::{Caller, CommitId};
use tl_tables::{HeadRef, TableStore, Tables, decode_cbor, encode_cbor};
use tl_types::OriginId;

use crate::access;
use crate::engine::LocalEngine;
use crate::plan::REMOTE;

/// Reads that go on at once.
const PARALLEL: usize = 8;

/// Commits of a history that are searched for a common one.
pub(crate) const MAX_HISTORY: usize = 10_000;

/// A store whose branches are compared or moved.
pub(crate) struct Side<'a> {
    pub origin: OriginId,
    pub tables: TableStore,
    pub refs: &'a dyn Refs,
    /// What messages call it.
    pub name: &'a str,
}

/// How the head of the source relates to that of the destination.
pub(crate) enum Relation {
    Same,
    Ahead,
    Behind,
}

pub(crate) fn rules(state: &RefState) -> Result<HeadRef> {
    Ok(state.body.as_ref().map(|body| decode_cbor(body)).transpose()?.unwrap_or_default())
}

impl LocalEngine {
    pub(crate) async fn change_branch(
        &self,
        caller: &Caller,
        branch: &str,
        change: &BranchChange,
    ) -> Result<Option<CommitId>> {
        let access = access::enter(&self.config().store_id, caller, Permission::Branches)?;
        // What was fetched can only be dropped.
        let fetched = branch.strip_prefix(REMOTE).filter(|_| matches!(change, BranchChange::Delete));
        access.writes(fetched.unwrap_or(branch))?.branch(branch)?;
        let to = match change {
            BranchChange::Delete => None,
            BranchChange::Reset(to) | BranchChange::FastForward(to) => {
                Some(self.resolve_for(&access, to).await?.id)
            }
        };
        let refs = self.stores().refs().clone();
        let ours = Side { origin: 0, tables: self.stores().tables(), refs: &*refs, name: "this store" };
        let (head, state) = ours.tables.resolve_head(branch).await?;
        let head = head.ok_or_else(|| Error::NotFound(format!("no branch {branch}")))?;
        let rules = rules(&state)?;
        let Some(to) = to else {
            forbid(branch, &rules)?;
            return match refs.cas(&RefKeys::head(branch), state.token.as_ref(), None).await? {
                true => Ok(None),
                false => Err(Error::PlanStale),
            };
        };
        if to == head {
            return Ok(Some(head));
        }
        if let BranchChange::Reset(_) = change {
            forbid(branch, &rules)?;
            if !descends(&ours, &head, &to).await? {
                return Err(invalid(format!("{to} is not in the history of {branch}")));
            }
        } else {
            if !matches!(relation(&ours, &to, &ours, &head).await?, Relation::Ahead) {
                return Err(invalid(format!("{branch} has commits that {to} does not have")));
            }
            if rules.protected {
                clean(&ours, &to, Some(&head), branch, &rules).await?;
            }
        }
        match move_head(&ours.tables, branch, &state, &to).await? {
            true => Ok(Some(to)),
            false => Err(Error::PlanStale),
        }
    }

    pub(crate) async fn protected(&self, caller: &Caller, branch: &str) -> Result<bool> {
        access::enter(&self.config().store_id, caller, Permission::Read)?.branch(branch)?;
        let (_, state) = self.stores().tables().resolve_head(branch).await?;
        Ok(rules(&state)?.protected)
    }
}

/// Refuse to drop versions of a protected branch.
pub(crate) fn forbid(branch: &str, rules: &HeadRef) -> Result<()> {
    if rules.protected {
        return Err(Error::PermissionDenied(format!("branch {branch} is protected")));
    }
    Ok(())
}

/// Whether `id` belongs to the history of `head`.
async fn descends(side: &Side<'_>, head: &CommitId, id: &CommitId) -> Result<bool> {
    let mut next = Some(head.clone());
    for _ in 0..MAX_HISTORY {
        let Some(current) = next else { return Ok(false) };
        if current == *id {
            return Ok(true);
        }
        next = side.tables.read_commit(0, &current).await?.and_then(|commit| commit.parent);
    }
    Err(invalid(format!("the histories have nothing in common within {MAX_HISTORY} commits")))
}

pub(crate) async fn relation(
    source: &Side<'_>,
    from: &CommitId,
    sink: &Side<'_>,
    to: &CommitId,
) -> Result<Relation> {
    if from == to {
        return Ok(Relation::Same);
    }
    if descends(source, from, to).await? {
        return Ok(Relation::Ahead);
    }
    if descends(sink, to, from).await? {
        return Ok(Relation::Behind);
    }
    Err(invalid(format!(
        "the branch has diverged: {} and {} both have commits of their own",
        source.name, sink.name
    )))
}

/// Check every commit that a protected branch would get.
pub(crate) async fn clean(
    source: &Side<'_>,
    from: &CommitId,
    to: Option<&CommitId>,
    branch: &str,
    rules: &HeadRef,
) -> Result<()> {
    let mut next = Some(from.clone());
    for _ in 0..MAX_HISTORY {
        let Some(id) = next.filter(|id| Some(id) != to) else { return Ok(()) };
        // Nobody can tell where a commit came from that is gone.
        let commit = source.tables.read_commit(0, &id).await?;
        let commit =
            commit.ok_or_else(|| Error::VersionGone(format!("commit {id}, which {branch} needs")))?;
        access::provenance(branch, rules, &commit.git)?;
        next = commit.parent;
    }
    Err(invalid(format!("{branch} is more than {MAX_HISTORY} commits behind")))
}

/// Point a branch at a commit that is there already.
pub(crate) async fn move_head(
    tables: &TableStore,
    branch: &str,
    state: &RefState,
    id: &CommitId,
) -> Result<bool> {
    let known = state.body.as_ref().map(|body| decode_cbor::<HeadRef>(body)).transpose()?;
    let head = HeadRef { head: Some(id.clone()), ..known.unwrap_or_default() };
    let body = Bytes::from(encode_cbor(&head)?);
    tables.keep(&RefKeys::head(branch), (state.token.as_ref(), state.body.clone()), body, id).await
}
