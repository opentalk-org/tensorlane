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
use futures_util::future::try_join;
use tl_api::{BranchChange, Permission};
use tl_core::{Error, Map, Result, Set, invalid};
use tl_refs::{RefKeys, RefState, Refs};
use tl_run::{Caller, CommitId, GitRun};
use tl_tables::{HeadRef, TableStore, Tables, decode_cbor, encode_cbor};
use tl_types::OriginId;

use crate::access::{self, Demand};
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
            clean(&ours, &to, Some(&head), branch, self.demand(Some(caller), branch, &rules)).await?;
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

/// Check every commit that a branch would get, if it demands anything of them.
pub(crate) async fn clean(
    source: &Side<'_>,
    from: &CommitId,
    to: Option<&CommitId>,
    branch: &str,
    demand: Demand,
) -> Result<()> {
    if demand == Demand::Nothing {
        return Ok(());
    }
    vetted(&doubtful(source, from, to).await?, branch, demand)
}

/// Refuse what `doubtful` found, if the branch does not take it.
pub(crate) fn vetted(found: &[(CommitId, Option<GitRun>)], branch: &str, demand: Demand) -> Result<()> {
    found.iter().try_for_each(|(id, git)| match git {
        Some(git) => access::provenance(branch, demand, git),
        None if demand == Demand::Nothing => Ok(()),
        None => Err(Error::VersionGone(format!(
            "commit {id}, without which nobody can tell whether {branch} takes what came after it"
        ))),
    })
}

/// The commits of `from` that `to` does not have and that are not simply those of committed code, newest first. One
/// that is gone, or too far back to look at, has no source. Both histories are in `source`, and are read only until
/// they meet.
pub(crate) async fn doubtful(
    source: &Side<'_>,
    from: &CommitId,
    to: Option<&CommitId>,
) -> Result<Vec<(CommitId, Option<GitRun>)>> {
    let read = |id: Option<CommitId>| async move {
        match id {
            Some(id) => source.tables.read_commit(0, &id).await,
            None => Ok(None),
        }
    };
    let (mut next, mut theirs) = (Some(from.clone()), to.cloned());
    // Commits on both sides so far. Until the histories meet, those of `from` may still turn out to be shared.
    let (mut places, mut had, mut found) = (Map::new(), Set::new(), Vec::new());
    for place in 0..MAX_HISTORY {
        places.extend(next.clone().map(|id| (id, place)));
        had.extend(theirs.clone());
        let met = theirs.as_ref().and_then(|id| places.get(id)).copied();
        let met = met.or_else(|| next.as_ref().filter(|id| had.contains(*id)).map(|_| place));
        let over = next.is_none() && (found.is_empty() || theirs.is_none());
        if let Some(met) = met.or(over.then_some(place)) {
            found.retain(|(at, _)| *at < met);
            return Ok(found.into_iter().map(|(_, known)| known).collect());
        }
        let (commit, other) = try_join(read(next.clone()), read(theirs)).await?;
        let (git, parent) = commit.map(|commit| (commit.git, commit.parent)).unzip();
        let plain = |git: &GitRun| !git.dirty_worktree && !git.deps_overridden && !git.git_sha.is_empty();
        if let Some(id) = next.filter(|_| !git.as_ref().is_some_and(plain)) {
            found.push((place, (id, git)));
        }
        next = parent.flatten();
        theirs = other.and_then(|commit| commit.parent);
    }
    found.extend(next.map(|id| (MAX_HISTORY, (id, None))));
    Ok(found.into_iter().map(|(_, known)| known).collect())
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
