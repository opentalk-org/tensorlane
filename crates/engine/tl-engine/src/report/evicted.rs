//! Results that a version names but does not have.
use futures_util::TryStreamExt;
use serde::Serialize;
use tl_api::Permission;
use tl_core::{Hash, Result};
use tl_run::{Caller, CommitId, RunId};
use tl_types::{AutoDropRecord, Commit, TargetKey};

use crate::access;
use crate::engine::LocalEngine;
use crate::plan::{Resolved, key};
use crate::refs::MAX_HISTORY;
use crate::sql::names_column;
use crate::withdraw::WITHDRAWN;

/// A computed result without its rows. Running it computes them again.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct EvictedOutput {
    /// What the source calls it, and nothing for a result inside of others.
    pub names: Vec<String>,
    pub target: TargetKey,
    /// Its columns, as far as a version still knows them.
    pub columns: Vec<String>,
    pub op_hash: Hash,
    /// The execution that made the rows.
    pub execution: Option<Hash>,
    pub reason: String,
    /// Somebody gave it up. Otherwise a run did not keep it, because of its price.
    pub withdrawn: bool,
    /// Its size, unless nobody knew it.
    pub bytes: Option<u64>,
    /// The version that lacks it first, and when that was made. Nothing if that is too far back in
    /// the history, or if the store does not have all of that any more.
    pub commit: Option<CommitId>,
    pub at_ms: Option<u64>,
    /// The run whose version that is. A limited caller does not learn it.
    pub run_id: Option<RunId>,
}

fn target(drop: &AutoDropRecord) -> TargetKey {
    key(&drop.node, &drop.port)
}

/// The record of a result that a version still lacks.
fn lacks<'a>(commit: &'a Commit, wanted: &TargetKey) -> Option<&'a AutoDropRecord> {
    let mut drops = commit.auto_drops.iter().rev();
    drops.find(|drop| target(drop) == *wanted).filter(|_| !commit.tables.contains_key(wanted))
}

impl LocalEngine {
    /// The results that a version gave up, by the names that the caller sees.
    pub async fn evicted_outputs(&self, caller: &Caller, commit: &str) -> Result<Vec<EvictedOutput>> {
        let access = access::enter(&self.config().store_id, caller, Permission::Read)?;
        let Resolved { id, commit, .. } = self.resolve_for(&access, commit).await?;
        let mut open = Vec::new();
        for drop in &commit.auto_drops {
            let target = target(drop);
            if lacks(&commit, &target) != Some(drop) || open.iter().any(|(known, _)| *known == target) {
                continue;
            }
            let named =
                commit.names.iter().filter(|(name, of)| **of == target && !names_column(&commit, name));
            let names: Vec<_> =
                named.map(|(name, _)| name.clone()).filter(|name| access.sees(name)).collect();
            if !names.is_empty() || access.sees_all() {
                open.push((target, names));
            }
        }
        if open.is_empty() {
            return Ok(Vec::new());
        }
        let meta = self.meta(&commit).await?;
        let mut found = Vec::new();
        let mut history = std::pin::pin!(self.history(Some((id, commit))));
        let (mut walked, mut child) = (0, None::<(CommitId, Commit)>);
        // Each result was lost in the oldest version that lacks it, in a row from here on.
        while !open.is_empty() {
            // Behind the last version that is looked at, nobody knows whether an older one lacks the result too.
            let older = if walked < MAX_HISTORY { history.try_next().await? } else { None };
            walked += 1;
            if let Some((id, since)) = &child {
                // The same if collection took that older one.
                let known = older.is_some() || since.parent.is_none();
                let (lost, still): (Vec<_>, Vec<_>) = open.into_iter().partition(|(target, _)| {
                    older.as_ref().is_none_or(|(_, older)| lacks(older, target).is_none())
                });
                open = still;
                for (target, names) in lost {
                    let Some(drop) = lacks(since, &target) else { continue };
                    let before = older.as_ref().and_then(|(_, older)| older.schemas.get(&target));
                    let schema = since.schemas.get(&target).or(before).into_iter().flatten();
                    let node = meta.nodes.get(&target.node);
                    let execution = node.map(|node| node.result.proof.execution.clone());
                    found.push(EvictedOutput {
                        names,
                        columns: schema.map(|field| field.name.clone()).collect(),
                        op_hash: drop.op_hash.clone(),
                        execution: execution.filter(|execution| !execution.is_empty()),
                        reason: drop.reason.clone(),
                        withdrawn: drop.reason == WITHDRAWN,
                        bytes: Some(drop.estimated_bytes).filter(|bytes| *bytes > 0),
                        commit: known.then(|| id.clone()),
                        at_ms: known.then_some(since.created_ms),
                        run_id: Some(since.git.run_id.clone())
                            .filter(|run| known && access.sees_all() && !run.is_empty()),
                        target,
                    });
                }
            }
            child = older;
            if child.is_none() {
                break;
            }
        }
        found.sort_by(|a, b| (&a.names, &a.target).cmp(&(&b.names, &b.target)));
        Ok(found)
    }
}
