//! What a project overview shows about one branch, read without becoming
//! the store's owner: the head, the latest run and a few head-commit facts.
//! Point lookups only; nothing here scans tables, pages or payloads.
use serde::Deserialize;
use std::path::Path;
use tl_core::{Result, repo_path};
use tl_db::{Relation, peek};
use tl_owner::{Branch, LastOwner, Publication, Run};
use tl_run::{CommitId, RunId};

/// The branch as the catalog last recorded it.
#[derive(Clone, Debug, PartialEq)]
pub struct BranchPeek {
    /// None for a branch without commits (or not yet created).
    pub head: Option<CommitId>,
    /// Seconds since the epoch at which the branch last moved.
    pub updated_at: u64,
    pub run: Option<RunPeek>,
    /// Facts of the head commit; None when the head is the `known` commit
    /// the caller passed (it already holds them) or there is no head.
    pub commit: Option<HeadPeek>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunPhase {
    /// Published as the branch head.
    Succeeded,
    /// Published as a failed ref (failed, partial or cancelled).
    Failed,
    /// No outcome yet, admitted by the current owner term. Only a live owner
    /// can still finish it; without one it is interrupted.
    Admitted,
    /// No outcome, admitted by an earlier owner term that has ended.
    Interrupted,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RunPeek {
    pub id: RunId,
    pub phase: RunPhase,
    pub message: String,
    pub submitted_at: Option<i64>,
    pub finished_at: Option<i64>,
    pub completed_rows: u64,
    pub failed_rows: u64,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct HeadPeek {
    pub created_at: u64,
    pub git_sha: String,
    /// The commit's source needs dependency overrides or an offline origin:
    /// the checkout's Git alone cannot reproduce it.
    pub archived_elsewhere: bool,
}

/// Only the fields the overview needs; the rest of the header is skipped.
#[derive(Deserialize)]
struct CommitRecord {
    header: HeaderRecord,
}
#[derive(Deserialize)]
struct HeaderRecord {
    created_at: u64,
    git_sha: String,
    #[serde(default)]
    deps_overridden: bool,
    #[serde(default)]
    offline: Option<serde::de::IgnoredAny>,
}

/// Peek at `branch` in the store at `store_dir`. `Ok(None)` when the store
/// has no SQLite catalog. Never locks, creates or writes a file.
pub fn peek_branch(store_dir: &Path, branch: &str, known: Option<&CommitId>) -> Result<Option<BranchPeek>> {
    repo_path(branch)?;
    peek(&store_dir.join("catalog"), |tx| {
        let owner: LastOwner = tx
            .get(Relation::Authority, "owner")?
            .ok_or_else(|| tl_core::Error::Runtime("catalog has no owner record".into()))?;
        let entry: Branch = tx.get(Relation::Branch, branch)?.unwrap_or_default();
        let run = match tx.get::<RunId>(Relation::Authority, &format!("latest:{branch}"))? {
            Some(id) => tx.get::<Run>(Relation::Run, &id)?.map(|run| summarize(id, run, owner.term)),
            None => None,
        };
        let commit = match &entry.commit {
            Some(id) if Some(id) != known => {
                tx.get::<CommitRecord>(Relation::Commit, id)?.map(|c| head(c.header))
            }
            _ => None,
        };
        Ok(BranchPeek { head: entry.commit, updated_at: entry.updated_at, run, commit })
    })
}

fn summarize(id: RunId, run: Run, term: u64) -> RunPeek {
    let phase = match &run.outcome {
        Some((_, Publication::Advanced(_))) => RunPhase::Succeeded,
        Some((_, Publication::FailedRef { .. })) => RunPhase::Failed,
        None if run.head.owner_term < term => RunPhase::Interrupted,
        None => RunPhase::Admitted,
    };
    let stats = run.stats.unwrap_or_default();
    RunPeek {
        id,
        phase,
        message: run.git.run_message,
        submitted_at: stats.submitted_at,
        finished_at: stats.finished_at,
        completed_rows: stats.completed_rows,
        failed_rows: stats.failed_rows,
        error: stats.error.map(|e| e.to_string()),
    }
}

fn head(header: HeaderRecord) -> HeadPeek {
    HeadPeek {
        created_at: header.created_at,
        git_sha: header.git_sha,
        archived_elsewhere: header.deps_overridden || header.offline.is_some(),
    }
}
