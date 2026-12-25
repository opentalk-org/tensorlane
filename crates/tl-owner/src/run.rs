//! The durable record of one run and the checks of its lease and head.
use crate::{Head, Publication, owner::Fence, pages::Tree};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Map, Result, invalid, repo_path};
use tl_db::{Relation, Transaction};
use tl_run::{CommitId, GitRevision, GitRun};

#[derive(Serialize, Deserialize)]
pub struct Run {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stats: Option<crate::RunStats>,
    pub head: Head,
    pub git: GitRun,
    pub seed: Option<CommitId>,
    pub progress: Tree,
    /// New editable sources have no preceding commit entry. Keep the
    /// immutable execution binding until publication decides the branch.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub initial: Map<tl_graph::NodeId, Hash>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<Hash>,
    #[serde(default, skip_serializing_if = "Tree::is_empty")]
    pub accepted: Tree,
    #[serde(default, skip_serializing_if = "Tree::is_empty")]
    pub temporary: Tree,
    /// How the accepted results that patched an earlier one differ from it.
    #[serde(default, skip_serializing_if = "Tree::is_empty")]
    pub patched: Tree,
    pub outstanding: u64,
    pub outcome: Option<(Hash, Publication)>,
}

pub fn load_run(tx: &dyn Transaction, id: &str) -> Result<Run> {
    tx.get(Relation::Run, id)?.ok_or_else(|| Error::NotFound("run not registered".into()))
}

pub fn active_run(tx: &dyn Transaction, f: &crate::owner::Fence, id: &str) -> Result<Run> {
    let r = load_run(tx, id)?;
    let h = &r.head;
    if r.outcome.is_some()
        || h.owner_term != f.term()
        || h.eviction_epoch != f.epoch()
        || h.authorization != f.authorization()
    {
        return Err(Error::PlanStale);
    }
    Ok(r)
}

impl Run {
    /// The revision and latest-run index are reserved in the same transaction
    /// as the durable admission. A full hit has no active-work interval.
    pub fn register(tx: &dyn Transaction, head: &Head, git: &GitRun, seed: Option<CommitId>) -> Result<Run> {
        let revision = GitRevision::parse(&git.git_sha)?;
        repo_path(&git.run_id)?;
        if git.run_id.contains('/') {
            return Err(invalid("invalid run id"));
        }
        if tx.lookup(Relation::Revision, revision.as_str())?.is_some() {
            return Err(invalid("Git revision already belongs to a run"));
        }
        tx.put(Relation::Revision, revision.as_str(), &git.run_id)?;
        tx.put(Relation::Authority, &format!("latest:{}", head.branch), &git.run_id)?;
        Ok(Run {
            head: head.clone(),
            git: git.clone(),
            seed,
            stats: None,
            outstanding: 0,
            progress: Tree::default(),
            initial: Map::new(),
            selection: None,
            accepted: Tree::default(),
            temporary: Tree::default(),
            patched: Tree::default(),
            outcome: None,
        })
    }

    pub fn issued(mut self, tx: &dyn Transaction, first: bool) -> Result<()> {
        if first {
            self.outstanding = self.outstanding.checked_add(1).ok_or(Error::PlanStale)?;
        }
        if let Some(stats) = &mut self.stats {
            stats.leases += 1;
            stats.sequence += 1;
        }
        tx.put(Relation::Run, &self.git.run_id, &self)
    }

    pub fn written(mut self, tx: &dyn Transaction) -> Result<()> {
        self.outstanding = self.outstanding.checked_sub(1).ok_or(Error::PlanStale)?;
        tx.put(Relation::Run, &self.git.run_id, &self)
    }

    /// A scope sealed from an equal earlier result: nothing was leased, so
    /// nothing is outstanding. Only the progress sequence advances.
    pub fn reused(mut self, tx: &dyn Transaction) -> Result<()> {
        self.stats.as_mut().ok_or(Error::PlanStale)?.sequence += 1;
        tx.put(Relation::Run, &self.git.run_id, &self)
    }

    pub fn completed(mut self, tx: &dyn Transaction, rows: u64, terminal: bool) -> Result<()> {
        let stats = self.stats.as_mut().ok_or(Error::PlanStale)?;
        stats.completed_rows = stats.completed_rows.checked_add(rows).ok_or(Error::PlanStale)?;
        stats.sequence += 1;
        if terminal { self.written(tx) } else { tx.put(Relation::Run, &self.git.run_id, &self) }
    }
}

pub fn check_head(tx: &dyn Transaction, f: &Fence, head: &Head) -> Result<()> {
    if head.branch.starts_with("failed/") {
        return Err(invalid("reserved ref"));
    }
    if f.head(tx, &head.branch)? != *head {
        return Err(Error::PlanStale);
    }
    Ok(())
}

pub fn unix_now() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs()
}
