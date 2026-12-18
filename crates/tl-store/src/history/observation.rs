//! Indexed lookups of admissions and durable outcomes. No payload reads.
use super::{commit, publication};
use crate::{CommitManifest, Publication, Store, db::Relation};
use tl_core::{Error, Result, invalid, repo_path};
use tl_run::{ArtifactId, RunId};

/// A compiler lease has no table or payload grant. Like a writer it
/// contributes to the outstanding work of one durable admission.
pub struct BuildGrant<S> {
    store: Store<S>,
    run: RunId,
}

impl<S> BuildGrant<S> {
    /// Validate both build events against the current epoch before unblocking
    /// consumers. A cancelled or failed attempt cannot close another lease.
    pub fn accept(self, events: impl FnOnce(u64) -> Result<ArtifactId>) -> Result<ArtifactId> {
        self.store.write(|tx, f| {
            let mut active = publication::active(tx, f, &self.run)?;
            super::check(tx, f, &active.head)?;
            let binary = events(f.epoch)?;
            active.stats.as_mut().ok_or(Error::PlanStale)?.sequence += 1;
            active.written(tx)?;
            Ok(binary)
        })
    }
}

impl<S> Store<S> {
    pub fn grant_build(&self, head: &crate::Head, run: &str) -> Result<BuildGrant<S>>
    where
        Self: Clone,
    {
        self.write(|tx, f| {
            let active = publication::active(tx, f, run)?;
            if &active.head != head || active.stats.is_none() {
                return Err(Error::PlanStale);
            }
            active.issued(tx, true)
        })?;
        Ok(BuildGrant { store: self.clone(), run: run.into() })
    }

    pub fn latest_run(&self, branch: &str) -> Result<RunId> {
        repo_path(branch)?;
        self.read(|tx, _| {
            tx.get(Relation::Authority, &format!("latest:{branch}"))?
                .ok_or_else(|| Error::NotFound("no run on this branch".into()))
        })
    }

    pub fn run_outcome(&self, id: &str) -> Result<(Publication, CommitManifest)> {
        self.read(|tx, _| {
            let saved = publication::run(tx, id)?;
            let (_, result) = saved.outcome.ok_or_else(|| invalid("run has no terminal record"))?;
            let key = match &result {
                Publication::Advanced(key) | Publication::FailedRef { commit: key, .. } => key,
            };
            let header = commit(tx, key)?.header;
            if header.git.run_id != id || header.branch != saved.head.branch {
                return Err(Error::PlanStale);
            }
            Ok((result, header))
        })
    }

    /// Resolve the mutable name once. Subsequent pages follow immutable
    /// parent links and never enumerate the branch's tables.
    pub fn history_page(
        &self,
        branch: &str,
        start: Option<&str>,
        limit: usize,
    ) -> Result<Vec<CommitManifest>> {
        repo_path(branch)?;
        self.read(|tx, f| {
            let mut next = match start {
                Some(id) => Some(id.to_owned()),
                None => f.head(tx, branch)?.expected,
            };
            let mut page = Vec::new();
            while let Some(id) = next {
                if page.len() == limit.min(16) {
                    break;
                }
                let header = commit(tx, &id)?.header;
                next = header.parent.clone();
                page.push(header);
            }
            Ok(page)
        })
    }
}
