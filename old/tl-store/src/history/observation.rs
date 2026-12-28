//! Indexed lookups of admissions and durable outcomes. No payload reads.
use crate::Store;
use tl_core::{Error, Result, digest, invalid, repo_path};
use tl_db::Relation;
use tl_history::Commit;
use tl_owner::{CommitManifest, Publication};
use tl_run::{ArtifactId, RunId};

/// A compiler lease has no table or payload grant. Like a writer it
/// contributes to the outstanding work of one durable admission.
pub struct BuildGrant<S> {
    store: Store<S>,
    run: RunId,
}

/// One bounded read of the existing failed refs, including cancellations.
/// Run IDs are random, so only the admission catalog can identify the latest
/// failure. A page may be empty when its refs belong to other branches.
pub struct FailurePage<T> {
    pub latest: Option<T>,
    pub entries: Vec<T>,
    pub next: Option<(RunId, String)>,
}

impl<S> BuildGrant<S> {
    /// Validate both build events against the current epoch before unblocking
    /// consumers. A cancelled or failed attempt cannot close another lease.
    pub fn accept(self, events: impl FnOnce(u64) -> Result<ArtifactId>) -> Result<ArtifactId> {
        self.store.owner.write(|tx, f| {
            let mut active = tl_owner::active_run(tx, f, &self.run)?;
            tl_owner::check_head(tx, f, &active.head)?;
            let binary = events(f.epoch())?;
            active.stats.as_mut().ok_or(Error::PlanStale)?.sequence += 1;
            active.written(tx)?;
            Ok(binary)
        })
    }
}

impl<S> Store<S> {
    pub fn grant_build(&self, head: &tl_owner::Head, run: &str) -> Result<BuildGrant<S>>
    where
        Self: Clone,
    {
        self.owner.write(|tx, f| {
            let active = tl_owner::active_run(tx, f, run)?;
            if &active.head != head || active.stats.is_none() {
                return Err(Error::PlanStale);
            }
            active.issued(tx, true)
        })?;
        Ok(BuildGrant { store: self.clone(), run: run.into() })
    }

    pub fn latest_run(&self, branch: &str) -> Result<RunId> {
        repo_path(branch)?;
        self.owner.read(|tx, _| {
            tx.get(Relation::Authority, &format!("latest:{branch}"))?
                .ok_or_else(|| Error::NotFound("no run on this branch".into()))
        })
    }

    /// Fetch metadata only. The visitor reduces each header before loading
    /// the next. No terminal state is reconstructed from a branch tip.
    pub fn failures<T>(
        &self,
        branch: &str,
        prefix: &str,
        after: Option<(RunId, String)>,
        summarize: impl Fn(CommitManifest, bool) -> T,
    ) -> Result<FailurePage<T>> {
        repo_path(branch)?;
        if branch.starts_with("failed/") || prefix.len() > 128 || prefix.contains('/') {
            return Err(invalid("expected a data branch and a run ID prefix"));
        }
        self.owner.read(|tx, f| {
            let auth = f.authorization();
            let version = digest(
                "failed-refs",
                [auth.as_str(), &f.term().to_string(), &tx.branch_version().to_string(), branch, prefix],
            );
            let start = match after {
                Some((run, v)) if v == version && run.starts_with(prefix) && !run.contains('/') => {
                    format!("failed/{run}")
                }
                Some(_) => return Err(Error::PlanStale),
                None => String::new(),
            };
            let load = |id: &str| {
                let saved = tl_owner::load_run(tx, id)?;
                if saved.head.branch != branch || saved.head.authorization != auth {
                    return Ok(None);
                }
                let Some((_, Publication::FailedRef { commit: key, run, head_changed })) = saved.outcome
                else {
                    return Err(Error::PlanStale);
                };
                let reference = f.head(tx, &format!("failed/{id}"))?;
                if reference.generation > 1 && reference.expected.is_none() {
                    return Ok(None);
                }
                if run != id || reference.expected.as_ref() != Some(&key) {
                    return Err(Error::PlanStale);
                }
                let header = Commit::load(tx, &key)?.header;
                if header.git != saved.git
                    || header.git.run_id != id
                    || header.branch != branch
                    || !matches!(header.status.as_str(), "failed" | "partial" | "cancelled")
                {
                    return Err(Error::PlanStale);
                }
                Ok(Some(summarize(header, head_changed)))
            };
            let pinned: Option<RunId> = tx.get(Relation::Authority, &format!("failed:{branch}"))?;
            let latest = match &pinned {
                Some(id) if start.is_empty() && prefix.is_empty() => load(id)?,
                _ => None,
            };
            let keys = tx.page(Relation::Branch, &format!("failed/{prefix}"), &start)?;
            let mut entries = Vec::new();
            const LIMIT: usize = 16;
            for key in keys.iter().take(LIMIT) {
                let id = &key["failed/".len()..];
                if prefix.is_empty() && pinned.as_deref() == Some(id) {
                    continue;
                }
                if let Some(item) = load(id)? {
                    entries.push(item);
                }
            }
            let next =
                (keys.len() > LIMIT).then(|| (keys[LIMIT - 1]["failed/".len()..].to_string(), version));
            Ok(FailurePage { latest, entries, next })
        })
    }

    pub fn run_outcome(&self, id: &str) -> Result<(Publication, CommitManifest)> {
        self.owner.read(|tx, _| {
            let saved = tl_owner::load_run(tx, id)?;
            let (_, result) = saved.outcome.ok_or_else(|| invalid("run has no terminal record"))?;
            let key = match &result {
                Publication::Advanced(key) | Publication::FailedRef { commit: key, .. } => key,
            };
            let header = Commit::load(tx, key)?.header;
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
        self.owner.read(|tx, f| {
            let mut next = match start {
                Some(id) => Some(id.to_owned()),
                None => f.head(tx, branch)?.expected,
            };
            let mut page = Vec::new();
            while let Some(id) = next {
                if page.len() == limit.min(16) {
                    break;
                }
                let header = Commit::load(tx, &id)?.header;
                next = header.parent.clone();
                page.push(header);
            }
            Ok(page)
        })
    }
}
