//! A failed run keeps the immutable selection and original seed. Only
//! whole accepted assignments can be candidates for reuse on a retry.
use super::{
    check, commit, index, proofs,
    publication::{self, Run, register},
};
use crate::{
    Head, RunSelection, RunStats, Store,
    db::{Relation, Transaction, encode},
    owner::Fence,
    pages::{self, Tree},
};
use tl_catalog::{ProbeResult, ProbeSpec};
use tl_core::{Error, Result, invalid, repo_path};
use tl_run::{CommitId, GitRun};

pub(super) fn empty(tree: &Tree) -> bool {
    tree.0.is_empty()
}

/// Active runs must publish the same historical views they were admitted
/// with. For full hits admission and publication are the same transaction.
pub(super) fn verify_limits(tx: &dyn Transaction, run: &Run, manifest: &crate::CommitManifest) -> Result<()> {
    if manifest.version_limits.keys().any(|k| !manifest.versions.contains_key(k)) {
        return Err(Error::PlanStale);
    }
    if !manifest.versions.is_empty()
        && let Some(key) = &run.selection
    {
        let selected: RunSelection = pages::load_record(tx, key)?;
        if selected.version_limits != manifest.version_limits {
            return Err(Error::PlanStale);
        }
    }
    Ok(())
}

pub(super) fn remember(tx: &dyn Transaction, branch: &str, run: &str) -> Result<()> {
    tx.put(Relation::Authority, &format!("failed:{branch}"), &run)
}

impl<S> Store<S> {
    /// Resolve latest failure once. Require the exact failed ref as well
    /// as the durable terminal record, including after a restart.
    pub fn failed_run(&self, branch: &str, id: Option<&str>) -> Result<crate::FailedRun> {
        repo_path(branch)?;
        self.read(|tx, f| {
            let id = match id {
                Some(id) => id.to_owned(),
                None => tx
                    .get(Relation::Authority, &format!("failed:{branch}"))?
                    .ok_or_else(|| Error::NotFound("no failed run on this branch".into()))?,
            };
            repo_path(&id)?;
            let saved = publication::retry(tx, &id, f.term)?;
            if saved.git.run_id != id
                || saved.head.branch != branch
                || saved.head.authorization != f.authorization()
            {
                return Err(Error::PermissionDenied("run outside branch scope".into()));
            }
            let Some((_, crate::Publication::FailedRef { commit: key, .. })) = saved.outcome else {
                return Err(Error::PlanStale);
            };
            if f.head(tx, &format!("failed/{id}"))?.expected.as_ref() != Some(&key) {
                return Err(Error::VersionGone("missing failed ref".into()));
            }
            let header = commit(tx, &key)?.header;
            if !matches!(header.status.as_str(), "failed" | "partial")
                || header.git != saved.git
                || header.branch != branch
            {
                return Err(invalid("expected a failed or partial run"));
            }
            let key =
                saved.selection.ok_or_else(|| Error::VersionGone("missing archived selection".into()))?;
            Ok(crate::FailedRun {
                git: saved.git,
                selection: pages::load_record(tx, &key)?,
                failed: header.stats.and_then(|s| s.failed_assignment),
            })
        })
    }

    pub fn begin_run(
        &self,
        head: &Head,
        git: &GitRun,
        seed: Option<CommitId>,
        plan: Option<(&str, usize)>,
    ) -> Result<()> {
        let stats =
            plan.map(|(hash, cached)| RunStats { plan_hash: hash.into(), cached, ..Default::default() });
        self.start_run(head, git, seed, stats, None)
    }

    pub fn admit_run(
        &self,
        head: &Head,
        git: &GitRun,
        seed: Option<CommitId>,
        stats: RunStats,
        selection: &RunSelection,
    ) -> Result<()> {
        self.start_run(head, git, seed, Some(stats), Some(selection))
    }

    fn start_run(
        &self,
        head: &Head,
        git: &GitRun,
        seed: Option<CommitId>,
        stats: Option<RunStats>,
        selection: Option<&RunSelection>,
    ) -> Result<()> {
        self.write(|tx, f| {
            check(tx, f, head)?;
            if let Some(id) = &seed {
                commit(tx, id)?;
            }
            if tx.lookup(Relation::Run, &git.run_id)?.is_some() {
                return Err(invalid("run already registered"));
            }
            let mut run = register(tx, head, git, seed)?;
            if let Some(selected) = selection {
                let key = pages::save_record(tx, &encode(selected)?)?;
                if let Some(previous) = stats.as_ref().and_then(|s| s.retry_of.as_ref()) {
                    let prior = publication::retry(tx, previous, f.term)?;
                    if prior.seed != run.seed
                        || prior.selection.as_ref() != Some(&key)
                        || prior.head.branch != head.branch
                        || git.base_git_sha.as_ref() != Some(&prior.git.git_sha)
                    {
                        return Err(Error::PlanStale);
                    }
                    run.accepted = prior.accepted;
                    run.temporary = prior.temporary;
                    run.loops = prior.loops;
                }
                run.selection = Some(key);
            }
            run.stats = stats;
            tx.save(Relation::Authority, &format!("active:{}", git.run_id), &[])?;
            tx.put(Relation::Run, &git.run_id, &run)
        })
    }
}

pub(super) fn accepted(
    tx: &dyn Transaction,
    f: &Fence,
    run: &Run,
    spec: &ProbeSpec,
    result: &mut ProbeResult,
) -> Result<()> {
    if empty(&run.accepted) && empty(&run.temporary) {
        return Ok(());
    }
    for (node, operation) in &spec.retry_ops {
        let id = index(node);
        let (key, temporary) = if let Some(key) = run.accepted.get(tx, &id)? {
            (key, false)
        } else if let Some(key) = run.temporary.get(tx, &id)? {
            (key, true)
        } else {
            continue;
        };
        let mut saved = proofs::by_execution(tx, f, node, &key)?;
        saved.executed_by(operation)?;
        if temporary {
            // Recover only the projection a sealed descendant observed.
            // Even another run retaining the same content grants no payload.
            saved.proof.available.clear();
        } else if saved.proof.ports.len() != saved.proof.available.len() {
            return Err(Error::VersionGone("missing accepted output".into()));
        }
        result.accepted.insert(node.clone(), saved.proof);
    }
    Ok(())
}
