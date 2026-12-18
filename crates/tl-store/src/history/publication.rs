use super::{Entry, advance, check, commit, index, probe};
use crate::{
    CommitManifest, Head, Publication, PublicationStore, Store,
    db::{Relation, Transaction, encode},
    pages::{self, Tree},
};
use serde::{Deserialize, Serialize};
use tl_catalog::{NodePlanState, ProbeResult, ProbeSpec, Recovery};
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid, repo_path};
use tl_run::{CommitId, GitRevision, GitRun};
use tl_storage::ObjectStore;

#[derive(Serialize, Deserialize)]
pub(super) struct Run {
    head: Head,
    git: GitRun,
    pub seed: Option<CommitId>,
    progress: Tree,
    outstanding: u64,
    outcome: Option<(Hash, Publication)>,
}
pub(super) fn run(tx: &dyn Transaction, id: &str) -> Result<Run> {
    tx.get(Relation::Run, id)?.ok_or_else(|| invalid("run not registered"))
}
pub(super) fn recover(tx: &dyn Transaction, spec: &ProbeSpec, result: &mut ProbeResult) -> Result<()> {
    let Some(id) = &spec.retry else { return Ok(()) };
    let run = run(tx, id)?;
    for node in &spec.nodes {
        if let Some(key) = run.progress.get(tx, &index(node))? {
            let saved: Recovery = pages::load(tx, &key)?;
            if saved.checked_epoch != result.epoch || saved.remaining.generation != result.epoch {
                return Err(Error::VersionGone("recovery generation expired".into()));
            }
            result.recovered.insert(node.clone(), saved);
        }
    }
    Ok(())
}
impl<S: ObjectStore> Store<S> {
    pub fn begin_run(&self, head: &Head, git: &GitRun, seed: Option<CommitId>) -> Result<()> {
        let revision = GitRevision::parse(&git.git_sha)?;
        repo_path(&git.run_id)?;
        if git.run_id.contains('/') {
            return Err(invalid("invalid run id"));
        }
        self.write(|tx, f| {
            check(tx, f, head)?;
            if let Some(id) = &seed {
                commit(tx, id)?;
            }
            if tx.lookup(Relation::Run, &git.run_id)?.is_some() {
                return Err(invalid("run already registered"));
            }
            if tx.lookup(Relation::Revision, revision.as_str())?.is_some() {
                return Err(invalid("Git revision already belongs to a run"));
            }
            tx.put(Relation::Revision, revision.as_str(), &git.run_id)?;
            tx.save(Relation::Authority, &format!("active:{}", git.run_id), &[])?;
            tx.put(
                Relation::Run,
                &git.run_id,
                &Run {
                    head: head.clone(),
                    git: git.clone(),
                    seed,
                    outstanding: 0,
                    progress: Tree::default(),
                    outcome: None,
                },
            )
        })
    }
    pub fn checkpoint(&self, run_id: &str, progress: &Recovery) -> Result<()> {
        self.write(|tx, f| {
            let mut r = run(tx, run_id)?;
            check(tx, f, &r.head)?;
            if r.outcome.is_some()
                || progress.execution.is_empty()
                || progress.dependencies.is_empty()
                || progress.executable.is_empty()
                || progress.checked_epoch != f.epoch
                || progress.remaining.generation != f.epoch
            {
                return Err(Error::PlanStale);
            }
            crate::selections::verify(tx, &progress.remaining)?;
            let key = index(&progress.lineage);
            if let Some(saved) = r.progress.get(tx, &key)? {
                let prev: Recovery = pages::load(tx, &saved)?;
                if prev.execution != progress.execution
                    || prev.dependencies != progress.dependencies
                    || prev.executable != progress.executable
                    || !crate::selections::subset(tx, &prev.remaining, &progress.remaining)?
                {
                    return Err(Error::PlanStale);
                }
            }
            r.progress.update(tx, Map::from([(key, pages::save(tx, progress)?)]))?;
            tx.put(Relation::Run, run_id, &r)
        })
    }
}
impl<S: ObjectStore> PublicationStore for Store<S> {
    async fn publish(&self, head: Head, mut manifest: CommitManifest) -> Result<Publication> {
        let run_id = manifest.git.run_id.clone();
        let fingerprint = digest("publication", [encode(&(&head, &manifest))?]);
        self.write(|tx, f| {
            let mut r = run(tx, &run_id)?;
            if let Some((hash, outcome)) = r.outcome {
                if hash == fingerprint {
                    return Ok(outcome);
                }
                return Err(Error::PlanStale);
            }
            let current = f.head(tx, &head.branch)?;
            if r.head != head
                || encode(&r.git)? != encode(&manifest.git)?
                || manifest.parent != head.expected.clone().or_else(|| r.seed.clone())
                || manifest.branch != head.branch
                || manifest.eviction_epoch != f.epoch
                || head.eviction_epoch != f.epoch
                || head.owner_term != f.term
                || head.authorization != current.authorization
            {
                return Err(Error::PlanStale);
            }
            let head_changed = current != head;
            let complete = match manifest.status.as_str() {
                "complete" => true,
                "failed" | "partial" | "cancelled" => false,
                _ => return Err(invalid("unrecognized run outcome")),
            };
            if complete && r.outstanding != 0 {
                return Err(invalid("run has outstanding writes"));
            }
            if complete {
                r.progress.visit(tx, &mut |_, key| {
                    let progress: Recovery = pages::load(tx, key)?;
                    let node = manifest.nodes.get(&progress.lineage).ok_or(Error::PlanStale)?;
                    if node.snapshot_hash != progress.dependencies
                        || node.execution.as_ref() != Some(&progress.execution)
                    {
                        return Err(Error::PlanStale);
                    }
                    Ok(())
                })?;
            }
            let mut next =
                manifest.parent.as_deref().map(|id| commit(tx, id)).transpose()?.unwrap_or_default();
            let seed = if r.seed != manifest.parent {
                r.seed.as_deref().map(|id| commit(tx, id)).transpose()?
            } else {
                None
            };
            let mut updates = Map::new();
            let mut ready = Set::new();
            for (id, node) in &manifest.nodes {
                if node.lineage_hash != id.0 {
                    return Err(Error::PlanStale);
                }
                let destination = next.entry(tx, id)?;
                let seeded = seed.as_ref().map(|c| c.entry(tx, id)).transpose()?.flatten();
                let source = destination.as_ref().or(seeded.as_ref()).is_some_and(|e| e.source);
                if source
                    && destination
                        .iter()
                        .chain(seeded.iter())
                        .any(|e| e.node.snapshot_hash != node.snapshot_hash)
                {
                    return Err(Error::PlanStale);
                }
                let entry = Entry { node: node.clone(), op: manifest.ops.remove(id), source, delta: None };
                if matches!(entry.node.state, NodePlanState::Cached | NodePlanState::Completed) {
                    let proof = probe::proof(tx, f, id, &entry, complete.then_some(&manifest.nodes))?;
                    for port in proof.available {
                        ready.insert((id.clone(), port));
                    }
                } else if complete {
                    return Err(invalid("cannot publish incomplete execution"));
                }
                updates.insert(index(id), pages::save(tx, &entry)?);
            }
            if complete
                && (manifest.targets.is_empty()
                    || manifest
                        .targets
                        .iter()
                        .any(|t| !ready.contains(&(t.node.clone(), t.port.clone().unwrap_or_default()))))
            {
                return Err(invalid("missing sealed target"));
            }
            manifest.nodes.clear();
            next.nodes.update(tx, updates)?;
            if head_changed {
                manifest.status = "failed".into();
            }
            next.header = manifest;
            let id = next.persist(tx, &head.branch, head.generation)?;
            let result = if complete && !head_changed {
                advance(tx, &head, Some(id.clone()), next.header.created_at)?;
                Publication::Advanced(id)
            } else {
                let failed = f.head(tx, &format!("failed/{run_id}"))?;
                if failed.expected.is_some() {
                    return Err(Error::PlanStale);
                }
                advance(tx, &failed, Some(id.clone()), next.header.created_at)?;
                Publication::FailedRef { run: run_id.clone(), commit: id, head_changed }
            };
            r.outcome = Some((fingerprint, result.clone()));
            tx.put(Relation::Run, &run_id, &r)?;
            tx.remove(Relation::Authority, &format!("active:{run_id}"))?;
            Ok(result)
        })
    }
}

pub(crate) fn active(tx: &dyn Transaction, id: &str) -> Result<Head> {
    let r = run(tx, id)?;
    if r.outcome.is_some() {
        return Err(Error::PlanStale);
    }
    Ok(r.head)
}

pub(crate) fn outstanding(tx: &dyn Transaction, id: &str, start: bool) -> Result<()> {
    let mut r = run(tx, id)?;
    r.outstanding = if start { r.outstanding.checked_add(1) } else { r.outstanding.checked_sub(1) }
        .ok_or(Error::PlanStale)?;
    tx.put(Relation::Run, id, &r)
}

impl<S: ObjectStore> Store<S> {
    // Existing catalogs can predate the active keys. Build them in bounded
    // transactions. Repeating any page after a crash is idempotent.
    fn index_active_runs(&self) -> Result<()> {
        if self.read(|tx, _| Ok(tx.lookup(Relation::Authority, "active-index")?.is_some()))? {
            return Ok(());
        }
        let mut after = String::new();
        loop {
            let last = self.write(|tx, _| {
                let keys = tx.page(Relation::Run, "", &after)?;
                for id in &keys {
                    if run(tx, id)?.outcome.is_none() {
                        tx.save(Relation::Authority, &format!("active:{id}"), &[])?;
                    }
                }
                if keys.is_empty() {
                    tx.save(Relation::Authority, "active-index", &[])?;
                }
                Ok(keys.into_iter().last())
            })?;
            let Some(key) = last else { return Ok(()) };
            after = key;
        }
    }

    /// Local workers die with the host. Keep their verified progress for
    /// explicit retry and atomically close each old lease under a failed ref.
    /// The active index is updated with admission and terminal publication.
    pub fn recover_local_runs(&self) -> Result<u64> {
        self.index_active_runs()?;
        let mut count = 0;
        loop {
            let keys = self.read(|tx, _| tx.page(Relation::Authority, "active:", ""))?;
            if keys.is_empty() {
                return Ok(count);
            }
            self.write(|tx, fence| {
                for key in &keys {
                    let id = key.strip_prefix("active:").ok_or(Error::PlanStale)?;
                    let mut r = run(tx, id)?;
                    if r.head.owner_term >= fence.term || r.outcome.is_some() || r.git.run_id != id {
                        return Err(Error::PlanStale);
                    }
                    let failed = fence.head(tx, &format!("failed/{id}"))?;
                    if failed.expected.is_some() {
                        return Err(Error::PlanStale);
                    }
                    let parent = r.head.expected.clone().or_else(|| r.seed.clone());
                    let mut next = parent.as_deref().map(|p| commit(tx, p)).transpose()?.unwrap_or_default();
                    next.header = CommitManifest {
                        git: r.git.clone(),
                        status: "failed".into(),
                        created_at: super::now(),
                        parent,
                        eviction_epoch: fence.epoch,
                        keep_map: next.header.keep_map,
                        ..Default::default()
                    };
                    let commit = next.persist(tx, &r.head.branch, r.head.generation)?;
                    advance(tx, &failed, Some(commit.clone()), next.header.created_at)?;
                    let outcome = Publication::FailedRef { run: id.into(), commit, head_changed: false };
                    r.outcome = Some((digest("interrupted-local-run", [id]), outcome));
                    tx.put(Relation::Run, id, &r)?;
                    tx.remove(Relation::Authority, key)?;
                }
                Ok(())
            })?;
            count += keys.len() as u64;
        }
    }
}
