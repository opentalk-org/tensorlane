use super::{Entry, advance, check, commit, index, proofs};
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
pub(crate) struct Run {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) stats: Option<crate::RunStats>,
    pub(crate) head: Head,
    pub(super) git: GitRun,
    pub seed: Option<CommitId>,
    progress: Tree,
    #[serde(default, skip_serializing_if = "super::retry::empty")]
    pub(crate) loops: Tree,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) selection: Option<Hash>,
    #[serde(default, skip_serializing_if = "super::retry::empty")]
    pub(super) accepted: Tree,
    #[serde(default, skip_serializing_if = "super::retry::empty")]
    pub(super) temporary: Tree,
    outstanding: u64,
    pub(super) outcome: Option<(Hash, Publication)>,
}
pub(super) fn run(tx: &dyn Transaction, id: &str) -> Result<Run> {
    tx.get(Relation::Run, id)?.ok_or_else(|| invalid("run not registered"))
}
pub(super) fn retry(tx: &dyn Transaction, id: &str, term: u64) -> Result<Run> {
    let saved = run(tx, id)?;
    // A previous owner may have died before writing a failed ref. Its
    // term fences that attempt, so its checkpoint is safe to inspect.
    match saved.outcome {
        Some((_, Publication::FailedRef { .. })) => Ok(saved),
        None if saved.head.owner_term < term => Ok(saved),
        _ => Err(Error::PlanStale),
    }
}
pub(super) fn recover(
    tx: &dyn Transaction,
    fence: &crate::owner::Fence,
    spec: &ProbeSpec,
    result: &mut ProbeResult,
) -> Result<()> {
    let Some(id) = &spec.retry else { return Ok(()) };
    let run = retry(tx, id, fence.term)?;
    super::retry::accepted(tx, fence, &run, spec, result)?;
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
/// The revision and latest-run index are reserved in the same transaction
/// as the durable admission. A full hit has no active-work interval.
pub(super) fn register(
    tx: &dyn Transaction,
    head: &Head,
    git: &GitRun,
    seed: Option<CommitId>,
) -> Result<Run> {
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
        loops: Tree::default(),
        selection: None,
        accepted: Tree::default(),
        temporary: Tree::default(),
        outcome: None,
    })
}

impl<S> Store<S> {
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
enum Admission {
    Active,
    Cached { seed: Option<CommitId> },
}

impl<S: ObjectStore> PublicationStore for Store<S> {
    async fn publish(&self, head: Head, manifest: CommitManifest) -> Result<Publication> {
        self.record(head, manifest, Admission::Active)
    }
}

impl<S> Store<S> {
    /// Register and conditionally publish a plan with zero worker stages.
    /// Reads the same certificates and uses the same fence as an active run.
    pub fn publish_cached(
        &self,
        head: Head,
        seed: Option<CommitId>,
        manifest: CommitManifest,
    ) -> Result<Publication> {
        self.record(head, manifest, Admission::Cached { seed })
    }

    fn record(&self, head: Head, mut manifest: CommitManifest, admission: Admission) -> Result<Publication> {
        let run_id = manifest.git.run_id.clone();
        let fingerprint = digest("publication", [encode(&(&head, &manifest))?]);
        let cached = matches!(admission, Admission::Cached { .. });
        self.write(|tx, f| {
            let mut r: Run = match admission {
                Admission::Active => run(tx, &run_id)?,
                Admission::Cached { seed } => {
                    if head.branch.starts_with("failed/") || manifest.status != "complete" {
                        return Err(invalid("invalid full-hit destination or outcome"));
                    }
                    match tx.get::<Run>(Relation::Run, &run_id)? {
                        Some(r) if r.outcome.is_some() && r.seed == seed => r,
                        Some(_) => return Err(Error::PlanStale),
                        None => register(tx, &head, &manifest.git, seed)?,
                    }
                }
            };
            if let Some((hash, outcome)) = r.outcome {
                if hash == fingerprint {
                    return Ok(outcome);
                }
                return Err(Error::PlanStale);
            }
            let current = f.head(tx, &head.branch)?;
            if r.head != head
                || r.git != manifest.git
                || manifest.parent != head.expected.clone().or_else(|| r.seed.clone())
                || manifest.branch != head.branch
                || manifest.eviction_epoch != head.eviction_epoch
                || head.owner_term != f.term
                || head.authorization != current.authorization
                || !manifest.versions.is_empty()
            {
                return Err(Error::PlanStale);
            }
            let head_changed = current != head;
            let complete = match manifest.status.as_str() {
                "complete" => true,
                "failed" | "partial" | "cancelled" => false,
                _ => return Err(invalid("unrecognized run outcome")),
            };
            if head.eviction_epoch != f.epoch {
                // A failed read can itself revoke the epoch. An authenticated
                // active admission still needs a durable outcome, but none
                // of its payload proofs can be published or refreshed here.
                if cached || head.eviction_epoch > f.epoch {
                    return Err(Error::PlanStale);
                }
                r.stats = manifest.stats.or(r.stats);
                return super::recovery::close(tx, f, r, fingerprint, true);
            }
            if complete && r.outstanding != 0 {
                return Err(invalid("run has outstanding writes"));
            }
            let mut checkpointed = Set::new();
            if complete {
                r.progress.visit(tx, &mut |_, key| {
                    let progress: Recovery = pages::load(tx, key)?;
                    let node = manifest.nodes.get(&progress.lineage).ok_or(Error::PlanStale)?;
                    // KEEP can preserve lineage across executable changes. Only
                    // a full completion by the checkpointed operation suffices.
                    if node.state != NodePlanState::Completed
                        || manifest.ops.get(&progress.lineage) != Some(&progress.executable)
                        || node.snapshot_hash != progress.dependencies
                        || node.execution.as_ref() != Some(&progress.execution)
                    {
                        return Err(Error::PlanStale);
                    }
                    checkpointed.insert(progress.lineage);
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
            let mut sources = Map::new();
            let mut observed = Vec::new();
            let mut ready = Set::new();
            for (id, node) in &manifest.nodes {
                if cached && node.state != NodePlanState::Cached {
                    return Err(invalid("full hit contains a non-cached node"));
                }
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
                // A source hit leaves other branches of the graph untouched.
                // Keep its evidence until an edit replaces the source. Each
                // consumer must still match the prior dependency fingerprint.
                let prior = destination.or(seeded).unwrap_or_default();
                let mut entry = Entry { node: node.clone(), op: manifest.ops.remove(id), source, ..prior };
                if matches!(entry.node.state, NodePlanState::Cached | NodePlanState::Completed) {
                    if let Some(version) = &node.version {
                        if source || entry.op.as_ref().is_some_and(|op| *op != node.canonical_op_hash) {
                            return Err(Error::PlanStale);
                        }
                        entry.node.execution = Some(proofs::project(tx, f, id, node, version)?);
                        for site in &version.sites {
                            if let Some(fields) = manifest.version_limits.get(site) {
                                let width = node.tables.get("").ok_or(Error::PlanStale)?.schema.len();
                                if fields.last().is_some_and(|i| *i >= width) {
                                    return Err(Error::PlanStale);
                                }
                            }
                            let pin = (version.source.clone(), version.commit.clone());
                            if manifest.versions.insert(*site, pin).is_some() {
                                return Err(Error::PlanStale);
                            }
                        }
                    }
                    let certificate = proofs::read(tx, f, id, &entry.node)?;
                    // A stored input or historical projection cannot prove
                    // execution, even if the manifest repeats the claimed op.
                    if checkpointed.contains(id) && !certificate.is_computed() {
                        return Err(Error::PlanStale);
                    }
                    if node.state == NodePlanState::Completed {
                        certificate.executed_by(entry.op.as_deref().unwrap_or(&node.canonical_op_hash))?;
                    }
                    if complete {
                        certificate.verify(|id| manifest.nodes.get(id))?;
                        if let Some((parent, observer)) = certificate.observed() {
                            observed.push((parent.clone(), id.clone(), observer));
                        }
                    }
                    for port in certificate.proof.available {
                        ready.insert((id.clone(), port));
                    }
                } else if complete {
                    return Err(invalid("cannot publish incomplete execution"));
                }
                if source {
                    sources.insert(id, entry);
                } else {
                    updates.insert(index(id), entry.save(tx)?);
                }
            }
            for (parent, child, observer) in observed {
                if let Some(source) = sources.get_mut(&parent) {
                    source.observers.insert(child, observer);
                }
            }
            for (id, source) in sources {
                updates.insert(index(id), source.save(tx)?);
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
            super::retry::verify_limits(tx, &r, &manifest)?;
            manifest.nodes.clear();
            next.nodes.update_history(tx, updates)?;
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
                if matches!(next.header.status.as_str(), "failed" | "partial") {
                    super::retry::remember(tx, &head.branch, &run_id)?;
                }
                Publication::FailedRef { run: run_id.clone(), commit: id, head_changed }
            };
            r.stats = None;
            r.outcome = Some((fingerprint, result.clone()));
            tx.put(Relation::Run, &run_id, &r)?;
            if !cached {
                tx.remove(Relation::Authority, &format!("active:{run_id}"))?;
            }
            Ok(result)
        })
    }
}

pub(crate) fn active(tx: &dyn Transaction, f: &crate::owner::Fence, id: &str) -> Result<Run> {
    let r = run(tx, id)?;
    let h = &r.head;
    if r.outcome.is_some()
        || h.owner_term != f.term
        || h.eviction_epoch != f.epoch
        || h.authorization != f.authorization()
    {
        return Err(Error::PlanStale);
    }
    Ok(r)
}

impl Run {
    pub(crate) fn issued(mut self, tx: &dyn Transaction, first: bool) -> Result<()> {
        if first {
            self.outstanding = self.outstanding.checked_add(1).ok_or(Error::PlanStale)?;
        }
        if let Some(stats) = &mut self.stats {
            stats.leases += 1;
            stats.sequence += 1;
        }
        tx.put(Relation::Run, &self.git.run_id, &self)
    }

    pub(crate) fn written(mut self, tx: &dyn Transaction) -> Result<()> {
        self.outstanding = self.outstanding.checked_sub(1).ok_or(Error::PlanStale)?;
        tx.put(Relation::Run, &self.git.run_id, &self)
    }

    pub(super) fn completed(mut self, tx: &dyn Transaction, rows: u64, terminal: bool) -> Result<()> {
        let stats = self.stats.as_mut().ok_or(Error::PlanStale)?;
        stats.completed_rows = stats.completed_rows.checked_add(rows).ok_or(Error::PlanStale)?;
        stats.sequence += 1;
        if terminal { self.written(tx) } else { tx.put(Relation::Run, &self.git.run_id, &self) }
    }
}
