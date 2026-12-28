use crate::{PublicationStore, Store};
use tl_catalog::{NodePlanState, Recovery};
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid};
use tl_db::{Relation, Transaction, encode};
use tl_history::{Certificate, Commit, Entry, advance_branch, entry_key};
use tl_owner::{CommitManifest, Head, Publication, Run, check_head, load_run};
use tl_run::{Answer, CommitId, Once};
use tl_storage::ObjectStore;

pub(super) fn retry(tx: &dyn Transaction, id: &str, term: u64) -> Result<Run> {
    let saved = load_run(tx, id)?;
    // A previous owner may have died before writing a failed ref. Its
    // term fences that attempt, so its checkpoint is safe to inspect.
    match saved.outcome {
        Some((_, Publication::FailedRef { ref commit, .. })) => {
            let branch: tl_owner::Branch =
                tx.get(Relation::Branch, &format!("failed/{id}"))?.ok_or(Error::PlanStale)?;
            if branch.commit.as_ref() != Some(commit) {
                return Err(Error::VersionGone("expired failed ref".into()));
            }
            Ok(saved)
        }
        None if saved.head.owner_term < term => Ok(saved),
        _ => Err(Error::PlanStale),
    }
}
impl<S> Store<S> {
    pub fn checkpoint(&self, run_id: &str, progress: &Recovery) -> Result<()> {
        self.owner.write(|tx, f| {
            let mut r = load_run(tx, run_id)?;
            check_head(tx, f, &r.head)?;
            if r.outcome.is_some()
                || progress.execution.is_empty()
                || progress.dependencies.is_empty()
                || progress.executable.is_empty()
                || progress.checked_epoch != f.epoch()
                || progress.remaining.generation != f.epoch()
            {
                return Err(Error::PlanStale);
            }
            tl_owner::verify_selection(tx, &progress.remaining)?;
            let key = entry_key(&progress.lineage);
            if let Some(saved) = r.progress.get(tx, &key)? {
                let prev: Recovery = tl_owner::load_page(tx, &saved)?;
                if prev.execution != progress.execution
                    || prev.dependencies != progress.dependencies
                    || prev.executable != progress.executable
                    || !tl_owner::selection_within(tx, &prev.remaining, &progress.remaining)?
                {
                    return Err(Error::PlanStale);
                }
            }
            r.progress.update(tx, Map::from([(key, tl_owner::save_page(tx, progress)?)]))?;
            tx.put(Relation::Run, run_id, &r)
        })
    }
}
enum Admission {
    Active,
    Cached { seed: Option<CommitId>, once: Option<Once> },
}

impl<S: ObjectStore> PublicationStore for Store<S> {
    async fn bind_loop(
        &self,
        run: &str,
        node: &tl_graph::OpNode,
        dependencies: &str,
        ports: Map<tl_graph::PortId, tl_catalog::TableRoot>,
        iterations: u32,
        actors: &Map<tl_graph::ActorId, (tl_graph::NodeId, Hash)>,
    ) -> Result<tl_catalog::Completion> {
        self.seal_loop(run, node, dependencies, ports, iterations, actors).await
    }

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
        once: Option<Once>,
    ) -> Result<Publication> {
        self.record(head, manifest, Admission::Cached { seed, once })
    }

    fn record(&self, head: Head, mut manifest: CommitManifest, admission: Admission) -> Result<Publication> {
        let run_id = manifest.git.run_id.clone();
        let fingerprint = digest("publication", [encode(&(&head, &manifest))?]);
        let cached = matches!(admission, Admission::Cached { .. });
        self.owner.write(|tx, f| {
            let mut r: Run = match admission {
                Admission::Active => load_run(tx, &run_id)?,
                Admission::Cached { seed, once } => {
                    if head.branch.starts_with("failed/") || manifest.status != "complete" {
                        return Err(invalid("invalid full-hit destination or outcome"));
                    }
                    match tx.get::<Run>(Relation::Run, &run_id)? {
                        Some(r) if r.outcome.is_some() && r.seed == seed => r,
                        Some(_) => return Err(Error::PlanStale),
                        None => {
                            if let Some(once) = &once {
                                tl_owner::record_answer(tx, once, Answer::Run(run_id.clone()))?;
                            }
                            Run::register(tx, &head, &manifest.git, seed)?
                        }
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
                || head.owner_term != f.term()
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
            if head.eviction_epoch != f.epoch() {
                // A failed read can itself revoke the epoch. An authenticated
                // active admission still needs a durable outcome, but none
                // of its payload proofs can be published or refreshed here.
                if cached || head.eviction_epoch > f.epoch() {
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
                    let progress: Recovery = tl_owner::load_page(tx, key)?;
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
                manifest.parent.as_deref().map(|id| Commit::load(tx, id)).transpose()?.unwrap_or_default();
            let seed = if r.seed != manifest.parent {
                r.seed.as_deref().map(|id| Commit::load(tx, id)).transpose()?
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
                let initial = r.initial.get(id);
                if initial.is_some()
                    && (initial != node.execution.as_ref()
                        || destination.as_ref().is_some_and(|entry| !entry.source)
                        || seeded.is_some())
                {
                    return Err(Error::PlanStale);
                }
                let source =
                    initial.is_some() || destination.as_ref().or(seeded.as_ref()).is_some_and(|e| e.source);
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
                let (job, call) = if source {
                    (None, None)
                } else {
                    let metrics = manifest.metrics.get(id);
                    Entry::producer(tx, node, &run_id, metrics, destination.as_ref(), seeded.as_ref())?
                };
                let prior = destination.or(seeded).unwrap_or_default();
                let mut entry = Entry {
                    imported: false,
                    node: node.clone(),
                    op: manifest.ops.remove(id),
                    source,
                    job,
                    call,
                    ..prior
                };
                if matches!(entry.node.state, NodePlanState::Cached | NodePlanState::Completed) {
                    entry.bind_inputs(tx, f, id, &mut manifest.versions, &manifest.version_limits)?;
                    let certificate = Certificate::load(tx, f, id, &entry.node)?;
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
                        for (parent, observer) in certificate.observed() {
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
                    updates.insert(entry_key(id), entry.save(tx)?);
                }
            }
            for (parent, child, observer) in observed {
                if let Some(source) = sources.get_mut(&parent) {
                    source.observers.insert(child, observer);
                }
            }
            for (id, source) in sources {
                updates.insert(entry_key(id), source.save(tx)?);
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
            tl_history::record_origins(&mut manifest, next.header.origin_stores)?;
            next.nodes.update_history(tx, updates)?;
            if head_changed {
                manifest.status = "failed".into();
            }
            next.header = manifest;
            let id = next.persist(tx, &head.branch, head.generation)?;
            let result = if complete && !head_changed {
                advance_branch(tx, &head, Some(id.clone()), next.header.created_at)?;
                Publication::Advanced(id)
            } else {
                let failed = f.head(tx, &format!("failed/{run_id}"))?;
                if failed.expected.is_some() {
                    return Err(Error::PlanStale);
                }
                advance_branch(tx, &failed, Some(id.clone()), next.header.created_at)?;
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
