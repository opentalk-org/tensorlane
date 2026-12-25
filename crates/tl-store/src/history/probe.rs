use crate::Store;
use std::sync::Arc;
use tl_catalog::{Changes, InputSnapshots, ProbeResult, ProbeSpec};
use tl_core::{Error, Map, Result, Set, invalid};
use tl_db::Transaction;
use tl_graph::NodeId;
use tl_history::{Certificate, Commit, Entry, gc_policy, pinned_version, table_live};
use tl_owner::{Catalog, Fence, PlanningBase};
use tl_pack::Scoped;
use tl_run::{Caller, RunId};
use tl_storage::ObjectStore;

fn observe(tx: &dyn Transaction, f: &Fence, id: &NodeId, e: Entry, facts: &mut ProbeResult) -> Result<()> {
    if e.imported || e.node.origin.is_some() || e.node.execution.is_none() {
        return Ok(());
    }
    // The planner needs previous proofs even when inputs have changed.
    let certificate = Certificate::load(tx, f, id, &e.node)?;
    if certificate.executed_by(&e.node.canonical_op_hash).is_err() {
        facts.continued.insert(id.clone());
    }
    if let Some(before) = certificate.replaced() {
        let before = Certificate::by_execution(tx, f, id, before)?.proof;
        facts.replaced.insert(id.clone(), before);
    }
    let proof = certificate.proof;
    if e.source {
        let root = proof.ports.get("").ok_or(Error::PlanStale)?;
        if !proof.available.contains("") {
            return Err(Error::VersionGone("missing editable input".into()));
        }
        facts.sources.insert(id.clone(), root.clone());
        if let Some(mut delta) = e.delta {
            // Fast path when no eviction happened since the delta was written.
            // Otherwise verify the referenced baseline table is still live.
            let live = delta.selection.generation == f.epoch() || table_live(tx, &delta.before.content)?;
            if live {
                if delta.selection.generation != f.epoch() {
                    delta.selection.generation = f.epoch();
                    for (_, idx) in &mut delta.columns {
                        idx.generation = f.epoch();
                    }
                    for (_, idx) in &mut delta.groups {
                        idx.generation = f.epoch();
                    }
                    for (_, idx) in &mut delta.projected_groups {
                        idx.generation = f.epoch();
                    }
                }
                let same_domain = delta.before.domain == root.domain;
                // A mixed upsert's prefix alone would omit appended blocks for
                // position-based replay, while group bucket hashes remain valid.
                if delta.append || same_domain {
                    let change = Changes {
                        previous: delta.before.content.clone(),
                        current: root.content.clone(),
                        selection: delta.selection,
                        columns: delta.columns.into_iter().collect(),
                    };
                    facts.previous_sources.insert(id.clone(), delta.before);
                    if delta.append {
                        facts.appends.insert(id.clone(), change);
                    } else {
                        facts.changes.insert(id.clone(), change);
                        facts.buckets.insert(id.clone(), delta.groups.into_iter().collect());
                        if !delta.projected_groups.is_empty() {
                            facts
                                .projected_buckets
                                .insert(id.clone(), delta.projected_groups.into_iter().collect());
                        }
                    }
                } else if !delta.groups.is_empty() {
                    facts.previous_sources.insert(id.clone(), delta.before);
                    facts.buckets.insert(id.clone(), delta.groups.into_iter().collect());
                    if !delta.projected_groups.is_empty() {
                        facts
                            .projected_buckets
                            .insert(id.clone(), delta.projected_groups.into_iter().collect());
                    }
                }
            }
        }
    }
    facts.certificates.insert(id.clone(), proof);
    Ok(())
}
fn prices(manifest: &tl_owner::CommitManifest) -> tl_catalog::Pricing {
    let mut prices = tl_catalog::Pricing::default();
    for (id, metric) in &manifest.metrics {
        let hash = manifest.ops.get(id).or_else(|| manifest.nodes.get(id).map(|n| &n.canonical_op_hash));
        if let Some(hash) = hash.filter(|h| !h.is_empty()) {
            prices.history.insert(hash.clone(), metric.clone());
        }
    }
    prices
}

impl<S: ObjectStore> Catalog for Store<S> {
    /// Extend a pinned header after historical cache binding, without resolving
    /// either mutable ref again or loading unrelated manifest pages.
    async fn load_selected(&self, base: &mut PlanningBase, ids: &Set<NodeId>) -> Result<()> {
        if base.manifest.id.is_empty() || ids.is_empty() {
            return Ok(());
        }
        let selected = self.owner.read(|tx, f| {
            if base.owner_term != f.term()
                || base.eviction_epoch != f.epoch()
                || base.authorization != f.authorization()
            {
                return Err(Error::PlanStale);
            }
            tl_history::Commit::proposal(tx, &base.manifest.id)?.manifest(tx, Some(ids))
        })?;
        let manifest = Arc::make_mut(&mut base.manifest);
        manifest.ops.extend(selected.ops);
        manifest.nodes.extend(selected.nodes);
        base.pricing.history = prices(manifest).history;
        Ok(())
    }

    async fn base(
        &self,
        caller: &Caller,
        branch: &str,
        from: Option<&str>,
        retry: Option<&RunId>,
        selected: &Set<NodeId>,
    ) -> Result<PlanningBase> {
        if &caller.store != self.store() || caller.principal.is_empty() {
            return Err(Error::PermissionDenied("wrong catalog scope".into()));
        }
        self.owner.read(|tx, f| {
            let head = f.head(tx, branch)?;
            let seed = match (retry, from) {
                (Some(_), Some(_)) => return Err(invalid("retry cannot change seed")),
                (Some(run), None) => {
                    let prior = super::publication::retry(tx, run, f.term())?;
                    if prior.head.branch != branch || prior.head.authorization != head.authorization {
                        return Err(Error::PermissionDenied("retry outside branch scope".into()));
                    }
                    prior.seed
                }
                (None, Some(name)) if name.contains(':') => Some(tl_history::tracked_seed(tx, name)?),
                (None, Some(name)) => Some(Commit::resolve(tx, name)?),
                _ => head.expected.clone(),
            };
            let manifest = seed
                .map(|id| tl_history::Commit::proposal(tx, &id)?.manifest(tx, Some(selected)))
                .transpose()?
                .unwrap_or_default();
            if from.is_some() && !matches!(manifest.status.as_str(), "complete" | "edit" | "tracked") {
                return Err(invalid("expected a successful --from snapshot"));
            }
            let mut pricing = prices(&manifest);
            pricing.policies = Arc::clone(self.owner.policies());
            pricing.store_pricing = gc_policy(tx)?.gc_pricing;
            Ok(PlanningBase {
                local_origins: manifest.origin_stores.clone(),
                manifest: Arc::new(manifest),
                authorization: head.authorization,
                destination: head.expected,
                generation: head.generation,
                owner_term: f.term(),
                eviction_epoch: f.epoch(),
                downloads: Default::default(),
                imports: Map::new(),
                pricing,
            })
        })
    }
    async fn probe(&self, base: &PlanningBase, spec: &ProbeSpec) -> Result<(ProbeResult, InputSnapshots)> {
        self.owner.read(|tx, f| {
            if (base.owner_term, base.eviction_epoch) != (f.term(), f.epoch())
                || base.authorization != f.authorization()
                || spec.binding.is_empty()
            {
                return Err(Error::PlanStale);
            }
            let mut facts =
                ProbeResult { binding: spec.binding.clone(), epoch: f.epoch(), ..Default::default() };
            let c = if base.manifest.id.is_empty() {
                Commit::default()
            } else {
                tl_history::Commit::proposal(tx, &base.manifest.id)?
            };
            for id in &spec.nodes {
                if let Some(node) = base.imports.get(id) {
                    let proof = tl_history::origin_proposal(tx, f, id, node, &base.downloads)?;
                    if spec.roots.get(id) != Some(&proof.dependencies) {
                        return Err(Error::PlanStale);
                    }
                    facts.certificates.insert(id.clone(), proof);
                    continue;
                }
                let Some(mut e) = c.entry(tx, id)? else {
                    if spec.roots.contains_key(id) {
                        return Err(Error::PlanStale);
                    }
                    if let Some(schema) = spec.editable.get(id) {
                        if c.header.offline.is_some() {
                            return Err(Error::VersionGone(format!("missing imported editable input {id}")));
                        }
                        facts.sources.insert(id.clone(), tl_table::Table::empty(id, schema)?);
                    }
                    continue;
                };
                if spec.roots.get(id).is_some_and(|root| *root != e.node.snapshot_hash) {
                    return Err(Error::PlanStale);
                }
                if c.header.status == "tracked" {
                    let execution = e.node.execution.as_ref().ok_or(Error::PlanStale)?;
                    let mut proof: tl_catalog::Completion = tx
                        .get(tl_db::Relation::Authority, &format!("preview-proof/{execution}"))?
                        .ok_or(Error::PlanStale)?;
                    if !e.source
                        || proof.dependencies != e.node.snapshot_hash
                        || proof.execution != *execution
                    {
                        return Err(Error::PlanStale);
                    }
                    // Project the same placement-independent seal at the local
                    // fence. A run still needs the actual imported certificate.
                    proof.generation = f.term();
                    proof.checked_epoch = f.epoch();
                    facts.sources.insert(id.clone(), proof.ports.get("").ok_or(Error::PlanStale)?.clone());
                    facts.certificates.insert(id.clone(), proof);
                    continue;
                }
                if e.source {
                    if e.retained && !e.observers.keys().any(|consumer| spec.nodes.contains(consumer)) {
                        e.delta = None;
                    }
                    tl_history::collect_pending(tx, id, &e, spec, &mut facts)?;
                }
                observe(tx, f, id, e, &mut facts)?;
            }
            for (id, (target, reference)) in &spec.versions {
                let revision = Commit::resolve(tx, reference)?;
                facts.versions.insert(id.clone(), pinned_version(tx, f, target, &revision)?);
            }
            // A seed selects inputs, never permission to replace a newer
            // destination source. Check before Git capture and dispatch.
            if base.destination.as_deref() != Some(base.manifest.id.as_str())
                && let Some(id) = &base.destination
                && !facts.sources.is_empty()
            {
                let current = Commit::load(tx, id)?;
                for (source, root) in &facts.sources {
                    let Some(entry) = current.entry(tx, source)? else { continue };
                    if !entry.source || root.content != entry.node.snapshot_hash {
                        return Err(Error::PlanStale);
                    }
                }
            }
            super::retry::recover(tx, f, spec, &mut facts)?;
            Ok((facts, Map::new()))
        })
    }
}
