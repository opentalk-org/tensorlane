use super::{Commit, Entry, commit, proofs, resolve_id};
use crate::{Catalog, PlanningBase, Scoped, Store, db::Transaction, owner::Fence};
use std::sync::Arc;
use tl_catalog::{Changes, InputSnapshots, Pinned, ProbeResult, ProbeSpec};
use tl_core::{Error, Map, Result, Set, invalid};
use tl_graph::{NodeId, TargetPort};
use tl_run::{Caller, RunId};
use tl_storage::ObjectStore;

/// Read the producer bundle at one immutable commit. Publication and the
/// planning probe must check the same authority and completion evidence.
pub(super) fn pinned(tx: &dyn Transaction, f: &Fence, target: &TargetPort, revision: &str) -> Result<Pinned> {
    let c = commit(tx, revision)?;
    if c.header.id != revision || !matches!(c.header.status.as_str(), "complete" | "edit") {
        return Err(invalid("expected a successful historical snapshot"));
    }
    if !c.header.origin_stores.is_empty() {
        return Err(Error::PermissionDenied("historical version needs origin grants".into()));
    }
    let (node, certificate) = super::reads::verified(tx, f, &c, std::iter::once(&target.node))?
        .remove(&target.node)
        .ok_or_else(|| Error::VersionGone(revision.into()))?;
    let proof = certificate.proof;
    let schemas = node.tables.into_iter().map(|(p, t)| (p, t.schema)).collect();
    Ok(Pinned { commit: c.header.id, proof, schemas })
}
fn observe(tx: &dyn Transaction, f: &Fence, id: &NodeId, e: Entry, facts: &mut ProbeResult) -> Result<()> {
    if e.node.execution.is_none() {
        return Ok(());
    }
    // The planner needs previous proofs even when inputs have changed.
    let proof = proofs::read(tx, f, id, &e.node)?.proof;
    if e.source {
        let root = proof.ports.get("").ok_or(Error::PlanStale)?;
        if !proof.available.contains("") {
            return Err(Error::VersionGone("missing editable input".into()));
        }
        facts.sources.insert(id.clone(), root.clone());
        if let Some(delta) = e.delta
            && delta.selection.generation == f.epoch
            // A mixed upsert's prefix alone would omit the appended blocks.
            && (delta.append || delta.before.domain == root.domain)
        {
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
                    facts.projected_buckets.insert(id.clone(), delta.projected_groups.into_iter().collect());
                }
            }
        }
    }
    facts.certificates.insert(id.clone(), proof);
    Ok(())
}
fn prices(manifest: &crate::CommitManifest) -> tl_catalog::Pricing {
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
        let selected = self.read(|tx, f| {
            if base.owner_term != f.term
                || base.eviction_epoch != f.epoch
                || base.authorization != f.authorization()
            {
                return Err(Error::PlanStale);
            }
            commit(tx, &base.manifest.id)?.manifest(tx, Some(ids))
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
        self.read(|tx, f| {
            let head = f.head(tx, branch)?;
            let seed = match (retry, from) {
                (Some(_), Some(_)) => return Err(invalid("retry cannot change seed")),
                (Some(run), None) => {
                    let prior = super::publication::retry(tx, run, f.term)?;
                    if prior.head.branch != branch || prior.head.authorization != head.authorization {
                        return Err(Error::PermissionDenied("retry outside branch scope".into()));
                    }
                    prior.seed
                }
                (None, Some(name)) => Some(resolve_id(tx, name)?),
                _ => head.expected.clone(),
            };
            let manifest =
                seed.map(|id| commit(tx, &id)?.manifest(tx, Some(selected))).transpose()?.unwrap_or_default();
            if from.is_some() && !matches!(manifest.status.as_str(), "complete" | "edit") {
                return Err(invalid("expected a successful --from snapshot"));
            }
            let mut pricing = prices(&manifest);
            pricing.policies = Arc::clone(&self.policies);
            Ok(PlanningBase {
                manifest: Arc::new(manifest),
                authorization: head.authorization,
                destination: head.expected,
                generation: head.generation,
                owner_term: f.term,
                eviction_epoch: f.epoch,
                imports: Map::new(),
                pricing,
            })
        })
    }
    async fn probe(&self, base: &PlanningBase, spec: &ProbeSpec) -> Result<(ProbeResult, InputSnapshots)> {
        self.read(|tx, f| {
            if (base.owner_term, base.eviction_epoch) != (f.term, f.epoch)
                || base.authorization != f.authorization()
                || spec.binding.is_empty()
            {
                return Err(Error::PlanStale);
            }
            let mut facts =
                ProbeResult { binding: spec.binding.clone(), epoch: f.epoch, ..Default::default() };
            let c =
                if base.manifest.id.is_empty() { Commit::default() } else { commit(tx, &base.manifest.id)? };
            for id in &spec.nodes {
                let Some(mut e) = c.entry(tx, id)? else {
                    if spec.roots.contains_key(id) {
                        return Err(Error::PlanStale);
                    }
                    if let Some(schema) = spec.editable.get(id) {
                        facts.sources.insert(id.clone(), crate::data::Table::empty(id, schema)?);
                    }
                    continue;
                };
                if spec.roots.get(id).is_some_and(|root| *root != e.node.snapshot_hash) {
                    return Err(Error::PlanStale);
                }
                if e.source {
                    if e.retained && !e.observers.keys().any(|consumer| spec.nodes.contains(consumer)) {
                        e.delta = None;
                    }
                    super::pending::collect(tx, id, &e, spec, &mut facts)?;
                }
                observe(tx, f, id, e, &mut facts)?;
            }
            for (id, (target, reference)) in &spec.versions {
                let revision = resolve_id(tx, reference)?;
                facts.versions.insert(id.clone(), pinned(tx, f, target, &revision)?);
            }
            if spec.retry.is_some()
                && base.destination.as_deref() != Some(base.manifest.id.as_str())
                && let Some(id) = &base.destination
                && !facts.sources.is_empty()
            {
                let current = commit(tx, id)?;
                for (source, root) in &facts.sources {
                    let Some(entry) = current.entry(tx, source)? else { continue };
                    if !entry.source || root.content != entry.node.snapshot_hash {
                        return Err(Error::PlanStale);
                    }
                }
            }
            super::publication::recover(tx, f, spec, &mut facts)?;
            Ok((facts, Map::new()))
        })
    }
}
