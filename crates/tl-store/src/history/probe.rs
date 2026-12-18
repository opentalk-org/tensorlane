use super::{Commit, Entry, commit, proofs, resolve_id};
use crate::{Catalog, PlanningBase, Scoped, Store, db::Transaction, owner::Fence};
use std::sync::Arc;
use tl_catalog::{Changes, Completion, InputSnapshots, Pinned, ProbeResult, ProbeSpec, ResolvedNode};
use tl_core::{Error, Map, Result, Set, invalid};
use tl_graph::NodeId;
use tl_run::{Caller, RunId};
use tl_storage::ObjectStore;

pub(super) fn proof(
    tx: &dyn Transaction,
    f: &Fence,
    id: &NodeId,
    e: &Entry,
    publishing: Option<&Map<NodeId, ResolvedNode>>,
) -> Result<Completion> {
    let execution = e.node.execution.as_ref().ok_or(Error::PlanStale)?;
    let proof = proofs::read(tx, f, id, execution, publishing)?;
    if proof.dependencies != e.node.snapshot_hash
        || proof.ports.len() != e.node.tables.len()
        || proof
            .ports
            .iter()
            .any(|(port, root)| e.node.tables.get(port).and_then(|t| t.root.as_ref()) != Some(root))
    {
        return Err(Error::PlanStale);
    }
    Ok(proof)
}
fn observe(tx: &dyn Transaction, f: &Fence, id: &NodeId, e: Entry, facts: &mut ProbeResult) -> Result<()> {
    if e.node.execution.is_none() {
        return Ok(());
    }
    let proof = proof(tx, f, id, &e, None)?;
    if e.source {
        let root = proof.ports.get("").ok_or(Error::PlanStale)?;
        if !proof.available.contains("") {
            return Err(Error::VersionGone("missing editable input".into()));
        }
        facts.sources.insert(id.clone(), root.clone());
        if let Some(delta) = e.delta
            && delta.selection.generation == f.epoch
        {
            let change = Changes {
                previous: delta.before.content.clone(),
                current: root.content.clone(),
                selection: delta.selection,
            };
            facts.previous_sources.insert(id.clone(), delta.before);
            if delta.append {
                facts.appends.insert(id.clone(), change);
            } else {
                facts.changes.insert(id.clone(), change);
                facts.buckets.insert(id.clone(), delta.groups.into_iter().collect());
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
        base.pricing = prices(manifest);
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
                (Some(run), None) => super::publication::run(tx, run)?.seed,
                (None, Some(name)) => Some(resolve_id(tx, name)?),
                _ => head.expected.clone(),
            };
            let manifest =
                seed.map(|id| commit(tx, &id)?.manifest(tx, Some(selected))).transpose()?.unwrap_or_default();
            if from.is_some() && !matches!(manifest.status.as_str(), "complete" | "edit") {
                return Err(invalid("expected a successful --from snapshot"));
            }
            let pricing = prices(&manifest);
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
                let Some(e) = c.entry(tx, id)? else {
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
                observe(tx, f, id, e, &mut facts)?;
            }
            for (id, (target, reference)) in &spec.versions {
                let c = commit(tx, &resolve_id(tx, reference)?)?;
                if !matches!(c.header.status.as_str(), "complete" | "edit") {
                    return Err(invalid("expected a successful historical snapshot"));
                }
                let e = c.entry(tx, &target.node)?.ok_or_else(|| Error::VersionGone(reference.clone()))?;
                if !c.header.origin_stores.is_empty() || e.node.origin.is_some() {
                    return Err(Error::PermissionDenied("historical version needs origin grants".into()));
                }
                let proof = proof(tx, f, &target.node, &e, None)?;
                let schemas = e.node.tables.into_iter().map(|(p, t)| (p, t.schema)).collect();
                facts.versions.insert(id.clone(), Pinned { commit: c.header.id, proof, schemas });
            }
            super::publication::recover(tx, spec, &mut facts)?;
            Ok((facts, Map::new()))
        })
    }
}
