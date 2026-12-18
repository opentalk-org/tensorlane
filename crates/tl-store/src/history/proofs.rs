use crate::{
    Store,
    data::table,
    db::{Relation, Transaction, encode},
    owner::Fence,
    pages,
};
use serde::{Deserialize, Serialize};
use tl_catalog::{Completion, Projection, ResolvedNode, TableRoot};
use tl_core::{Error, Map, Result, Set, digest, invalid};
use tl_graph::{InputRef, NodeId, OpNode, PortId};
use tl_storage::ObjectStore;
use tl_work::Coverage;

#[derive(Serialize, Deserialize)]
struct Certificate {
    inputs: Option<Map<String, (InputRef, bool)>>,
    node: NodeId,
    proof: Completion,
}
pub(super) fn read(
    tx: &dyn Transaction,
    f: &Fence,
    id: &NodeId,
    key: &str,
    publishing: Option<&Map<NodeId, ResolvedNode>>,
) -> Result<Completion> {
    let saved: Certificate =
        tx.get(Relation::Proof, key)?.ok_or_else(|| Error::VersionGone("missing completion".into()))?;
    let mut proof = saved.proof;
    if saved.node != *id || proof.execution != key || !proof.sealed() {
        return Err(Error::PlanStale);
    }
    if let (Some(nodes), Some(inputs)) = (publishing, &saved.inputs) {
        let slots = inputs.iter().map(|(slot, (input, whole))| (slot.as_str(), input, *whole));
        let current = Projection::fingerprint(
            id,
            slots,
            |_, parent, port| {
                let node = nodes.get(parent)?;
                let root = node.tables.get(port)?.root.as_ref()?;
                Some(Projection { snapshot: &node.snapshot_hash, root: Some(root) })
            },
            None,
        )?;
        if current != proof.dependencies {
            return Err(Error::PlanStale);
        }
    }
    for (port, root) in &proof.ports {
        if crate::availability::missing(tx, &root.content)?
            || tx.lookup(Relation::Evicted, &crate::availability::port_id(key, port))?.is_some()
        {
            proof.available.remove(port);
        }
    }
    proof.checked_epoch = f.epoch;
    Ok(proof)
}
fn seal(
    tx: &dyn Transaction,
    f: &Fence,
    id: &NodeId,
    deps: &str,
    ports: Map<PortId, TableRoot>,
    scopes: u64,
    inputs: Option<Map<String, (InputRef, bool)>>,
) -> Result<Completion> {
    if ports.is_empty() || deps.is_empty() {
        return Err(invalid("incomplete certificate"));
    }
    for root in ports.values() {
        if crate::availability::missing(tx, &root.content)? || table(tx, &root.content)?.root != *root {
            return Err(Error::PlanStale);
        }
    }
    let order = digest("output-order", ports.values().map(|p| &p.domain));
    let coverage = Coverage {
        root: pages::save(tx, &(scopes, &ports))?,
        order,
        scopes,
        completed: scopes,
        routes: None,
    };
    let execution = digest("stored-execution", [encode(&(id, deps, &coverage))?]);
    for port in ports.keys() {
        tx.remove(Relation::Evicted, &crate::availability::port_id(&execution, port))?;
    }
    let proof = Completion {
        execution,
        dependencies: deps.into(),
        coverage,
        generation: f.term,
        checked_epoch: f.epoch,
        available: ports.keys().cloned().collect(),
        ports,
        overrides: false,
    };
    tx.put(
        Relation::Proof,
        &proof.execution,
        &Certificate { inputs, node: id.clone(), proof: proof.clone() },
    )?;
    Ok(proof)
}
pub(super) fn source(tx: &dyn Transaction, f: &Fence, id: &NodeId, root: &TableRoot) -> Result<Completion> {
    seal(tx, f, id, &root.content, Map::from([(String::new(), root.clone())]), root.rows, None)
}
impl<S: ObjectStore> Store<S> {
    /// Seal a dense, complete materialization. A sparse prefix or a routed
    /// alternative needs independent coverage evidence.
    pub fn seal(
        &self,
        node: &OpNode,
        dependencies: &str,
        ports: Map<PortId, TableRoot>,
        scopes: u64,
    ) -> Result<Completion> {
        self.write(|tx, f| {
            for (port, root) in &ports {
                let stored = table(tx, &root.content)?;
                let expected = node.outputs.get(port).ok_or(Error::PlanStale)?;
                if stored.schema.iter().map(|f| (&f.ty, f.key)).ne(expected.iter().map(|f| (&f.ty, f.key))) {
                    return Err(invalid("certificate schema mismatch"));
                }
            }
            let inputs = Projection::slots(node)
                .map(|(slot, input, whole)| (slot.to_owned(), (input.clone(), whole)))
                .collect();
            let proof = seal(tx, f, &node.id, dependencies, ports, scopes, Some(inputs))?;
            if !proof.matches(node) {
                return Err(invalid("output coverage does not match operation"));
            }
            // Register index demand with the first real result. A read-only
            // preview must never alter how future edits are indexed.
            if let Some((source, columns)) = Projection::grouping(node) {
                let mut groups: Set<Vec<usize>> = tx.get(Relation::Group, &source.0)?.unwrap_or_default();
                if groups.insert(columns) {
                    tx.put(Relation::Group, &source.0, &groups)?;
                }
            }
            Ok(proof)
        })
    }
}

pub(crate) fn cached_root(tx: &dyn Transaction, execution: &str, port: &str) -> Result<String> {
    let cert: Certificate = tx.get(Relation::Proof, execution)?.ok_or(Error::PlanStale)?;
    if cert.inputs.is_none() {
        return Err(invalid("editable sources cannot be evicted"));
    }
    if !cert.proof.ports.contains_key(port) {
        return Err(Error::PlanStale);
    }
    Ok(crate::availability::port_id(execution, port))
}
