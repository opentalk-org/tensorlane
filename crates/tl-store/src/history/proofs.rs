use crate::{
    data::table,
    db::{Relation, Transaction, encode},
    owner::Fence,
};
use serde::{Deserialize, Serialize};
use tl_catalog::{
    Completion, HistoricalInput, Observations, ParentCoverage, Projection, ResolvedNode, TableRoot,
};
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid};
use tl_graph::{InputRef, NodeId, OpNode, PortId, can_widen, lineage};

use tl_work::Coverage;

#[derive(Serialize, Deserialize)]
pub(super) struct Certificate {
    pub(super) inputs: Option<Map<String, (InputRef, bool)>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    observations: Option<Observations>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    grouping: Option<(NodeId, Vec<usize>)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parents: Option<ParentCoverage>,
    /// The original execution still seals every sibling. Its projection
    /// has independent coverage and availability under the version node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    producer: Option<Hash>,
    /// Immutable result below the active replacements.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    original: Option<TableRoot>,
    node: NodeId,
    pub(super) proof: Completion,
}
pub(super) fn read(tx: &dyn Transaction, f: &Fence, id: &NodeId, node: &ResolvedNode) -> Result<Certificate> {
    let key = node.execution.as_ref().ok_or(Error::PlanStale)?;
    let saved = by_execution(tx, f, id, key)?;
    let proof = &saved.proof;
    match (&saved.producer, &node.version) {
        (None, None) => {}
        (Some(producer), Some(version)) if *key == projection_id(id, version, producer) => {}
        _ => return Err(Error::PlanStale),
    }
    if proof.dependencies != node.snapshot_hash
        || proof.ports.len() != node.tables.len()
        || proof
            .ports
            .iter()
            .any(|(port, root)| node.tables.get(port).and_then(|t| t.root.as_ref()) != Some(root))
    {
        return Err(Error::PlanStale);
    }
    Ok(saved)
}

pub(super) fn by_execution(tx: &dyn Transaction, f: &Fence, id: &NodeId, key: &str) -> Result<Certificate> {
    let mut saved: Certificate =
        tx.get(Relation::Proof, key)?.ok_or_else(|| Error::VersionGone("missing completion".into()))?;
    let proof = &mut saved.proof;
    if saved.node != *id
        || saved.inputs.is_some() != saved.parents.is_some()
        || proof.execution != *key
        || !proof.sealed()
    {
        return Err(Error::PlanStale);
    }
    // A dense certificate already carries every input to its coverage
    // summary. Verify it directly without an extra lookup per operation.
    let mut expected = coverage(proof.coverage.scopes, &proof.ports)?;
    if saved.producer.is_none() && saved.original.is_some() != proof.overrides {
        return Err(Error::PlanStale);
    }
    if let Some(base) = &saved.original {
        bind_original(&mut expected, &proof.ports, base)?;
    }
    if expected != proof.coverage {
        // Authenticate before following the directory. A damaged dense
        // order digest cannot be interpreted as a metadata pointer.
        let order = &proof.coverage.order;
        if saved.original.is_some() || saved.inputs.is_none() {
            return Err(Error::PlanStale);
        }
        if crate::actor::covered(expected.clone(), order.clone()) == proof.coverage {
            let checkpoint: crate::actor::Checkpoint = crate::pages::load(tx, order)?;
            checkpoint.verify(tx, expected.scopes)?;
        } else {
            if bundle_coverage(expected, order.clone(), proof.coverage.routes.clone())? != proof.coverage {
                return Err(Error::PlanStale);
            }
            let offsets: Map<PortId, Hash> = crate::pages::load(tx, order)?;
            if offsets.keys().ne(proof.ports.keys()) || offsets.values().any(String::is_empty) {
                return Err(Error::PlanStale);
            }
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
    Ok(saved)
}

fn bind_original(coverage: &mut Coverage, ports: &Map<PortId, TableRoot>, base: &TableRoot) -> Result<()> {
    let output = ports.get("").filter(|_| ports.len() == 1).ok_or(Error::PlanStale)?;
    if output.domain != base.domain || output.rows != base.rows || output.blocks != base.blocks {
        return Err(Error::PlanStale);
    }
    coverage.root = digest("override-v1", [encode(&(&coverage.root, base))?]);
    Ok(())
}

pub(crate) fn refresh_base(
    tx: &dyn Transaction,
    f: &Fence,
    node: &OpNode,
    prior: &Completion,
) -> Result<TableRoot> {
    let saved = by_execution(tx, f, &node.id, &prior.execution)?;
    let proof = saved.proof;
    if prior.checked_epoch != f.epoch
        || proof.dependencies != prior.dependencies
        || proof.ports != prior.ports
        || !proof.matches(node)
        || !proof.available.contains("")
        || !prior.available.contains("")
    {
        return Err(Error::PlanStale);
    }
    let base = saved.original.unwrap_or_else(|| proof.ports[""].clone());
    if crate::availability::missing(tx, &base.content)? {
        return Err(Error::VersionGone(base.content));
    }
    Ok(base)
}

impl Certificate {
    pub(super) fn is_computed(&self) -> bool {
        self.inputs.is_some()
    }

    pub(super) fn dependencies(&self) -> impl Iterator<Item = &NodeId> {
        self.inputs.iter().flat_map(|map| map.values()).map(|(input, _)| &input.node)
    }

    pub(super) fn observed(&self) -> Option<(&NodeId, super::pending::Observer)> {
        let inputs = self.inputs.as_ref()?;
        let source = match &self.grouping {
            Some((source, _)) => source,
            None if matches!(self.parents, Some(ParentCoverage::Rows { .. })) => &inputs.get("row")?.0.node,
            None if matches!(self.parents, Some(ParentCoverage::Projection)) => &inputs.get("$in0")?.0.node,
            _ => return None,
        };
        let columns = inputs
            .values()
            .filter(|(r, _)| &r.node == source)
            .filter_map(|(r, _)| r.column)
            .collect::<Set<_>>();
        if columns.is_empty() {
            return None;
        }
        let mut observer = super::pending::Observer::new(columns.into_iter().collect());
        if let Some((_, grouping)) = &self.grouping {
            observer.grouping = grouping.clone();
        }
        Some((source, observer))
    }

    pub(super) fn executed_by(&self, op: &str) -> Result<()> {
        if self.is_computed()
            && self.proof.execution
                != execution(&self.node, &self.proof.dependencies, &self.proof.coverage, Some(op))?
        {
            return Err(Error::PlanStale);
        }
        Ok(())
    }

    /// Check the exact projected versions, both at publication and when an
    /// older result is inherited by a commit containing newer inputs.
    pub(super) fn verify<'a>(&self, lookup: impl Fn(&NodeId) -> Option<&'a ResolvedNode>) -> Result<()> {
        let Some(inputs) = &self.inputs else { return Ok(()) };
        let parents = self.parents.as_ref().ok_or(Error::PlanStale)?;
        let slots = inputs.iter().map(|(slot, (input, whole))| (slot.as_str(), input, *whole));
        let current = Projection::fingerprint(
            &self.node,
            slots,
            |slot, parent, port| Projection::sealed(lookup(parent)?, slot, port),
            self.observations.as_ref(),
        )?;
        let slots = inputs.iter().map(|(slot, (input, _))| (slot.as_str(), input));
        if current != self.proof.dependencies
            || !parents.matches(&self.proof, slots, |id, port| lookup(id)?.tables.get(port)?.root.as_ref())
        {
            return Err(Error::PlanStale);
        }
        Ok(())
    }
}

fn projection_id(id: &NodeId, version: &HistoricalInput, producer: &str) -> Hash {
    digest("historical-projection", [id.0.as_str(), &version.commit, producer])
}

/// Recheck the selected port before publishing its projection. The producer
/// may have been evicted since the probe. Never follow a moving ref here.
pub(super) fn project(
    tx: &dyn Transaction,
    f: &Fence,
    id: &NodeId,
    node: &ResolvedNode,
    version: &HistoricalInput,
) -> Result<Hash> {
    let op = version.source.version_hash(&version.reference);
    if version.reference.is_empty()
        || version.source.port.as_deref() == Some("")
        || node.origin.is_some()
        || node.canonical_op_hash != op
        || *id != lineage(&op, &Map::new())
        || node.tables.len() != 1
    {
        return Err(Error::PlanStale);
    }
    let output = node.tables.get("").ok_or(Error::PlanStale)?;
    let prior = super::probe::pinned(tx, f, &version.source, &version.commit)?;
    let port = version.source.port.as_deref().unwrap_or_default();
    let proof = prior.proof;
    if !proof.available.contains(port) {
        return Err(Error::VersionGone(version.commit.clone()));
    }
    let root = &proof.ports[port];
    let schema = &prior.schemas[port];
    if proof.checked_epoch != f.epoch
        || node.execution.as_ref() != Some(&proof.execution)
        || node.overrides != proof.overrides
        || output.root.as_ref() != Some(root)
        || node.snapshot_hash != root.content
        || !root.valid(schema.len())
        || !can_widen(schema, &output.schema)
    {
        return Err(Error::PlanStale);
    }
    let execution = projection_id(id, version, &proof.execution);
    // The projected value can be re-established from a live producer without
    // writing the data again. A repeated hit also reuses its certificate.
    let withdrawn = crate::availability::port_id(&execution, "");
    crate::availability::reinstate(tx, &withdrawn)?;
    if tx.lookup(Relation::Proof, &execution)?.is_none() {
        let ports = Map::from([(String::new(), root.clone())]);
        let projected = Completion {
            execution: execution.clone(),
            dependencies: root.content.clone(),
            coverage: coverage(root.rows, &ports)?,
            generation: f.term,
            checked_epoch: f.epoch,
            available: Set::from([String::new()]),
            ports,
            overrides: proof.overrides,
        };
        let certificate = Certificate {
            inputs: None,
            observations: None,
            grouping: None,
            parents: None,
            producer: Some(proof.execution),
            original: None,
            node: id.clone(),
            proof: projected,
        };
        tx.put(Relation::Proof, &execution, &certificate)?;
    }
    Ok(execution)
}

// The canonical page hash identifies the value independently of physical
// paging. Dense coverage is inline in the certificate, including empty ports.
pub(crate) fn coverage(scopes: u64, ports: &Map<PortId, TableRoot>) -> Result<Coverage> {
    Ok(Coverage {
        root: digest("catalog-page-v1", [encode(&(scopes, ports))?]),
        order: digest("output-order", ports.values().map(|p| &p.domain)),
        scopes,
        completed: scopes,
        routes: None,
    })
}
pub(crate) fn bundle_coverage(mut cover: Coverage, order: Hash, routes: Option<Hash>) -> Result<Coverage> {
    cover.root = digest("parent-ranges-v1", [encode(&(&cover.root, &order, &routes))?]);
    cover.order = order;
    cover.routes = routes;
    Ok(cover)
}
// KEEP can map two executables to one lineage. A freshly computed
// result proves which one ran, even if its output equals the previous one.
fn execution(id: &NodeId, deps: &str, coverage: &Coverage, op: Option<&str>) -> Result<Hash> {
    let identity = encode(&(id, deps, coverage))?;
    Ok(match op {
        Some(op) => digest("computed-execution", [identity.as_slice(), op.as_bytes()]),
        None => digest("stored-execution", [identity]),
    })
}

pub(super) fn seal(
    tx: &dyn Transaction,
    f: &Fence,
    id: &NodeId,
    deps: &str,
    ports: Map<PortId, TableRoot>,
    mut coverage: Coverage,
    computation: Option<(&OpNode, Option<TableRoot>)>,
) -> Result<Completion> {
    let (operation, original) = computation.unzip();
    let original = original.flatten();
    if let Some(base) = &original {
        bind_original(&mut coverage, &ports, base)?;
    }
    if ports.is_empty() || deps.is_empty() {
        return Err(invalid("incomplete certificate"));
    }
    for (port, root) in &ports {
        let stored = table(tx, &root.content)?;
        if let Some(node) = operation {
            let expected = node.outputs.get(port).ok_or(Error::PlanStale)?;
            if stored.schema.iter().map(|f| (&f.ty, f.key)).ne(expected.iter().map(|f| (&f.ty, f.key))) {
                return Err(invalid("certificate schema mismatch"));
            }
        }
        if crate::availability::missing(tx, &root.content)? || stored.root != *root {
            return Err(Error::PlanStale);
        }
    }

    let operation = operation
        .filter(|node| !matches!(node.kind, tl_graph::OpKind::Input(tl_graph::InputSpec::Inline(_))));
    let execution = execution(id, deps, &coverage, operation.map(|op| op.op_hash.as_str()))?;
    if let Some(actor) = operation.and_then(|op| op.actors.first()) {
        crate::actor::Checkpoint::attach(tx, actor, &coverage, &execution)?;
    }
    let transient = operation.is_some_and(|op| op.persist == tl_graph::PersistMode::Ephemeral);
    for port in ports.keys().filter(|_| !transient) {
        crate::availability::reinstate(tx, &crate::availability::port_id(&execution, port))?;
    }
    let proof = Completion {
        execution,
        dependencies: deps.into(),
        coverage,
        generation: f.term,
        checked_epoch: f.epoch,
        available: ports.keys().filter(|_| !transient).cloned().collect(),
        ports,
        overrides: original.is_some(),
    };
    if transient && tx.lookup(Relation::Proof, &proof.execution)?.is_some() {
        return Ok(proof);
    }
    let inputs = operation.map(|op| {
        Projection::slots(op).map(|(slot, input, whole)| (slot.to_owned(), (input.clone(), whole))).collect()
    });
    let parents = operation.map(ParentCoverage::of);
    let observations = operation.and_then(Observations::closed);
    let grouping = operation.filter(|op| !op.has_side_inputs()).and_then(|op| {
        let (source, keys) = Projection::grouping(op)?;
        op.inputs.values().all(|i| &i.node == source && i.port.is_none()).then(|| (source.clone(), keys))
    });
    tx.put(
        Relation::Proof,
        &proof.execution,
        &Certificate {
            inputs,
            observations,
            grouping,
            parents,
            producer: None,
            original,
            node: id.clone(),
            proof: proof.clone(),
        },
    )?;
    Ok(proof)
}
pub(super) fn source(tx: &dyn Transaction, f: &Fence, id: &NodeId, root: &TableRoot) -> Result<Completion> {
    let ports = Map::from([(String::new(), root.clone())]);
    let coverage = coverage(root.rows, &ports)?;
    seal(tx, f, id, &root.content, ports, coverage, None)
}
pub(crate) fn cached_root(tx: &dyn Transaction, execution: &str, port: &str) -> Result<String> {
    let cert: Certificate = tx.get(Relation::Proof, execution)?.ok_or(Error::PlanStale)?;
    if cert.inputs.is_none() && cert.producer.is_none() {
        return Err(invalid("editable sources cannot be evicted"));
    }
    if !cert.proof.ports.contains_key(port) {
        return Err(Error::PlanStale);
    }
    Ok(crate::availability::port_id(execution, port))
}
