use crate::entry::pinned_version;
use refresh::bind_original;
use serde::{Deserialize, Serialize};
use tl_catalog::{
    Completion, HistoricalInput, Observations, ParentCoverage, Projection, ResolvedNode, TableRoot,
};
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid};
use tl_db::{Relation, Transaction, encode};
use tl_graph::{InputRef, NodeId, OpNode, PortId, can_widen, lineage};
use tl_owner::Fence;
use tl_table::{Table, delivered_coverage, table_coverage};
use tl_work::Coverage;

#[derive(Serialize, Deserialize)]
pub struct Certificate {
    pub(crate) inputs: Option<Map<String, (InputRef, bool)>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    observations: Option<Observations>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    ordered_domains: bool,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    groupings: Map<NodeId, Vec<usize>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parents: Option<ParentCoverage>,
    /// The original execution still seals every sibling. Its projection
    /// has independent coverage and availability under the version node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) producer: Option<Hash>,
    /// Immutable result below the active replacements.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    original: Option<Original<Hash>>,
    /// The execution that a whole REFRESH replaced, or the one before several
    /// of them. Row tables keep an `original` instead, which can be undone in
    /// part. This one belongs to the inputs of its own time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replaced: Option<Hash>,
    /// The tables that a grouped or windowed call read, by input slot. A later
    /// run compares them with its own, and nothing keeps them stored for it.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    sources: Map<String, Hash>,
    #[serde(skip)]
    pub(super) transient: bool,
    pub(crate) node: NodeId,
    pub proof: Completion,
}

pub(crate) mod validate;
pub(crate) use validate::actor_checkpoint;

pub(crate) mod refresh;
pub(crate) use refresh::Original;

impl Certificate {
    /// Every execution and stored table that this certificate relies on as
    /// its result or its base. Collection keeps an output another one names.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        let base = self.original.as_ref().map(Original::name);
        self.proof.ports.values().map(|root| root.content.as_str()).chain(base)
    }

    pub fn load(tx: &dyn Transaction, f: &Fence, id: &NodeId, node: &ResolvedNode) -> Result<Certificate> {
        let key = node.execution.as_ref().ok_or(Error::PlanStale)?;
        let saved = Certificate::by_execution(tx, f, id, key)?;
        let proof = &saved.proof;
        match (&saved.producer, &node.version) {
            (None, None) => {}
            (Some(producer), Some(version)) if *key == projection_id(id, version, producer) => {}
            _ => return Err(Error::PlanStale),
        }
        if proof.dependencies != node.snapshot_hash
            || proof.ports.len() != node.tables.len()
            || proof.ports.iter().any(|(port, root)| {
                node.tables
                    .get(port)
                    .is_none_or(|t| t.root.as_ref() != Some(root) || t.ready != proof.coverage.ready)
            })
        {
            return Err(Error::PlanStale);
        }
        Ok(saved)
    }

    pub fn replaced(&self) -> Option<&Hash> {
        self.replaced.as_ref()
    }

    pub fn sources(&self) -> &Map<String, Hash> {
        &self.sources
    }

    pub fn is_computed(&self) -> bool {
        self.inputs.is_some()
    }

    pub(super) fn dependencies(&self) -> impl Iterator<Item = &NodeId> {
        self.inputs.iter().flat_map(|map| map.values()).map(|(input, _)| &input.node)
    }

    pub fn observed(&self) -> impl Iterator<Item = (&NodeId, crate::pending::ChangeObserver)> {
        let row = match &self.parents {
            Some(ParentCoverage::Rows { .. }) => Some("row"),
            Some(ParentCoverage::Projection) => Some("$in0"),
            _ => None,
        }
        .and_then(|slot| self.inputs.as_ref()?.get(slot))
        .map(|(r, _)| &r.node);
        self.groupings.keys().chain(row).filter_map(move |source| {
            let columns = self
                .inputs
                .as_ref()?
                .values()
                .filter(|(r, _)| &r.node == source)
                .filter_map(|(r, _)| r.column)
                .collect::<Set<_>>();
            if columns.is_empty() {
                return None;
            }
            let mut observer = crate::pending::ChangeObserver::new(columns.into_iter().collect());
            if let Some(keys) = self.groupings.get(source) {
                observer.grouping = keys.clone();
            }
            Some((source, observer))
        })
    }

    pub fn executed_by(&self, op: &str) -> Result<()> {
        let proof = &self.proof;
        if self.is_computed()
            && proof.execution
                != replacing(
                    execution(&self.node, &proof.dependencies, &proof.coverage, Some(op))?,
                    self.replaced.as_ref(),
                )
        {
            return Err(Error::PlanStale);
        }
        Ok(())
    }

    /// Check the exact projected versions, both at publication and when an
    /// older result is inherited by a commit containing newer inputs.
    pub fn verify<'a>(&self, lookup: impl Fn(&NodeId) -> Option<&'a ResolvedNode>) -> Result<()> {
        let Some(inputs) = &self.inputs else { return Ok(()) };
        let parents = self.parents.as_ref().ok_or(Error::PlanStale)?;
        let slots = inputs.iter().map(|(slot, (input, whole))| (slot.as_str(), input, *whole));
        let current = Projection::fingerprint(
            &self.node,
            self.ordered_domains,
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
    let prior = pinned_version(tx, f, &version.source, &version.commit)?;
    let port = version.source.port.as_deref().unwrap_or_default();
    let proof = prior.proof;
    if !proof.available.contains(port) {
        return Err(Error::VersionGone(version.commit.clone()));
    }
    let root = &proof.ports[port];
    let schema = &prior.schemas[port];
    if proof.checked_epoch != f.epoch()
        || node.execution.as_ref() != Some(&proof.execution)
        || node.overrides != proof.overrides
        || output.root.as_ref() != Some(root)
        || output.ready != proof.coverage.ready
        || node.snapshot_hash != root.content
        || !root.valid(schema.len())
        || !can_widen(schema, &output.schema)
    {
        return Err(Error::PlanStale);
    }
    let execution = projection_id(id, version, &proof.execution);
    // The projected value can be re-established from a live producer without
    // writing the data again. A repeated hit also reuses its certificate.
    let withdrawn = tl_owner::port_id(&execution, "");
    tl_owner::reinstate_port(tx, &withdrawn)?;
    if tx.lookup(Relation::Proof, &execution)?.is_none() {
        let ports = Map::from([(String::new(), root.clone())]);
        let projected = Completion {
            execution: execution.clone(),
            dependencies: root.content.clone(),
            coverage: delivered_coverage(table_coverage(root.rows, &ports)?, proof.coverage.ready),
            generation: f.term(),
            checked_epoch: f.epoch(),
            available: Set::from([String::new()]),
            ports,
            overrides: proof.overrides,
        };
        let certificate = Certificate {
            inputs: None,
            observations: None,
            ordered_domains: false,
            groupings: Map::new(),
            parents: None,
            producer: Some(proof.execution),
            original: None,
            replaced: None,
            sources: Map::new(),
            transient: false,
            node: id.clone(),
            proof: projected,
        };
        tx.put(Relation::Proof, &execution, &certificate)?;
    }
    Ok(execution)
}

// KEEP can map two executables to one lineage. A freshly computed
// result proves which one ran, even if its output equals the previous one.
pub(super) fn execution(id: &NodeId, deps: &str, coverage: &Coverage, op: Option<&str>) -> Result<Hash> {
    let identity = encode(&(id, deps, coverage))?;
    Ok(match op {
        Some(op) => digest("computed-execution", [identity.as_slice(), op.as_bytes()]),
        None => digest("stored-execution", [identity]),
    })
}

/// An equal result that replaced nothing is a different execution, since an
/// UNREFRESH has nothing to restore there.
fn replacing(execution: Hash, replaced: Option<&Hash>) -> Hash {
    match replaced {
        Some(before) => digest("replacing-execution", [execution.as_str(), before]),
        None => execution,
    }
}

/// What a computation adds to the certificate of its rows.
pub struct Computed<'a> {
    pub node: &'a OpNode,
    pub original: Option<Original<Hash>>,
    pub replaced: Option<Hash>,
    pub sources: Map<String, Hash>,
    pub transient: bool,
}

impl<'a> Computed<'a> {
    /// A result that changes no earlier one.
    pub fn plain(node: &'a OpNode, transient: bool) -> Self {
        Self { node, original: None, replaced: None, sources: Map::new(), transient }
    }
}

pub fn seal_proof(
    tx: &dyn Transaction,
    f: &Fence,
    id: &NodeId,
    deps: &str,
    ports: Map<PortId, TableRoot>,
    coverage: Coverage,
    computation: Option<Computed<'_>>,
) -> Result<Completion> {
    let (operation, original, replaced, sources, transient) = match computation {
        Some(c) => (Some(c.node), c.original, c.replaced, c.sources, c.transient),
        None => (None, None, None, Map::new(), false),
    };
    let coverage = bind_original(coverage, &ports, original.as_ref())?;
    if ports.is_empty() || deps.is_empty() {
        return Err(invalid("incomplete certificate"));
    }
    for (port, root) in &ports {
        let stored = Table::open(tx, &root.content)?;
        if let Some(node) = operation {
            let expected = node.outputs.get(port).ok_or(Error::PlanStale)?;
            if stored.schema.iter().map(|f| (&f.ty, f.key)).ne(expected.iter().map(|f| (&f.ty, f.key))) {
                return Err(invalid("certificate schema mismatch"));
            }
        }
        if tl_owner::is_lost(tx, &root.content)? || stored.root != *root {
            return Err(Error::PlanStale);
        }
    }

    // A file version, like a literal, is a source fact. It is not the
    // projection fingerprint of a computation with zero graph inputs.
    let operation = operation.filter(|node| !matches!(node.kind, tl_graph::OpKind::Input(_)));
    let execution = execution(id, deps, &coverage, operation.map(|op| op.op_hash.as_str()))?;
    let execution = replacing(execution, replaced.as_ref());
    if let Some(op) = operation {
        crate::checkpoint::feedback::attach(tx, op, &coverage, &execution)?;
    }
    for port in ports.keys().filter(|_| !transient) {
        tl_owner::reinstate_port(tx, &tl_owner::port_id(&execution, port))?;
    }
    let proof = Completion {
        execution,
        dependencies: deps.into(),
        coverage,
        generation: f.term(),
        checked_epoch: f.epoch(),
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
    let groupings = operation
        .and_then(Projection::groupings)
        .into_iter()
        .flatten()
        .map(|(source, keys)| (source.clone(), keys))
        .collect();
    tx.put(
        Relation::Proof,
        &proof.execution,
        &Certificate {
            inputs,
            observations,
            ordered_domains: operation.is_some_and(Projection::ordered_domains),
            groupings,
            parents,
            producer: None,
            original,
            replaced,
            sources,
            transient,
            node: id.clone(),
            proof: proof.clone(),
        },
    )?;
    Ok(proof)
}
pub fn seal_source(tx: &dyn Transaction, f: &Fence, id: &NodeId, root: &TableRoot) -> Result<Completion> {
    let ports = Map::from([(String::new(), root.clone())]);
    let coverage = table_coverage(root.rows, &ports)?;
    seal_proof(tx, f, id, &root.content, ports, coverage, None)
}
