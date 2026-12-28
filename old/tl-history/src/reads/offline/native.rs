//! A hosted download preserves native tables, including all identity pages.
//! Only archived, fully exposed table names enter the offline SQL namespace.
use crate::{
    commits::source_node,
    reads::offline::{
        Authority, Entry, Hash, Map, Materialized, Origin, Transaction, current, dependencies, entry_key,
        names,
    },
    seed,
    transfer::Schemas,
};
use tl_catalog::TableRoot;
use tl_core::{Error, Result, invalid};
use tl_graph::{InputSpec, NodeId, OpKind, TargetPort};
use tl_owner::Fence;
use tl_run::SourcePack;

pub(crate) fn check(tx: &dyn Transaction, name: &str, origin: &Origin) -> Result<()> {
    if current(tx, name)? != *origin {
        return Err(Error::PlanStale);
    }
    Ok(())
}

pub(crate) fn publish(
    tx: &dyn Transaction,
    f: &Fence,
    name: &str,
    pack: &SourcePack,
    roots: Map<NodeId, Map<String, TableRoot>>,
    bindings: Map<String, TargetPort>,
    schemas: &Schemas,
) -> Result<Hash> {
    let origin = &pack.origin;
    if bindings.is_empty() || bindings.len() > 256 || origin.store == *f.id() {
        return Err(invalid("expected a bounded set of hosted tables"));
    }
    let (mut tables, mut named) = (Map::new(), Map::new());
    for (path, target) in bindings {
        let port = target.port.as_deref().unwrap_or_default();
        let root = roots.get(&target.node).and_then(|ports| ports.get(port)).ok_or(Error::PlanStale)?;
        let schema = schemas[&target.node.0].outputs.get(port).ok_or(Error::PlanStale)?;
        named.insert(path.clone(), schema.clone());
        tables.insert(path, root.content.clone());
    }
    let names = names::differing(tx, &tables, named)?;
    let record = Materialized { origin: origin.clone(), native: true, slice: None, tables, names };
    let id = record.publish(tx, name)?;
    if tx.lookup(Authority, &format!("offline/seed/{id}"))?.is_some() {
        return Ok(id);
    }
    let generated: Map<NodeId, (Hash, Hash)> =
        tx.get(Authority, &format!("generated/{}", seed::key(origin)?))?.unwrap_or_default();
    let mut has_generated = false;
    let mut nodes = Map::new();
    for (lineage, ports) in roots {
        let op = &schemas[&lineage.0];
        let Some(root) = ports.get("") else { continue };
        if !record.tables.values().any(|r| r == &root.content) {
            continue;
        }
        let schema = op.outputs[""].clone();
        let mut entry = Entry::default();
        if matches!(op.kind, OpKind::Input(InputSpec::Editable)) {
            entry.node = source_node(tx, f, &lineage, root, schema)?;
            entry.source = true;
        } else if let Some((expected, hash)) = generated.get(&lineage)
            && expected == &root.content
            && *hash == op.op_hash
            && op.inputs.is_empty()
            && op.actors.is_empty()
            && op.secret_names().is_empty()
            && matches!(
                op.kind,
                OpKind::Compute { shape: tl_graph::ComputeShape::Source | tl_graph::ComputeShape::Once, .. }
            )
        {
            entry.node = dependencies::generated(tx, f, origin, &lineage, hash, root.clone(), schema)?;
            entry.op = Some(hash.clone());
            has_generated = true;
        } else {
            continue;
        }
        nodes.insert(entry_key(&lineage), entry.save(tx)?);
    }
    if !nodes.is_empty() {
        record.seed(tx, &id, nodes, has_generated)?;
    }
    Ok(id)
}
