//! Pin the selected version occurrences before resolving KEEP aliases.
//! A site is local to the immutable Git source. Only its archived producer
//! participates in lineage, even when several sites share a producer.
use crate::{keys, planning};
use tl_catalog::KeepMap;
use tl_core::{Error, Map, Result, Set};
use tl_graph::{Compilation, InputSpec, NodeId, OpKind, TargetPort};
use tl_run::CommitId;

/// Reconstruct a captured graph with its original per-occurrence bindings.
/// Never consult the current branch for the meaning of an archived input.
pub fn restore_versions(
    proposal: Compilation,
    recorded: &Map<u64, (TargetPort, CommitId)>,
) -> Result<Compilation> {
    if proposal.names.historical.is_empty() && recorded.is_empty() {
        return Ok(proposal);
    }
    let mut pins = Map::new();
    for (index, id) in proposal.names.historical.keys().enumerate() {
        if let Some(record) = recorded.get(&(index as u64)) {
            pins.insert(id.clone(), record.clone());
        }
    }
    if pins.len() != recorded.len() {
        return Err(Error::PlanStale);
    }
    bind(proposal, pins)
}

pub(super) fn bind(
    mut compilation: Compilation,
    mut versions: Map<NodeId, (TargetPort, CommitId)>,
) -> Result<Compilation> {
    let Compilation { graph, names } = &mut compilation;
    let sites: Map<_, _> = names.historical.keys().enumerate().map(|(i, id)| (id, i as u64)).collect();
    let mut inactive = Set::new();
    let mut anonymous = Set::new();
    for (id, node) in &mut graph.nodes {
        if let OpKind::Input(InputSpec::Version { source, reference }) = &node.kind {
            // A second suffix can refer to an inner version, which itself
            // still has a temporary identity at this point.
            node.op_hash = source.version_hash(reference);
            if !versions.contains_key(id) {
                inactive.insert(id.clone());
            } else if names.historical.get(id).is_some_and(Set::is_empty) {
                anonymous.insert(id.clone());
            }
        }
    }
    if !anonymous.is_empty() {
        let (_, stable) = keys::canonicalize(graph, &KeepMap::new())?;
        for id in anonymous {
            let (port, _) = versions.get_mut(&id).ok_or(Error::PlanStale)?;
            if let Some(mapped) = stable.get(&port.node) {
                port.node.clone_from(mapped);
            }
        }
    }
    for (id, (archived, commit)) in versions {
        let node = graph.nodes.get_mut(&id).ok_or(Error::PlanStale)?;
        let OpKind::Input(InputSpec::Version { source, reference }) = &node.kind else {
            return Err(Error::PlanStale);
        };
        if commit.is_empty() || source.port != archived.port {
            return Err(Error::PlanStale);
        }
        node.op_hash = archived.version_hash(reference);
        node.kind = OpKind::Input(InputSpec::PinnedVersion {
            source: archived,
            commit,
            reference: reference.clone(),
            sites: sites.get(&id).copied().into_iter().collect(),
        });
    }
    if !inactive.is_empty() {
        let targets =
            graph.nodes.keys().map(|id| TargetPort { node: id.clone(), port: None }).collect::<Vec<_>>();
        for id in planning::rekey_order(graph, &targets)? {
            if graph.nodes[&id].inputs.values().any(|r| inactive.contains(&r.node)) {
                inactive.insert(id);
            }
        }
        for ids in names.ops.values_mut() {
            ids.retain(|id| !inactive.contains(id));
        }
        for (path, table) in &names.tables {
            if inactive.contains(&table.row.node) {
                names.unresolved.insert(path.clone());
            }
            for (field, input) in &table.columns {
                if input.node != table.row.node && inactive.contains(&input.node) {
                    names.unresolved.insert(format!("{path}.{field}"));
                }
            }
        }
    }
    let mut ids = Map::new();
    let graph = keys::rewrite(graph, &KeepMap::new(), &mut ids, None, &inactive)?;
    keys::remap_names(names, &ids)?;
    Ok(Compilation { graph, names: compilation.names })
}
