use super::{
    ChunkVersion, DerivedKeys, Error, Hash, InputSpec, Map, NodeId, OpKind, OpNode, Result, can_widen,
    digest, invalid, unavailable,
};
use tl_work::{ProbeResult, ResolvedGraph, ResolvedNode};

pub(crate) fn snapshot_hash(id: &NodeId, chunks: &[ChunkVersion]) -> Hash {
    let mut parts = vec![id.0.clone()];
    for c in chunks {
        parts.extend([
            c.hash.clone(),
            c.writer.as_ref().map(|w| format!("writer:{w}")).unwrap_or_default(),
            digest("selection", [&c.selection]),
            c.mask.as_ref().map(|m| m.0.clone()).unwrap_or_default(),
            c.overlay.as_ref().map(|o| o.mask.0.clone()).unwrap_or_default(),
            c.overlay.as_ref().map(|o| o.delta.0.clone()).unwrap_or_default(),
        ]);
    }
    digest("snapshot", parts)
}

pub(super) fn dependencies(node: &OpNode, resolved: &ResolvedGraph, chunks: &mut Vec<ChunkVersion>) -> Hash {
    let mut hashes = vec![node.id.0.clone()];
    for (slot, input) in &node.inputs {
        let parent = &resolved.nodes[&input.node];
        hashes.push(parent.snapshot_hash.clone());
        let Some(table) = parent.tables.get(input.port.as_deref().unwrap_or_default()) else { continue };
        // Writer aliases and overlays can change without changing the producing
        // operation's own inputs. Include their positions in the port snapshot.
        if table
            .chunks
            .iter()
            .any(|c| c.writer.is_some() || c.mask.is_some() || c.overlay.is_some() || !c.selection.is_empty())
        {
            hashes.push(snapshot_hash(&input.node, &table.chunks));
        }
        if chunks.is_empty() || slot == "row" {
            chunks.clone_from(&table.chunks);
        }
    }
    digest("dependencies", hashes)
}

impl DerivedKeys {
    /// A time-travel source is a metadata-only binding. Pin the selected
    /// immutable node for the whole plan, just like a read-only import.
    pub(crate) fn bind_versions(&mut self, probe: &ProbeResult) -> Result<()> {
        for id in &self.order {
            let node = &self.req.graph.nodes[id];
            let OpKind::Input(InputSpec::Version { source, reference }) = &node.kind else {
                continue;
            };
            let (_, prior) = probe.versions.get(id).ok_or_else(|| Error::VersionGone(reference.clone()))?;
            let port = source.port.as_deref().unwrap_or_default();
            let table = prior.tables.get(port).ok_or_else(|| Error::VersionGone(reference.clone()))?;
            if !prior.incomplete.is_empty() {
                return Err(Error::VersionGone(reference.clone()));
            }
            let schema = node.outputs.get("").ok_or_else(|| invalid("missing version output"))?;
            if !schema.is_empty() && !can_widen(&table.schema, schema) {
                return Err(Error::Schema("incompatible versioned input schema".into()));
            }
            // A historical projection exposes just one default output. Sibling
            // artifacts are irrelevant to both availability and cache identity.
            let ready = prior
                .ready
                .iter()
                .filter(|((p, _), _)| p == &source.port)
                .map(|((_, unit), artifact)| ((None, unit.clone()), artifact.clone()))
                .collect();
            let state = ResolvedNode {
                snapshot_hash: snapshot_hash(id, &table.chunks),
                tables: Map::from([(String::new(), table.clone())]),
                ready,
                checkpoints: prior.checkpoints.clone(),
                ..Default::default()
            };
            if unavailable(&state, &probe.evicted) {
                return Err(Error::VersionGone(reference.clone()));
            }
            self.imports.insert(id.clone());
            self.base.nodes.insert(id.clone(), state);
        }
        Ok(())
    }
}
