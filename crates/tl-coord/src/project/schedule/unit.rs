//! One identity rule at issuance and after an open input closes.
use super::*;

pub(in crate::project) fn identity(
    op: &tl_graph::OpNode,
    stage: &mut StageWork,
    dependencies: &tl_core::Hash,
    live: bool,
) -> Result<(UnitKey, tl_core::Hash)> {
    let node = &op.id;
    let unit = match (&op.kind, &stage.work) {
        (OpKind::Input(InputSpec::Inline(_)), WorkKind::Source) => UnitKey::Chunk(node.0.clone()),
        (OpKind::Input(InputSpec::External { .. }), WorkKind::Source) => UnitKey::Chunk(dependencies.clone()),
        (OpKind::Loop { .. }, WorkKind::Loop) => {
            UnitKey::Chunk(digest("feedback-unit", [&node.0, &op.op_hash, dependencies]))
        }
        (OpKind::Compute { shape: ComputeShape::Once | ComputeShape::Source, .. }, WorkKind::Source) => {
            UnitKey::Global
        }
        (
            OpKind::Compute { shape: ComputeShape::Map1To1 | ComputeShape::Expand1ToN, .. },
            WorkKind::Chunked(chunks),
        ) if chunks.len() == 1 => UnitKey::Chunk(chunks[0].hash.clone()),
        (_, WorkKind::Selected) if op.selection_slot().is_some() => {
            let MaskSpec::Changes(selected) = &stage.mask else { return Err(Error::PlanStale) };
            selected.first().ok_or(Error::PlanStale)?.unit.clone()
        }
        (
            OpKind::Compute { shape: ComputeShape::Reduce | ComputeShape::ManyToMany, call, .. },
            WorkKind::Bucketed,
        ) => {
            // One complete assignment owns the union of the participant
            // domains. Membership and ordered closures belong to the node.
            match call.scope {
                InvocationScope::Global => UnitKey::Global,
                InvocationScope::Keyed { .. }
                | InvocationScope::Window { .. }
                | InvocationScope::Ranks { .. } => {
                    UnitKey::Bucket(digest("assigned-groups", [&node.0, dependencies]))
                }
                _ => return Err(Error::PlanStale),
            }
        }
        (
            OpKind::Compute { shape: ComputeShape::Map1To1 | ComputeShape::Expand1ToN, .. },
            WorkKind::Dynamic,
        ) if live => {
            // A lease names the open driver. Only the closed parent can
            // bind membership and the dependency fingerprint for publication.
            let driver = op.inputs.get("row").ok_or(Error::PlanStale)?;
            UnitKey::Chunk(digest(
                "open-driver",
                [driver.node.0.as_str(), "0"].into_iter().chain(driver.port.as_deref()),
            ))
        }
        (OpKind::Sql(_) | OpKind::Union, WorkKind::Dynamic) if live => {
            UnitKey::Chunk(digest("relational-unit", [&node.0, dependencies]))
        }
        (OpKind::Sql(_) | OpKind::Union, WorkKind::Blocks(_) | WorkKind::Chunked(_) | WorkKind::Source) => {
            // Ordered SQL and Union consume the complete assigned streams.
            // Their input layout cannot split a join or truncate a spread.
            let WorkVolume::Exact { rows_upper_bound, .. } = stage.volume else {
                return Err(invalid("unresolved relational input"));
            };
            let key = digest("relational-unit", [&node.0, dependencies]);
            stage.work = WorkKind::Chunked(vec![ChunkVersion {
                hash: key.clone(),
                rows: rows_upper_bound,
                ..Default::default()
            }]);
            stage.volume = WorkVolume::Exact { chunks: 1, rows_upper_bound };
            UnitKey::Chunk(key)
        }
        _ => return Err(invalid("unsupported job shape or unresolved stage")),
    };
    let execution = digest("job-execution", [&node.0, dependencies, &op.op_hash]);
    Ok((unit, execution))
}
