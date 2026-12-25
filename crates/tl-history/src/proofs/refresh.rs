//! Stable one-to-one positions need only the original table. A bundle
//! additionally needs every sibling, its parent ranges and its routes. Keep
//! one original execution ID on disk and resolve it only for a new grant.
use crate::proofs::*;
use tl_table::bundle_coverage;

#[derive(Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Original<T> {
    Aligned(TableRoot),
    Bundle(T),
}

impl Original<Hash> {
    /// The stored table or the execution below the replacements.
    pub(crate) fn name(&self) -> &str {
        match self {
            Self::Aligned(root) => &root.content,
            Self::Bundle(execution) => execution,
        }
    }
}

impl Original<Completion> {
    pub fn port(&self, port: &str) -> Result<&TableRoot> {
        match self {
            Self::Aligned(root) if port.is_empty() => Ok(root),
            Self::Aligned(_) => Err(Error::PlanStale),
            Self::Bundle(proof) => proof.ports.get(port).ok_or(Error::PlanStale),
        }
    }

    pub fn overlay(
        self,
        node: &OpNode,
        ports: &Map<PortId, TableRoot>,
        coverage: &mut Coverage,
    ) -> Result<Option<Original<Hash>>> {
        // A selected receipt counts recomputed rows. The merged proof
        // covers all positions, including unchanged siblings.
        match self {
            Self::Aligned(root) => {
                let output = ports.get("").ok_or(Error::PlanStale)?;
                *coverage = tl_table::table_coverage(output.rows, ports)?;
                Ok((output != &root).then_some(Original::Aligned(root)))
            }
            Self::Bundle(base) => {
                if !node.routes_alternatives()
                    && matches!(
                        node.kind,
                        tl_graph::OpKind::Compute { shape: tl_graph::ComputeShape::Map1To1, .. }
                    )
                {
                    for (port, after) in ports {
                        let before = base.ports.get(port).ok_or(Error::PlanStale)?;
                        if !after.same_rows(before) || after.blocks != before.blocks {
                            return Err(Error::PlanStale);
                        }
                    }
                    *coverage = bundle_coverage(
                        tl_table::table_coverage(base.coverage.scopes, ports)?,
                        base.coverage.order.clone(),
                        None,
                    )?;
                } else if coverage.scopes != base.coverage.scopes {
                    return Err(Error::PlanStale);
                }
                Ok((ports != &base.ports || coverage != &base.coverage)
                    .then_some(Original::Bundle(base.execution)))
            }
        }
    }
}

pub(super) fn bind_original(
    mut coverage: Coverage,
    ports: &Map<PortId, TableRoot>,
    original: Option<&Original<Hash>>,
) -> Result<Coverage> {
    match original {
        Some(Original::Aligned(base)) => {
            let root = ports.get("").filter(|_| ports.len() == 1).ok_or(Error::PlanStale)?;
            if !root.same_rows(base) || root.blocks != base.blocks {
                return Err(Error::PlanStale);
            }
            coverage.root = digest("override-v1", [encode(&(&coverage.root, base))?]);
        }
        Some(Original::Bundle(key)) => {
            coverage.root = digest("override-bundle", [coverage.root.as_str(), key]);
        }
        None => (),
    }
    Ok(coverage)
}

pub fn refresh_base(
    tx: &dyn Transaction,
    f: &Fence,
    node: &OpNode,
    prior: &Completion,
) -> Result<Original<Completion>> {
    let saved = Certificate::by_execution(tx, f, &node.id, &prior.execution)?;
    let mut proof = saved.proof;
    if prior.checked_epoch != f.epoch()
        || proof.dependencies != prior.dependencies
        || proof.ports != prior.ports
        || proof.coverage != prior.coverage
        || !proof.matches(node)
        || proof.available.len() != proof.ports.len()
        || prior.available != proof.available
    {
        return Err(Error::PlanStale);
    }
    let aligned = node.one_row_scope()
        || node.outputs.len() == 1
            && node.outputs.contains_key("")
            && matches!(node.kind, tl_graph::OpKind::Compute { shape: tl_graph::ComputeShape::Map1To1, .. });
    let key = match (aligned, saved.original) {
        (true, None) => return Ok(Original::Aligned(proof.ports.remove("").ok_or(Error::PlanStale)?)),
        (true, Some(Original::Aligned(base))) => {
            if tl_owner::is_lost(tx, &base.content)? {
                return Err(Error::VersionGone(base.content));
            }
            return Ok(Original::Aligned(base));
        }
        (false, None) => return Ok(Original::Bundle(proof)),
        (false, Some(Original::Bundle(key))) => key,
        _ => return Err(Error::PlanStale),
    };
    let base = Certificate::by_execution(tx, f, &node.id, &key)?.proof;
    if base.overrides
        || base.dependencies != prior.dependencies
        || base.coverage.scopes != prior.coverage.scopes
        || !base.matches(node)
    {
        return Err(Error::PlanStale);
    }
    if base.available.len() != base.ports.len() {
        return Err(Error::VersionGone(key));
    }
    Ok(Original::Bundle(base))
}
