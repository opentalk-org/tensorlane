//! Only a replayable stage with a safe, live consumer can avoid durable
//! storage. A retry obeys the admitted decision even if prices have changed.
use crate::ExecutionPlan;
use tl_catalog::Pricing;
use tl_core::{Error, Map, Result};
use tl_graph::PersistMode;
use tl_work::{MaskSpec, RowFilter, WorkKind};

pub(super) fn apply(plan: &mut ExecutionPlan, pricing: &Pricing) -> Result<()> {
    if pricing.policies.is_empty()
        && pricing.store_pricing.is_none()
        && pricing.retry_drops.as_ref().is_none_or(Map::is_empty)
    {
        return Ok(());
    }
    // constrain_storage has already eliminated fan-out, targets, SQL and
    // durability barriers. A mere low break-even cost never suffices.
    let mut candidates = Map::new();
    let mut cold_candidates = Map::new();
    for (i, stage) in plan.stages.iter().enumerate() {
        let id = &stage.node_id;
        let node = &plan.graph.nodes[id];
        if !matches!(stage.mask, MaskSpec::None)
            || !matches!(stage.row_filter, RowFilter::All)
            || !stage.checkpoints.is_empty()
            || plan.report.pending.contains(id)
            || plan.reuse.contains_key(id)
            || plan.propagation.whole_refresh.contains(&i)
            || matches!(stage.work, WorkKind::Actor(_))
        {
            continue;
        }
        if node.persist == PersistMode::Auto
            && plan.cache.is_empty()
            && stage.canonical_op_hash == node.op_hash
            && !node.has_side_inputs()
            && node.scalar_map()
            && let Some(price) = pricing.retention(node)
        {
            if let Some(prior) = &pricing.retry_drops {
                if prior.get(id) == Some(&node.op_hash) {
                    candidates.insert(id, &node.op_hash);
                }
            } else if let Some(row) = pricing.history.get(&node.op_hash) {
                let effective = price.resolve(node.hints.get("profile").map(String::as_str), &row.placements);
                if !effective.should_store(&row.cost_sample()) {
                    candidates.insert(id, &node.op_hash);
                }
            } else if price.valid() && price.storage_usd_per_gb_day > 0.0 {
                cold_candidates.insert(id, price.clone());
            }
        }
        // An actor reads its rows from storage unless they are temporary.
        if !node.has_side_inputs() && node.actors.is_empty() {
            let auto_parents: tl_core::Set<_> = node
                .inputs
                .values()
                .map(|r| &r.node)
                .filter(|parent| candidates.contains_key(parent))
                .collect();
            for parent in auto_parents {
                if node.pulls_from(std::slice::from_ref(parent)) {
                    plan.report.auto_drops.insert(parent.clone(), candidates[parent].clone());
                }
            }
            let cold_parents: tl_core::Set<_> = node
                .inputs
                .values()
                .map(|r| &r.node)
                .filter(|parent| cold_candidates.contains_key(parent))
                .collect();
            for parent in cold_parents {
                if node.pulls_from(std::slice::from_ref(parent)) {
                    plan.auto_pricing.insert(parent.clone(), cold_candidates[parent].clone());
                }
            }
        }
    }
    if let Some(prior) = &pricing.retry_drops {
        for (id, executable) in prior {
            // A previously accepted downstream result can prune the source.
            // Retain its journal decision but issue no grant or replay.
            if plan.report.pruned.contains(id)
                && plan
                    .graph
                    .nodes
                    .get(id)
                    .is_some_and(|op| op.persist == PersistMode::Auto && &op.op_hash == executable)
            {
                plan.report.auto_drops.insert(id.clone(), executable.clone());
            }
        }
        if prior != &plan.report.auto_drops {
            return Err(Error::PlanStale);
        }
    }
    for id in plan.report.auto_drops.keys() {
        let op = plan.graph.nodes.get_mut(id).ok_or(Error::PlanStale)?;
        op.persist = PersistMode::Ephemeral;
        op.hints.remove("persist");
    }
    Ok(())
}
