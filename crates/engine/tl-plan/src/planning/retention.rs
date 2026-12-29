//! Only a replayable stage with a safe, live consumer can avoid durable
//! storage. A retry obeys the admitted decision even if prices have changed.
use super::domains;
use crate::{Plan, Pricing};
use tl_core::{Error, Map, Result, Set};
use tl_graph::PersistMode;
use tl_types::{MaskSpec, RowFilter, WorkKind};

pub(super) fn apply(plan: &mut Plan, pricing: &Pricing) -> Result<()> {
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
            || plan.report.pending.contains(id)
            || plan.reuse.contains_key(id)
            || plan.whole_refresh(i)
            || matches!(stage.work, WorkKind::Actor(_))
        {
            continue;
        }
        if node.persist == PersistMode::Auto
            && plan.cache.is_empty()
            && stage.canonical_op_hash == node.op_hash
            && !node.has_side_inputs()
            && node.scalar_map()
        {
            if let Some(prior) = &pricing.retry_drops {
                // A retry repeats the recorded drops, whatever prices apply today.
                if prior.get(id) == Some(&node.op_hash) {
                    candidates.insert(id, &node.op_hash);
                }
            } else if let Some(price) = pricing.retention(node) {
                if let Some(row) = pricing.history.get(&node.op_hash) {
                    let profile = node.hints.get("profile").map(String::as_str);
                    if !price.resolve(profile, &row.placements).should_store(&row.sample) {
                        candidates.insert(id, &node.op_hash);
                    }
                } else if price.valid() && price.storage_usd_per_gb_day > 0.0 {
                    cold_candidates.insert(id, price.clone());
                }
            }
        }
        // An actor reads its rows from storage unless they are temporary, and a
        // gathering map those of its driver's ancestor.
        if !node.has_side_inputs() && node.actors.is_empty() && !plan.graph.gathers_ancestor(node) {
            let parents: Set<_> = node.inputs.values().map(|r| &r.node).collect();
            for parent in parents {
                let (drop, price) = (candidates.get(parent), cold_candidates.get(parent));
                let live = std::slice::from_ref(parent);
                if drop.is_none() && price.is_none()
                    || !node.pulls_from(live)
                    || domains::order_barrier(plan, node, live)
                {
                    continue;
                }
                if let Some(executable) = drop {
                    plan.report.auto_drops.insert(parent.clone(), (*executable).clone());
                }
                if let Some(price) = price {
                    plan.auto_pricing.insert(parent.clone(), price.clone());
                }
            }
        }
    }
    if let Some(prior) = &pricing.retry_drops {
        for (id, executable) in prior {
            // A previously accepted downstream result can prune the source.
            // Keep the recorded decision, but there is nothing to run.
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
    // Without a stored result there is nothing that could keep single answers.
    for stage in plan.stages.iter_mut().filter(|s| plan.report.auto_drops.contains_key(&s.node_id)) {
        stage.value_policy = None;
        stage.answers.clear();
    }
    Ok(())
}
