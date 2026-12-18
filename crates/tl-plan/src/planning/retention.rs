//! Only a replayable stage with a safe, live consumer can avoid durable
//! storage. A retry obeys the admitted decision even if prices have changed.
use crate::ExecutionPlan;
use tl_catalog::{Pricing, RetentionPrice};
use tl_core::{Error, Map, Result};
use tl_graph::PersistMode;
use tl_work::{MaskSpec, RowFilter, TelemetrySnapshot, WorkKind};

fn drop_wins(s: &RetentionPrice, row: &TelemetrySnapshot) -> bool {
    if !s.valid()
        || s.storage_usd_per_gb_day <= 0.0
        || row.rows != 1
        || row.bytes <= 1 << 20
        || !row.worker_s.is_finite()
        || row.worker_s <= 0.
    {
        return false;
    }
    let per_day = row.bytes as f64 / 1e9 * s.storage_usd_per_gb_day;
    let cost = s.worker_usd_per_s * row.worker_s + s.input_usd;
    let gain = s.expected_reuses * (cost - s.restore_usd) + s.recovery_savings_usd
        - s.write_usd
        - per_day * s.retention_days
        - s.maintenance_usd;
    gain.is_finite() && gain < 0.0 && cost < per_day
}

pub(super) fn apply(plan: &mut ExecutionPlan, pricing: &Pricing) -> Result<()> {
    if pricing.policies.is_empty() && pricing.retry_drops.as_ref().is_none_or(Map::is_empty) {
        return Ok(());
    }
    // constrain_storage has already eliminated fan-out, targets, SQL and
    // durability barriers. A mere low break-even cost never suffices.
    let mut candidates = Map::new();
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
            && crate::work::scalar_map(node)
            && let Some(price) = pricing.policy(node).and_then(|op| op.retention.as_ref())
            && pricing.retry_drops.as_ref().map_or_else(
                || pricing.history.get(&node.op_hash).is_some_and(|row| drop_wins(price, row)),
                |prior| prior.get(id) == Some(&node.op_hash),
            )
        {
            candidates.insert(id, &node.op_hash);
        }
        if let Some(parent) = node.inputs.values().next().map(|r| &r.node)
            && let Some(executable) = candidates.get(parent)
            && node.pulls_from(std::slice::from_ref(parent))
        {
            plan.report.auto_drops.insert(parent.clone(), (*executable).clone());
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
        op.hints.remove("store");
    }
    Ok(())
}
