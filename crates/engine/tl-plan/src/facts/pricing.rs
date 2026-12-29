//! Measured costs and the store's cost policy.
use tl_core::{Hash, Map};
use tl_graph::{NodeId, OpKind, OpNode, Runtime};
use tl_run::{CostPricing, CostSample};
use tl_types::ValuePolicy;

/// Store policy for one exact executable hash and runtime.
#[derive(Clone, Debug)]
pub struct OperationPolicy {
    pub runtime: Runtime,
    pub retention: Option<CostPricing>,
    pub reuse: Option<ValuePolicy>,
}

/// What earlier runs of one executable measured.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CostHistory {
    pub sample: CostSample,
    /// Accepted output rows and seconds per worker.
    pub placements: Map<String, (u64, f64)>,
}

#[derive(Clone, Debug, Default)]
pub struct Pricing {
    /// The `auto` drops that a retried run recorded. A retry repeats exactly these.
    pub retry_drops: Option<Map<NodeId, Hash>>,
    pub policies: Map<Hash, OperationPolicy>,
    pub store_pricing: Option<CostPricing>,
    pub history: Map<Hash, CostHistory>,
    /// Warnings about transfers between regions or providers.
    pub cross_region: Vec<String>,
}

impl Pricing {
    pub fn policy(&self, node: &OpNode) -> Option<&OperationPolicy> {
        let OpKind::Compute { runtime, .. } = &node.kind else { return None };
        self.policies.get(&node.op_hash).filter(|p| p.runtime == *runtime)
    }

    pub fn retention(&self, node: &OpNode) -> Option<&CostPricing> {
        self.policy(node).and_then(|op| op.retention.as_ref()).or(self.store_pricing.as_ref())
    }
}
