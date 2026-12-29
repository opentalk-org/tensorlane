//! Assignment-time decisions: eligibility, page limits, result kinds and
//! the cost gate for automatic reuse.
use super::{KEY_BYTES, ROWS, Reuse, bundle, flight, helpers::Cost, index, index::LruCache, legs::Legs};
use std::sync::Arc;
use tl_core::{Result, invalid};
use tl_graph::{ComputeShape, OpKind};
use tl_types::{ValueMode, ValuePolicy};

impl Reuse {
    /// Auto reuses only once measured calls cost enough to probe
    /// (`LOCAL_THRESHOLD_NS`). Until then the call runs as without reuse and
    /// is measured.
    pub(super) fn enabled(&self, mode: ValueMode) -> bool {
        mode == ValueMode::Force || mode == ValueMode::Auto && self.cost.ns != 0
    }

    /// Filling rides inside the result upload (no request), so Auto fills
    /// until a measurement shows the call too cheap to ever probe: a later
    /// run that measures it as expensive then finds its values.
    pub(super) fn fills(&self) -> bool {
        self.enabled(self.policy.fill)
            || self.policy.fill == ValueMode::Auto
                && self.cost.estimate().is_none_or(|ns| ns >= super::helpers::LOCAL_THRESHOLD_NS)
    }

    /// The assignment's reuse, if any. As in the planner, an automatic policy
    /// on an ineligible call means no reuse; a forced one is an error.
    pub(crate) fn assigned(
        policy: ValuePolicy,
        operation: &tl_graph::OpNode,
        op_hash: &str,
    ) -> Result<Option<Self>> {
        let forced = policy.probe == ValueMode::Force || policy.fill == ValueMode::Force;
        if !forced && (operation.inputs.len() < 2 || !operation.value_dedup_eligible()) {
            return Ok(None);
        }
        Self::new(policy, operation, op_hash).map(Some)
    }

    pub(crate) fn new(policy: ValuePolicy, operation: &tl_graph::OpNode, op_hash: &str) -> Result<Self> {
        Self::with_limits(policy, operation, op_hash, index::DEFAULT_MAX_KEYS, index::DEFAULT_MAX_BYTES)
    }

    pub(super) fn with_limits(
        policy: ValuePolicy,
        operation: &tl_graph::OpNode,
        op_hash: &str,
        max_keys: usize,
        max_bytes: usize,
    ) -> Result<Self> {
        // Expansions and routed alternatives emit scoped parents: bundle them.
        let expands = |kind: &_| matches!(kind, OpKind::Compute { shape: ComputeShape::Expand1ToN, .. });
        let scoped = operation.routes_alternatives() || expands(&operation.kind);
        let split = operation.splits_rows();
        if !scoped && !split && !operation.outputs.contains_key("") {
            return Err(invalid("invalid assignment for value reuse"));
        }
        let outputs: Vec<_> = operation.outputs.values().flatten().collect();
        let result_bytes = outputs.iter().map(|f| if f.ty.contains_blob() { 53 } else { 9 }).sum();
        let width = (operation.inputs.len() * 9).max(result_bytes);
        let shared = operation.value_slots().filter(|s| operation.side_slot(s)).cloned().collect();
        if operation.inputs.len() < 2 || !operation.value_dedup_eligible() {
            return Err(invalid("invalid assignment for value reuse"));
        }
        let limit = ROWS.min(KEY_BYTES / width);
        if limit == 0 {
            return Err(invalid("value reuse key exceeds capacity"));
        }
        use tl_graph::TypeSpec as T;
        let dynamic = outputs.iter().any(|f| {
            let ty = if let T::Nullable(inner) = &f.ty { inner.as_ref() } else { &f.ty };
            !matches!(ty, T::Int | T::Float | T::Bool | T::Timestamp | T::Blob)
        });
        // Bundles live under their own index key, apart from per-row values.
        let op_hash =
            if scoped { tl_core::digest("value-bundle-v1", [op_hash.as_bytes()]) } else { op_hash.into() };
        let legs = split.then(|| Legs::new(operation)).transpose()?;
        let shape = if scoped {
            bundle::Shape::Bundle(bundle::Ports::new(operation)?)
        } else if let Some(legs) = &legs {
            bundle::Shape::Row(legs.row())
        } else {
            let fields = crate::worker_fields(&operation.outputs[""])?;
            bundle::Shape::Row(Arc::new(arrow_schema::Schema::new(fields)))
        };
        Ok(Self {
            policy,
            op_hash,
            answers: vec![String::new()],
            scopes: None,
            computed: Default::default(),
            shared,
            cost: Cost::default(),
            dynamic,
            limit,
            cache: LruCache::with_limits(max_keys, max_bytes),
            backoff: (0, 1),
            base: 0,
            flights: (!outputs.iter().any(|f| f.ty.contains_blob())).then(|| flight::NODE.clone()),
            claims: Vec::new(),
            legs,
            shape,
            remembered: None,
        })
    }
}
