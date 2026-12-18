//! Input domains and per-call delivery constraints.
use super::*;

impl CallSpec {
    pub fn vectorized(&self) -> bool {
        self.args.values().any(|arg| matches!(arg, Arg::Input { delivery: Delivery::Batch, .. }))
    }

    /// Aligned columns share a domain. A cogroup supplies one domain per
    /// independent input and uses the union of their ordered key tuples.
    pub fn participants(&self) -> impl Iterator<Item = &SlotKey> {
        self.args.values().filter_map(|arg| match arg {
            Arg::Input { domain, delivery: Delivery::List | Delivery::Iterator, .. } => Some(domain),
            _ => None,
        })
    }

    pub fn group_slot(domain: &str, position: usize) -> SlotKey {
        format!("{domain}.by:{position}")
    }
}

impl SqlSpec {
    /// Global, ordered and cross-input operators must close their own dependencies.
    pub fn streams_rows(&self) -> bool {
        self.incremental
            && (self.aligned != self.filtered())
            && self.columns.len() == 1
            && self.system_inputs.is_empty()
    }
}

impl OpNode {
    /// One serial Python transition per row or for one call with no driver.
    pub fn scalar_actor(&self) -> bool {
        let OpKind::Compute { shape, runtime: Runtime::Python, call } = &self.kind else { return false };
        self.actors.len() == 1
            && !self.actors[0].is_empty()
            && self.outputs.len() == 1
            && self.outputs.contains_key("")
            && call.output == OutputDelivery::Single
            && !call.vectorized()
            && matches!(
                (shape, call.scope),
                (ComputeShape::Once, InvocationScope::Once) | (ComputeShape::Map1To1, InvocationScope::Row)
            )
    }

    pub fn actor_parent(&self) -> Option<&NodeId> {
        self.inputs.get(ACTOR_STATE).map(|input| &input.node)
    }

    pub fn value_slots(&self) -> impl Iterator<Item = &SlotKey> {
        self.inputs.keys().filter(|slot| *slot != ACTOR_STATE)
    }

    /// Named alternatives filter rows by record type. Numeric ports of a
    /// positional tuple preserve alignment unless delivery is Independent.
    pub fn routes_alternatives(&self) -> bool {
        matches!(self.kind, OpKind::Compute { .. })
            && self.outputs.len() > 1
            && !self.outputs.contains_key("0")
    }

    /// An independent iterator can advance on the first frame. Unkeyed
    /// windows close on the last row of each complete logical window.
    pub fn pulls_from(&self, parents: &[NodeId]) -> bool {
        // WorkVolume lists distinct parents in lineage order. Require
        // full coverage, including the row-domain slots of each argument.
        if parents.is_empty()
            || self.inputs.values().any(|r| r.port.is_some())
            || self.inputs.values().map(|r| &r.node).collect::<Set<_>>().into_iter().ne(parents)
        {
            return false;
        }
        if let OpKind::Sql(spec) = &self.kind {
            return parents.len() == 1
                && spec.streams_rows()
                && self.inputs.get("$in0").is_some_and(|r| r.column.is_none());
        }
        let OpKind::Compute { call, shape, .. } = &self.kind else {
            return false;
        };
        if !self.actors.is_empty() || call.order != InputOrder::Input || self.has_side_inputs() {
            return false;
        }
        let one = || parents.len() == 1 && call.participants().count() == 1;
        match call.scope {
            InvocationScope::Row => {
                parents.len() == 1
                    && *shape == ComputeShape::Map1To1
                    && call.output == OutputDelivery::Single
                    && self.outputs.len() == 1
                    && self.outputs.contains_key("")
                    && self.inputs.get("row").is_some_and(|r| r.column.is_none())
            }
            InvocationScope::Global => {
                call.participants().next().is_some()
                    && call.participants().all(|domain| self.inputs.contains_key(domain))
            }
            InvocationScope::Keyed { keys: 1.. } => {
                one()
                    && call
                        .args
                        .values()
                        .any(|arg| matches!(arg, Arg::Input { delivery: Delivery::Iterator, .. }))
            }
            InvocationScope::Window { keys: 0, count } => count > 0 && one(),
            _ => false,
        }
    }

    pub fn has_side_inputs(&self) -> bool {
        self.inputs.keys().any(|slot| slot.starts_with("side:"))
    }

    /// Domain and key slots drive the call. A side input and its projections
    /// are dependencies outside the driving domain.
    pub fn input_delivery(&self, slot: &str) -> Option<Delivery> {
        let OpKind::Compute { call, .. } = &self.kind else { return None };
        let mut path = slot.strip_prefix("side:").unwrap_or(slot).split('.');
        let mut arg = call.args.get(path.next()?)?;
        loop {
            arg = match arg {
                Arg::Input { delivery, .. } => return Some(*delivery),
                Arg::Record(_, fields) => fields.get(path.next()?)?,
                Arg::List(items) | Arg::Tuple(items) => items.get(path.next()?.parse::<usize>().ok()?)?,
                _ => return None,
            };
        }
    }
}
