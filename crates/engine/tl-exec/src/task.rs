//! The executable part of one assignment, and the reads it permits.
use crate::{AssignedUnit, BucketKey, CheckpointRef, PortReceipt, UnitReceipt, UnitRef};
use tl_core::{Hash, Map, Result, digest, invalid};
use tl_graph::{InputOrder, InvocationScope, OpKind, OpNode, PortId, SlotKey};
use tl_types::{Coverage, MaskSpec, RowFilter, StageWork, WorkKind, WorkVolume};

/// Input locations, worker identity and scheduling stay with the host.
#[derive(Clone, Copy)]
pub struct Task<'a> {
    pub execution: &'a str,
    pub dependencies: &'a str,
    pub attempt: u64,
    pub operation: &'a OpNode,
    pub stage: &'a StageWork,
    /// Concrete units in driving order, resolved by the host.
    pub units: &'a [AssignedUnit],
    /// Saved states that this attempt may resume, by unit key.
    pub checkpoints: &'a Map<BucketKey, CheckpointRef>,
}

impl<'a> Task<'a> {
    pub(crate) fn check(self) -> Result<()> {
        self.check_filter(false)
    }

    /// `filtered` calls apply the bound retry predicate themselves. Every
    /// other row filter, and every mask, is resolved before execution.
    pub(crate) fn check_filter(self, filtered: bool) -> Result<()> {
        let op = self.operation;
        let ready = !self.units.is_empty()
            && self.stage.node_id == op.id
            && self.units.iter().all(|assigned| assigned.unit.matches(op))
            && !self.execution.is_empty()
            && !self.dependencies.is_empty()
            && matches!(self.stage.mask, MaskSpec::None)
            && matches!(
                (&self.stage.row_filter, filtered),
                (RowFilter::All, false) | (RowFilter::Map(_), true)
            )
            && (matches!(op.kind, OpKind::Compute { .. }) && !op.outputs.is_empty()
                || op.outputs.len() == 1 && op.outputs.contains_key(""))
            && op.inputs.keys().all(|slot| !slot.starts_with("side:") || op.side_slot(slot))
            && op.actors.len() <= 1;
        if ready { Ok(()) } else { Err(invalid("expected a ready assignment")) }
    }

    /// The only unit of a relation, a source or a group partition.
    pub(crate) fn unit(self) -> Result<&'a UnitRef> {
        match self.units {
            [assigned] => Ok(&assigned.unit),
            _ => Err(invalid("expected one assigned unit")),
        }
    }

    /// Row units agree with the stage: sealed blocks have a length, and only
    /// a driver that follows its live producers may be open.
    pub(crate) fn row_units(self) -> Result<&'a [AssignedUnit]> {
        let mut seen = tl_core::Set::new();
        if !self.units.iter().all(|assigned| seen.insert(&assigned.unit)) {
            return Err(invalid("repeated row unit"));
        }
        let agrees = match (&self.stage.work, self.units) {
            (WorkKind::Chunk { key, rows }, [assigned]) => {
                matches!(&assigned.unit, UnitRef::Chunk(k) if k == key) && assigned.rows == Some(*rows)
            }
            (WorkKind::Blocks(roots), units) => {
                !roots.is_empty() && units.iter().all(|assigned| assigned.rows.is_some())
            }
            (WorkKind::Dynamic, [assigned]) => {
                assigned.rows.is_none()
                    && matches!(&self.stage.volume, WorkVolume::Dynamic { blocked_by }
                        if self.operation.pulls_from(blocked_by))
            }
            _ => false,
        };
        if agrees { Ok(self.units) } else { Err(invalid("row units differ from the stage")) }
    }

    /// Close all ports of a complete result under its durable coverage.
    pub fn receipt(
        self,
        unit: UnitRef,
        ports: Map<PortId, PortReceipt>,
        coverage: Coverage,
    ) -> Result<UnitReceipt> {
        let receipt = UnitReceipt {
            node: self.operation.id.clone(),
            unit,
            execution: self.execution.into(),
            dependencies: self.dependencies.into(),
            attempt: self.attempt,
            coverage,
            ports,
        };
        if !self.units.iter().any(|assigned| assigned.unit == receipt.unit)
            || !receipt.matches(self.operation, self.attempt)
        {
            return Err(invalid("incomplete result for the assigned unit"));
        }
        Ok(receipt)
    }

    /// Compute `CheckpointRef::input_digest` for one invocation. The driver
    /// provides ordered, projected digests for this scope only, including
    /// empty collections and the exact versions of shared inputs consumed.
    pub fn input_digest(
        self,
        id: InvocationId<'_>,
        versions: &Map<SlotKey, Hash>,
        ready_order: Option<&Hash>,
    ) -> Result<Hash> {
        let OpKind::Compute { call, .. } = &self.operation.kind else {
            return Err(invalid("expected a compute operation"));
        };
        if self.operation.inputs.keys().ne(versions.keys()) {
            return Err(invalid("missing or unexpected invocation dependency"));
        }
        if (call.order == InputOrder::Ready) != ready_order.is_some() {
            return Err(invalid("ready delivery requires a recorded order"));
        }
        let identity = id.identity(call.scope)?;
        let parts = [&self.stage.canonical_op_hash, &identity]
            .into_iter()
            .chain(ready_order)
            .chain(versions.iter().flat_map(|(slot, version)| [slot, version]));
        Ok(digest("invocation-input", parts))
    }
}

/// Reads name a unit of an assigned slot or a saved checkpoint bucket.
/// The host validates each request against the execution bound to this stream.
#[derive(Clone, Copy, Debug)]
pub enum Read<'a> {
    Unit { slot: &'a SlotKey, unit: &'a UnitRef },
    Checkpoint(&'a BucketKey),
}

impl Read<'_> {
    pub fn validate(self, task: Task<'_>) -> Result<()> {
        let mut units = task.units.iter().map(|assigned| &assigned.unit);
        let assigned = match self {
            Self::Unit { slot, unit } => {
                task.operation.inputs.contains_key(slot) && units.any(|assigned| assigned == unit)
            }
            Self::Checkpoint(bucket) => {
                units.any(|assigned| assigned.key() == bucket)
                    && task.checkpoints.get(bucket).is_some_and(|saved| {
                        // This attempt or an earlier one saved it.
                        (1..=task.attempt).contains(&saved.attempt)
                            && saved.matches(task.operation, saved.attempt)
                    })
            }
        };
        if !assigned {
            return Err(invalid("read outside assigned inputs or checkpoints"));
        }
        Ok(())
    }
}

/// Keys are digests of the ordered typed key fields. Row IDs are stable
/// source identities, never indices into a physical worker batch.
#[derive(Clone, Copy, Debug)]
pub enum InvocationId<'a> {
    Once,
    Row(&'a str),
    Group(&'a str),
    Window { group: Option<&'a str>, index: u64 },
    Rank(u32),
}

impl InvocationId<'_> {
    fn identity(self, scope: InvocationScope) -> Result<Hash> {
        use InvocationScope as Scope;
        Ok(match (self, scope) {
            (Self::Once, Scope::Once | Scope::Global) => digest("singleton", [""]),
            (Self::Row(row), Scope::Row) => digest("parent", [row]),
            (Self::Group(group), Scope::Keyed { .. }) => digest("group", [group]),
            (Self::Window { group, index }, Scope::Window { keys, count })
                if group.is_some() == (keys > 0) =>
            {
                digest("window", [group.unwrap_or_default().into(), count.to_string(), index.to_string()])
            }
            (Self::Rank(rank), Scope::Ranks { count, .. }) if rank < count => {
                digest("round-robin-v1", [count.to_string(), rank.to_string()])
            }
            _ => return Err(invalid("identity outside invocation scope")),
        })
    }
}
