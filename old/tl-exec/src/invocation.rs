//! One immutable binding per assignment. Only a checked invocation can call
//! a provider with access to the caller's output stream.
use super::{Emission, Output, WorkerCall, projection::check_slot, worker_fields};
use arrow_array::RecordBatch;
use arrow_schema::Fields;
use std::sync::Arc;
use tl_core::{Map, Result, invalid};
use tl_graph::{
    ActorId, CallSpec, ComputeShape, OpKind, OpNode, OutputDelivery, PortId, Runtime, Schema, SlotKey,
};

pub(super) struct Binding<'a> {
    operation: &'a OpNode,
    runtime: Runtime,
    shape: ComputeShape,
    pub(super) call: &'a CallSpec,
    pub(super) domains: Option<Vec<&'a SlotKey>>,
    width: Option<u32>,
    fields: Map<PortId, Fields>,
    scoped: bool,
}

impl<'a> Binding<'a> {
    pub(super) fn new(operation: &'a OpNode) -> Result<Arc<Self>> {
        let OpKind::Compute { runtime, call, shape } = &operation.kind else {
            return Err(invalid("expected a compute call"));
        };
        let width = operation
            .hints
            .get("batch")
            .map(|width| {
                width.parse::<u32>().ok().filter(|n| *n > 0).ok_or_else(|| invalid("invalid vector width"))
            })
            .transpose()?;
        if call.vectorized() != width.is_some() {
            return Err(invalid("batch width must match the worker signature"));
        }
        if operation.outputs.is_empty() {
            return Err(invalid("missing worker output"));
        }
        let fields = operation
            .outputs
            .iter()
            .map(|(port, schema)| Ok((port.clone(), worker_fields(schema)?)))
            .collect::<Result<_>>()?;
        let scoped = match shape {
            ComputeShape::Map1To1 => operation.routes_alternatives(),
            ComputeShape::Once | ComputeShape::Source => operation.outputs.len() > 1,
            _ => true,
        };
        Ok(Arc::new(Self {
            operation,
            runtime: *runtime,
            shape: *shape,
            call,
            domains: call.domain_order(),
            width,
            fields,
            scoped,
        }))
    }

    /// The driver's Projection has already checked the slot layout and aligned
    /// lengths. Only the driver can use this constructor.
    pub(super) fn projected(self: &Arc<Self>, batches: Map<SlotKey, RecordBatch>) -> Invocation<'a> {
        Invocation {
            binding: self.clone(),
            batches,
            order: Map::new(),
            window_key: None,
            memberships: Map::new(),
            cursors: Default::default(),
            spent: 0,
        }
    }
}

pub struct Invocation<'a> {
    binding: Arc<Binding<'a>>,
    batches: Map<SlotKey, RecordBatch>,
    pub(super) order: super::order::Order,
    pub(super) window_key: Option<Arc<[u8]>>,
    memberships: Map<SlotKey, Vec<u32>>,
    pub(super) cursors: super::Cursors,
    /// Attempts already used by these rows in an earlier physical call.
    /// `u32::MAX` limits this call to one attempt (see `Attempts::spend`).
    pub(super) spent: u32,
}

impl<'a> Invocation<'a> {
    /// Bind one direct call. No grant, storage or source handle reaches the worker.
    pub fn bind(
        operation: &'a OpNode,
        actor: Option<&'a ActorId>,
        batches: Map<SlotKey, RecordBatch>,
    ) -> Result<Self> {
        let binding = Binding::new(operation)?;
        if batches.keys().ne(operation.value_slots()) {
            return Err(invalid("worker input slots differ from the operation"));
        }
        if operation.actors.len() > 1 || actor != operation.actors.first() {
            return Err(invalid("actor outside the operation"));
        }
        if matches!(
            binding.shape,
            ComputeShape::Map1To1 | ComputeShape::Expand1ToN | ComputeShape::Once | ComputeShape::Source
        ) {
            let count = batches.get("row").map_or(1, RecordBatch::num_rows);
            for (slot, batch) in &batches {
                check_slot(slot, operation.inputs[slot].column.is_some(), batch)?;
                if !operation.side_slot(slot) && batch.num_rows() != count {
                    return Err(invalid("expected aligned projected slots"));
                }
            }
            super::groups::check_sides(binding.call, &batches)?;
        }
        Ok(binding.projected(batches))
    }

    /// The provider must run this exact operation with this invocation's sink.
    pub fn bound_to<O>(&self, operation: &OpNode, output: &CheckedOutput<'_, O>) -> bool {
        std::ptr::eq(self.binding.operation, operation) && Arc::ptr_eq(&self.binding, &output.binding)
    }
    pub fn runtime(&self) -> Runtime {
        self.binding.runtime
    }
    /// The worker must identify each logical parent, including empty legs.
    pub fn scoped(&self) -> bool {
        self.binding.scoped
    }
    pub fn shape(&self) -> ComputeShape {
        self.binding.shape
    }
    pub fn call(&self) -> &CallSpec {
        self.binding.call
    }
    pub fn outputs(&self) -> &Map<PortId, Schema> {
        &self.binding.operation.outputs
    }
    pub fn width(&self) -> Option<u32> {
        self.binding.width
    }
    pub fn batches(&self) -> &Map<SlotKey, RecordBatch> {
        &self.batches
    }
    /// Keyed Rust workers use these parent ordinals in the original order of each domain.
    pub fn take_memberships(&mut self) -> Map<SlotKey, Vec<u32>> {
        std::mem::take(&mut self.memberships)
    }
    pub fn domain_order(&self) -> Option<&[&SlotKey]> {
        self.binding.domains.as_deref()
    }
    pub fn spent(&self) -> u32 {
        self.spent
    }
    /// Open iterator inputs pull from one shared cursor and cannot be split.
    pub fn streaming(&self) -> bool {
        self.cursors.slots().len() != 0
    }
    pub fn take_cursors(&mut self) -> super::Cursors {
        std::mem::take(&mut self.cursors)
    }
    pub fn into_batches(self) -> Map<SlotKey, RecordBatch> {
        self.batches
    }

    /// Apply one output checker independently of the chosen worker transport.
    pub async fn invoke(self, worker: &mut impl WorkerCall, output: &mut impl Output) -> Result<()> {
        self.invoke_at(worker, output, 0).await.map(|_| ())
    }
}

mod attempts;
mod overlap;
pub use attempts::Replica;

/// A worker cannot access the raw sink. Any failed or abandoned delivery
/// permanently excludes success, even if the worker ignores the error.
pub struct CheckedOutput<'a, O> {
    binding: Arc<Binding<'a>>,
    scopes: u64,
    groups: super::groups::Groups,
    rows: Map<PortId, u64>,
    base: u64,
    // At most one parent is open. An absent leg differs from an explicit empty one.
    parents: u64,
    lengths: Map<PortId, u64>,
    output: &'a mut O,
    failed: bool,
}

impl<O> CheckedOutput<'_, O> {
    pub fn scopes(&self) -> u64 {
        self.scopes
    }
    pub fn rows(&self) -> &Map<PortId, u64> {
        &self.rows
    }
    /// One scalar call or one physical vector: an actor turn that can abort
    /// before mutation and restore the state that precedes it.
    pub fn single_call(&self) -> bool {
        self.scopes <= self.binding.width.map_or(1, u64::from)
    }

    fn close_parent(&self) -> Result<()> {
        let single = self.binding.call.output == OutputDelivery::Single;
        let mut lengths = self.lengths.values().copied();
        let Some(n) = lengths.next() else { return Err(invalid("missing worker output rows")) };
        let routed = self.binding.operation.routes_alternatives();
        let bad = if routed {
            single && (n != 1 || self.lengths.len() != 1)
        } else {
            self.lengths.len() != self.rows.len()
                || single && n != 1
                || self.binding.call.output != OutputDelivery::Independent && lengths.any(|m| m != n)
        };
        if bad {
            return Err(invalid("incomplete worker parent output"));
        }
        Ok(())
    }

    fn validate(&mut self, item: &mut Emission) -> Result<()>
    where
        O: Output,
    {
        if self.failed {
            return Err(invalid("worker delivery already failed"));
        }
        self.failed = true;
        let port = item.port.as_deref().unwrap_or_default();
        let fields = self.binding.fields.get(port).ok_or_else(|| invalid("unassigned worker port"))?;
        let schema = item.batch.schema_ref();
        if item.group.is_some() || !schema.metadata().is_empty() {
            return Err(invalid("unexpected worker metadata"));
        }
        if item.port.as_deref() == Some("")
            || schema.fields() != fields
            || item.batch.columns().iter().zip(fields).any(|(c, f)| !f.is_nullable() && c.null_count() > 0)
        {
            return Err(invalid("unexpected worker output schema"));
        }
        let n = item.batch.num_rows() as u64;
        if self.binding.scoped {
            let parent = item.parent.ok_or_else(|| invalid("missing worker parent"))?;
            if parent == self.parents && parent < self.scopes {
                if parent > 0 {
                    self.close_parent()?;
                    self.lengths.clear();
                }
                item.group = self.groups.identity(parent);
                self.parents += 1;
            } else if self.parents.checked_sub(1) != Some(parent) {
                return Err(invalid("invalid worker parent position"));
            }
            if self.binding.call.output == OutputDelivery::Single
                && (n != 1 || self.binding.operation.routes_alternatives() && !self.lengths.is_empty())
            {
                return Err(invalid("invalid worker parent position"));
            }
            self.groups.check(parent, &item.batch)?;
            if let Some(length) = self.lengths.get_mut(port) {
                if *length == 0 || n == 0 {
                    return Err(invalid("repeated empty worker leg"));
                }
                *length = length.checked_add(n).ok_or_else(|| invalid("worker count overflow"))?;
            } else {
                self.lengths.insert(port.to_owned(), n);
            }
            item.parent =
                Some(self.base.checked_add(parent).ok_or_else(|| invalid("worker parent overflow"))?);
        } else if let Some(parent) = item.parent {
            if !self.output.completion_order()
                || self.binding.shape != ComputeShape::Map1To1
                || n != 1
                || parent >= self.scopes
            {
                return Err(invalid("unexpected worker parent"));
            }
            item.parent =
                Some(self.base.checked_add(parent).ok_or_else(|| invalid("worker parent overflow"))?);
        }
        let count = self.rows.get_mut(port).unwrap();
        *count = count.checked_add(n).ok_or_else(|| invalid("worker count overflow"))?;
        if self.binding.call.output == OutputDelivery::Single && *count > self.scopes {
            return Err(invalid("too many worker output rows"));
        }
        Ok(())
    }

    fn finish(self) -> Result<()> {
        if self.failed {
            return Err(invalid("worker ignored a delivery failure"));
        }
        if self.binding.scoped {
            if self.parents != self.scopes {
                return Err(invalid("missing worker parent coverage"));
            }
            if self.parents != 0 {
                self.close_parent()?;
            }
        } else {
            let total = if self.binding.call.output == OutputDelivery::Single {
                self.scopes
            } else {
                self.rows.values().next().copied().unwrap_or(0)
            };
            if self.binding.call.output != OutputDelivery::Independent
                && self.rows.values().any(|count| *count != total)
            {
                return Err(invalid("missing worker output rows"));
            }
        }
        Ok(())
    }
}

impl<O: Output> Output for CheckedOutput<'_, O> {
    fn consumed(&mut self) -> Option<&mut Option<tl_work::IteratorPositions>> {
        self.output.consumed()
    }
    fn missing(&mut self) -> Option<&mut Vec<(u32, String)>> {
        self.output.missing()
    }
    fn completion_order(&self) -> bool {
        self.output.completion_order()
    }
    async fn emit(&mut self, mut item: Emission) -> Result<()> {
        self.validate(&mut item)?;
        self.output.emit(item).await?;
        self.failed = false;
        Ok(())
    }
    async fn burst(&mut self, open: bool) -> Result<()> {
        self.output.burst(open).await
    }
}
