//! One binding per task. Only a checked invocation can call
//! a provider with access to the caller's output stream.
use crate::{Output, WorkerCall, projection::check_slot, worker_fields};
use arrow_array::RecordBatch;
use arrow_schema::Fields;
use std::sync::{
    Arc,
    atomic::{AtomicU32, Ordering},
};
use tl_core::{Map, Result, invalid};
use tl_graph::{ActorId, CallSpec, ComputeShape, OpKind, OpNode, PortId, Runtime, Schema, SlotKey};

pub(super) struct Binding<'a> {
    operation: &'a OpNode,
    runtime: Runtime,
    shape: ComputeShape,
    pub(super) call: &'a CallSpec,
    pub(super) domains: Option<Vec<&'a SlotKey>>,
    width: Option<u32>,
    fields: Map<PortId, Fields>,
    /// Columns of the emitted `@key` in every output.
    keys: keys::Columns,
    scoped: bool,
    /// Rows that one vector or call may hold, lowered when memory runs out.
    limit: AtomicU32,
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
            keys: keys::columns(call, &operation.outputs)?,
            scoped,
            limit: AtomicU32::new(u32::MAX),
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
    pub(super) order: super::groups::Order,
    pub(super) window_key: Option<Arc<[u8]>>,
    memberships: Map<SlotKey, Vec<u32>>,
    pub(super) cursors: super::Cursors,
    /// Attempts already used by these rows in an earlier physical call.
    /// `u32::MAX` limits this call to one attempt (see `Attempts::spend`).
    pub(super) spent: u32,
}

impl<'a> Invocation<'a> {
    /// Bind one direct call. No storage or source handle reaches the worker.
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
    /// Rows per vector: the declared width, or less after a call ran out of
    /// memory. The host must not build wider vectors.
    pub fn width(&self) -> Option<u32> {
        self.binding.width.map(|width| width.min(self.binding.limit.load(Ordering::Relaxed)))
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
mod checked;
mod divide;
mod keys;
mod overlap;
mod sparse;
pub use attempts::Replica;
pub use checked::CheckedOutput;
pub(crate) use sparse::settle;
