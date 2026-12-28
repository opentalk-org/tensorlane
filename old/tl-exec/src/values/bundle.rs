//! One parent's complete emissions as one index value (docs/storage.md,
//! "Output completion": every port is one bundle, with the cross-port
//! ordinal and tag recorded so `A,B,A` differs from `A,A,B`).
//!
//! Encoding: a one-row batch. Column `frames` is a Binary value listing each
//! emitted frame in order as `(u16 port index, u32 rows)` little-endian,
//! explicit empty legs included, so a zero-child parent stays distinct from
//! an absent one. Column `port:<i>` holds port `i`'s rows, in emission order,
//! as one `List<Struct<port fields>>` entry. Port indices follow the
//! operation's sorted output ports. Nested field metadata survives Arrow IPC,
//! so a replayed frame has exactly the fresh frame's schema.
use arrow_array::builder::OffsetBufferBuilder;
use arrow_array::{Array, ArrayRef, BinaryArray, ListArray, RecordBatch, StructArray, cast::AsArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use std::sync::Arc;
use tl_core::{Result, runtime};
use tl_graph::{OpNode, PortId};

/// One emitted frame: its port (`None` is the default port) and rows.
pub(super) type Frame = (Option<PortId>, RecordBatch);

/// The operation's output ports in index order with their worker schemas.
pub(super) struct Ports {
    names: Vec<PortId>,
    schemas: Vec<SchemaRef>,
    bundle: SchemaRef,
}

impl Ports {
    pub(super) fn new(operation: &OpNode) -> Result<Self> {
        let names: Vec<PortId> = operation.outputs.keys().cloned().collect();
        let mut schemas = Vec::with_capacity(names.len());
        let mut columns = vec![Field::new("frames", DataType::Binary, false)];
        for (i, schema) in operation.outputs.values().enumerate() {
            let fields = crate::worker_fields(schema)?;
            let item = Field::new_list_field(DataType::Struct(fields.clone()), false);
            columns.push(Field::new(format!("port:{i}"), DataType::List(Arc::new(item)), false));
            schemas.push(Arc::new(Schema::new(fields)));
        }
        if names.len() > usize::from(u16::MAX) {
            return Err(runtime("too many output ports for value reuse"));
        }
        Ok(Self { names, schemas, bundle: Arc::new(Schema::new(columns)) })
    }

    fn index(&self, port: Option<&PortId>) -> Option<usize> {
        let name = port.map_or("", String::as_str);
        self.names.iter().position(|n| n == name)
    }

    pub(super) fn encode(&self, frames: &[Frame]) -> Result<RecordBatch> {
        let mut order = Vec::with_capacity(frames.len() * 6);
        let mut parts: Vec<Vec<&RecordBatch>> = vec![Vec::new(); self.names.len()];
        for (port, batch) in frames {
            let i = self.index(port.as_ref()).ok_or_else(|| runtime("unassigned bundle port"))?;
            order.extend_from_slice(&(i as u16).to_le_bytes());
            let rows = u32::try_from(batch.num_rows()).map_err(runtime)?;
            order.extend_from_slice(&rows.to_le_bytes());
            parts[i].push(batch);
        }
        let mut columns: Vec<ArrayRef> = vec![Arc::new(BinaryArray::from_vec(vec![&order]))];
        for (i, batches) in parts.into_iter().enumerate() {
            let rows = arrow_select::concat::concat_batches(&self.schemas[i], batches).map_err(runtime)?;
            let values = StructArray::from(rows);
            let DataType::List(item) = self.bundle.field(i + 1).data_type() else { unreachable!() };
            let mut offsets = OffsetBufferBuilder::<i32>::new(1);
            offsets.push_length(values.len());
            let offsets = offsets.finish();
            columns.push(Arc::new(
                ListArray::try_new(item.clone(), offsets, Arc::new(values), None).map_err(runtime)?,
            ));
        }
        RecordBatch::try_new(self.bundle.clone(), columns).map_err(runtime)
    }

    /// The frames of a valid bundle, or `None` for anything else: a stale or
    /// foreign index value is a miss, never an error.
    pub(super) fn decode(&self, bundle: &RecordBatch) -> Option<Vec<Frame>> {
        if bundle.num_rows() != 1 || bundle.schema().fields() != self.bundle.fields() {
            return None;
        }
        let order = bundle.column(0).as_binary_opt::<i32>()?.value(0);
        let mut rows: Vec<RecordBatch> = Vec::with_capacity(self.names.len());
        for (i, schema) in self.schemas.iter().enumerate() {
            let values = bundle.column(i + 1).as_list_opt::<i32>()?.value(0);
            let batch = RecordBatch::from(values.as_struct_opt()?.clone());
            if batch.schema().fields() != schema.fields() {
                return None;
            }
            rows.push(batch);
        }
        let mut used = vec![0usize; rows.len()];
        let mut frames = Vec::with_capacity(order.len() / 6);
        for entry in order.chunks(6) {
            let [a, b, c, d, e, f] = *entry else { return None };
            let port = usize::from(u16::from_le_bytes([a, b]));
            let count = u32::from_le_bytes([c, d, e, f]) as usize;
            let start = *used.get(port)?;
            if start + count > rows[port].num_rows() {
                return None;
            }
            used[port] += count;
            let name = &self.names[port];
            frames.push(((!name.is_empty()).then(|| name.clone()), rows[port].slice(start, count)));
        }
        let complete = used.iter().zip(&rows).all(|(n, batch)| *n == batch.num_rows());
        (complete && !frames.is_empty()).then_some(frames)
    }
}
