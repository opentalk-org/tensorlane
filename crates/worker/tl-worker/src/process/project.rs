//! One call as a single rectangular batch, and back. The batch is the input of a leaf worker and of an
//! in-process operator alike.
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions, UInt32Array, new_null_array};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::concat::concat;
use tl_columns::{concat_pages, count_batch};
use tl_core::{Map, Result, invalid, runtime};
use tl_exec::{Cursors, Invocation};
use tl_graph::{Arg, CallSpec, Delivery, InvocationScope, OpNode, SlotKey};

/// Rows of an iterator that an operator without cursors may collect in RAM.
const COLLECTED_BYTES: usize = 128 << 20;

/// The parts of an invocation that a worker sees.
pub(crate) struct Projected {
    batches: Map<SlotKey, RecordBatch>,
    memberships: Map<SlotKey, Vec<u32>>,
    order: Option<String>,
    scoped: bool,
    single_rank: bool,
    pub cursors: Cursors,
    /// Iterators that the worker pulls. One that an attempt read to its end is no cursor any more, but the next
    /// attempt reads it again.
    open: Vec<SlotKey>,
}

impl Projected {
    /// `scopes` is the number of logical calls in `input`.
    pub fn new(mut input: Invocation<'_>, scopes: u64) -> Result<Self> {
        let order = input.domain_order().map(serde_json::to_string).transpose().map_err(runtime)?;
        let single_rank = matches!(input.call().scope, InvocationScope::Ranks { .. }) && scopes == 1;
        let cursors = input.take_cursors();
        Ok(Self {
            memberships: input.take_memberships(),
            order,
            scoped: input.scoped(),
            single_rank,
            open: cursors.slots().cloned().collect(),
            cursors,
            batches: input.into_batches(),
        })
    }

    pub fn is_scoped(&self) -> bool {
        self.scoped
    }

    /// `rows` rows of a call by rows. Side inputs belong to every row.
    pub fn slice(&self, op: &OpNode, start: usize, rows: usize) -> Self {
        let cut = |(slot, batch): (&SlotKey, &RecordBatch)| {
            (slot.clone(), if op.side_slot(slot) { batch.clone() } else { batch.slice(start, rows) })
        };
        Self {
            batches: self.batches.iter().map(cut).collect(),
            memberships: Map::new(),
            order: self.order.clone(),
            scoped: self.scoped,
            single_rank: false,
            cursors: Cursors::default(),
            open: Vec::new(),
        }
    }

    /// Read every iterator to its end, for operators that take whole collections.
    pub async fn collect(&mut self, call: &CallSpec) -> Result<()> {
        let mut bytes = 0;
        for arg in std::mem::take(&mut self.open) {
            let (mut pages, mut more) = (Vec::new(), true);
            while more {
                let (page, next) = self.cursors.pull(&arg).await?;
                bytes += page.get_array_memory_size();
                if bytes > COLLECTED_BYTES {
                    return Err(invalid("an in-process operator cannot collect an iterator above 128 MiB"));
                }
                more = next;
                if more || pages.is_empty() {
                    pages.push(page);
                }
            }
            let joined = concat_pages(&pages)?;
            if let Some(Arg::Input { domain, .. }) = call.args.get(&arg) {
                self.batches.insert(domain.clone(), count_batch(joined.num_rows())?);
            }
            for (index, field) in joined.schema_ref().fields().iter().enumerate() {
                self.batches.insert(field.name().clone(), joined.project(&[index]).map_err(runtime)?);
            }
        }
        Ok(())
    }

    /// Join the slots. A shorter one is padded with nulls, and `tl.lengths` gives its real length.
    pub fn batch(&self, options: &[(&str, bool)]) -> Result<RecordBatch> {
        let rows = self.batches.values().map(RecordBatch::num_rows).max().unwrap_or_default();
        let (mut fields, mut columns, mut lengths) = (Vec::new(), Vec::new(), Map::new());
        for (slot, batch) in &self.batches {
            let len = batch.num_rows();
            if len != rows && batch.num_columns() == 0 {
                lengths.insert(slot, len);
            }
            for (field, array) in batch.schema_ref().fields().iter().zip(batch.columns()) {
                if len == rows {
                    fields.push(field.clone());
                    columns.push(array.clone());
                } else {
                    let padding = new_null_array(array.data_type(), rows - len);
                    fields.push(Arc::new(field.as_ref().clone().with_nullable(true)));
                    columns.push(concat(&[array.as_ref(), padding.as_ref()]).map_err(runtime)?);
                }
            }
        }
        for (domain, ordinals) in &self.memberships {
            let mut ordinals = ordinals.clone();
            ordinals.resize(rows, u32::MAX);
            fields.push(Arc::new(Field::new(domain, DataType::UInt32, false)));
            columns.push(Arc::new(UInt32Array::from(ordinals)));
        }
        // A new schema: metadata of stored batches means nothing to a worker.
        let mut schema = Schema::new(fields);
        let mut set = |name: &str, value: String| schema.metadata.insert(name.to_owned(), value);
        if let Some(order) = &self.order {
            set("tl.domains", order.clone());
        }
        let flags = [("tl.scoped", self.scoped), ("tl.single_rank", self.single_rank)];
        for (name, _) in flags.iter().chain(options).filter(|(_, enabled)| *enabled) {
            set(name, "1".into());
        }
        if !self.open.is_empty() {
            set("tl.more", serde_json::to_string(&self.open).map_err(runtime)?);
            lengths.extend(self.open.iter().map(|slot| (slot, 0)));
        }
        if !lengths.is_empty() {
            set("tl.lengths", serde_json::to_string(&lengths).map_err(runtime)?);
        }
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        RecordBatch::try_new_with_options(Arc::new(schema), columns, &options).map_err(runtime)
    }
}

/// The slots of `op` from a batch that `Projected::batch` made for it, or that has one column per slot.
pub(super) fn slots(op: &OpNode, call: &CallSpec, batch: &RecordBatch) -> Result<Map<SlotKey, RecordBatch>> {
    let lengths = batch.schema_ref().metadata().get("tl.lengths");
    let lengths: Map<SlotKey, usize> =
        lengths.map_or(Ok(Map::new()), |text| serde_json::from_str(text)).map_err(runtime)?;
    let mut domains = Map::new();
    for arg in call.args.values().chain(call.constructor.values()) {
        if let Arg::Input { value, domain, delivery } = arg {
            domains.extend(value.slots().map(|slot| (slot.clone(), (domain, *delivery))));
        }
    }
    // Rows past the length of a slot are padding.
    let length = |slot: &SlotKey| match domains.get(slot) {
        Some((_, Delivery::Value)) => batch.num_rows().min(1),
        Some((domain, _)) => lengths.get(*domain).copied().unwrap_or(batch.num_rows()),
        None => {
            let domain = slot.split_once(".by:").map_or(slot.as_str(), |(domain, _)| domain);
            lengths.get(domain).copied().unwrap_or(batch.num_rows())
        }
    };
    let slot = |slot: &SlotKey| {
        let len = length(slot);
        if op.inputs[slot].column.is_none() {
            return Ok((slot.clone(), count_batch(len)?));
        }
        let found = batch.schema_ref().column_with_name(slot).filter(|_| len <= batch.num_rows());
        let (index, field) =
            found.ok_or_else(|| invalid(format!("the input has no complete column {slot}")))?;
        // The metadata tells a tensor or record from a plain list.
        let schema = Arc::new(Schema::new(vec![field.clone().with_nullable(true)]));
        let column = batch.column(index).slice(0, len);
        let batch = RecordBatch::try_new(schema, vec![column]).map_err(runtime)?;
        Ok((slot.clone(), batch))
    };
    op.value_slots().map(slot).collect()
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, Int64Array};
    use tl_graph::{InputRef, LineageId, Projection};

    use super::*;

    #[test]
    fn slots_keep_the_metadata_of_their_fields() {
        let row = InputRef { node: LineageId("n".into()), ..Default::default() };
        let value = Projection::Slot("pos:0".into());
        let arg = Arg::Input { value, domain: "row".into(), delivery: Delivery::Row };
        let call = CallSpec { args: Map::from([("pos:0".into(), arg)]), ..Default::default() };
        let op = OpNode {
            id: LineageId("op".into()),
            kind: tl_graph::OpKind::Union,
            op_hash: String::new(),
            inputs: Map::from([("pos:0".into(), row.at(0))]),
            outputs: Map::new(),
            persist: tl_graph::PersistMode::Ephemeral,
            actors: Vec::new(),
            hints: Map::new(),
        };
        let metadata = [("tl.tensor".to_owned(), "f4".to_owned())].into();
        let field = Field::new("pos:0", DataType::Int64, false).with_metadata(metadata);
        let column: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field.clone()])), vec![column]).unwrap();
        let slots = slots(&op, &call, &batch).unwrap();
        assert_eq!(*slots["pos:0"].schema_ref().field(0), field.with_nullable(true));
    }
}
