//! One assignment, one executable and immutable argument types. Key equality
//! uses every byte of every projected scalar. No actor state or identity is
//! stored here. The ordinary assigned writer still seals the complete domain.
use super::{Emission, Output, WorkerCall, invocation::Binding};
use arrow_array::{
    Array, RecordBatch, UInt32Array,
    cast::AsArray,
    types::{Float64Type, Int64Type, TimestampMicrosecondType},
};
use arrow_schema::DataType;
use arrow_select::{concat::concat_batches, interleave::interleave_record_batch, take::take_record_batch};
use std::{collections::HashMap, sync::Arc};
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_work::{ValueMode, ValuePolicy};

type Slots = Map<String, RecordBatch>;
type Index = HashMap<Box<[u8]>, usize>;
const KEY_BYTES: usize = 1 << 20;
const ROWS: usize = 2048;

pub(super) struct Reuse {
    policy: ValuePolicy,
    limit: usize,
    previous: Option<(Index, RecordBatch)>,
}

impl Reuse {
    pub(super) fn new(policy: ValuePolicy, operation: &tl_graph::OpNode) -> Result<Self> {
        // The policy is authorized at plan admission. Check the physical
        // width before allocating per-row keys, even for an open input.
        let columns = operation.outputs.get("").ok_or(Error::PlanStale)?.len();
        let width = operation.inputs.len().max(columns);
        if operation.inputs.len() < 2
            || operation.projection_slot() != Some("row")
            || !operation.actors.is_empty()
            || operation.has_side_inputs()
        {
            return Err(invalid("invalid assignment for value reuse"));
        }
        let limit = ROWS.min(KEY_BYTES / 9 / width);
        if limit == 0 {
            return Err(invalid("value reuse key exceeds capacity"));
        }
        Ok(Self { policy, limit, previous: None })
    }

    pub(super) async fn run(
        &mut self,
        binding: &Arc<Binding<'_>>,
        batches: Slots,
        worker: &mut impl WorkerCall,
        output: &mut impl Output,
    ) -> Result<()> {
        // Slice very wide input before allocating any keys or masks. Both
        // the retained and incoming page have at most 1 MiB of key bytes.
        let limit = self.limit;
        let count = batches["row"].num_rows();
        for start in (0..count).step_by(limit) {
            if worker.cancelled() {
                return Err(runtime("execution cancelled"));
            }
            let n = limit.min(count - start);
            let page = batches.iter().map(|(slot, b)| (slot.clone(), b.slice(start, n))).collect();
            let batch = self.page(binding, page, worker).await?;
            output.emit(Emission { group: None, port: None, parent: None, batch }).await?;
        }
        Ok(())
    }

    async fn page(
        &mut self,
        binding: &Arc<Binding<'_>>,
        batches: Slots,
        worker: &mut impl WorkerCall,
    ) -> Result<RecordBatch> {
        let probe = self.policy.probe == ValueMode::Force;
        let fill = self.policy.fill == ValueMode::Force;
        let prior = self.previous.as_ref().filter(|_| probe);
        let count = batches["row"].num_rows();
        let stride = 9 * (batches.len() - 1);
        let mut keys = vec![0; stride * count];
        for (i, column) in batches.values().flat_map(|b| b.columns()).enumerate() {
            encode(column.as_ref(), &mut keys, stride, 9 * i)?;
        }
        let mut current = Index::with_capacity(count);
        let mut order = Vec::with_capacity(count);
        let mut misses = Vec::new();
        for (row, key) in keys.chunks_exact(stride).enumerate() {
            if probe && let Some(&first) = current.get(key) {
                order.push(order[first]);
                continue;
            }
            let from = if let Some(&i) = prior.and_then(|(index, _)| index.get(key)) {
                (1, i)
            } else {
                let pos = misses.len();
                misses.push(row as u32);
                (0, pos)
            };
            current.entry(key.into()).or_insert(row);
            order.push(from);
        }
        let result = if misses.is_empty() {
            let indices = UInt32Array::from_iter_values(order.iter().map(|&(_, i)| i as u32));
            take_record_batch(&prior.ok_or(Error::PlanStale)?.1, &indices).map_err(runtime)?
        } else {
            let complete = misses.len() == count;
            let selected = if complete { batches } else { gather(batches, UInt32Array::from(misses))? };
            let mut cells = Cells::default();
            binding.projected(selected).invoke(worker, &mut cells).await?;
            let fresh = cells.finish()?;
            if complete {
                fresh
            } else {
                let mut sources = vec![&fresh];
                if let Some((_, old)) = prior {
                    sources.push(old);
                }
                interleave_record_batch(&sources, &order).map_err(runtime)?
            }
        };
        if fill {
            self.previous = Some((current, result.clone()));
        }
        Ok(result)
    }
}

fn gather(mut batches: Slots, rows: UInt32Array) -> Result<Slots> {
    for (name, page) in &mut batches {
        *page = if name == "row" {
            page.slice(0, rows.len())
        } else {
            take_record_batch(page, &rows).map_err(runtime)?
        };
    }
    Ok(batches)
}

fn encode(array: &dyn Array, keys: &mut [u8], stride: usize, offset: usize) -> Result<()> {
    // Each column has a fixed position and type in this lease. The first
    // byte distinguishes null from zero. Keep signed zeros and NaN bits.
    fn append(array: &dyn Array, keys: &mut [u8], stride: usize, offset: usize, bits: impl Fn(usize) -> u64) {
        for (i, row) in keys.chunks_exact_mut(stride).enumerate() {
            if array.is_valid(i) {
                row[offset] = 1;
                row[offset + 1..offset + 9].copy_from_slice(&bits(i).to_ne_bytes());
            }
        }
    }
    macro_rules! field {
        ($column:expr,$convert:expr) => {{
            let c = $column;
            append(array, keys, stride, offset, |i| $convert(c.value(i)));
        }};
    }
    match array.data_type() {
        DataType::Int64 => field!(array.as_primitive::<Int64Type>(), |x| x as u64),
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, _) => {
            field!(array.as_primitive::<TimestampMicrosecondType>(), |x| x as u64)
        }
        DataType::Float64 => field!(array.as_primitive::<Float64Type>(), f64::to_bits),
        DataType::Boolean => field!(array.as_boolean(), u64::from),
        _ => return Err(invalid("unsupported value reuse input")),
    }
    Ok(())
}

#[derive(Default)]
struct Cells(Vec<RecordBatch>);
impl Output for Cells {
    async fn emit(&mut self, item: Emission) -> Result<()> {
        if item.batch.num_rows() > 0 {
            self.0.push(item.batch);
        }
        Ok(())
    }
}
impl Cells {
    fn finish(mut self) -> Result<RecordBatch> {
        match self.0.len() {
            0 => Err(Error::PlanStale),
            1 => Ok(self.0.pop().unwrap()),
            _ => concat_batches(&self.0[0].schema(), &self.0).map_err(runtime),
        }
    }
}
