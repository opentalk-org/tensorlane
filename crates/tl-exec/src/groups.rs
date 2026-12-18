//! Finite group inputs. Group membership is independent of page
//! boundaries. The checker derives the expected order from the pinned input,
//! never from the worker terminal or its declared key.
use super::{Output, Read, Streams, Task, WorkerCall, invocation::Binding, projection::check_slot};
use arrow_array::{
    ArrayRef, RecordBatch, RecordBatchOptions,
    cast::AsArray,
    types::{Float64Type, Int64Type, TimestampMicrosecondType},
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use futures_util::{StreamExt, future::try_join_all};
use std::collections::HashMap;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tl_core::{Map, Result, Set, invalid, runtime};
use tl_graph::{Arg, CallSpec, Delivery, InvocationScope, OpKind, Projection, SlotKey};
use tl_work::WorkVolume;

#[path = "keyed.rs"]
mod keyed;

type Pages = Map<SlotKey, RecordBatch>;

#[derive(Default)]
pub(super) struct Pending {
    pub(super) rows: usize,
    bytes: usize,
    columns: Map<SlotKey, Vec<RecordBatch>>,
}

impl Pending {
    pub(super) fn append(
        &mut self,
        names: &[SlotKey],
        pages: &[RecordBatch],
        start: usize,
        len: usize,
    ) -> Result<()> {
        for (name, page) in names.iter().zip(pages) {
            let slice = page.slice(start, len);
            self.bytes = self.bytes.saturating_add(slice.get_array_memory_size()).saturating_add(256);
            if self.bytes > 128 << 20 {
                return Err(runtime("group exceeds input budget"));
            }
            self.columns.entry(name.clone()).or_default().push(slice);
        }
        self.rows += len;
        Ok(())
    }

    pub(super) fn finish(&mut self, domain: &str) -> Result<Map<SlotKey, RecordBatch>> {
        let options = RecordBatchOptions::new().with_row_count(Some(self.rows));
        let length = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), Vec::new(), &options)
            .map_err(runtime)?;
        let mut batches = Map::from([(domain.to_owned(), length)]);
        for (name, mut parts) in std::mem::take(&mut self.columns) {
            let batch = if parts.len() == 1 {
                parts.pop().unwrap()
            } else {
                arrow_select::concat::concat_batches(&parts[0].schema(), &parts).map_err(runtime)?
            };
            batches.insert(name, batch);
        }
        self.rows = 0;
        self.bytes = 0;
        Ok(batches)
    }
}

pub(super) async fn execute(
    task: Task<'_>,
    inputs: &impl Streams,
    worker: &mut impl WorkerCall,
    output: &mut impl Output,
) -> Result<u64> {
    if task.units.len() != 1 {
        return Err(invalid("expected one group partition"));
    }
    let OpKind::Compute { call, .. } = &task.operation.kind else { unreachable!() };
    if matches!(task.stage.volume, WorkVolume::Dynamic { .. })
        && let InvocationScope::Window { keys: 0, count } = call.scope
    {
        let domain = call.participants().next().ok_or_else(|| invalid("window without driver"))?;
        return super::windows::execute(task, inputs, worker, output, domain, count).await;
    }
    if matches!(task.stage.volume, WorkVolume::Dynamic { .. })
        && let InvocationScope::Keyed { keys } = call.scope
    {
        return keyed::execute(task, inputs, worker, output, call, keys as usize).await;
    }
    let binding = Binding::new(task.operation)?;
    let (batches, cursors) = if call.scope == InvocationScope::Global {
        super::cursors::open(task, inputs, call).await?
    } else {
        (read(task, inputs, task.operation.inputs.keys()).await?, Default::default())
    };
    let mut invocation = binding.projected(batches);
    invocation.cursors = cursors;
    if matches!(task.stage.volume, WorkVolume::Dynamic { .. }) && call.scope == InvocationScope::Global {
        return invocation.invoke_at(worker, output, 0).await;
    }
    let WorkVolume::Exact { chunks: 1, rows_upper_bound } = task.stage.volume else {
        return Err(invalid("expected a closed group assignment"));
    };
    let mut total = 0u64;
    let mut seen = Set::new();
    for domain in call.participants() {
        if seen.insert(domain) {
            let count = rows(invocation.batches(), domain)?;
            total = total.checked_add(count as u64).ok_or_else(|| invalid("group length overflow"))?;
        }
    }
    if total != rows_upper_bound {
        return Err(invalid("input lengths differ from assigned collections"));
    }
    invocation.invoke_at(worker, output, 0).await
}

pub(super) async fn read<'a>(
    task: Task<'_>,
    inputs: &impl Streams,
    names: impl Iterator<Item = &'a SlotKey>,
) -> Result<Pages> {
    let remaining = AtomicUsize::new(128 << 20);
    let packets = try_join_all(names.map(|slot| collect(task, inputs, slot, &remaining))).await?;
    Ok(packets.into_iter().collect())
}

async fn collect(
    task: Task<'_>,
    inputs: &impl Streams,
    slot: &SlotKey,
    remaining: &AtomicUsize,
) -> Result<(SlotKey, RecordBatch)> {
    let read = Read::Unit { slot, unit: task.units.first().unwrap() };
    read.validate(task)?;
    let mut stream = Box::pin(inputs.input(read).await?);
    let projected = task.operation.inputs[slot].column.is_some();
    let mut pages = Vec::new();
    while let Some(page) = stream.next().await {
        let batch = page?;
        check_slot(slot, projected, &batch)?;
        // Include each page's overhead and space for membership ordinals.
        let charge = batch.get_array_memory_size().saturating_add(256).saturating_add(if projected {
            0
        } else {
            batch.num_rows().saturating_mul(64)
        });
        remaining
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(charge))
            .map_err(|_| runtime("collection input exceeds frame capacity"))?;
        if batch.num_rows() != 0 || pages.is_empty() {
            if pages.first().is_some_and(|p: &RecordBatch| p.num_rows() == 0) {
                pages.clear();
            }
            pages.push(batch);
        }
    }
    let batch = match pages.len() {
        0 => RecordBatch::new_empty(Arc::new(if projected {
            Schema::new(vec![Field::new(slot, DataType::Null, true)])
        } else {
            Schema::empty()
        })),
        1 => pages.pop().unwrap(),
        _ => arrow_select::concat::concat_batches(&pages[0].schema(), &pages).map_err(runtime)?,
    };
    Ok((slot.clone(), batch))
}

pub(super) fn rows(batches: &Pages, domain: &str) -> Result<usize> {
    let batch = batches.get(domain).ok_or_else(|| invalid("missing collection domain"))?;
    if batch.num_columns() != 0 {
        return Err(invalid("expected a domain length"));
    }
    Ok(batch.num_rows())
}

fn aligned(value: &Projection, n: usize, batches: &Pages) -> Result<()> {
    let valid = |slot: &SlotKey| batches.get(slot).is_some_and(|b| b.num_columns() == 1 && b.num_rows() == n);
    let aligned = match value {
        Projection::Slot(name) => valid(name),
        Projection::Record(_, fields) => fields.values().all(valid),
    };
    if !aligned {
        return Err(invalid("misaligned collection projection"));
    }
    Ok(())
}

pub(super) fn check_sides(call: &CallSpec, batches: &Pages) -> Result<()> {
    for arg in call.args.values() {
        let Arg::Input { delivery, domain, value } = arg else { continue };
        if !matches!(delivery, Delivery::Latest | Delivery::Value | Delivery::Broadcast) {
            continue;
        }
        let n = rows(batches, domain)?;
        if *delivery != Delivery::Broadcast && n != 1 {
            return Err(invalid("a shared scalar or latest sample requires one live row"));
        }
        aligned(value, n, batches)?;
    }
    Ok(())
}

#[derive(Default)]
pub(super) struct Groups {
    fields: usize,
    keys: Vec<(Arc<[u8]>, u64)>,
}

impl Groups {
    pub(super) fn expected(
        call: &CallSpec,
        batches: &Pages,
        cursors: &super::Cursors,
        mut memberships: Option<&mut Map<SlotKey, Vec<u32>>>,
    ) -> Result<(u64, Self)> {
        let mut domains = Vec::new();
        for (slot, arg) in &call.args {
            let Arg::Input { domain, delivery, value } = arg else { continue };
            if !matches!(delivery, Delivery::List | Delivery::Iterator) {
                continue;
            }
            if !cursors.slots().any(|s| s == slot) {
                aligned(value, rows(batches, domain)?, batches)?;
            }
            if !domains.contains(&domain) {
                domains.push(domain);
            }
        }
        let Some(first) = domains.first() else {
            return Err(invalid("no collection inputs"));
        };
        let empty = Self::default();
        let single = domains.len() == 1;
        let (fields, width) = match call.scope {
            InvocationScope::Global => return Ok((1, empty)),
            InvocationScope::Ranks { count, .. } if single && count > 0 => return Ok((count.into(), empty)),
            InvocationScope::Window { keys: 0, count } if single && count > 0 => {
                return Ok(((rows(batches, first)? as u64).div_ceil(count.into()), empty));
            }
            InvocationScope::Window { keys, count } if single && count > 0 => (keys, count),
            InvocationScope::Keyed { keys } if keys > 0 => (keys, u32::MAX),
            _ => return Err(invalid("invalid collection scope")),
        };
        let fields = fields as usize;
        let mut positions = HashMap::<Arc<[u8]>, usize>::new();
        let mut ordered = Vec::<(Arc<[u8]>, u64)>::new();
        let mut buffer = Vec::new();
        for domain in domains {
            let n = rows(batches, domain)?;
            let columns = (0..fields)
                .map(|k| {
                    batches
                        .get(&CallSpec::group_slot(domain, k))
                        .filter(|b| b.num_columns() == 1 && b.num_rows() == n)
                        .map(|b| b.column(0).clone())
                        .ok_or_else(|| invalid("missing group key"))
                })
                .collect::<Result<Vec<_>>>()?;
            let mut ids = memberships.as_deref_mut().map(|m| m.entry(domain.clone()).or_default());
            for i in 0..n {
                key(&columns, i, &mut buffer)?;
                let j = match positions.get(buffer.as_slice()) {
                    Some(&j) => j,
                    None => {
                        let j = ordered.len();
                        let bytes = Arc::<[u8]>::from(buffer.as_slice());
                        positions.insert(bytes.clone(), j);
                        ordered.push((bytes, 0));
                        j
                    }
                };
                ordered[j].1 += 1;
                if let Some(ids) = ids.as_deref_mut() {
                    ids.push(u32::try_from(j).map_err(runtime)?);
                }
            }
        }
        // Each key owns consecutive windows. Convert key ordinals to
        // parent ordinals without re-encoding or hashing any input.
        if let Some(memberships) = memberships
            && width != u32::MAX
        {
            let mut base = 0u32;
            let mut offsets = Vec::with_capacity(ordered.len());
            for (_, n) in &ordered {
                offsets.push((base, 0u32));
                base = base
                    .checked_add(u32::try_from(n.div_ceil(width.into())).map_err(runtime)?)
                    .ok_or_else(|| invalid("too many key windows"))?;
            }
            for parent in memberships.values_mut().flatten() {
                let (base, seen) = &mut offsets[*parent as usize];
                *parent = *base + *seen / width;
                *seen += 1;
            }
        }
        let keys = ordered
            .into_iter()
            .flat_map(|(key, n)| (0..n.div_ceil(width.into())).map(move |window| (key.clone(), window)))
            .collect::<Vec<_>>();
        Ok((keys.len() as u64, Self { fields, keys }))
    }

    pub(super) fn identity(&self, parent: u64) -> Option<tl_core::Hash> {
        let (key, window) = self.keys.get(parent as usize)?;
        Some(tl_core::digest("group-scope-v1", [key.as_ref(), &window.to_le_bytes()]))
    }

    pub(super) fn check(&self, parent: u64, batch: &RecordBatch) -> Result<()> {
        if self.fields == 0 {
            return Ok(());
        }
        let (expected, _) =
            self.keys.get(parent as usize).ok_or_else(|| invalid("unassigned group ordinal"))?;
        let columns =
            batch.columns().get(..self.fields).ok_or_else(|| invalid("missing output group keys"))?;
        let mut buffer = Vec::new();
        for i in 0..batch.num_rows() {
            key(columns, i, &mut buffer)?;
            if buffer.as_slice() != expected.as_ref() {
                return Err(invalid("wrong worker group key"));
            }
        }
        Ok(())
    }
}

// Group identity includes the values in chain order with type tags and
// fixed-width lengths. Canonicalize signed zero before equality and hashing.
fn key(columns: &[ArrayRef], i: usize, out: &mut Vec<u8>) -> Result<()> {
    out.clear();
    for a in columns {
        if a.is_null(i) {
            return Err(invalid("null group key"));
        }
        match a.data_type() {
            DataType::Int64 => {
                out.push(1);
                out.extend(a.as_primitive::<Int64Type>().value(i).to_le_bytes());
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                out.push(2);
                out.extend(a.as_primitive::<TimestampMicrosecondType>().value(i).to_le_bytes());
            }
            DataType::Utf8 => {
                out.push(3);
                let text = a.as_string::<i32>().value(i);
                out.extend((text.len() as u64).to_le_bytes());
                out.extend(text.as_bytes());
            }
            DataType::Boolean => {
                out.extend([4, u8::from(a.as_boolean().value(i))]);
            }
            DataType::Float64 => {
                out.push(5);
                let x = a.as_primitive::<Float64Type>().value(i);
                if !x.is_finite() {
                    return Err(invalid("non-finite group key"));
                }
                out.extend(if x == 0. { 0.0f64 } else { x }.to_le_bytes());
            }
            _ => return Err(invalid("invalid group key type")),
        }
    }
    Ok(())
}
