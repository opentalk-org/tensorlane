//! The first key owns the ordered output prefix until EOF. Dispatch each
//! complete window of that key and retain later keys in encounter order.
use super::{Binding, Pages, Pending, keyed};
use crate::{Output, Streams, Task, WorkerCall, projection::Projection};
use arrow_array::{Float64Array, RecordBatch, cast::AsArray, types::Float64Type};
use std::sync::Arc;
use tl_core::{Result, invalid, runtime};
use tl_graph::{CallSpec, SlotKey};

// A Rust worker takes the key prefix from the first row of each parent.
// Windows of one key must retain the first zero's sign. Rewrite only the
// synthetic key slot, never a projected argument carrying the same column.
pub(super) fn representatives(
    batches: &mut Pages,
    domain: &str,
    fields: usize,
    ids: &[u32],
    keys: &[(Arc<[u8]>, u64)],
) -> Result<()> {
    for k in 0..fields {
        let slot = CallSpec::group_slot(domain, k);
        let batch = batches.get_mut(&slot).ok_or_else(|| invalid("missing group key"))?;
        let Some(values) = batch.column(0).as_primitive_opt::<Float64Type>() else { continue };
        let mut first = vec![None; keys.len()];
        let mut corrected = None;
        for (i, &id) in ids.iter().enumerate() {
            let parent = id as usize;
            let group = parent - keys[parent].1 as usize;
            let value = values.value(i);
            let representative = first[group].get_or_insert(value);
            if value.to_bits() != representative.to_bits() {
                corrected.get_or_insert_with(|| values.values().to_vec())[i] = *representative;
            }
        }
        if let Some(array) = corrected {
            *batch = RecordBatch::try_new(batch.schema(), vec![Arc::new(Float64Array::from(array))])
                .map_err(runtime)?;
        }
    }
    Ok(())
}

#[derive(Default)]
struct First {
    key: Arc<[u8]>,
    zeroes: Vec<(SlotKey, f64)>,
    deferred: Pending,
    encoded: Vec<u8>,
}

impl First {
    fn split(
        &mut self,
        names: &[SlotKey],
        fields: &[usize],
        pages: Vec<RecordBatch>,
        pending: &Pending,
        width: usize,
    ) -> Result<Option<Vec<RecordBatch>>> {
        let columns = fields.iter().map(|&i| pages[i].column(0).clone()).collect::<Vec<_>>();
        let first = self.key.is_empty();
        let (active, rest) = keyed::partition(&columns, &mut self.key, true, &mut self.encoded)?;
        if first {
            for (&i, col) in fields.iter().zip(columns) {
                if let Some(a) = col.as_primitive_opt::<Float64Type>()
                    && a.value(0) == 0.0
                {
                    self.zeroes.push((names[i].clone(), a.value(0)));
                }
            }
            self.deferred.bytes = self.deferred.bytes.saturating_add(self.key.len());
        }
        if !rest.is_empty() {
            let n = rest.len();
            self.deferred.bytes = self.deferred.bytes.saturating_add(n.saturating_mul(64));
            self.deferred.append(names, &keyed::select(&pages, rest)?, 0, n, pending.bytes)?;
        }
        if active.is_empty() {
            return Ok(None);
        }
        // A partial window must release the producer's frame credit before
        // asking for its next page. Whole windows can borrow the input.
        if active.len() == pages[0].num_rows() && (pending.rows + active.len()).is_multiple_of(width) {
            return Ok(Some(pages));
        }
        keyed::select(&pages, active).map(Some)
    }

    fn finish(&self, pending: &mut Pending, domain: &str) -> Result<Pages> {
        let mut batches = pending.finish(domain)?;
        for (name, value) in &self.zeroes {
            let batch = batches.get_mut(name).ok_or_else(|| invalid("missing first key"))?;
            let array = Float64Array::from(vec![*value; batch.num_rows()]);
            *batch = RecordBatch::try_new(batch.schema(), vec![Arc::new(array)]).map_err(runtime)?;
        }
        Ok(batches)
    }
}

fn add(scopes: u64, calls: u64) -> Result<u64> {
    scopes.checked_add(calls).ok_or_else(|| invalid("window count overflow"))
}

pub(super) async fn execute(
    task: Task<'_>,
    inputs: &impl Streams,
    worker: &mut impl WorkerCall,
    output: &mut impl Output,
    domain: &SlotKey,
    keys: usize,
    width: usize,
) -> Result<u64> {
    if width == 0 {
        return Err(invalid("invalid window size"));
    }
    let (side, names): (Vec<_>, Vec<_>) = task
        .operation
        .value_slots()
        .filter(|s| *s != domain)
        .cloned()
        .partition(|s| task.operation.side_slot(s));
    let fields = (0..keys)
        .map(|i| {
            let slot = CallSpec::group_slot(domain, i);
            names
                .binary_search(&slot)
                .ok()
                .filter(|_| task.operation.inputs[&slot].column.is_some())
                .ok_or_else(|| invalid("missing window key"))
        })
        .collect::<Result<Vec<_>>>()?;
    let (shared, charge) = super::read(task, inputs, side.iter()).await?;
    let unit = task.unit()?;
    let mut projection = Projection::open(task, inputs, unit, &names).await?;
    let binding = Binding::new(task.operation)?;
    let mut scope = 0u64;
    let mut total = 0u64;
    let mut pending = Pending::new(inputs.join());
    let mut first = First { deferred: Pending::new(inputs.join()), ..First::default() };
    first.deferred.bytes = charge;
    let prepare = |pending: &mut Pending, first: &First| {
        let mut batches = first.finish(pending, domain)?;
        batches.extend(shared.clone());
        let mut call = binding.projected(batches);
        if !first.key.is_empty() {
            call.window_key = Some(first.key.clone());
        }
        Ok::<_, tl_core::Error>(call)
    };
    while let Some(mut pages) = projection.next().await? {
        total =
            total.checked_add(pages[0].num_rows() as u64).ok_or_else(|| invalid("window length overflow"))?;
        if keys != 0 {
            let Some(chosen) = first.split(&names, &fields, pages, &pending, width)? else { continue };
            pages = chosen;
        }
        let rows = pages[0].num_rows();
        let mut start = 0;
        while start < rows {
            let available = rows - start;
            let full = (pending.rows + available) / width * width;
            let take = if full == 0 { available } else { full - pending.rows };
            if keys != 0 {
                pending.bytes = pending.bytes.saturating_add(take.saturating_mul(64));
            }
            pending.append(&names, &pages, start, take, first.deferred.bytes)?;
            start += take;
            if full > 0 {
                let calls = prepare(&mut pending, &first)?.invoke_at(worker, output, scope).await?;
                scope = add(scope, calls)?;
            }
        }
    }
    super::verify(task, total)?;
    if pending.rows != 0 {
        let calls = prepare(&mut pending, &first)?.invoke_at(worker, output, scope).await?;
        scope = add(scope, calls)?;
    }
    if first.deferred.rows != 0 {
        let mut batches = first.deferred.finish(domain)?;
        batches.extend(shared);
        let calls = binding.projected(batches).invoke_at(worker, output, scope).await?;
        scope = add(scope, calls)?;
    }
    Ok(scope)
}
