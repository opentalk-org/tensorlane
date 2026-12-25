//! Finite group inputs. Group membership is independent of page
//! boundaries. The checker derives the expected order from the pinned input,
//! never from the worker terminal or its declared key.
use super::{Join, Output, Read, Streams, Task, WorkerCall, invocation::Binding, projection::check_slot};
use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema};
use futures_util::{StreamExt, future::try_join_all};
use std::collections::HashMap;
use std::sync::{Arc, atomic::AtomicUsize};
use tl_core::{Map, Result, Set, invalid, runtime};
use tl_graph::{Arg, CallSpec, Delivery, InvocationScope, OpKind, Projection, SlotKey};
use tl_work::WorkVolume;

mod backlog;
#[path = "keyed.rs"]
mod keyed;
mod pending;
mod ranks;
pub(super) mod replay;
mod scopes;
use keyed::key;
use pending::{Pending, Retained, overflowed};
#[path = "windows.rs"]
mod windows;

type Pages = Map<SlotKey, RecordBatch>;
const INPUT_BYTES: usize = 128 << 20;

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
    // An open side alone does not make the driving domains live. In that
    // case a ready-order scope still uses their sealed permutations.
    let live = matches!(&task.stage.volume, WorkVolume::Dynamic { blocked_by }
        if call.order != tl_graph::InputOrder::Ready || call.scope == InvocationScope::Global
            || call.participants().any(|d| blocked_by.contains(&task.operation.inputs[d].node)));
    // Stored inputs in canonical order use the same bounded projections as
    // an open parent. A ready-order assignment still needs its permutation.
    let ordered = live || call.order == tl_graph::InputOrder::Input;
    if ordered && let InvocationScope::Window { keys, count } = call.scope {
        let domain = call.participants().next().ok_or_else(|| invalid("window without driver"))?;
        return windows::execute(task, inputs, worker, output, domain, keys as usize, count as usize).await;
    }
    if ordered
        && (live
            || (worker.parallelism() == 1
                && task.operation.hints.get("concurrency").is_none_or(|n| n == "1")))
    {
        let iterators = super::cursors::collections(call);
        match call.scope {
            InvocationScope::Keyed { keys }
                if iterators.clone().any(|(_, _, mode, _)| mode == Delivery::Iterator) =>
            {
                return keyed::execute(task, inputs, worker, output, call, keys as usize).await;
            }
            InvocationScope::Ranks { count: count @ 1..=64, .. } => {
                return ranks::execute(task, inputs, worker, output, call, count as usize).await;
            }
            _ => {}
        }
    }
    let binding = Binding::new(task.operation)?;
    let (batches, cursors) = if live || call.scope == InvocationScope::Global {
        super::cursors::open(task, inputs, call).await?
    } else {
        (read(task, inputs, task.operation.value_slots()).await?.0, Default::default())
    };
    let mut invocation = binding.projected(batches);
    invocation.cursors = cursors;
    if live {
        return invocation.invoke_at(worker, output, 0).await;
    }
    let mut total = 0u64;
    let mut seen = Set::new();
    for domain in call.participants() {
        if seen.insert(domain) {
            let count = rows(invocation.batches(), domain)?;
            total = total.checked_add(count as u64).ok_or_else(|| invalid("group length overflow"))?;
            // Global input streams have already applied their delivery order.
            // Other groups need the original positions to choose memberships.
            if call.scope != InvocationScope::Global
                && call.order == tl_graph::InputOrder::Ready
                && let Some(sequence) = inputs.delivery_order(task.units.first().unwrap(), domain, count)?
            {
                invocation.order.insert(domain.clone(), sequence);
            }
        }
    }
    verify(task, total)?;
    invocation.invoke_at(worker, output, 0).await
}

fn verify(task: Task<'_>, total: u64) -> Result<()> {
    if let WorkVolume::Exact { chunks, rows_upper_bound } = task.stage.volume {
        if chunks != 1 {
            return Err(invalid("expected a closed group assignment"));
        }
        if total != rows_upper_bound {
            return Err(invalid("input lengths differ from assigned collections"));
        }
    }
    Ok(())
}

pub(super) async fn read<'a>(
    task: Task<'_>,
    inputs: &impl Streams,
    names: impl Iterator<Item = &'a SlotKey>,
) -> Result<(Pages, usize)> {
    let remaining = AtomicUsize::new(INPUT_BYTES);
    let packets = try_join_all(names.map(|slot| collect(task, inputs, slot, &remaining))).await?;
    Ok((packets.into_iter().collect(), INPUT_BYTES - remaining.into_inner()))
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
    let mut retained = Retained::new(inputs.join());
    while let Some(page) = stream.next().await {
        let batch = page?;
        check_slot(slot, projected, &batch)?;
        // Space for membership ordinals.
        let ordinals = if projected { 0 } else { batch.num_rows().saturating_mul(64) };
        retained.push(batch, ordinals, remaining)?;
    }
    let batch = retained.finish()?.unwrap_or_else(|| empty(slot, projected));
    Ok((slot.clone(), batch))
}

fn empty(slot: &str, projected: bool) -> RecordBatch {
    RecordBatch::new_empty(Arc::new(if projected {
        Schema::new(vec![Field::new(slot, DataType::Null, true)])
    } else {
        Schema::empty()
    }))
}

pub(super) fn rows(batches: &Pages, domain: &str) -> Result<usize> {
    let batch = batches.get(domain).ok_or_else(|| invalid("missing collection domain"))?;
    if batch.num_columns() != 0 {
        return Err(invalid("expected a domain length"));
    }
    Ok(batch.num_rows())
}

pub(super) fn aligned(value: &Projection, n: usize, batches: &Pages) -> Result<()> {
    let valid = |slot: &SlotKey| batches.get(slot).is_some_and(|b| b.num_columns() == 1 && b.num_rows() == n);
    if !value.slots().all(valid) {
        return Err(invalid("misaligned collection projection"));
    }
    Ok(())
}

pub(super) fn check_sides(call: &CallSpec, batches: &Pages) -> Result<()> {
    for arg in call.args.values() {
        let Arg::Input { delivery, domain, value } = arg else { continue };
        if !delivery.shared() {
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
    pub(super) fn one(&self, ordinal: u64) -> Result<Self> {
        if self.fields == 0 {
            return Ok(Self::default());
        }
        let key = self.keys.get(ordinal as usize).ok_or_else(|| invalid("missing group identity"))?;
        Ok(Self { fields: self.fields, keys: vec![key.clone()] })
    }

    pub(super) fn expected(
        call: &CallSpec,
        batches: &mut Pages,
        cursors: &super::Cursors,
        order: Option<&[&SlotKey]>,
        active: Option<(&Arc<[u8]>, u64)>,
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
            if order.is_none() && !domains.contains(&domain) {
                domains.push(domain);
            }
        }
        let domains = order.unwrap_or(&domains);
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
        if let Some((key, base)) = active {
            // The live partition has already checked each key. Parent ordinals
            // restart per call, window identities continue across calls.
            let n = u32::try_from(rows(batches, first)?).map_err(runtime)?;
            if let Some(ids) = memberships {
                ids.insert((*first).clone(), (0..n).map(|pos| pos / width).collect());
            }
            let count = u64::from(n.div_ceil(width));
            let end = base.checked_add(count).ok_or_else(|| invalid("window count overflow"))?;
            let keys = (base..end).map(|index| (key.clone(), index)).collect();
            return Ok((count, Self { fields, keys }));
        }
        let mut positions = HashMap::<Arc<[u8]>, usize>::new();
        let mut ordered = Vec::<(Arc<[u8]>, u64)>::new();
        let mut buffer = Vec::new();
        for &domain in domains {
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
        if let Some(memberships) = memberships.as_deref_mut()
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
        if let Some(ids) = memberships.and_then(|m| m.get(*first))
            && matches!(call.scope, InvocationScope::Window { .. })
        {
            windows::representatives(batches, first, fields, ids, &keys)?;
        }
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
