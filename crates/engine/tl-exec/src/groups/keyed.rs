//! Offer the first group when the first nonempty domain has a key.
//! Each domain partitions its rows once. List arguments wait for their own
//! EOF. Aligned iterators advance independently over the same membership.
use super::{Binding, Pages, Pending, backlog::Backlog};
use crate::{Output, Streams, Task, WorkerCall, cursors, projection::Projection};
use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use arrow_array::{
    cast::AsArray,
    types::{Float64Type, Int64Type, TimestampMicrosecondType},
};
use arrow_schema::{DataType, TimeUnit};
use arrow_select::take::take_record_batch;
use futures_core::Stream;
use futures_util::future::try_join_all;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use tl_core::{Map, Result, invalid, runtime};
use tl_graph::{CallSpec, Delivery, SlotKey};

struct Partition<S> {
    input: Projection<S>,
    first: Option<Vec<RecordBatch>>,
    names: Vec<SlotKey>,
    keys: usize,
    active: Arc<[u8]>,
    buffered: Arc<Mutex<usize>>,
    deferred: Pending,
    backlog: Option<Backlog>,
    reserved: usize,
    materialized: Option<Pending>,
    queues: Vec<Range<usize>>,
    /// Only a spill needs it: a host without a spool fails there, not here.
    lag: Option<Result<Box<dyn crate::Lag>>>,
    eof: bool,
    total: u64,
}

fn spill(lag: &mut Option<Result<Box<dyn crate::Lag>>>) -> Result<&mut dyn crate::Lag> {
    match lag {
        Some(Ok(lag)) => Ok(lag.as_mut()),
        Some(Err(error)) => Err(error.clone()),
        None => Err(invalid("missing projection spool")),
    }
}

pub(super) fn partition(
    columns: &[ArrayRef],
    first: &mut Arc<[u8]>,
    keep: bool,
    encoded: &mut Vec<u8>,
) -> Result<(Vec<u64>, Vec<u64>)> {
    let mut active = Vec::new();
    let mut other = Vec::new();
    for i in 0..columns[0].len() {
        key(columns, i, encoded)?;
        if first.is_empty() {
            *first = Arc::from(encoded.as_slice());
        }
        if encoded.as_slice() != first.as_ref() {
            other.push(i as u64);
        } else if keep {
            active.push(i as u64);
        }
    }
    Ok((active, other))
}

pub(super) fn select(pages: &[RecordBatch], indices: Vec<u64>) -> Result<Vec<RecordBatch>> {
    let rows = UInt64Array::from(indices);
    pages.iter().map(|page| take_record_batch(page, &rows).map_err(runtime)).collect()
}

pub(super) fn finish(
    pending: &mut Pending,
    domain: &str,
    names: &[SlotKey],
    batches: &mut Pages,
) -> Result<()> {
    if pending.rows == 0 {
        for name in names {
            batches.insert(name.clone(), super::empty(name, true));
        }
    }
    batches.extend(pending.finish(domain)?);
    Ok(())
}

impl<S: Stream<Item = Result<RecordBatch>> + Send + 'static> Partition<S> {
    // All domains share the assignment's input allowance. Detach the
    // retained projections from producer credits before polling again.
    fn retain(&mut self, selected: &[RecordBatch], current: bool) -> Result<()> {
        let n = selected[0].num_rows();
        let pending = if current {
            self.materialized.as_mut().ok_or_else(|| invalid("missing keyed list"))?
        } else {
            &mut self.deferred
        };
        let mut bytes = self.buffered.lock().map_err(runtime)?;
        pending.bytes = bytes.saturating_add(n.saturating_mul(64));
        pending.append(&self.names, selected, 0, n, 0)?;
        *bytes = pending.bytes;
        Ok(())
    }

    /// Rows of later keys. A single domain of iterators spills them past 8 MiB.
    /// Lists and cogroups keep them packed in memory: all domains share
    /// `INPUT_BYTES`, and a group input above it fails instead of growing.
    async fn defer(&mut self, pages: Vec<RecordBatch>) -> Result<()> {
        let bytes =
            pages.iter().fold(self.deferred.bytes, |n, page| n.saturating_add(page.get_array_memory_size()));
        if self.backlog.as_ref().is_none_or(|b| !b.active() && bytes <= 8 << 20) {
            return self.retain(&pages, false);
        }
        let mut pending = Vec::new();
        if !self.backlog.as_ref().unwrap().active() && self.deferred.rows != 0 {
            let mut first = self.deferred.finish("")?;
            pending.push(
                self.names
                    .iter()
                    .map(|name| first.remove(name).ok_or(tl_core::Error::PlanStale))
                    .collect::<Result<Vec<_>>>()?,
            );
            *self.buffered.lock().map_err(runtime)? = self.reserved;
        }
        pending.push(pages);
        for pages in pending {
            let lag = spill(&mut self.lag)?;
            let rest = self.backlog.as_mut().unwrap().enqueue(&pages, self.keys, &self.queues, lag).await?;
            if !rest.is_empty() {
                self.retain(&select(&pages, rest)?, false)?;
            }
        }
        Ok(())
    }

    async fn distribute(&mut self, values: Vec<RecordBatch>, index: usize) -> Result<RecordBatch> {
        if self.queues.len() == 1 {
            return cursors::batch(values);
        }
        let lag = spill(&mut self.lag)?;
        for (i, fields) in self.queues.iter().enumerate() {
            if i != index {
                lag.push(i, cursors::batch(values[fields.clone()].to_vec())?).await?;
            }
        }
        cursors::batch(values[self.queues[index].clone()].to_vec())
    }

    async fn pull(&mut self, requested: Option<usize>) -> Result<Option<RecordBatch>> {
        if let (Some(i), Some(lag)) = (requested, self.lag.as_mut().and_then(|lag| lag.as_mut().ok()))
            && let Some(page) = lag.pop(i).await?
        {
            return Ok(Some(page));
        }
        let mut encoded = Vec::new();
        while !self.eof {
            let pages = if let Some(first) = self.first.take() {
                first
            } else if let Some(next) = self.input.next().await? {
                next
            } else {
                self.eof = true;
                break;
            };
            let n = pages[0].num_rows();
            self.total = self.total.checked_add(n as u64).ok_or_else(|| invalid("group length overflow"))?;
            let columns = pages[..self.keys].iter().map(|p| p.column(0).clone()).collect::<Vec<_>>();
            let keep = requested.is_some() || self.materialized.is_some();
            let (active, other) = partition(&columns, &mut self.active, keep, &mut encoded)?;
            if !other.is_empty() {
                self.defer(select(&pages, other)?).await?;
            }
            if !active.is_empty() {
                if let Some(index) = requested {
                    let values = if active.len() == n && self.queues.len() == 1 {
                        pages.into_iter().skip(self.keys).collect()
                    } else {
                        select(&pages[self.keys..], active)?
                    };
                    return self.distribute(values, index).await.map(Some);
                }
                self.retain(&select(&pages, active)?, true)?;
            }
        }
        Ok(None)
    }
}

impl<S: Stream<Item = Result<RecordBatch>> + Send + 'static> cursors::Partition for Partition<S> {
    async fn next(&mut self, index: usize) -> Result<Option<RecordBatch>> {
        self.pull(Some(index)).await
    }
}

pub(super) async fn execute(
    task: Task<'_>,
    inputs: &impl Streams,
    worker: &mut impl WorkerCall,
    output: &mut impl Output,
    call: &CallSpec,
    keys: usize,
) -> Result<u64> {
    if keys == 0 || keys >= task.operation.inputs.len() {
        return Err(invalid("invalid keyed projection"));
    }
    let unit = task.unit()?;
    let sides = task.operation.inputs.keys().filter(|s| task.operation.side_slot(s));
    let (shared, charge) = super::read(task, inputs, sides).await?;
    let mut header = shared.clone();
    let mut cursors = cursors::Cursors::default();
    let mut active = Arc::<[u8]>::default();
    let buffered = Arc::new(Mutex::new(charge));
    let binding = Binding::new(task.operation)?;
    let mut args = Map::new();
    let mut order = Vec::new();
    for (slot, domain, delivery, values) in cursors::collections(call) {
        if values.is_empty() {
            return Err(invalid("empty keyed projection"));
        }
        args.entry(domain)
            .or_insert_with(|| {
                order.push(domain);
                Vec::new()
            })
            .push((slot, delivery, values));
    }
    let mut partitions = Vec::new();
    for &domain in binding.domains.as_ref().unwrap_or(&order) {
        let arguments = args.remove(domain).ok_or_else(|| invalid("unknown keyed domain"))?;
        let mut names = (0..keys).map(|i| CallSpec::group_slot(domain, i)).collect::<Vec<_>>();
        let mut queues = Vec::new();
        let material = arguments.iter().any(|(_, mode, _)| *mode == Delivery::List);
        for (_, _, values) in &arguments {
            let begin = names.len() - keys;
            names.extend_from_slice(values);
            if !material {
                queues.push(begin..begin + values.len());
            }
        }
        // Only the first nonempty domain supplies the key marker. A list
        // supplies actual rows, so it never needs a synthetic marker.
        let mut input = Projection::open(task, inputs, unit, &names).await?;
        let first = if active.is_empty() { input.next().await? } else { None };
        let mut marker = Pending::default();
        if let Some(pages) = &first {
            let fields = select(&pages[..keys], vec![0])?;
            if !material {
                marker.append(&names[..keys], &fields, 0, 1, 0)?;
            }
            let columns = fields.into_iter().map(|p| p.column(0).clone()).collect::<Vec<_>>();
            let mut encoded = Vec::new();
            key(&columns, 0, &mut encoded)?;
            active = encoded.into();
        }
        if !material {
            finish(&mut marker, domain, &names[..keys], &mut header)?;
        }
        let backlog = order.len() == 1 && !material;
        let mut partition = Partition {
            input,
            first,
            names,
            keys,
            active: active.clone(),
            buffered: buffered.clone(),
            deferred: Pending::new(inputs.join()),
            backlog: backlog.then(Backlog::default),
            reserved: charge,
            materialized: material.then(|| Pending::new(inputs.join())),
            lag: (backlog || queues.len() > 1).then(|| inputs.spool(order.len())),
            queues,
            eof: active.is_empty(),
            total: 0,
        };
        partitions.push(async move {
            if material {
                partition.pull(None).await?;
            }
            Ok::<_, tl_core::Error>((domain, arguments, partition))
        });
    }
    if active.is_empty() {
        super::verify(task, 0)?;
        return Ok(0);
    }
    let mut readers = Vec::new();
    for (domain, arguments, mut partition) in try_join_all(partitions).await? {
        let list = partition.materialized.take();
        if let Some(mut rows) = list {
            finish(&mut rows, domain, &partition.names, &mut header)?;
        }
        let live = !partition.queues.is_empty();
        let reader = Arc::new(Mutex::new(Some(partition)));
        if live {
            for (index, (slot, _, names)) in arguments.into_iter().enumerate() {
                let pages = cursors::projection(reader.clone(), index);
                cursors.insert(&mut header, slot, names, pages, None);
            }
        }
        readers.push((domain, reader));
    }
    let mut first = binding.projected(header);
    first.cursors = cursors;
    let mut scopes = first.invoke_at(worker, output, 0).await?;
    let tails = try_join_all(readers.into_iter().map(|(domain, reader)| async move {
        let mut state = cursors::release(reader)?;
        if let Some(Ok(lag)) = &mut state.lag {
            for i in 0..state.queues.len() {
                lag.discard(i);
            }
        }
        state.pull(None).await?;
        Ok::<_, tl_core::Error>((
            domain,
            state.names,
            state.deferred,
            state.total,
            // An active backlog has already spilled, so its spool is open.
            state.backlog.filter(Backlog::active).zip(state.lag.and_then(Result::ok)),
        ))
    }))
    .await?;
    let count = tails.iter().try_fold(0u64, |sum, (_, _, _, n, _)| {
        sum.checked_add(*n).ok_or_else(|| invalid("group length overflow"))
    })?;
    super::verify(task, count)?;
    let packed = tails.iter().any(|(_, _, pending, _, _)| pending.rows != 0);
    let mut batches = shared.clone();
    for (domain, names, mut pending, _, backlog) in tails {
        if let Some((groups, lag)) = backlog {
            scopes = groups.drain(lag, &binding, &shared, scopes, worker, output).await?;
        }
        finish(&mut pending, domain, &names, &mut batches)?;
    }
    if !packed {
        return Ok(scopes);
    }
    let tail = binding.projected(batches);
    let calls = tail.invoke_at(worker, output, scopes).await?;
    scopes.checked_add(calls).ok_or_else(|| invalid("group count overflow"))
}

// Group identity includes the values in chain order with type tags and
// fixed-width lengths. Canonicalize signed zero before equality and hashing.
pub(crate) fn key(columns: &[ArrayRef], i: usize, out: &mut Vec<u8>) -> Result<()> {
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
