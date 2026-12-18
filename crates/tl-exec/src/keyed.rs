//! Offer the first group as soon as its first key is known. A single
//! iterator may keep receiving that key until EOF. Interleaved keys retain
//! encounter order for the same finite grouping used by closed assignments.
use super::{Binding, Pending, key};
use crate::{Output, Projection, Streams, Task, WorkerCall, cursors};
use arrow_array::{RecordBatch, UInt64Array};
use arrow_select::take::take_record_batch;
use futures_core::Stream;
use futures_util::{StreamExt, stream};
use std::sync::{Arc, Mutex};
use tl_core::{Result, invalid, runtime};
use tl_graph::{CallSpec, SlotKey};

struct Partition<S> {
    input: Projection<S>,
    first: Option<Vec<RecordBatch>>,
    names: Vec<SlotKey>,
    keys: usize,
    active: Vec<u8>,
    deferred: Pending,
    eof: bool,
}

fn select(pages: &[RecordBatch], indices: Vec<u64>) -> Result<Vec<RecordBatch>> {
    let rows = UInt64Array::from(indices);
    pages.iter().map(|page| take_record_batch(page, &rows).map_err(runtime)).collect()
}

impl<S: Stream<Item = Result<RecordBatch>> + Send + 'static> Partition<S> {
    async fn pull(&mut self, consume: bool) -> Result<Option<RecordBatch>> {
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
            let columns = pages[..self.keys].iter().map(|p| p.column(0).clone()).collect::<Vec<_>>();
            let mut active = Vec::new();
            let mut other = Vec::new();
            for i in 0..n {
                key(&columns, i, &mut encoded)?;
                if encoded != self.active {
                    other.push(i as u64);
                } else if consume {
                    active.push(i as u64);
                }
            }
            if !other.is_empty() {
                // Detach buffered rows from producer credits before polling
                // again. Include space for the membership indexes at EOF.
                let count = other.len();
                self.deferred.bytes = self.deferred.bytes.saturating_add(count.saturating_mul(64));
                self.deferred.append(&self.names, &select(&pages, other)?, 0, count)?;
            }
            if !active.is_empty() {
                let values = if active.len() == n {
                    pages.into_iter().skip(self.keys).collect()
                } else {
                    select(&pages[self.keys..], active)?
                };
                return cursors::batch(values).map(Some);
            }
        }
        Ok(None)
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
    let mut args = cursors::iterators(call);
    let Some((slot, domain, values)) = args.next() else {
        return Err(invalid("missing keyed iterator"));
    };
    if keys == 0 || keys >= task.operation.inputs.len() || args.next().is_some() || values.is_empty() {
        return Err(invalid("expected one keyed projection"));
    }
    let mut names = (0..keys).map(|i| CallSpec::group_slot(domain, i)).collect::<Vec<_>>();
    names.extend_from_slice(&values);
    let unit = task.units.first().ok_or_else(|| invalid("missing keyed assignment"))?;
    let mut input = Projection::open(task, inputs, unit, &names).await?;
    let Some(first) = input.next().await? else { return Ok(0) };
    let mut header = Pending::default();
    let fields = select(&first[..keys], vec![0])?;
    header.append(&names[..keys], &fields, 0, 1)?;
    let mut active = Vec::new();
    let columns = fields.into_iter().map(|p| p.column(0).clone()).collect::<Vec<_>>();
    key(&columns, 0, &mut active)?;
    let partition = Partition {
        input,
        first: Some(first),
        names,
        keys,
        active,
        deferred: Pending::default(),
        eof: false,
    };
    // Only the active cursor owns the reader during a pull. No mutex is
    // held over an await. Early return transfers the unread suffix back.
    let reader = Arc::new(Mutex::new(Some(partition)));
    let pages = stream::try_unfold(reader.clone(), |reader| async move {
        let mut state =
            reader.lock().map_err(runtime)?.take().ok_or_else(|| invalid("concurrent cursor pull"))?;
        let page = state.pull(true).await?;
        *reader.lock().map_err(runtime)? = Some(state);
        Ok(page.map(|page| (page, reader)))
    })
    .boxed();
    let mut batches = header.finish(domain)?;
    let mut cursors = cursors::Cursors::default();
    cursors.insert(&mut batches, slot, values, pages, None);
    let binding = Binding::new(task.operation)?;
    let mut first = binding.projected(batches);
    first.cursors = cursors;
    let scopes = first.invoke_at(worker, output, 0).await?;
    let mutex = Arc::try_unwrap(reader).map_err(|_| invalid("unreleased keyed cursor"))?;
    let mut state = mutex.into_inner().map_err(runtime)?.ok_or_else(|| invalid("lost keyed cursor"))?;
    state.pull(false).await?;
    if state.deferred.rows == 0 {
        return Ok(scopes);
    }
    let tail = binding.projected(state.deferred.finish(domain)?);
    Ok(scopes + tail.invoke_at(worker, output, scopes).await?)
}
