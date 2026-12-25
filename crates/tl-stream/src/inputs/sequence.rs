//! A concurrent map forwards each checked result immediately. One reorder
//! buffer restores canonical order, one permutation format serves live and
//! replayed reads.
use crate::feed::Feed;
use arrow_array::RecordBatch;
use futures::{
    StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_graph::InvocationScope;
use tl_pack::OutputFrame;

/// The furthest an arrival can be from its canonical position.
pub const SEQUENCE_WINDOW: u64 = 64;
/// Positions covered by one page of recorded distances.
pub const SEQUENCE_PAGE: u64 = 64 << 10;
const MEMORY: usize = 64 << 20;

#[derive(Default)]
pub struct Sequence {
    pending: Map<u64, (RecordBatch, usize, u64)>,
    ranks: Map<u32, Ranks<RecordBatch>>,
    ranked_bytes: usize,
    bytes: usize,
    next: u64,
    /// Arrivals so far, and their signed distances from canonical order
    /// since the last page boundary. Empty while every arrival is in order.
    pub delivered: u64,
    pub deltas: Vec<u8>,
}

impl Sequence {
    /// Accept one result for input row `parent`.
    pub fn record(&mut self, parent: u64, batch: &RecordBatch) -> Result<()> {
        if parent < self.next
            || parent - self.next >= SEQUENCE_WINDOW
            || self.pending.contains_key(&parent)
            || batch.num_rows() != 1
        {
            return Err(invalid("invalid completion ordinal"));
        }
        let charge = charge(batch);
        self.bytes = self
            .bytes
            .checked_add(charge)
            .filter(|n| *n <= MEMORY)
            .ok_or_else(|| invalid("map reorder capacity exceeded"))?;
        self.pending.insert(parent, (batch.clone(), charge, self.delivered));
        // delivered = next + pending.len() before insertion. There can
        // be at most WINDOW - 1 earlier completions still in flight, so
        // each difference lies in the signed one-byte range.
        let delta = parent.wrapping_sub(self.delivered) as u8;
        if delta != 0 || !self.deltas.is_empty() {
            if self.deltas.is_empty() {
                self.deltas.resize((self.delivered % SEQUENCE_PAGE) as usize, 0);
            }
            self.deltas.push(delta);
        }
        self.delivered += 1;
        Ok(())
    }

    // A window can consume arrivals as soon as the preceding window drains.
    // Later rows already reside in the bounded canonical reorder buffer.
    // Borrow their frames in completion order once that boundary is crossed.
    fn open_window(&self, width: u64) -> impl Iterator<Item = &RecordBatch> {
        let end = self.next.saturating_add(width);
        let mut frames =
            self.pending.range(self.next..end).map(|(_, (batch, _, seq))| (*seq, batch)).collect::<Vec<_>>();
        frames.sort_unstable_by_key(|(seq, _)| *seq);
        frames.into_iter().map(|(_, batch)| batch)
    }

    /// The next result in input order, once it has arrived.
    pub fn pop(&mut self) -> Option<RecordBatch> {
        let (batch, charge, _) = self.pending.remove(&self.next)?;
        self.bytes -= charge;
        self.next += 1;
        Some(batch)
    }
}

/// Completions that arrive together share the buffers of one frame. Each one
/// answers for its own rows, not for the whole frame again.
fn charge(batch: &RecordBatch) -> usize {
    tl_columns::visible_bytes(batch)
        .saturating_add(256)
        .min(batch.get_array_memory_size().saturating_add(256))
}

/// Place each arrival into the earliest unfilled canonical slot of its
/// rank. A downstream round-robin reader can then use its ordinary split.
struct Ranks<T> {
    next: u64,
    pending: Map<u64, T>,
}

impl<T> Ranks<T> {
    fn new(next: u64) -> Self {
        Self { next, pending: Map::new() }
    }

    fn put(&mut self, count: u32, parent: u64, item: T) -> Result<()> {
        let n = u64::from(count);
        if n == 0 {
            return Err(Error::PlanStale);
        }
        let mut delta = (parent % n + n - self.next % n) % n;
        loop {
            if delta >= SEQUENCE_WINDOW {
                return Err(invalid("rank reorder capacity exceeded"));
            }
            let target = self.next.checked_add(delta).ok_or(Error::PlanStale)?;
            if let std::collections::btree_map::Entry::Vacant(slot) = self.pending.entry(target) {
                slot.insert(item);
                return Ok(());
            }
            delta += n;
        }
    }

    /// The next result in input order, once it has arrived.
    pub(crate) fn pop(&mut self) -> Option<T> {
        let value = self.pending.remove(&self.next)?;
        self.next += 1;
        Some(value)
    }
}

pub fn call_permutation(scope: InvocationScope, trace: &[u32]) -> Result<Vec<u32>> {
    match scope {
        InvocationScope::Global => Ok(trace.to_vec()),
        InvocationScope::Window { keys: 0, count: width @ 1.. } => {
            let mut rows = trace.to_vec();
            rows.sort_by_key(|i| i / width);
            Ok(rows)
        }
        InvocationScope::Ranks { count, .. } => {
            let mut ranks = Ranks::new(0);
            let mut rows = Vec::with_capacity(trace.len());
            for &i in trace {
                ranks.put(count, u64::from(i), i)?;
                while let Some(next) = ranks.pop() {
                    rows.push(next);
                }
            }
            if !ranks.pending.is_empty() {
                return Err(Error::PlanStale);
            }
            Ok(rows)
        }
        _ => Err(Error::PlanStale),
    }
}

impl Sequence {
    pub async fn next_frame(
        &mut self,
        frames: &mut BoxStream<'_, Result<OutputFrame>>,
        feed: &Feed,
        check: impl Fn() -> Result<()>,
        mut flush: impl FnMut(&mut Sequence) -> Result<()>,
    ) -> Result<Option<RecordBatch>> {
        let seq = self;
        loop {
            if let Some(batch) = seq.pop() {
                if !seq.pending.is_empty() {
                    for (&scope, port) in &feed.arrival {
                        if let InvocationScope::Window { keys: 0, count: width @ 1.. } = scope
                            && seq.next.is_multiple_of(u64::from(width))
                        {
                            for prior in seq.open_window(u64::from(width)) {
                                feed.send(port, prior).await?;
                            }
                        }
                    }
                }
                feed.push(Some(""), &batch).await?;
                return Ok(Some(batch));
            }
            let frame = frames.try_next().await?.ok_or_else(|| runtime("missing map completion"))?;
            match frame {
                OutputFrame::Closed { scopes } => {
                    if !seq.pending.is_empty()
                        || scopes != seq.next
                        || seq.ranked_bytes != 0
                        || frames.try_next().await?.is_some()
                    {
                        return Err(invalid("incomplete map permutation"));
                    }
                    flush(seq)?;
                    return Ok(None);
                }
                OutputFrame::Batch { batch, port, parent, group: None } if port.is_empty() => {
                    check()?;
                    if let Some(ordinal) = parent {
                        seq.record(ordinal, &batch)?;
                        if seq.delivered.is_multiple_of(SEQUENCE_PAGE) {
                            flush(seq)?;
                        }
                        for (&scope, port) in &feed.arrival {
                            match scope {
                                InvocationScope::Global => feed.send(port, &batch).await?,
                                InvocationScope::Window { keys: 0, count: width @ 1.. } => {
                                    let n = u64::from(width);
                                    if ordinal / n == seq.next / n {
                                        feed.send(port, &batch).await?;
                                    }
                                }
                                InvocationScope::Ranks { count, .. } => {
                                    let ranks =
                                        seq.ranks.entry(count).or_insert_with(|| Ranks::new(seq.next));
                                    ranks.put(count, ordinal, batch.clone())?;
                                    seq.ranked_bytes = seq.ranked_bytes.saturating_add(charge(&batch));
                                    while let Some(item) = ranks.pop() {
                                        seq.ranked_bytes -= charge(&item);
                                        feed.send(port, &item).await?;
                                    }
                                    if seq.ranked_bytes > MEMORY {
                                        return Err(invalid("rank reorder capacity exceeded"));
                                    }
                                }
                                _ => return Err(Error::PlanStale),
                            }
                        }
                    } else {
                        // A synchronous function can have a concurrency hint.
                        if !seq.pending.is_empty() || !seq.deltas.is_empty() || seq.ranked_bytes != 0 {
                            return Err(invalid("untagged concurrent map output"));
                        }
                        seq.ranks.clear();
                        feed.push(None, &batch).await?;
                        feed.push(Some(""), &batch).await?;
                        seq.next += batch.num_rows() as u64;
                        seq.delivered = seq.next;
                        return Ok(Some(batch));
                    }
                }
                OutputFrame::Burst(_) => continue,
                _ => return Err(invalid("unexpected map output")),
            }
        }
    }
}

struct Frame {
    start: u64,
    batch: RecordBatch,
    remaining: usize,
    charge: usize,
}

#[derive(Default)]
struct Cursor {
    next: u64,
    order: std::collections::VecDeque<u64>,
    scanned: u64,
    bytes: usize,
    frames: std::collections::VecDeque<Frame>,
}

pub fn reorder_frames(
    frames: BoxStream<'static, Result<RecordBatch>>,
    rows: u64,
    positions: impl Fn(u64, u64) -> Result<Vec<u64>> + Send + 'static,
) -> BoxStream<'static, Result<RecordBatch>> {
    stream::try_unfold((frames, positions, Cursor::default()), move |(mut frames, positions, mut state)| {
        async move {
            if state.order.is_empty() {
                if state.next == rows {
                    if state.scanned != rows || !state.frames.is_empty() || frames.try_next().await?.is_some()
                    {
                        return Err(Error::PlanStale);
                    }
                    return Ok(None);
                }
                let end = (state.next + 1024).min(rows);
                state.order = positions(state.next, end)?.into();
                state.next = end;
            }
            // Read only until the first missing ordinal. A request can cover
            // many large pages even though the next usable pair fits in RAM.
            let target = state.order[0];
            while state.scanned <= target {
                let batch = frames.try_next().await?.ok_or(Error::PlanStale)?;
                let charge = charge(&batch);
                state.bytes = state
                    .bytes
                    .checked_add(charge)
                    .filter(|n| *n <= MEMORY)
                    .ok_or_else(|| invalid("map replay capacity exceeded"))?;
                let start = state.scanned;
                let remaining = batch.num_rows();
                state.scanned += remaining as u64;
                state.frames.push_back(Frame { start, batch, remaining, charge });
            }
            let mut order = Vec::<(usize, usize)>::new();
            while let Some(&pos) = state.order.front() {
                if pos >= state.scanned {
                    break;
                }
                let i = state
                    .frames
                    .partition_point(|frame| frame.start <= pos)
                    .checked_sub(1)
                    .ok_or(Error::PlanStale)?;
                // Blocks of small and of large files differ in layout.
                let layout = |i: usize| state.frames[i].batch.schema_ref().fields();
                if order.first().is_some_and(|&(first, _)| layout(first) != layout(i)) {
                    break;
                }
                state.order.pop_front();
                let frame = &mut state.frames[i];
                frame.remaining -= 1;
                order.push((i, (pos - frame.start) as usize));
            }
            let mut used = Map::new();
            let mut slices = Vec::new();
            for (i, _) in &mut order {
                *i = *used.entry(*i).or_insert_with(|| {
                    slices.push(&state.frames[*i].batch);
                    slices.len() - 1
                });
            }
            let batch =
                arrow_select::interleave::interleave_record_batch(&slices, &order).map_err(runtime)?;
            state.frames.retain(|frame| {
                if frame.remaining == 0 {
                    state.bytes -= frame.charge;
                }
                frame.remaining != 0
            });
            Ok(Some((batch, (frames, positions, state))))
        }
    })
    .boxed()
}

#[cfg(test)]
#[path = "tests/sequence.rs"]
mod tests;
