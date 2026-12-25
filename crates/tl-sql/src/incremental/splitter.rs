//! Cut sorted input cursors into bounded, content-defined key partitions.
//! Contiguous runs from the same sorted batch coalesce into one span so
//! partitions are sliced and hashed with zero copying.
use super::{
    Pages,
    buckets::add_column_slices,
    sorted::{Cursor, Order, Value},
};
use arrow_array::RecordBatch;
use datafusion::execution::memory_pool::MemoryReservation;
use futures::{StreamExt, lock::Mutex, stream};
use std::{collections::VecDeque, sync::Arc};
use tl_core::{Digest, Hash, Result};
use tl_graph::Schema;

/// Expected partition input. Its output usually fits one disk cache entry.
pub(super) const TARGET: usize = 512 << 10;
/// No content cut before this, so tiny keys still form useful partitions.
pub(super) const MIN: usize = TARGET / 8;
/// Forced cut at the next key, and the largest key that is still buffered.
/// A key above this streams through the plan without reuse.
pub(super) const MAX: usize = 4 << 20;

pub(super) type Side = Arc<Mutex<Cursor>>;
type Span = (Arc<RecordBatch>, usize, usize);

pub(super) enum Part {
    /// Zero-copy coalesced slices, one `Vec<RecordBatch>` per side.
    Dense(Vec<Pages>),
    /// One key over [`MAX`]: buffered prefixes, then the rest of the key.
    Hot(Value, Vec<Pages>),
}

/// Key a partition by its exact logical input bytes under the query scope
/// without copying slices.
pub(super) fn prove(scope: &str, fields: &[Schema], sides: Vec<Pages>) -> Result<(Hash, Vec<super::Input>)> {
    let mut digest = Digest::new("sql-key-streamed-v2");
    digest.add(scope.as_bytes());
    let mut inputs = Vec::with_capacity(sides.len());
    for (pages, schema) in sides.into_iter().zip(fields) {
        let rows: u64 = pages.iter().map(|p| p.num_rows() as u64).sum();
        digest.add(&rows.to_le_bytes());
        for col in 0..schema.len() {
            add_column_slices(&mut digest, &pages, col)?;
        }
        inputs.push(stream::iter(pages.into_iter().map(Ok)).boxed());
    }
    Ok((digest.finish(), inputs))
}

pub(super) struct Splitter {
    pub sides: Vec<Side>,
    order: Order,
    ready: VecDeque<Part>,
    buffer: Vec<Vec<Span>>,
    bytes: usize,
    // The last key of the open partition and its bytes over all sides.
    previous: Option<(Value, usize)>,
    reservation: MemoryReservation,
}

impl Splitter {
    pub fn new(sides: Vec<Side>, order: Order, reservation: MemoryReservation) -> Self {
        let buffer = vec![Vec::new(); sides.len()];
        Self { sides, order, ready: VecDeque::new(), buffer, bytes: 0, previous: None, reservation }
    }

    pub async fn next(&mut self) -> Result<Option<Part>> {
        loop {
            if let Some(part) = self.ready.pop_front() {
                return Ok(Some(part));
            }
            let first =
                if self.sides.len() == 1 { self.sides[0].lock().await.next_key().await? } else { None };
            let (value, initial) = if let Some((v, page, start, len, bytes, at_end)) = first {
                (v, Some((page, start, len, bytes, at_end)))
            } else if self.sides.len() == 1 {
                return if self.previous.is_some() { self.close().map(Some) } else { Ok(None) };
            } else {
                let mut next: Option<Value> = None;
                for side in &self.sides {
                    if let Some(value) = side.lock().await.peek().await?
                        && next.as_ref().is_none_or(|n| self.order.cmp(&value, n).is_lt())
                    {
                        next = Some(value);
                    }
                }
                let Some(value) = next else {
                    return if self.previous.is_some() { self.close().map(Some) } else { Ok(None) };
                };
                (value, None)
            };
            if self.cut(&value) {
                let part = self.close()?;
                self.ready.push_back(part);
            }
            self.add(value, initial).await?;
        }
    }

    fn cut(&self, value: &Value) -> bool {
        let Some((previous, previous_bytes)) = &self.previous else { return false };
        // NULL keys form their own partition, as in the dense path.
        let (Some(key), Some(_)) = (value, previous) else { return true };
        if self.bytes >= MAX {
            return true;
        }
        // Cut before a key with probability (bytes of the previous key) /
        // TARGET, so the expected partition holds TARGET bytes whatever the
        // rows per key.
        self.bytes >= MIN
            && (*previous_bytes >= TARGET || key.rank() < (u64::MAX / TARGET as u64) * *previous_bytes as u64)
    }

    async fn add(
        &mut self,
        value: Value,
        initial: Option<(Arc<RecordBatch>, usize, usize, usize, bool)>,
    ) -> Result<()> {
        let marks: Vec<(usize, usize)> =
            self.buffer.iter().map(|b| (b.len(), b.last().map_or(0, |s| s.2))).collect();
        let mut size = 0;
        if let Some((page, start, len, bytes, at_end)) = initial {
            let fits = self.reservation.try_grow(bytes).is_ok();
            push_span(&mut self.buffer[0], page, start, len);
            size = bytes;
            if size > MAX || !fits {
                return self.hot(value, marks);
            }
            if !at_end {
                self.bytes += size;
                self.previous = Some((value, size));
                return Ok(());
            }
        }
        for i in 0..self.sides.len() {
            let mut cursor = self.sides[i].lock().await;
            while let Some((page, start, len, bytes, at_end)) = cursor.next_run(&value).await? {
                // A key that does not fit the pool streams without reuse,
                // like a key over MAX, instead of failing the query.
                let fits = self.reservation.try_grow(bytes).is_ok();
                push_span(&mut self.buffer[i], page, start, len);
                size += bytes;
                if size > MAX || !fits {
                    drop(cursor);
                    return self.hot(value, marks);
                }
                if !at_end {
                    break;
                }
            }
        }
        self.bytes += size;
        self.previous = Some((value, size));
        Ok(())
    }

    /// Emit the open partition before the hot key, then the key itself.
    fn hot(&mut self, value: Value, marks: Vec<(usize, usize)>) -> Result<()> {
        let mut tails = Vec::with_capacity(self.buffer.len());
        for (spans, (mark_vec, mark_last)) in self.buffer.iter_mut().zip(marks) {
            let mut side = Vec::new();
            if mark_vec > 0 && spans[mark_vec - 1].2 > mark_last {
                let extra = spans[mark_vec - 1].2 - mark_last;
                let start = spans[mark_vec - 1].1 + mark_last;
                side.push(spans[mark_vec - 1].0.slice(start, extra));
                spans[mark_vec - 1].2 = mark_last;
            }
            for (page, start, len) in spans.drain(mark_vec..) {
                side.push(page.slice(start, len));
            }
            tails.push(side);
        }
        if self.previous.is_some() {
            let part = self.close()?;
            self.ready.push_back(part);
        }
        self.reset();
        self.ready.push_back(Part::Hot(value, tails));
        Ok(())
    }

    fn close(&mut self) -> Result<Part> {
        let sides = std::mem::replace(&mut self.buffer, vec![Vec::new(); self.sides.len()]);
        self.reset();
        let pages = sides
            .into_iter()
            .map(|spans| spans.into_iter().map(|(page, start, len)| page.slice(start, len)).collect())
            .collect();
        Ok(Part::Dense(pages))
    }

    fn reset(&mut self) {
        self.bytes = 0;
        self.previous = None;
        // Handed to the plan, which reserves what it retains.
        self.reservation.free();
    }

    /// Discard what a plan left unread of a hot key.
    pub async fn skip(&self, value: &Value) -> Result<()> {
        for side in &self.sides {
            let mut cursor = side.lock().await;
            while cursor.next_run(value).await?.is_some() {}
        }
        Ok(())
    }
}

fn push_span(buf: &mut Vec<Span>, page: Arc<RecordBatch>, start: usize, len: usize) {
    if let Some(last) = buf.last_mut()
        && Arc::ptr_eq(&last.0, &page)
        && last.1 + last.2 == start
    {
        last.2 += len;
    } else {
        buf.push((page, start, len));
    }
}
