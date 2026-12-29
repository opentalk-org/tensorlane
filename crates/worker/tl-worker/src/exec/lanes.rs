//! One scan for all slots that read the same rows, instead of one for each.
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::{RecordBatch, UInt32Array};
use arrow_schema::{Field, Schema};
use arrow_select::take::take_record_batch;
use futures_util::{StreamExt, stream};
use tl_columns::count_batch;
use tl_core::{Map, Result, invalid, runtime};
use tl_graph::SlotKey;
use tl_mesh::{Credit, Overflow, PartitionSpool, PayloadRef, SpoolConfig, SpoolCursor, SpoolFrame};
use tl_objects::Tally;
use tokio::sync::Mutex;
use tokio::task::JoinSet;

use super::budget::Share;
use super::source::Pages;

/// What a slot reads of a page.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Part {
    /// Only its number of rows.
    Count,
    Column(usize),
    /// `_pos` and `_id`, which start at this column.
    Identity(usize),
}

pub(super) type Slots = Vec<(SlotKey, Part)>;

/// The page of one slot, whose column carries the name of the slot.
pub(super) fn slot_page(slot: &str, part: Part, page: &RecordBatch) -> Result<RecordBatch> {
    let column = match part {
        Part::Count => return count_batch(page.num_rows()),
        Part::Identity(first) => return page.project(&[first, first + 1]).map_err(runtime),
        Part::Column(column) => column,
    };
    let field: Field = page.schema_ref().field(column).clone().with_name(slot);
    RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![page.column(column).clone()])
        .map_err(runtime)
}

/// Keeps the rows at increasing `positions` of a stream.
pub(super) struct Selection {
    positions: Arc<[u64]>,
    next: usize,
    seen: u64,
}

impl Selection {
    pub fn new(positions: Arc<[u64]>) -> Self {
        Self { positions, next: 0, seen: 0 }
    }

    fn apply(&mut self, page: RecordBatch) -> Result<RecordBatch> {
        let start = self.seen;
        self.seen += page.num_rows() as u64;
        let rest = &self.positions[self.next..];
        let rows = &rest[..rest.partition_point(|&position| position < self.seen)];
        self.next += rows.len();
        if page.num_columns() == 0 || rows.len() == page.num_rows() {
            return Ok(page.slice(0, rows.len()));
        }
        // A page has far fewer than 2^32 rows.
        let indices = UInt32Array::from_iter_values(rows.iter().map(|row| (row - start) as u32));
        take_record_batch(&page, &indices).map_err(runtime)
    }

    fn finish(&self) -> Result<()> {
        let complete = self.next == self.positions.len();
        if complete { Ok(()) } else { Err(invalid("a selected row lies behind the end of the input")) }
    }
}

struct State {
    pages: Option<Pages>,
    selection: Option<Selection>,
    queues: Map<SlotKey, VecDeque<RecordBatch>>,
}

/// Slots that advance together. Whichever is polled first reads the next page for all of them, so at most
/// one page waits in each queue.
pub(super) struct Lane {
    slots: Slots,
    state: Mutex<State>,
    /// Rows after the selection.
    rows: AtomicU64,
}

impl Lane {
    pub fn new(slots: Slots, pages: Pages, selection: Option<Selection>) -> Arc<Self> {
        let queues = slots.iter().map(|(slot, _)| (slot.clone(), VecDeque::new())).collect();
        let state = Mutex::new(State { pages: Some(pages), selection, queues });
        Arc::new(Self { slots, state, rows: AtomicU64::new(0) })
    }

    pub fn rows(&self) -> u64 {
        self.rows.load(Ordering::Relaxed)
    }

    pub fn stream(self: &Arc<Self>, slot: SlotKey) -> Pages {
        stream::try_unfold((self.clone(), slot), |(lane, slot)| async move {
            let page = lane.next(&slot).await?;
            Ok(page.map(|page| (page, (lane, slot))))
        })
        .boxed()
    }

    async fn next(&self, slot: &str) -> Result<Option<RecordBatch>> {
        let mut state = self.state.lock().await;
        loop {
            let State { pages, selection, queues } = &mut *state;
            if let Some(page) = queues.get_mut(slot).and_then(VecDeque::pop_front) {
                return Ok(Some(page));
            }
            let Some(source) = pages else { return Ok(None) };
            let Some(page) = source.next().await else {
                *pages = None;
                selection.as_ref().map_or(Ok(()), Selection::finish)?;
                continue;
            };
            let page = match selection {
                Some(selection) => selection.apply(page?)?,
                None => page?,
            };
            self.rows.fetch_add(page.num_rows() as u64, Ordering::Relaxed);
            for (slot, part) in &self.slots {
                let page = slot_page(slot, *part, &page)?;
                queues.entry(slot.clone()).or_default().push_back(page);
            }
        }
    }
}

/// Slots that advance on their own but share a stream that can be read only once. What the slower ones have
/// not read yet overflows to disk.
pub(super) struct Fan {
    slots: Slots,
    spool: PartitionSpool,
    /// Stops with the last reader.
    _pump: JoinSet<()>,
}

/// Closes on drop, so that the pump does not wait for a reader that left.
struct Reader(Option<SpoolCursor>);

impl Drop for Reader {
    fn drop(&mut self) {
        if let Some(cursor) = self.0.take() {
            // Fails only after the spool failed, and then nobody waits.
            let _ = cursor.close();
        }
    }
}

impl Fan {
    pub fn new(slots: Slots, mut pages: Pages, dir: PathBuf, share: Share) -> Result<Arc<Self>> {
        let spool = PartitionSpool::new(SpoolConfig {
            partitions: 1,
            consumers: slots.len() as u32,
            ram: Credit { frames: u64::from(u16::MAX), bytes: share.ram.max(1) },
            overflow: Overflow::Local { dir, max_bytes: share.disk },
        })?;
        let (target, mut pump) = (spool.clone(), JoinSet::new());
        pump.spawn(Tally::carry(async move {
            for seq in 0.. {
                let next = pages.next().await;
                let last = next.is_none();
                let page = next.unwrap_or_else(|| count_batch(0));
                let pushed = match page {
                    Ok(page) => {
                        target.push(0, SpoolFrame { seq, payload: PayloadRef::Batch(page), last }).await
                    }
                    Err(error) => Err(error),
                };
                if let Err(error) = pushed {
                    target.fail(error);
                    return;
                }
                if last {
                    return;
                }
            }
        }));
        Ok(Arc::new(Self { slots, spool, _pump: pump }))
    }

    pub fn stream(self: &Arc<Self>, slot: &str) -> Result<Pages> {
        let index = self.slots.iter().position(|(name, _)| name == slot);
        let index = index.ok_or_else(|| invalid(format!("the input {slot} is read by nobody")))?;
        let (slot, part) = self.slots[index].clone();
        let reader = Reader(Some(self.spool.cursor(0, index as u32, 0)?));
        let start = (self.clone(), reader, slot, part);
        Ok(stream::try_unfold(start, |(fan, mut reader, slot, part)| async move {
            let Some(cursor) = &mut reader.0 else { return Ok(None) };
            let Some(SpoolFrame { seq, payload, last }) = cursor.next().await? else { return Ok(None) };
            cursor.ack(seq + 1)?;
            let PayloadRef::Batch(page) = payload else { return Err(invalid("expected rows in the spool")) };
            if last {
                return Ok(None);
            }
            let page = slot_page(&slot, part, &page)?;
            Ok(Some((page, (fan, reader, slot, part))))
        })
        .boxed())
    }
}
