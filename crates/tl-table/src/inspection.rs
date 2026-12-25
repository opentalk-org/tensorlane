//! A query-only cursor over the immutable block tree. Charge each decoded
//! batch across every physical scan (including repeated self-joins).
use crate::{
    reader::*,
    table::Table,
    tables::{Tables, tables},
};
use std::ops::Range;
use tl_catalog::TableRoot;
use tl_pack::InspectionBudget;

fn seek(tx: &dyn tl_db::Transaction, t: &Table, position: u64) -> Result<Option<u64>> {
    let (mut lo, mut hi, mut budget) = (0, t.root.blocks, 128);
    let mut first = 0;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let mut i = mid;
        loop {
            if i == hi {
                hi = mid;
                break;
            }
            if budget == 0 {
                return Ok(None);
            }
            budget -= 1;
            let b = t.block(tx, i)?;
            if b.rows == 0 {
                i += 1;
                continue;
            }
            if b.start <= position {
                first = i;
                lo = i + 1;
            } else {
                hi = mid;
            }
            break;
        }
    }
    Ok(Some(first))
}

impl<S> Tables<'_, S> {
    pub fn sql_window(
        self,
        root: &str,
        positions: std::ops::RangeInclusive<u64>,
    ) -> Result<Option<Range<u64>>> {
        self.owner.read(|tx, _| {
            let t = Table::open(tx, root)?;
            if positions.is_empty() || t.root.rows == 0 {
                return Ok(Some(0..0));
            }
            let Some(first) = seek(tx, &t, *positions.start())? else { return Ok(None) };
            let Some(last) = seek(tx, &t, *positions.end())? else { return Ok(None) };
            Ok(Some(first..last + 1))
        })
    }

    /// Locate a row position without enumerating earlier pages. Empty
    /// blocks have no ordering key. Bound probes even on heavily deleted data.
    pub fn inspection_page(
        self,
        root: &TableRoot,
        block: u64,
        position: Option<u64>,
    ) -> Result<(Range<u64>, u64)> {
        self.owner.read(|tx, _| {
            let t = Table::open(tx, &root.content)?;
            if t.root != *root || block > root.blocks {
                return Err(Error::PlanStale);
            }
            let mut first = block;
            if let Some(position) = position {
                first = seek(tx, &t, position)?
                    .ok_or_else(|| invalid("too many empty blocks to seek by position"))?;
            }
            let mut end = first;
            let mut rows = 0;
            while end < root.blocks && end - first < 32 && rows < 256 {
                rows += t.block(tx, end)?.rows;
                end += 1;
            }
            Ok((first..end, rows))
        })
    }

    /// The rows of a page's blocks that keep `column` inline, or `None` when
    /// all do. Only a table's blobs are counted in its header; a byte value
    /// moves behind a descriptor by its own size.
    pub fn inline_page(self, root: &str, page: &Range<u64>, column: usize) -> Result<Option<u64>> {
        self.owner.read(|tx, _| {
            let t = Table::open(tx, root)?;
            let mut inline = 0;
            let mut total = 0;
            for index in page.clone() {
                let block = t.block(tx, index)?;
                let ids: Vec<&str> = block.sources(column).iter().map(|id| id.0.as_str()).collect();
                total += block.rows;
                if block.rows > 0 && tx.blob_links(&ids)?.is_empty() {
                    inline += block.rows;
                }
            }
            Ok((inline < total).then_some(inline))
        })
    }
}

impl<S: ObjectStore + Clone + 'static> Tables<'_, S> {
    pub fn inspect_scan(
        self,
        scan: Scan<'_>,
        budget: InspectionBudget,
    ) -> BoxStream<'static, Result<RecordBatch>> {
        let s = self.owner.clone();
        let hold = self.owner.reading();
        let initial = self.owner.read(|tx, _| {
            let hold = hold?;
            let mut t = Table::open(tx, scan.root)?;
            let projection = Projection::bind(&mut t, &scan)?;
            let blocks = budget.selected(t.root.blocks)?;
            // Charge each batch as it arrives. Only a named page sums its
            // block metadata up front; a whole input uses the root count.
            let rows = if blocks == (0..t.root.blocks) {
                t.root.rows
            } else {
                blocks.clone().map(|i| Ok(t.block(tx, i)?.rows)).sum::<Result<u64>>()?
            };
            t.root.blocks = blocks.end;
            let cursor = Cursor { next: blocks.start, ..Default::default() };
            Ok((t, projection, cursor, rows, hold))
        });
        stream::try_unfold(initial, move |state| {
            let (s, budget) = (s.clone(), budget.clone());
            async move {
                let (t, projection, mut cursor, remaining, hold) = state?;
                s.check_grants()?;
                if remaining == 0 {
                    return Ok(None);
                }
                let batch = if projection.requested.is_empty() {
                    count_batch(remaining.min(65_536) as usize)?
                } else {
                    while cursor.buffered.is_empty() && cursor.next < t.root.blocks {
                        tables(&s).fill(&t, &mut cursor, &projection).await?;
                    }
                    let b = cursor.buffered.pop_front().ok_or(Error::PlanStale)?;
                    tables(&s).read_block(&t, b, &projection.requested).await?
                };
                let n = batch.num_rows() as u64;
                budget.charge(128 + n * 24 + batch.get_array_memory_size() as u64)?;
                s.check_grants()?;
                let left = remaining.checked_sub(n).ok_or(Error::PlanStale)?;
                Ok(Some((batch, Ok((t, projection, cursor, left, hold)))))
            }
        })
        .boxed()
    }
}
