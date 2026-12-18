//! A query-only cursor over the immutable block tree. Charge before fetching
//! ranges, across every physical scan (including repeated self-joins).
use super::*;
use std::{
    ops::Range,
    sync::atomic::{AtomicU64, Ordering},
};
use tl_catalog::TableRoot;

#[derive(Clone)]
pub(crate) struct InspectionBudget {
    blocks: Option<Range<u64>>,
    remaining: Arc<AtomicU64>,
}

impl InspectionBudget {
    pub(crate) fn new(blocks: Option<Range<u64>>) -> Self {
        Self { blocks, remaining: Arc::new(AtomicU64::new(32 << 20)) }
    }

    fn charge(&self, bytes: u64) -> Result<()> {
        self.remaining
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| left.checked_sub(bytes))
            .map_err(|_| invalid("inspection exceeds 32 MiB of projected data, select fewer columns"))?;
        Ok(())
    }
}

impl<S> Store<S> {
    /// Locate a row position without enumerating earlier pages. Empty
    /// blocks have no ordering key. Bound probes even on heavily deleted data.
    pub fn inspection_page(
        &self,
        root: &TableRoot,
        block: u64,
        position: Option<u64>,
    ) -> Result<(Range<u64>, u64)> {
        self.read(|tx, _| {
            let t = table(tx, &root.content)?;
            if t.root != *root || block > root.blocks {
                return Err(Error::PlanStale);
            }
            let mut first = block;
            if let Some(position) = position {
                let (mut lo, mut hi, mut budget) = (0, root.blocks, 128);
                first = 0;
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    let mut i = mid;
                    loop {
                        if i == hi {
                            hi = mid;
                            break;
                        }
                        if budget == 0 {
                            return Err(invalid("too many empty blocks to seek by position"));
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
}

impl<S: ObjectStore + Clone + 'static> Store<S> {
    pub(crate) fn inspect_scan(
        &self,
        scan: Scan<'_>,
        budget: InspectionBudget,
    ) -> BoxStream<'static, Result<RecordBatch>> {
        let s = self.clone();
        let initial=self.read(|tx,_| {
            let hold=self.readers.clone().try_read_owned().map_err(|_| Error::PlanStale)?;
            let mut t=table(tx,scan.root)?;
            let projection=Projection::bind(&mut t,&scan)?;
            let blocks=budget.blocks.clone().unwrap_or(0..t.root.blocks);
            if blocks.end>t.root.blocks {return Err(Error::PlanStale)}
            if blocks.end.saturating_sub(blocks.start)>4096 || (budget.blocks.is_none() && t.root.rows>100_000) {
                return Err(invalid("interactive SQL limited to 100,000 rows and 4,096 blocks per input, use paged inspection or tl sql"))
            }
            let physical=projection.physical.as_deref().unwrap_or(&projection.requested);
            let mut rows=0;
            for index in blocks.clone() {
                let b=t.block(tx,index)?;
                rows+=b.rows;
                // Include block/identity overhead even for metadata projections.
                budget.charge(128 + b.rows*24)?;
                for &i in physical {
                    budget.charge(location(tx,&b.columns[i])?.len)?;
                }
            }
            t.root.blocks=blocks.end;
            let cursor=Cursor {next:blocks.start,..Default::default()};
            Ok((t,projection,cursor,rows,hold))
        });
        stream::try_unfold(initial, move |state| {
            let s = s.clone();
            async move {
                let (t, projection, mut cursor, remaining, hold) = state?;
                s.check_grants()?;
                if remaining == 0 {
                    return Ok(None);
                }
                let batch = if projection.requested.is_empty() {
                    counts(remaining.min(65_536) as usize)?
                } else {
                    while cursor.buffered.is_empty() && cursor.next < t.root.blocks {
                        s.fill(&t, &mut cursor, &projection).await?;
                    }
                    let b = cursor.buffered.pop_front().ok_or(Error::PlanStale)?;
                    s.read_block(&t, b, &projection.requested).await?
                };
                s.check_grants()?;
                let left = remaining.checked_sub(batch.num_rows() as u64).ok_or(Error::PlanStale)?;
                Ok(Some((batch, Ok((t, projection, cursor, left, hold)))))
            }
        })
        .boxed()
    }
}
