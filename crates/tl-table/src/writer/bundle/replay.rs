//! Preserve every untouched child's order, value and ID. A changed emission
//! count shifts subsequent physical cuts. Reuse an aligned span directly,
//! otherwise feed just its old pieces through the ordinary dense writer.
use crate::{
    table::{BLOCK_ROWS, Table},
    tables::tables,
    writer::{
        Ranges,
        buffer::Retained,
        bundle::{Leg, Parents, WriteUnit},
        routes::Routes,
    },
};
use std::{
    ops::Range,
    sync::{Arc, Weak},
};
use tl_catalog::Completion;
use tl_core::{Error, Map, Result};
use tl_db::Transaction;
use tl_owner::Owner;
use tl_storage::ObjectStore;

struct Source {
    offsets: Ranges,
    table: Table,
    current: Weak<Retained>,
    ids: Option<(u64, Vec<u8>)>,
    cached: Option<Arc<Retained>>,
    allowance: usize,
}

pub(super) struct Replay {
    sources: Map<String, Source>,
    routes: Option<Routes>,
    pub(super) scopes: u64,
}

const WIDTH: u64 = BLOCK_ROWS as u64;
impl Replay {
    pub(crate) fn open(
        tx: &dyn Transaction,
        prior: &Completion,
        pending: &mut Parents,
        reuse: bool,
    ) -> Result<Self> {
        if prior.ports.keys().ne(pending.legs.keys())
            || prior.coverage.routes.is_some() != pending.tags.is_some()
        {
            return Err(Error::PlanStale);
        }
        let mut sources = Map::new();
        for (port, leg) in &mut pending.legs {
            let root = &prior.ports[port];
            let t = Table::open(tx, &root.content)?;
            if &t.root != root
                || t.root.blocks != t.root.rows.div_ceil(WIDTH)
                || t.next_id != root.rows
                || !t.inline_rows.is_empty()
                || !t.keys.0.is_empty()
            {
                return Err(Error::PlanStale);
            }
            let offsets = Ranges::open(tx, prior, port)?;
            if reuse {
                leg.offsets.seed(offsets.pages().ok_or(Error::PlanStale)?);
                leg.buffer.seed(t.clone())?;
                leg.children
                    .as_mut()
                    .ok_or(Error::PlanStale)?
                    .seed(t.identities.clone().ok_or(Error::PlanStale)?, t.root.blocks);
            }
            sources.insert(
                port.clone(),
                Source {
                    offsets,
                    table: t,
                    current: Weak::new(),
                    ids: None,
                    cached: None,
                    allowance: 32 * crate::writer::bundle::MIB / prior.ports.len(),
                },
            );
        }
        let routes = pending.tags.as_ref().map(|_| Routes::open(tx, prior)).transpose()?;
        Ok(Self { sources, routes, scopes: prior.coverage.scopes })
    }

    pub(crate) async fn copy<S: ObjectStore>(
        &mut self,
        store: &Owner<S>,
        unit: &WriteUnit,
        pending: &mut Parents,
        parents: Range<u64>,
        reuse: bool,
        active: &(dyn Fn() -> Result<()> + Sync),
    ) -> Result<()> {
        if parents.is_empty() {
            return Ok(());
        }
        if parents.end > self.scopes {
            return Err(Error::PlanStale);
        }
        let mut unchanged = reuse && self.routes.is_none();
        let mut ranges = Vec::with_capacity(self.sources.len());
        for (source, leg) in self.sources.values_mut().zip(pending.legs.values()) {
            let start = source.offsets.offset(store, parents.start)?;
            source.offsets.seek(store, parents.start)?;
            unchanged &= start == leg.buffer.total;
            ranges.push(start..start);
        }
        let mut counts = vec![0u64; self.sources.len()];
        let mut p = parents.start;
        const PAGE: u64 = (tl_owner::MAX_PAGE / 8) as u64;
        let boundary = parents.end / PAGE * PAGE;
        while p < parents.end {
            // Complete order pages still name the same children if every
            // preceding replacement restored the original cumulative count.
            if unchanged && p.is_multiple_of(PAGE) && p < boundary {
                for ((source, leg), span) in
                    self.sources.values_mut().zip(pending.legs.values_mut()).zip(&mut ranges)
                {
                    leg.offsets.skip(p, boundary)?;
                    span.end = source.offsets.offset(store, boundary)?;
                    source.offsets.seek(store, boundary)?;
                }
                p = boundary;
                continue;
            }
            if p.is_multiple_of(WIDTH) {
                active()?;
                tokio::task::yield_now().await;
            }
            for (i, (source, leg)) in self.sources.values_mut().zip(pending.legs.values_mut()).enumerate() {
                let span = source.offsets.next(store)?;
                ranges[i].end = span.end;
                counts[i] = span.end - span.start;
                let end = leg.buffer.total.checked_add(span.end - ranges[i].start).ok_or(Error::PlanStale)?;
                leg.offsets.end(end);
                if leg.offsets.full() {
                    store.write(|tx, _| leg.offsets.flush(tx))?;
                }
            }
            if let Some(tags) = &mut pending.tags {
                let routes = self.routes.as_mut().ok_or(Error::PlanStale)?;
                if p == parents.start {
                    routes.seek(
                        ranges
                            .iter()
                            .map(|r| r.start)
                            .try_fold(0u64, u64::checked_add)
                            .ok_or(Error::PlanStale)?,
                    )?;
                }
                let total =
                    counts.iter().copied().try_fold(0u64, u64::checked_add).ok_or(Error::PlanStale)?;
                for j in 0..total {
                    if j.is_multiple_of(WIDTH) {
                        active()?;
                    }
                    let tag = routes.next(store)?;
                    counts[tag] = counts[tag].checked_sub(1).ok_or(Error::PlanStale)?;
                    tags.append(store, tag, 1)?;
                }
            }
            p += 1;
        }
        let mut available = pending.available();
        for ((source, leg), span) in self.sources.values_mut().zip(pending.legs.values_mut()).zip(ranges) {
            leg.buffer.limit = available + leg.buffer.bytes;
            if pending.metadata_only {
                source.copy_ids(store, leg, span, active)?;
            } else {
                source.copy(store, unit, leg, span, reuse, active).await?;
            }
            available = leg.buffer.limit.checked_sub(leg.buffer.bytes).ok_or(Error::PlanStale)?;
        }
        Ok(())
    }

    pub(crate) fn finish<S>(self, store: &Owner<S>) -> Result<()> {
        let mut total = 0u64;
        for mut source in self.sources.into_values() {
            source.offsets.seek(store, self.scopes)?;
            source.offsets.finish()?;
            total = total.checked_add(source.table.root.rows).ok_or(Error::PlanStale)?;
        }
        if let Some(mut routes) = self.routes {
            routes.seek(total)?;
            routes.finish()?;
        }
        Ok(())
    }
}

impl Source {
    // Joined workers assemble the actual blocks. Only the authenticated
    // parent order and child identity tree are replayed by the owner.
    fn copy_ids<S>(
        &mut self,
        store: &Owner<S>,
        leg: &mut Leg,
        mut span: Range<u64>,
        active: &(dyn Fn() -> Result<()> + Sync),
    ) -> Result<()> {
        let ids = leg.children.as_mut().ok_or(Error::PlanStale)?;
        while !span.is_empty() {
            active()?;
            let index = span.start / WIDTH;
            if self.ids.as_ref().is_none_or(|(n, _)| *n != index) {
                let tree = self.table.identities.as_ref().ok_or(Error::PlanStale)?;
                self.ids =
                    Some((index, store.read(|tx, _| tl_owner::load_page_bytes(tx, &tree.at(tx, index)?))?));
            }
            let start = (span.start % WIDTH) as usize;
            let n = (BLOCK_ROWS - start).min((span.end - span.start) as usize);
            let (_, page) = self.ids.as_ref().unwrap();
            ids.copy(store, page.get(start * 16..(start + n) * 16).ok_or(Error::PlanStale)?)?;
            leg.buffer.total = leg.buffer.total.checked_add(n as u64).ok_or(Error::PlanStale)?;
            span.start += n as u64;
        }
        Ok(())
    }

    async fn copy<S: ObjectStore>(
        &mut self,
        store: &Owner<S>,
        unit: &WriteUnit,
        leg: &mut Leg,
        mut span: Range<u64>,
        reuse: bool,
        active: &(dyn Fn() -> Result<()> + Sync),
    ) -> Result<()> {
        let ids = leg.children.as_mut().ok_or(Error::PlanStale)?;
        while !span.is_empty() {
            active()?;
            let start = span.start;
            if reuse && start == leg.buffer.total && start.is_multiple_of(WIDTH) {
                let blocks = (span.end - start) / WIDTH;
                if blocks > 0 {
                    leg.buffer.skip(store, blocks).await?;
                    ids.skip(blocks)?;
                    span.start += blocks * WIDTH;
                    continue;
                }
            }
            let index = start / WIDTH;
            let cached = if let Some(held) = self.current.upgrade().filter(|held| held.index == index) {
                held
            } else {
                self.cached = None;
                let (block, children) = store.read(|tx, _| {
                    let tree = self.table.identities.as_ref().ok_or(Error::PlanStale)?;
                    Ok((self.table.block(tx, index)?, tl_owner::load_page_bytes(tx, &tree.at(tx, index)?)?))
                })?;
                let projection = (0..self.table.schema.len()).collect::<Vec<_>>();
                let arrays = tables(store).arrays(&block, &projection).await?;
                let batch = tl_columns::project_batch(&self.table.schema, &projection, arrays)?;
                if children.len() != batch.num_rows() * 16 {
                    return Err(Error::PlanStale);
                }
                let held = Arc::new(Retained { index, batch, ids: children, block });
                self.current = Arc::downgrade(&held);
                // Across every idle sibling cache, each immutable view may
                // retain 32 MiB. Larger batches can be reused only while
                // the output buffer holds and charges the same allocation.
                if held.batch.get_array_memory_size().saturating_add(held.ids.capacity()) <= self.allowance {
                    self.cached = Some(held.clone());
                }
                held
            };
            let offset = (start % WIDTH) as usize;
            let n = ((span.end - start) as usize).min(BLOCK_ROWS - offset);
            if offset + n > cached.batch.num_rows() {
                return Err(Error::PlanStale);
            }
            ids.copy(store, &cached.ids[offset * 16..(offset + n) * 16])?;
            // A slice keeps the entire cached allocation alive. The output
            // buffer charges each allocation once per block it references.
            leg.buffer.replay(unit, store, &cached, offset..offset + n).await?;
            span.start += n as u64;
        }
        Ok(())
    }
}
