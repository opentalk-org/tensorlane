//! Read a single projected slot for an aligned map. Positions in a change
//! page are block-relative. Filtered descendants instead name permanent IDs,
//! which may span several blocks or have gaps after edits.
use super::{Block, Table, edits::ids, positions::Positions, table};
use crate::{Store, db::Transaction};
use arrow_array::{RecordBatch, UInt64Array};
use arrow_select::take::take_record_batch;
use futures::stream::{self, BoxStream, StreamExt};
use std::sync::Arc;
use tl_catalog::TableRoot;
use tl_core::{Error, Result, invalid};
use tl_storage::ObjectStore;
use tl_work::Scan;

pub(super) enum Gather {
    Last,
    Selected(Arc<Positions>),
    Block { index: u64, rows: Arc<[u64]> },
    Ancestor { driver: TableRoot },
}

struct Cursor {
    selected: Option<(Arc<Positions>, u64)>,
    block: u64,
    wanted: Arc<[u64]>,
    offset: usize,
    ancestor: Option<Ancestor>,
}

struct Ancestor {
    driver: Table,
    block: u64,
    remaining: u64,
    consumed: u64,
}

impl Cursor {
    fn open(tx: &dyn Transaction, source: &Table, request: Gather) -> Result<Self> {
        match request {
            Gather::Selected(pages) => Ok(Self {
                selected: Some((pages, 0)),
                block: 0,
                wanted: Arc::default(),
                offset: 0,
                ancestor: None,
            }),
            Gather::Last => {
                let mut block = source.root.blocks;
                let mut wanted = Arc::default();
                if source.root.rows != 0 {
                    // Trailing blocks can be empty after deletes. A sample is
                    // the final live occurrence, independent of physical cuts.
                    loop {
                        block = block.checked_sub(1).ok_or(Error::PlanStale)?;
                        let rows = source.block(tx, block)?.rows;
                        if let Some(last) = rows.checked_sub(1) {
                            wanted = Arc::from([last]);
                            break;
                        }
                    }
                }
                Ok(Self { selected: None, block, wanted, offset: 0, ancestor: None })
            }
            Gather::Block { index, rows } => {
                Ok(Self { selected: None, block: index, wanted: rows, offset: 0, ancestor: None })
            }
            Gather::Ancestor { driver } => {
                let selected = table(tx, &driver.content)?;
                if selected.root != driver || selected.namespace != source.namespace {
                    return Err(invalid("input is outside the driver domain"));
                }
                let ancestor = Ancestor { driver: selected, block: 0, remaining: driver.rows, consumed: 0 };
                Ok(Self {
                    selected: None,
                    block: 0,
                    wanted: Arc::default(),
                    offset: 0,
                    ancestor: Some(ancestor),
                })
            }
        }
    }

    // Refill before advancing the source. A filtered page boundary may
    // fall in the middle of a source block. Read that block only once.
    fn peek(&mut self, tx: &dyn Transaction) -> Result<Option<u64>> {
        if let Some(a) = &mut self.ancestor {
            while self.offset == self.wanted.len() && a.block < a.driver.root.blocks {
                let block = a.driver.block(tx, a.block)?;
                a.block += 1;
                self.wanted = ids(tx, &block)?.into();
                if self.wanted.len() as u64 != block.rows {
                    return Err(Error::PlanStale);
                }
                a.remaining = a.remaining.checked_sub(block.rows).ok_or(Error::PlanStale)?;
                self.offset = 0;
            }
            if self.offset == self.wanted.len() && a.remaining != 0 {
                return Err(Error::PlanStale);
            }
        }
        Ok(self.wanted.get(self.offset).copied())
    }

    fn next(&mut self, tx: &dyn Transaction, source: &Table) -> Result<Option<(Block, UInt64Array, u64)>> {
        if let Some((pages, index)) = &mut self.selected {
            let Some((block, wanted)) = pages.get(tx, *index)? else { return Ok(None) };
            *index += 1;
            self.block = block;
            self.wanted = wanted;
            self.offset = 0;
        }
        while let Some(mut next) = self.peek(tx)? {
            if self.block >= source.root.blocks {
                return Err(invalid("missing ancestor row"));
            }
            let b = source.block(tx, self.block)?;
            self.block += 1;
            if self.ancestor.is_none() {
                self.offset = self.wanted.len();
                if self.wanted.last().is_none_or(|&p| p >= b.rows) {
                    return Err(Error::PlanStale);
                }
                return Ok(Some((b, UInt64Array::from(self.wanted.to_vec()), 0)));
            }
            let ancestor = self.ancestor.as_mut().ok_or(Error::PlanStale)?;
            let start = ancestor.consumed;
            ancestor.consumed = start.checked_add(b.rows).ok_or(Error::PlanStale)?;
            let rows = ids(tx, &b)?;
            let mut selected = Vec::new();
            for (i, &id) in rows.iter().enumerate() {
                if next < id {
                    return Err(invalid("missing ancestor row"));
                }
                if next == id {
                    selected.push(i as u64);
                    self.offset += 1;
                    let Some(wanted) = self.peek(tx)? else { break };
                    next = wanted;
                }
            }
            if !selected.is_empty() {
                return Ok(Some((b, UInt64Array::from(selected), start)));
            }
        }
        Ok(None)
    }
}

impl<S> Store<S> {
    /// Dense capture ordinals account for prior deletes and entirely skipped
    /// blocks. Reuse the same permanent-ID merge as the ordinary map reader.
    pub(super) fn ancestor_positions(
        &self,
        driver: &TableRoot,
        source: &TableRoot,
        limit: usize,
    ) -> Result<Option<Vec<u64>>> {
        if driver.domain == source.domain {
            return Ok(None);
        }
        let count = usize::try_from(driver.rows).map_err(|_| Error::PlanStale)?;
        if count > limit / size_of::<u64>() {
            return Err(invalid("loop capture alignment exceeds capacity"));
        }
        let (table, mut cursor) = self.read(|tx, _| {
            let input = table(tx, &source.content)?;
            if input.root != *source {
                return Err(Error::PlanStale);
            }
            let cursor = Cursor::open(tx, &input, Gather::Ancestor { driver: driver.clone() })?;
            Ok((input, cursor))
        })?;
        let mut out = Vec::with_capacity(count);
        while let Some((_, rows, start)) = self.read(|tx, _| cursor.next(tx, &table))? {
            out.extend(rows.values().iter().map(|n| n + start));
        }
        if out.len() != count {
            return Err(Error::PlanStale);
        }
        Ok(Some(out))
    }
}

impl<S: ObjectStore + Clone + 'static> Store<S> {
    pub(super) fn gather(
        &self,
        scan: Scan<'_>,
        request: Gather,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let guard = self.readers.clone().try_read_owned().map_err(|_| Error::PlanStale)?;
        let (source, cursor) = self.read(|tx, _| {
            let mut source = table(tx, scan.root)?;
            let cursor = Cursor::open(tx, &source, request)?;
            super::reader::Projection::bind(&mut source, &scan)?;
            Ok((source, cursor))
        })?;
        let source = Arc::new(source);
        let store = (*self).clone();
        let projection = scan.projection.to_vec();
        Ok(stream::try_unfold((cursor, guard), move |(mut cursor, guard)| {
            let store = store.clone();
            let t = source.clone();
            let projection = projection.clone();
            async move {
                let Some((block, rows, _)) = store.read(|tx, _| cursor.next(tx, &t))? else {
                    return Ok(None);
                };
                let batch = if projection.is_empty() {
                    super::reader::counts(rows.len())?
                } else {
                    let mut arrays = store.arrays(&block, &projection).await?;
                    super::descriptors::refresh(&store, &mut arrays)?;
                    let batch = super::reader::batch(&t, &projection, arrays)?;
                    take_record_batch(&batch, &rows).map_err(|e| Error::Schema(e.to_string()))?
                };
                store.check_grants()?;
                Ok(Some((batch, (cursor, guard))))
            }
        })
        .boxed())
    }
}
