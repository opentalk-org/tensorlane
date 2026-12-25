//! Read a single projected slot for an aligned map. Positions in a change
//! page are block-relative. Filtered descendants instead name permanent IDs,
//! which may span several blocks or have gaps after edits.
use crate::{
    positions::Positions,
    table::{Block, Table},
    tables::{Tables, tables},
    writer::{Layout, Parent, WriteUnit},
};
use arrow_array::{RecordBatch, UInt64Array};
use arrow_select::take::take_record_batch;
use futures::stream::{self, BoxStream, StreamExt};
use std::sync::Arc;
use tl_catalog::TableRoot;
use tl_core::{Error, Result, invalid};
use tl_db::Transaction;
use tl_owner::Owner;
use tl_storage::ObjectStore;
use tl_work::Scan;

pub enum Gather {
    Last,
    Selected(Arc<Positions>),
    Block {
        index: u64,
        rows: Arc<[u64]>,
    },
    /// Rows of `driver`, all or the selected ones, in the table that it filters.
    Ancestor {
        driver: TableRoot,
        selected: Option<Arc<Positions>>,
    },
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
    selected: Option<Arc<Positions>>,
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
            Gather::Ancestor { driver, selected } => {
                let table = Table::open(tx, &driver.content)?;
                if table.root != driver || table.namespace != source.namespace {
                    return Err(invalid("input is outside the driver domain"));
                }
                let remaining = selected.as_ref().map_or(driver.rows, |pages| pages.rows);
                let ancestor = Ancestor { driver: table, selected, block: 0, remaining, consumed: 0 };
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
            while self.offset == self.wanted.len() && a.remaining != 0 {
                // `block` counts the pages of a selection, else the blocks.
                let page = match &a.selected {
                    Some(pages) => Some(pages.get(tx, a.block)?.ok_or(Error::PlanStale)?),
                    None => None,
                };
                let index = page.as_ref().map_or(a.block, |(index, _)| *index);
                if index >= a.driver.root.blocks {
                    return Err(Error::PlanStale);
                }
                let block = a.driver.block(tx, index)?;
                a.block += 1;
                let ids = block.row_ids(tx)?;
                if ids.len() as u64 != block.rows {
                    return Err(Error::PlanStale);
                }
                self.wanted = match &page {
                    Some((_, rows)) => rows
                        .iter()
                        .map(|&row| ids.get(row as usize).copied().ok_or(Error::PlanStale))
                        .collect::<Result<_>>()?,
                    None => ids.into(),
                };
                a.remaining = a.remaining.checked_sub(self.wanted.len() as u64).ok_or(Error::PlanStale)?;
                self.offset = 0;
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
            let rows = b.row_ids(tx)?;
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

impl<S> Tables<'_, S> {
    pub fn gather_blocks(
        self,
        root: &TableRoot,
        request: Gather,
        remaining: &mut usize,
    ) -> Result<tl_core::Map<u64, Vec<u64>>> {
        self.owner.read(|tx, _| {
            let table = Table::open(tx, &root.content)?;
            if table.root != *root {
                return Err(Error::PlanStale);
            }
            let mut cursor = Cursor::open(tx, &table, request)?;
            let mut pages = tl_core::Map::new();
            while let Some((_, rows, _)) = cursor.next(tx, &table)? {
                *remaining = remaining
                    .checked_sub(rows.values().len())
                    .ok_or_else(|| invalid("joined gather exceeds metadata budget"))?;
                pages.insert(cursor.block - 1, rows.values().to_vec());
            }
            Ok(pages)
        })
    }
}

impl<S: ObjectStore + Clone + 'static> Tables<'_, S> {
    pub fn gather(self, scan: Scan<'_>, request: Gather) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let guard = self.owner.reading()?;
        let (source, cursor) = self.owner.read(|tx, _| {
            let mut source = Table::open(tx, scan.root)?;
            let cursor = Cursor::open(tx, &source, request)?;
            crate::reader::Projection::bind(&mut source, &scan)?;
            Ok((source, cursor))
        })?;
        let source = Arc::new(source);
        let store = (*self.owner).clone();
        let projection = scan.projection.to_vec();
        let parts = std::collections::VecDeque::new();
        Ok(stream::try_unfold((cursor, guard, parts), move |(mut cursor, guard, mut parts)| {
            let store = store.clone();
            let t = source.clone();
            let projection = projection.clone();
            async move {
                if let Some(batch) = parts.pop_front() {
                    store.check_grants()?;
                    return Ok(Some((batch, (cursor, guard, parts))));
                }
                let Some((block, rows, _)) = store.read(|tx, _| cursor.next(tx, &t))? else {
                    return Ok(None);
                };
                let batch = if projection.is_empty() {
                    crate::reader::count_batch(rows.len())?
                } else {
                    let mut arrays = tables(&store).arrays(&block, &projection).await?;
                    crate::descriptors::refresh_descriptors(&store, &mut arrays)?;
                    let batch = crate::reader::project_batch(&t.schema, &projection, arrays)?;
                    let batch = take_record_batch(&batch, &rows).map_err(|e| Error::Schema(e.to_string()))?;
                    parts = crate::descriptors::resolve_bytes(&store, &t.schema, &projection, batch)
                        .await?
                        .into();
                    parts.pop_front().ok_or(Error::PlanStale)?
                };
                store.check_grants()?;
                Ok(Some((batch, (cursor, guard, parts))))
            }
        })
        .boxed())
    }
}

impl WriteUnit {
    pub fn gather<S>(&self, store: &Owner<S>, input: &TableRoot, shared: bool) -> Result<Option<Gather>> {
        if shared {
            return Ok(None);
        }
        // An input that the driver filters has rows that the driver lacks.
        let pick = |driver: &TableRoot, pages: &Arc<Positions>| {
            if driver.domain == input.domain {
                Gather::Selected(pages.clone())
            } else {
                Gather::Ancestor { driver: driver.clone(), selected: Some(pages.clone()) }
            }
        };
        Ok(match &self.layout {
            Layout::Expansion { driver: Parent::Selected(driver, r), .. } => Some(pick(driver, &r.selected)),
            // A refreshed singleton scope, such as a global reduction, keeps
            // its sole output row aligned but consumes every input row whole.
            Layout::Patch(_) | Layout::Aligned(_) if self.output.unit == tl_work::UnitKey::Global => None,
            Layout::Patch(patch) => Some(match &patch.refresh {
                Some(pages) => pick(&patch.prior, pages),
                None => Gather::Block { index: patch.block, rows: patch.rows(store)? },
            }),
            Layout::Aligned(driver)
            | Layout::Transient(Some(driver))
            | Layout::Expansion { driver: Parent::Closed(driver), .. }
                if driver.domain != input.domain =>
            {
                Some(Gather::Ancestor { driver: driver.clone(), selected: None })
            }
            _ => None,
        })
    }
}
