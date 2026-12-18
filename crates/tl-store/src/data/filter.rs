//! A simple SELECT with WHERE carries ordered ordinals through DataFusion.
//! Convert these to permanent input IDs before storing the surviving rows.
//! Only one parent block and one output block are needed at a time.
pub(super) mod selected;
use super::{Block, Table, edits::ids, table};
use crate::{Store, db::Transaction, pages};
use arrow_array::{Array, Int64Array, RecordBatch};
use tl_catalog::TableRoot;
use tl_core::{Error, Result, invalid};

pub(super) struct Filter {
    parent: Option<Table>,
    block: u64,
    start: u64,
    next: u64,
    current: Vec<u64>,
}

impl Filter {
    pub fn open<S>(store: &Store<S>, parent: &TableRoot, output: &mut Table) -> Result<Self> {
        let source = store.read(|tx, _| table(tx, &parent.content))?;
        if &source.root != parent {
            return Err(Error::PlanStale);
        }
        output.identities = source.identities.clone();
        output.namespace = source.namespace.clone();
        output.next_id = source.next_id;
        Ok(Self { parent: Some(source), block: 0, start: 0, next: 0, current: Vec::new() })
    }

    /// A peer page can arrive before its parent has a table. Keep the
    /// ordinal as provisional membership, including across block flushes.
    pub fn pending() -> Self {
        Self { parent: None, block: 0, start: 0, next: 0, current: Vec::new() }
    }

    fn position(&mut self, tx: &dyn Transaction, at: u64) -> Result<u64> {
        if at < self.next || self.parent.as_ref().is_some_and(|table| at >= table.root.rows) {
            return Err(invalid("filter returned an invalid ancestor position"));
        }
        self.next = at.checked_add(1).ok_or(Error::PlanStale)?;
        let Some(parent) = self.parent.as_ref() else {
            return Ok(at);
        };
        while at - self.start >= self.current.len() as u64 {
            self.start += self.current.len() as u64;
            let block = parent.block(tx, self.block)?;
            self.block += 1;
            self.current = ids(tx, &block)?;
            if self.current.len() as u64 != block.rows {
                return Err(Error::PlanStale);
            }
        }
        Ok(self.current[(at - self.start) as usize])
    }

    pub fn select(&mut self, tx: &dyn Transaction, positions: &Int64Array) -> Result<Vec<u64>> {
        positions
            .values()
            .iter()
            .map(|&ordinal| self.position(tx, u64::try_from(ordinal).map_err(|_| Error::PlanStale)?))
            .collect()
    }

    /// Finalize against the exact parent after clean EOF. Fresh parents
    /// allocate permanent positions densely, so only their namespace and
    /// identity index are needed. For a filtered parent translate the
    /// provisional ordinals one block at a time without touching payloads.
    pub fn bind_live<S>(
        store: &Store<S>,
        root: &TableRoot,
        output: &mut Table,
        pending: Option<Self>,
    ) -> Result<()> {
        if let Some(selected) = pending {
            if selected.next > root.rows {
                return Err(invalid("SQL filter position past parent EOF"));
            }
        } else if output.root.rows != root.rows || output.root.blocks != root.blocks {
            return Err(invalid("incomplete live row projection"));
        }
        let mut source = Self::open(store, root, output)?;
        if root.rows == output.next_id {
            return Ok(());
        }
        for index in 0..output.root.blocks {
            store.write(|tx, _| {
                let mut block = output.block(tx, index)?;
                let ordinals = ids(tx, &block)?;
                let positions =
                    ordinals.into_iter().map(|pos| source.position(tx, pos)).collect::<Result<Vec<_>>>()?;
                block.set_ids(tx, &positions)?;
                output.set_block(tx, index, &block)
            })?;
        }
        Ok(())
    }
}

impl Block {
    // Deletion and SQL filters use the same compact membership encoding.
    pub(super) fn set_ids(&mut self, tx: &dyn Transaction, live: &[u64]) -> Result<()> {
        self.start = live.first().copied().unwrap_or_default();
        self.ids = if live.windows(2).all(|pair| pair[0].checked_add(1) == Some(pair[1])) {
            None
        } else {
            Some(pages::save(tx, &live)?)
        };
        Ok(())
    }
}

pub(super) fn positions(batch: &RecordBatch, width: usize) -> Result<&Int64Array> {
    if batch.num_columns() != width + 1 || batch.schema_ref().field(width).name() != "__tl_position" {
        return Err(invalid("missing SQL filter positions"));
    }
    batch
        .column(width)
        .as_any()
        .downcast_ref::<Int64Array>()
        .filter(|a| a.null_count() == 0)
        .ok_or_else(|| invalid("invalid SQL filter positions"))
}
