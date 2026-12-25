//! A simple SELECT with WHERE carries ordered ordinals through DataFusion.
//! Convert these to permanent input IDs before storing the surviving rows.
//! Only one parent block and one output block are needed at a time.
pub(super) mod selected;
use crate::table::{Block, Table};
use arrow_array::Int64Array;
use tl_catalog::TableRoot;
pub(crate) use tl_columns::filter_ordinals;
use tl_core::{Error, Result, invalid};
use tl_db::Transaction;
use tl_owner::Owner;

pub struct Filter {
    parent: Option<Table>,
    block: u64,
    start: u64,
    next: u64,
    current: Vec<u64>,
}

impl Filter {
    pub fn open<S>(store: &Owner<S>, parent: &TableRoot, output: &mut Table) -> Result<Self> {
        let source = store.read(|tx, _| Table::open(tx, &parent.content))?;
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
            self.current = block.row_ids(tx)?;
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
    pub(crate) fn bind_live<S>(
        store: &Owner<S>,
        root: &TableRoot,
        output: &mut Table,
        pending: Option<Self>,
    ) -> Result<()> {
        if let Some(selected) = pending {
            if selected.next > root.rows {
                return Err(invalid("SQL filter position past parent EOF"));
            }
        } else if output.root.rows != root.rows || output.root.blocks != root.blocks {
            return Err(invalid(format!(
                "incomplete live row projection: {} rows in {} blocks, parent {} rows in {} blocks",
                output.root.rows, output.root.blocks, root.rows, root.blocks
            )));
        }
        let mut source = Self::open(store, root, output)?;
        if root.rows == output.next_id {
            return Ok(());
        }
        for index in 0..output.root.blocks {
            store.write(|tx, _| {
                let mut block = output.block(tx, index)?;
                let ordinals = block.row_ids(tx)?;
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
    pub fn set_ids(&mut self, tx: &dyn Transaction, live: &[u64]) -> Result<()> {
        if live.len() > crate::table::BLOCK_ROWS || live.windows(2).any(|p| p[0] >= p[1]) {
            return Err(Error::PlanStale);
        }
        self.visibility = None;
        // An emptied block keeps its start: blocks stay ordered by start, and
        // `_id` lookups binary-search that order (edits/lookup.rs `locate`).
        self.start = live.first().copied().unwrap_or(self.start);
        self.ids = if live.windows(2).all(|pair| pair[0].checked_add(1) == Some(pair[1])) {
            None
        } else {
            let span = live
                .last()
                .ok_or(Error::PlanStale)?
                .checked_sub(self.start)
                .and_then(|n| n.checked_add(1))
                .ok_or(Error::PlanStale)?;
            // Preserve the logical position hash for either representation.
            // At 5% or higher density a bitmap costs at most 20 bits per row.
            if span <= live.len() as u64 * 20 {
                let mut bits = vec![0u8; span.div_ceil(8) as usize];
                for &position in live {
                    let offset = (position - self.start) as usize;
                    bits[offset / 8] |= 1 << (offset % 8);
                }
                self.visibility = Some(tl_owner::save_page_bytes(tx, &bits)?);
                Some(tl_owner::page_address(&tl_db::encode(&live)?))
            } else {
                Some(tl_owner::save_page(tx, &live)?)
            }
        };
        Ok(())
    }

    pub(super) fn visible(&self, tx: &dyn Transaction, mask: &str) -> Result<Vec<u64>> {
        let bits = tl_owner::load_page_bytes(tx, mask)?;
        if bits.len() > (crate::table::BLOCK_ROWS * 20).div_ceil(8)
            || self.rows > crate::table::BLOCK_ROWS as u64
        {
            return Err(Error::PlanStale);
        }
        let mut live = Vec::with_capacity(self.rows as usize);
        for (i, mut byte) in bits.into_iter().enumerate() {
            while byte != 0 {
                let offset = i as u64 * 8 + u64::from(byte.trailing_zeros());
                live.push(self.start.checked_add(offset).ok_or(Error::PlanStale)?);
                byte &= byte - 1;
            }
        }
        if live.len() as u64 != self.rows
            || self.ids.as_ref() != Some(&tl_owner::page_address(&tl_db::encode(&live)?))
        {
            return Err(Error::PlanStale);
        }
        Ok(live)
    }
}
