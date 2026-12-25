//! The predicate worker and each reader walk the same immutable list of
//! nonempty blocks. Spill full batches into ordinary checksummed catalog
//! pages. Short selections need no extra transaction.
use std::sync::Arc;
use tl_core::{Digest, Hash, Map, Result};
use tl_db::Transaction;
use tl_owner::{Owner, Tree, ordinal_key};

pub(crate) type PositionPage = (u64, Arc<[u64]>);

#[derive(Default)]
pub struct Positions {
    pub continuation: bool,
    pub more: bool,
    assigned: Vec<tl_work::ChangedUnit>,
    tree: Tree,
    saved: u64,
    tail: Vec<PositionPage>,
    pub rows: u64,
}

impl Positions {
    pub(crate) fn assigned(page: &crate::step::MapStep, unit: &tl_work::UnitKey) -> Result<Self> {
        if &page.change().unit != unit {
            return Err(tl_core::Error::PlanStale);
        }
        let mut previous = None;
        for change in page.parts() {
            let tl_work::UnitKey::Chunk(key) = &change.unit else { return Err(tl_core::Error::PlanStale) };
            let block = u64::from_str_radix(key, 16).map_err(|_| tl_core::Error::PlanStale)?;
            if *key != ordinal_key(block)
                || previous.is_some_and(|p| p >= block)
                || change.rows == 0
                || change.rows > crate::table::BLOCK_ROWS as u64
            {
                return Err(tl_core::Error::PlanStale);
            }
            previous = Some(block);
        }
        Ok(Self {
            continuation: page.continuation(),
            more: page.more(),
            assigned: page.parts().to_vec(),
            rows: page.change().rows,
            ..Default::default()
        })
    }

    pub fn push<S>(&mut self, store: &Owner<S>, block: u64, positions: Vec<u64>) -> Result<()> {
        if positions.is_empty() {
            return Ok(());
        }
        // Each page contains at most BLOCK u64s. Keep at most 512 KiB
        // in memory per action regardless of the domain length.
        self.rows += positions.len() as u64;
        self.tail.push((block, positions.into()));
        if self.tail.len() == 32 {
            store.write(|tx, _| {
                let mut entries = Map::new();
                for (block, rows) in self.tail.drain(..) {
                    entries.insert(ordinal_key(self.saved), tl_owner::save_page(tx, &(block, &*rows))?);
                    self.saved += 1;
                }
                self.tree.update(tx, entries)
            })?;
        }
        Ok(())
    }

    pub(crate) fn get(&self, tx: &dyn Transaction, index: u64) -> Result<Option<PositionPage>> {
        if !self.assigned.is_empty() {
            let Some(change) = self.assigned.get(index as usize) else { return Ok(None) };
            let page = tl_owner::selected_positions(tx, change, 0)?;
            if page.windows(2).any(|p| p[0] >= p[1]) {
                return Err(tl_core::Error::PlanStale);
            }
            let block = u64::from_str_radix(change.unit.key(), 16).map_err(|_| tl_core::Error::PlanStale)?;
            return Ok(Some((block, page.into())));
        }
        if let Some(i) = index.checked_sub(self.saved) {
            return Ok(self.tail.get(i as usize).cloned());
        }
        let (block, positions): (u64, Vec<u64>) = tl_owner::load_page(tx, &self.tree.at(tx, index)?)?;
        Ok(Some((block, positions.into())))
    }

    pub fn load<S>(&self, store: &Owner<S>, index: u64) -> Result<Option<PositionPage>> {
        if self.assigned.is_empty()
            && let Some(i) = index.checked_sub(self.saved)
        {
            return Ok(self.tail.get(i as usize).cloned());
        }
        store.read(|tx, _| self.get(tx, index))
    }

    pub fn id(&self) -> Result<Hash> {
        let mut digest = Digest::new("lease-selection");
        digest.add(self.tree.0.as_bytes());
        for (block, positions) in &self.tail {
            digest.add(&tl_db::encode(&(block, &**positions))?);
        }
        Ok(digest.finish())
    }
}
