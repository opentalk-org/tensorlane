//! The predicate worker and each reader walk the same immutable list of
//! nonempty blocks. Spill full batches into ordinary checksummed catalog
//! pages. Short selections need no extra transaction.
use crate::{
    Store,
    db::Transaction,
    pages::{self, Tree, ordinal},
};
use std::sync::Arc;
use tl_core::{Digest, Hash, Map, Result};

pub(super) type Page = (u64, Arc<[u64]>);

#[derive(Default)]
pub(super) struct Positions {
    tree: Tree,
    saved: u64,
    tail: Vec<Page>,
    pub rows: u64,
}

impl Positions {
    pub fn push<S>(&mut self, store: &Store<S>, block: u64, positions: Vec<u64>) -> Result<()> {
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
                    entries.insert(ordinal(self.saved), pages::save(tx, &(block, &*rows))?);
                    self.saved += 1;
                }
                self.tree.update(tx, entries)
            })?;
        }
        Ok(())
    }

    pub fn get(&self, tx: &dyn Transaction, index: u64) -> Result<Option<Page>> {
        if let Some(i) = index.checked_sub(self.saved) {
            return Ok(self.tail.get(i as usize).cloned());
        }
        let (block, positions): (u64, Vec<u64>) = pages::load(tx, &self.tree.at(tx, index)?)?;
        Ok(Some((block, positions.into())))
    }

    pub fn load<S>(&self, store: &Store<S>, index: u64) -> Result<Option<Page>> {
        if let Some(i) = index.checked_sub(self.saved) {
            return Ok(self.tail.get(i as usize).cloned());
        }
        store.read(|tx, _| self.get(tx, index))
    }

    pub fn id(&self) -> Result<Hash> {
        let mut digest = Digest::new("lease-selection");
        digest.add(self.tree.0.as_bytes());
        for (block, positions) in &self.tail {
            digest.add(&crate::db::encode(&(block, &**positions))?);
        }
        Ok(digest.finish())
    }
}
