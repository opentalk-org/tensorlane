//! Original inputs derive IDs from their allocation positions. Variable
//! outputs need the parent and emission identity, which can survive a
//! change in the length of an earlier parent. Store only those exceptions
//! as contiguous pages. Aligned maps and filters share the immutable tree.
use super::{BLOCK, Table, edits::ids, table};
use crate::{
    Store,
    db::Transaction,
    pages::{self, Tree, ordinal},
};
use arrow_array::{ArrayRef, builder::StringBuilder};
use std::sync::Arc;
use tl_catalog::TableRoot;
use tl_core::{Error, Map, Result};
use tl_graph::LineageId;

pub(super) type Id = [u8; 16];
fn short(hash: blake3::Hash) -> Id {
    let mut id = [0; 16];
    id.copy_from_slice(&hash.as_bytes()[..16]);
    id
}

fn read(tx: &dyn Transaction, t: &Table, positions: &[u64]) -> Result<Vec<Id>> {
    if let Some(tree) = &t.identities {
        let mut result = Vec::with_capacity(positions.len());
        let index = |position: &u64| *position / BLOCK as u64;
        for chunk in positions.chunk_by(|a, b| index(a) == index(b)) {
            let bytes = pages::load_bytes(tx, &tree.at(tx, index(&chunk[0]))?)?;
            for position in chunk {
                let base = (*position % BLOCK as u64) as usize * 16;
                let id = bytes.get(base..base + 16).ok_or(Error::PlanStale)?;
                result.push(id.try_into().map_err(|_| Error::PlanStale)?);
            }
        }
        Ok(result)
    } else {
        let mut prefix = blake3::Hasher::new_derive_key("org.tensorlane.row.v1");
        prefix.update(t.namespace.0.as_bytes());
        Ok(positions.iter().map(|p| short(prefix.clone().update(&p.to_le_bytes()).finalize())).collect())
    }
}
pub(super) fn display(tx: &dyn Transaction, t: &Table, positions: &[u64]) -> Result<ArrayRef> {
    let mut ids = StringBuilder::with_capacity(positions.len(), positions.len() * 32);
    let mut bytes = [0; 32];
    for id in read(tx, t, positions)? {
        bytes[..16].copy_from_slice(&id);
        ids.append_value(&blake3::Hash::from_bytes(bytes).to_hex().as_str()[..32]);
    }
    Ok(Arc::new(ids.finish()))
}

impl Table {
    pub(crate) fn dense(&self) -> bool {
        self.root.rows == self.next_id
    }

    pub(crate) fn contains_at(&self, tx: &dyn Transaction, block: u64, position: u64) -> Result<bool> {
        Ok(block < self.root.blocks && ids(tx, &self.block(tx, block)?)?.binary_search(&position).is_ok())
    }

    /// Resolve a live ordinal in an immutable input. Dense tables need no
    /// seek. A sparse table has no rank index, so bound the metadata probes.
    pub(crate) fn position_at(&self, tx: &dyn Transaction, mut index: u64) -> Result<Option<u64>> {
        if index >= self.root.rows {
            return Err(Error::PlanStale);
        }
        if self.dense() {
            return Ok(Some(index));
        }
        for i in 0..self.root.blocks.min(32) {
            let block = self.block(tx, i)?;
            if index < block.rows {
                let values = ids(tx, &block)?;
                if values.len() as u64 != block.rows {
                    return Err(Error::PlanStale);
                }
                return Ok(Some(values[index as usize]));
            }
            index -= block.rows;
        }
        Ok(None)
    }

    pub(crate) fn inspected_id(&self, tx: &dyn Transaction, position: u64) -> Result<String> {
        if position >= self.next_id {
            return Err(Error::PlanStale);
        }
        let mut bytes = [0; 32];
        bytes[..16].copy_from_slice(&read(tx, self, &[position])?[0]);
        Ok(blake3::Hash::from_bytes(bytes).to_hex().as_str()[..32].to_owned())
    }
}

pub(super) struct Driver {
    source: Table,
    block: u64,
    current: std::vec::IntoIter<Id>,
}

impl Driver {
    pub fn open<S>(store: &Store<S>, root: &TableRoot) -> Result<Self> {
        let source = store.read(|tx, _| table(tx, &root.content))?;
        if source.root != *root {
            return Err(Error::PlanStale);
        }
        Ok(Self { source, block: 0, current: Default::default() })
    }
    pub fn next<S>(&mut self, store: &Store<S>) -> Result<Id> {
        if let Some(id) = self.current.next() {
            return Ok(id);
        }
        store.read(|tx, _| {
            while self.block < self.source.root.blocks {
                let block = self.source.block(tx, self.block)?;
                self.block += 1;
                let positions = ids(tx, &block)?;
                if positions.len() as u64 != block.rows {
                    return Err(Error::PlanStale);
                }
                self.current = read(tx, &self.source, &positions)?.into_iter();
                if let Some(id) = self.current.next() {
                    return Ok(id);
                }
            }
            Err(Error::PlanStale)
        })
    }
}

pub(super) struct Children {
    prefix: blake3::Hasher,
    tree: Tree,
    next: u64,
    bytes: Vec<u8>,
}
impl Children {
    pub fn new(namespace: &LineageId) -> Self {
        let mut prefix = blake3::Hasher::new_derive_key("org.tensorlane.child.v1");
        prefix.update(namespace.0.as_bytes());
        Self { prefix, tree: Tree::default(), next: 0, bytes: Vec::new() }
    }
    pub fn append<S>(&mut self, store: &Store<S>, scope: &[u8], emission: &[u8]) -> Result<()> {
        let id = short(self.prefix.clone().update(scope).update(emission).finalize());
        self.bytes.extend(id);
        if self.bytes.len() == BLOCK * 16 {
            store.write(|tx, _| self.flush(tx))?;
        }
        Ok(())
    }
    fn flush(&mut self, tx: &dyn Transaction) -> Result<()> {
        if self.bytes.is_empty() {
            return Ok(());
        }
        let hash = pages::save_bytes(tx, &self.bytes)?;
        self.tree.update(tx, Map::from([(ordinal(self.next), hash)]))?;
        self.next += 1;
        self.bytes.clear();
        Ok(())
    }
    pub fn finish(mut self, tx: &dyn Transaction, table: &mut Table) -> Result<()> {
        self.flush(tx)?;
        table.identities = Some(self.tree);
        Ok(())
    }
}
