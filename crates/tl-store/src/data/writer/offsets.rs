//! Per-port cumulative offsets and cross-port tags. Each full page is
//! immutable, even when a parent spans several worker frames.
use crate::{
    Store,
    db::Transaction,
    pages::{self, Tree, ordinal},
};
use tl_core::{Hash, Map, Result};

#[derive(Default)]
struct Pages {
    tree: Tree,
    next: u64,
    bytes: Vec<u8>,
}

impl Pages {
    fn flush(&mut self, tx: &dyn Transaction) -> Result<()> {
        if !self.bytes.is_empty() {
            let hash = pages::save_bytes(tx, &self.bytes)?;
            self.tree.update(tx, Map::from([(ordinal(self.next), hash)]))?;
            self.next += 1;
            self.bytes.clear();
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Offsets(Pages);
impl Offsets {
    pub fn end(&mut self, rows: u64) {
        // The leading zero is implicit. Each entry closes exactly one parent.
        self.0.bytes.extend(rows.to_le_bytes());
    }
    pub fn full(&self) -> bool {
        self.0.bytes.len() >= pages::MAX_PAGE
    }
    pub fn flush(&mut self, tx: &dyn Transaction) -> Result<()> {
        self.0.flush(tx)
    }
    pub fn finish(mut self, tx: &dyn Transaction, scopes: u64, dense: bool) -> Result<Hash> {
        if dense {
            return pages::save(tx, &("dense", scopes));
        }
        self.flush(tx)?;
        pages::save(tx, &("parents", scopes, self.0.tree))
    }
}

pub(super) struct Tags {
    pages: Pages,
    width: u32,
    bits: u32,
    tail: u64,
    prefix: Vec<u64>,
}

impl Tags {
    pub fn new(ports: usize) -> Self {
        Self {
            pages: Pages::default(),
            width: usize::BITS - (ports - 1).leading_zeros(),
            bits: 0,
            tail: 0,
            prefix: vec![0; ports],
        }
    }
    pub fn append<S>(&mut self, store: &Store<S>, tag: usize, count: usize) -> Result<()> {
        for _ in 0..count {
            self.tail |= (tag as u64) << self.bits;
            self.bits += self.width;
            self.prefix[tag] += 1;
            while self.bits >= 8 {
                self.bits -= 8;
                self.pages.bytes.push(self.tail as u8);
                self.tail >>= 8;
            }
            if self.pages.bytes.len() >= pages::MAX_PAGE - 8 && self.bits == 0 {
                store.write(|tx, _| self.flush(tx))?;
            }
        }
        Ok(())
    }
    fn flush(&mut self, tx: &dyn Transaction) -> Result<()> {
        if !self.pages.bytes.is_empty() {
            let bytes = pages::save_bytes(tx, &self.pages.bytes)?;
            let index = pages::save(tx, &(bytes, &self.prefix))?;
            self.pages.tree.update(tx, Map::from([(ordinal(self.pages.next), index)]))?;
            self.pages.next += 1;
            self.pages.bytes.clear();
        }
        Ok(())
    }
    pub fn finish(mut self, tx: &dyn Transaction) -> Result<Hash> {
        if self.bits != 0 {
            self.pages.bytes.push(self.tail as u8);
        }
        self.flush(tx)?;
        pages::save(tx, &("tags", self.width, self.pages.tree, self.prefix))
    }
}
