//! Walk a sealed port's cumulative child offsets in driver order. The
//! omitted initial zero and repeated ends represent empty results exactly.
use serde::Deserialize;
use std::ops::Range;
use tl_catalog::Completion;
use tl_core::{Error, Hash, Map, Result};
use tl_db::Transaction;
use tl_owner::{Owner, Tree};

#[derive(Deserialize)]
#[serde(untagged)]
enum Header {
    Dense(String, u64),
    Pages(String, u64, Tree),
}

pub struct Ranges {
    tree: Option<Tree>,
    page: Vec<u8>,
    loaded: Option<u64>,
    scopes: u64,
    rows: u64,
    parent: u64,
    child: u64,
}

impl Ranges {
    pub fn dense(rows: u64) -> Self {
        Self { tree: None, page: Vec::new(), loaded: None, scopes: rows, rows, parent: 0, child: 0 }
    }

    pub fn open(tx: &dyn Transaction, prior: &Completion, port: &str) -> Result<Self> {
        let keys: Map<String, Hash> = tl_owner::load_page(tx, &prior.coverage.order)?;
        let rows = prior.ports.get(port).ok_or(Error::PlanStale)?.rows;
        let scopes = prior.coverage.scopes;
        let key = keys.get(port).ok_or(Error::PlanStale)?;
        match tl_owner::load_page(tx, key)? {
            Header::Dense(tag, count) if tag == "dense" && count == scopes && count == rows => {
                Ok(Self::dense(rows))
            }
            Header::Pages(tag, count, tree) if tag == "parents" && count == scopes => {
                Ok(Self { scopes, tree: Some(tree), ..Self::dense(rows) })
            }
            _ => Err(Error::PlanStale),
        }
    }

    pub(super) fn pages(&self) -> Option<&Tree> {
        self.tree.as_ref()
    }

    pub(super) fn offset<S>(&mut self, store: &Owner<S>, parent: u64) -> Result<u64> {
        if parent > self.scopes {
            return Err(Error::PlanStale);
        }
        let Some(tree) = &self.tree else { return Ok(parent) };
        let Some(i) = parent.checked_sub(1) else { return Ok(0) };
        const WIDTH: u64 = (tl_owner::MAX_PAGE / 8) as u64;
        let page = i / WIDTH;
        if self.loaded != Some(page) {
            let bytes = store.read(|tx, _| tl_owner::load_page_bytes(tx, &tree.at(tx, page)?))?;
            if bytes.len() as u64 != (self.scopes - page * WIDTH).min(WIDTH) * 8 {
                return Err(Error::PlanStale);
            }
            self.page = bytes;
            self.loaded = Some(page);
        }
        let end = u64::from_le_bytes(self.page.as_chunks::<8>().0[(i % WIDTH) as usize]);
        if end > self.rows || parent == self.scopes && end != self.rows {
            return Err(Error::PlanStale);
        }
        Ok(end)
    }

    pub fn seek<S>(&mut self, store: &Owner<S>, parent: u64) -> Result<()> {
        self.child = self.offset(store, parent)?;
        self.parent = parent;
        Ok(())
    }

    pub fn next<S>(&mut self, store: &Owner<S>) -> Result<Range<u64>> {
        let start = self.child;
        let parent = self.parent.checked_add(1).ok_or(Error::PlanStale)?;
        self.seek(store, parent)?;
        if self.child < start {
            return Err(Error::PlanStale);
        }
        Ok(start..self.child)
    }

    pub fn finish(self) -> Result<()> {
        if self.parent != self.scopes || self.child != self.rows {
            return Err(Error::PlanStale);
        }
        Ok(())
    }
}
