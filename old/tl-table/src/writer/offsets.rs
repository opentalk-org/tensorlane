//! Per-port cumulative offsets and cross-port tags. Each full page is
//! immutable, even when a parent spans several worker frames.
use crate::{
    identity::{Children, Driver},
    table::BLOCK_ROWS,
};
use tl_catalog::TableRoot;
use tl_core::{Error, Hash, Map, Result};
use tl_db::Transaction;
use tl_owner::{Owner, Tree, ordinal_key};

#[derive(Default)]
struct Pages {
    tree: Tree,
    next: u64,
    bytes: Vec<u8>,
}

impl Pages {
    fn flush(&mut self, tx: &dyn Transaction) -> Result<()> {
        if !self.bytes.is_empty() {
            let hash = tl_owner::save_page_bytes(tx, &self.bytes)?;
            self.tree.update(tx, Map::from([(ordinal_key(self.next), hash)]))?;
            self.next += 1;
            self.bytes.clear();
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Offsets(Pages);
impl Offsets {
    pub(crate) fn seed(&mut self, tree: &Tree) {
        self.0.tree = tree.clone();
    }

    pub(crate) fn skip(&mut self, start: u64, end: u64) -> Result<()> {
        const WIDTH: u64 = (tl_owner::MAX_PAGE / 8) as u64;
        if !self.0.bytes.is_empty() || self.0.next * WIDTH != start || !end.is_multiple_of(WIDTH) {
            return Err(Error::PlanStale);
        }
        self.0.next = end / WIDTH;
        Ok(())
    }

    pub(crate) fn end(&mut self, rows: u64) {
        // The leading zero is implicit. Each entry closes exactly one parent.
        self.0.bytes.extend(rows.to_le_bytes());
    }
    pub(crate) fn full(&self) -> bool {
        self.0.bytes.len() >= tl_owner::MAX_PAGE
    }
    pub(crate) fn flush(&mut self, tx: &dyn Transaction) -> Result<()> {
        self.0.flush(tx)
    }
    pub(crate) fn finish(mut self, tx: &dyn Transaction, scopes: u64, dense: bool) -> Result<Hash> {
        if dense {
            return tl_owner::save_page(tx, &("dense", scopes));
        }
        self.flush(tx)?;
        tl_owner::save_page(tx, &("parents", scopes, self.0.tree))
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
    pub(crate) fn new(ports: usize) -> Self {
        Self {
            pages: Pages::default(),
            width: usize::BITS - (ports - 1).leading_zeros(),
            bits: 0,
            tail: 0,
            prefix: vec![0; ports],
        }
    }
    pub(crate) fn append<S>(&mut self, store: &Owner<S>, tag: usize, count: usize) -> Result<()> {
        for _ in 0..count {
            self.tail |= (tag as u64) << self.bits;
            self.bits += self.width;
            self.prefix[tag] += 1;
            while self.bits >= 8 {
                self.bits -= 8;
                self.pages.bytes.push(self.tail as u8);
                self.tail >>= 8;
            }
            if self.pages.bytes.len() >= tl_owner::MAX_PAGE - 8 && self.bits == 0 {
                store.write(|tx, _| self.flush(tx))?;
            }
        }
        Ok(())
    }
    fn flush(&mut self, tx: &dyn Transaction) -> Result<()> {
        if !self.pages.bytes.is_empty() {
            let bytes = tl_owner::save_page_bytes(tx, &self.pages.bytes)?;
            let index = tl_owner::save_page(tx, &(bytes, &self.prefix))?;
            self.pages.tree.update(tx, Map::from([(ordinal_key(self.pages.next), index)]))?;
            self.pages.next += 1;
            self.pages.bytes.clear();
        }
        Ok(())
    }
    pub(crate) fn finish(mut self, tx: &dyn Transaction) -> Result<Hash> {
        if self.bits != 0 {
            self.pages.bytes.push(self.tail as u8);
        }
        self.flush(tx)?;
        tl_owner::save_page(tx, &("tags", self.width, self.pages.tree, self.prefix))
    }
}

/// A stream can finish before its driver IDs are available. Walk all legs
/// together after EOF so the parent and tag pages are read only once.
pub(super) struct Replay<'a> {
    offsets: &'a Offsets,
    children: &'a mut Children,
    keys: Option<crate::writer::keys::Keys>,
    total: u64,
    rows: u64,
    end: u64,
}

impl<'a> Replay<'a> {
    pub(crate) fn new(
        offsets: &'a Offsets,
        total: u64,
        keys: Option<crate::writer::keys::Keys>,
        children: &'a mut Children,
    ) -> Self {
        Self { offsets, total, children, keys, rows: 0, end: 0 }
    }

    fn page<S>(&self, store: &Owner<S>, page: u64) -> Result<std::borrow::Cow<'a, [u8]>> {
        let pages = &self.offsets.0;
        if page == pages.next {
            return Ok((&pages.bytes[..]).into());
        }
        let bytes = store.read(|tx, _| tl_owner::load_page_bytes(tx, &pages.tree.at(tx, page)?))?;
        Ok(bytes.into())
    }

    pub(crate) async fn run<S>(
        legs: &mut [Self],
        store: &Owner<S>,
        root: &TableRoot,
        routes: Option<&Tags>,
        active: impl Fn() -> Result<()>,
    ) -> Result<()> {
        let pages = legs.first().ok_or(Error::PlanStale)?.offsets.0.next;
        if legs
            .iter()
            .any(|leg| leg.offsets.0.next != pages || leg.keys.as_ref().is_some_and(|k| k.len() != leg.total))
            || routes.is_some_and(|tags| tags.prefix.iter().copied().ne(legs.iter().map(|l| l.total)))
        {
            return Err(Error::PlanStale);
        }
        let mut source = Driver::open(store, root)?;
        let mut tags = Cursor::default();
        let mut scopes = 0u64;
        for page in 0..=pages {
            if page != pages {
                active()?;
            }
            let buffers = legs.iter().map(|leg| leg.page(store, page)).collect::<Result<Vec<_>>>()?;
            let len = buffers[0].len();
            if !len.is_multiple_of(8) || buffers.iter().any(|b| b.len() != len) {
                return Err(Error::PlanStale);
            }
            for start in (0..len).step_by(8) {
                if scopes >= root.rows {
                    return Err(Error::PlanStale);
                }
                if scopes != 0 && scopes.is_multiple_of(BLOCK_ROWS as u64) {
                    tokio::task::yield_now().await;
                    active()?;
                }
                let mut count = 0u64;
                for (leg, bytes) in legs.iter_mut().zip(&buffers) {
                    let end = u64::from_le_bytes(bytes[start..start + 8].try_into().unwrap());
                    if end < leg.rows || end > leg.total {
                        return Err(Error::PlanStale);
                    }
                    count = count.checked_add(end - leg.rows).ok_or(Error::PlanStale)?;
                    leg.end = end;
                }
                let scope = source.next(store)?;
                if let Some(routes) = routes {
                    // A, B, A assigns child ordinals 0, 2 to A, never 0, 1.
                    for ordinal in 0..count {
                        let tag = tags.next(store, routes)?;
                        let leg = legs.get_mut(tag).ok_or(Error::PlanStale)?;
                        if leg.rows == leg.end {
                            return Err(Error::PlanStale);
                        }
                        leg.append(store, &scope, ordinal, &active).await?;
                    }
                } else {
                    for leg in &mut *legs {
                        for ordinal in 0..leg.end - leg.rows {
                            leg.append(store, &scope, ordinal, &active).await?;
                        }
                    }
                }
                scopes += 1;
            }
        }
        if scopes != root.rows || legs.iter().any(|leg| leg.rows != leg.total) {
            return Err(Error::PlanStale);
        }
        Ok(())
    }

    async fn append<S>(
        &mut self,
        store: &Owner<S>,
        scope: &[u8],
        ordinal: u64,
        active: &impl Fn() -> Result<()>,
    ) -> Result<()> {
        let bytes = ordinal.to_le_bytes();
        let identity = match &mut self.keys {
            Some(keys) => keys.at(self.rows).await?,
            None => &bytes,
        };
        self.children.append(store, scope, identity)?;
        self.rows += 1;
        if self.rows.is_multiple_of(BLOCK_ROWS as u64) {
            tokio::task::yield_now().await;
            active()?;
        }
        Ok(())
    }
}

#[derive(Default)]
struct Cursor {
    page: u64,
    bytes: std::vec::IntoIter<u8>,
    bits: u32,
    data: u64,
}
impl Cursor {
    fn next<S>(&mut self, store: &Owner<S>, tags: &Tags) -> Result<usize> {
        while self.bits < tags.width {
            if let Some(byte) = self.bytes.next() {
                self.data |= (byte as u64) << self.bits;
                self.bits += 8;
                continue;
            }
            let pages = &tags.pages;
            if self.page > pages.next {
                return Err(Error::PlanStale);
            }
            let bytes = if self.page == pages.next {
                let mut tail = pages.bytes.clone();
                if tags.bits > 0 {
                    tail.push(tags.tail as u8);
                }
                tail
            } else {
                store.read(|tx, _| {
                    let (hash, _): (Hash, Vec<u64>) =
                        tl_owner::load_page(tx, &pages.tree.at(tx, self.page)?)?;
                    tl_owner::load_page_bytes(tx, &hash)
                })?
            };
            self.bytes = bytes.into_iter();
            self.page += 1;
        }
        self.bits -= tags.width;
        let route = self.data & ((1u64 << tags.width) - 1);
        self.data >>= tags.width;
        Ok(route as usize)
    }
}

#[cfg(test)]
#[path = "tests/offsets.rs"]
mod tests;
