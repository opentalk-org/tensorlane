//! The tag writer closes a page once it reaches MAX_PAGE - 8 bytes
//! and ends on a byte boundary. Keep one such page per open route.
use tl_catalog::Completion;
use tl_core::{Error, Hash, Result};
use tl_db::Transaction;
use tl_owner::{Owner, Tree};

pub(super) struct Routes {
    tree: Tree,
    page: Vec<u8>,
    loaded: Option<u64>,
    width: u32,
    per_page: u64,
    ports: usize,
    rows: u64,
    next: u64,
}

impl Routes {
    pub(crate) fn open(tx: &dyn Transaction, prior: &Completion) -> Result<Self> {
        let root = prior.coverage.routes.as_ref().ok_or(Error::PlanStale)?;
        let (tag, width, tree, counts): (String, u32, Tree, Vec<u64>) = tl_owner::load_page(tx, root)?;
        let ports = prior.ports.len();
        if tag != "tags"
            || ports < 2
            || width != usize::BITS - (ports - 1).leading_zeros()
            || width > 32
            || counts.iter().copied().ne(prior.ports.values().map(|root| root.rows))
        {
            return Err(Error::PlanStale);
        }
        let rows = counts.into_iter().try_fold(0_u64, u64::checked_add).ok_or(Error::PlanStale)?;
        let stride = (width >> width.trailing_zeros().min(3)) as usize;
        let bytes = (tl_owner::MAX_PAGE - 8).next_multiple_of(stride);
        if bytes > tl_owner::MAX_PAGE {
            return Err(Error::PlanStale);
        }
        let per_page = (bytes as u64 * 8) / u64::from(width);
        Ok(Self { tree, page: Vec::new(), loaded: None, width, per_page, ports, rows, next: 0 })
    }

    pub(crate) fn seek(&mut self, ordinal: u64) -> Result<()> {
        if ordinal > self.rows {
            return Err(Error::PlanStale);
        }
        self.next = ordinal;
        Ok(())
    }

    pub(crate) fn next<S>(&mut self, store: &Owner<S>) -> Result<usize> {
        if self.next >= self.rows {
            return Err(Error::PlanStale);
        }
        let page = self.next / self.per_page;
        let width = u64::from(self.width);
        if self.loaded != Some(page) {
            let (bytes, counts): (Vec<u8>, Vec<u64>) = store.read(|tx, _| {
                let (hash, counts): (Hash, Vec<u64>) = tl_owner::load_page(tx, &self.tree.at(tx, page)?)?;
                Ok((tl_owner::load_page_bytes(tx, &hash)?, counts))
            })?;
            let start = page * self.per_page;
            let rows = (self.rows - start).min(self.per_page);
            if bytes.len() as u64 != (rows * width).div_ceil(8)
                || counts.len() != self.ports
                || counts.into_iter().try_fold(0_u64, u64::checked_add) != Some(start + rows)
            {
                return Err(Error::PlanStale);
            }
            self.page = bytes;
            self.loaded = Some(page);
        }
        let first = ((self.next % self.per_page) * width) as usize;
        let mut word = [0u8; 8];
        let bytes = &self.page[first / 8..(first + self.width as usize).div_ceil(8)];
        word[..bytes.len()].copy_from_slice(bytes);
        let tag = ((u64::from_le_bytes(word) >> (first % 8)) & ((1 << self.width) - 1)) as usize;
        if tag >= self.ports {
            return Err(Error::PlanStale);
        }
        self.next += 1;
        Ok(tag)
    }

    pub(crate) fn finish(self) -> Result<()> {
        if self.next != self.rows {
            return Err(Error::PlanStale);
        }
        Ok(())
    }
}
