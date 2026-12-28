//! Ordered scans of one or more trees at once. Every read serves all trees that are about to run dry, so
//! trees written together are scanned together with one request per level.
use std::collections::VecDeque;
use std::ops::Range;

use bytes::Bytes;
use tl_core::Result;
use tl_types::PagePtr;

use super::page::{Link, Page};
use super::{READ_AHEAD, load};
use crate::SlabTier;
use crate::storage::KernelStorage;

/// Pages held by one scan, spread over its trees.
const MAX_AHEAD: usize = 256;

/// Scans that advance together, from `KernelStorage::tree_scans`.
pub struct TreeScans {
    store: KernelStorage,
    tier: SlabTier,
    /// Pages of one tree requested together.
    ahead: usize,
    trees: Vec<Cursor>,
}

struct Cursor {
    range: Range<Vec<u8>>,
    /// Loaded leaves and the entries left in them.
    leaves: VecDeque<(Page, Range<usize>)>,
    /// Pages to read after `leaves`, with the next one last.
    pending: Vec<Link>,
}

impl Cursor {
    fn new(root: PagePtr, range: Range<Vec<u8>>) -> Self {
        let empty = !range.end.is_empty() && range.start >= range.end;
        let pending = if empty { Vec::new() } else { vec![Link::root(root)] };
        Self { range, leaves: VecDeque::new(), pending }
    }

    fn is_dry(&self) -> bool {
        self.leaves.is_empty() && !self.pending.is_empty()
    }

    /// The next pages of one level, unless enough leaves are loaded.
    fn wanted(&mut self, ahead: usize) -> Vec<Link> {
        if self.leaves.len() > ahead / 2 {
            return Vec::new();
        }
        let level = self.pending.last().map(|link| link.level);
        let same = self.pending.iter().rev().take(ahead).take_while(|link| Some(link.level) == level);
        let from = self.pending.len() - same.count();
        let mut wanted = self.pending.split_off(from);
        wanted.reverse();
        wanted
    }

    /// Take in the pages of `wanted`, which are all leaves or all internal.
    fn accept(&mut self, pages: impl Iterator<Item = Page>) -> Result<()> {
        let mut children = Vec::new();
        for page in pages {
            let end = if self.range.end.is_empty() { page.len() } else { page.below(&self.range.end) };
            if page.level() > 0 {
                children.extend(page.children(page.child_for(&self.range.start)..end)?);
                continue;
            }
            let start = page.below(&self.range.start);
            if start < end {
                self.leaves.push_back((page, start..end));
            }
        }
        self.pending.extend(children.into_iter().rev());
        Ok(())
    }

    fn next(&mut self) -> Option<(Bytes, Bytes)> {
        let (page, left) = self.leaves.front_mut()?;
        let entry = left.next().map(|i| (page.key(i), page.value(i)));
        if left.start == left.end {
            self.leaves.pop_front();
        }
        entry
    }
}

impl TreeScans {
    pub(crate) fn new(
        store: KernelStorage,
        trees: impl IntoIterator<Item = (PagePtr, Range<Vec<u8>>)>,
        tier: SlabTier,
    ) -> Self {
        let trees: Vec<_> = trees.into_iter().map(|(root, range)| Cursor::new(root, range)).collect();
        let ahead = (MAX_AHEAD / trees.len().max(1)).clamp(1, READ_AHEAD);
        Self { store, tier, ahead, trees }
    }

    /// The next entry of every tree, or `None` for those that have ended.
    pub async fn next(&mut self) -> Result<Vec<Option<(Bytes, Bytes)>>> {
        while self.trees.iter().any(Cursor::is_dry) {
            let wanted: Vec<_> = self.trees.iter_mut().map(|tree| tree.wanted(self.ahead)).collect();
            let mut pages = load(&self.store, &wanted.concat(), self.tier).await?.into_iter();
            for (tree, wanted) in self.trees.iter_mut().zip(&wanted) {
                tree.accept(pages.by_ref().take(wanted.len()))?;
            }
        }
        Ok(self.trees.iter_mut().map(Cursor::next).collect())
    }
}
