//! Layout of changed trees into the pages of one new `.mpk` file.
use bytes::Bytes;
use tl_core::{Result, invalid, raw_hash, runtime};
use tl_types::{PackId, PagePtr, RawHash};
use uuid::Uuid;

use super::page::{Entry, HEADER, MAX_PAGE, encode, encode_ptr};
use super::update::{Child, Node, Run};
use super::{manifest_key, page_span};
use crate::pack::Parts;
use crate::span::low64;
use crate::storage::KernelStorage;

/// Split pages keep some room for the next inserts.
pub(super) const TARGET: usize = (MAX_PAGE - HEADER) / 8 * 7;
/// A larger update belongs to a bulk load, whose pages would only push out others.
const MAX_WRITE_THROUGH: usize = 4 << 20;

/// Cut entries into pages: one if they fit, otherwise several of about equal size.
fn fill(entries: &[Entry], bytes: usize) -> Vec<&[Entry]> {
    let room = MAX_PAGE - HEADER;
    let count = if bytes <= room { 1 } else { bytes.div_ceil(TARGET) };
    // The products can exceed 64 bits.
    let share = |part: usize, whole: usize| part as u128 * whole as u128;
    let (mut pages, mut start, mut used, mut done) = (Vec::with_capacity(count), 0, 0, 0);
    for (i, entry) in entries.iter().enumerate() {
        // Cutting at multiples of the average keeps the last page from ending up nearly empty.
        if used > 0 && (used + entry.size() > room || share(done, count) >= share(bytes, pages.len() + 1)) {
            pages.push(&entries[start..i]);
            (start, used) = (i, 0);
        }
        used += entry.size();
        done += entry.size();
    }
    pages.push(&entries[start..]);
    pages
}

/// The one new `.mpk` file of an update.
pub(super) struct Output {
    id: PackId,
    /// In file order.
    pages: Vec<(PagePtr, Bytes, RawHash)>,
    len: usize,
}

impl Output {
    pub fn new() -> Self {
        Self { id: Uuid::now_v7().as_u128(), pages: Vec::new(), len: 0 }
    }

    /// Upload the new pages, if there are any. The next step on this machine usually reads the manifests just
    /// written, so small ones enter the slab right away.
    pub async fn store(self, store: &KernelStorage) -> Result<()> {
        if self.pages.is_empty() {
            return Ok(());
        }
        let mut parts = Parts::default();
        self.pages.iter().for_each(|(_, page, _)| parts.push(page.clone()));
        store.local().put(&manifest_key(self.id), parts.into_payload()).await?;
        if self.len <= MAX_WRITE_THROUGH {
            let page = |(ptr, page, hash)| Ok((page_span(store, &ptr)?, page, hash));
            store.write_through(self.pages.into_iter().map(page).collect::<Result<_>>()?).await?;
        }
        Ok(())
    }

    /// Write a tree, adding levels until one page holds everything.
    pub fn write_root(&mut self, mut level: u8, node: Node) -> Result<PagePtr> {
        let mut links = self.write_node(level, node)?;
        while links.len() > 1 {
            level = level.checked_add(1).ok_or_else(|| runtime("tree is too deep"))?;
            let mut run = Run::default();
            links.into_iter().for_each(|(key, ptr)| run.push(Entry { key, value: encode_ptr(&ptr) }));
            links = self.write_run(level, &run)?;
        }
        links.pop().map(|(_, ptr)| ptr).ok_or_else(|| runtime("tree update wrote no root"))
    }

    /// Write a node below its parent and return the first key and pointer of each page it took.
    fn write_node(&mut self, level: u8, node: Node) -> Result<Vec<(Bytes, PagePtr)>> {
        let children = match node {
            Node::Leaf(run) => return self.write_run(level, &run),
            Node::Internal(branch) => branch.children,
        };
        let mut run = Run::default();
        for child in children {
            let links = match child {
                Child::Kept { key, link } => vec![(key, link.ptr)],
                Child::New(node) => self.write_node(level - 1, node)?,
            };
            links.into_iter().for_each(|(key, ptr)| run.push(Entry { key, value: encode_ptr(&ptr) }));
        }
        self.write_run(level, &run)
    }

    fn write_run(&mut self, level: u8, run: &Run) -> Result<Vec<(Bytes, PagePtr)>> {
        let write = |entries: &[Entry]| {
            let page = encode(level, entries)?;
            let (offset, hash) = (u32::try_from(self.len), raw_hash(&page));
            let ptr = PagePtr {
                origin_idx: 0,
                mpk_id: self.id,
                offset: offset.map_err(|_| invalid("one tree update exceeds 4 GiB of pages"))?,
                len: page.len() as u32,
                page_hash: low64(&hash),
            };
            self.len += page.len();
            self.pages.push((ptr, page, hash));
            Ok((entries.first().map_or_else(Bytes::new, |entry| entry.key.clone()), ptr))
        };
        fill(&run.entries, run.bytes).into_iter().map(write).collect()
    }
}
