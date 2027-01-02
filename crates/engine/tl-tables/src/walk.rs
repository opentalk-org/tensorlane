//! Every object a commit needs. Pages that versions share are read once, and past the slab, so that a
//! walk over old versions does not push out what runs use.
use std::collections::{HashMap, HashSet};

use bytes::Bytes;
use tl_core::{Map, Result, runtime};
use tl_storage::{SlabTier, TreePage};
use tl_types::{
    BlobExtent, BlobLocation, Commit, Completion, Extent, OriginId, PackId, PagePtr, RawHash, TableRoot,
    decode_cbor,
};

use crate::manifest::entry::{ColBlock, RowBlock, blob_extent, decode, parse_blob_key};
use crate::manifest::{Index, Manifest};
use crate::store::TableStore;

const PAGES: usize = 64;

/// Length and hash of chunks by offset.
type Chunks = Map<u64, (u64, RawHash)>;

/// Objects of one store found so far.
#[derive(Default)]
pub(crate) struct Reach {
    pub home: OriginId,
    pub objects: HashSet<String>,
    /// Blobs with an object of their own.
    pub blobs: HashMap<String, Extent>,
    /// Used parts of every pack by offset, if they matter.
    pub chunks: Option<Map<String, Chunks>>,
    /// Length and hash of the tree pages read, by file and offset.
    pub pages: HashMap<PackId, Map<u32, (u32, u64)>>,
}

/// Chunks and blobs of the local store that some tables have, each once.
#[derive(Default)]
pub struct Parts {
    /// Tree pages that were read for them.
    pub(crate) walked: Reach,
    /// Sizes by object and offset.
    sizes: HashMap<String, HashMap<u64, u64>>,
}

impl Parts {
    pub fn bytes(&self) -> u64 {
        self.sizes.values().flat_map(HashMap::values).fold(0, |sum, len| sum.saturating_add(*len))
    }

    /// Take in `other`, and return the bytes that were not here before.
    pub fn absorb(&mut self, other: &Self) -> u64 {
        let mut new = 0_u64;
        for (key, sizes) in &other.sizes {
            // Most keys are known, so this copies only those that are not.
            if !self.sizes.contains_key(key) {
                self.sizes.insert(key.clone(), HashMap::with_capacity(sizes.len()));
            }
            let Some(known) = self.sizes.get_mut(key) else { continue };
            for (offset, len) in sizes {
                new = new.saturating_add(if known.insert(*offset, *len).is_none() { *len } else { 0 });
            }
        }
        new
    }

    /// Take in what the last walk found, and return what was not here before.
    pub(crate) fn gather(&mut self) -> Self {
        // Only collection needs their names.
        self.walked.objects.clear();
        // What lies in an object of its own begins at its start.
        let blobs = std::mem::take(&mut self.walked.blobs).into_iter().map(|(key, blob)| (key, 0, blob.len));
        let chunks = self.walked.chunks.take().into_iter().flatten();
        let chunks = chunks.flat_map(|(pack, chunks)| {
            chunks.into_iter().map(move |(offset, (len, _))| (pack.clone(), offset, len))
        });
        let mut new = Self::default();
        for (key, offset, len) in chunks.chain(blobs) {
            let known = self.sizes.entry(key.clone()).or_default();
            if known.insert(offset, len).is_none() {
                new.sizes.entry(key).or_default().insert(offset, len);
            }
        }
        new
    }
}

/// What the leaves of a tree hold.
#[derive(Clone, Copy)]
pub(crate) enum Tree {
    Table(Index),
    Cache,
}

impl Reach {
    /// Other stores keep their own objects.
    pub fn add(&mut self, extent: Extent) {
        if extent.origin != self.home {
            return;
        }
        if let Some(chunks) = &mut self.chunks
            && extent.key.starts_with("packs/")
        {
            let pack = chunks.entry(extent.key.clone()).or_default();
            pack.insert(extent.offset, (extent.len, extent.hash));
        }
        self.objects.insert(extent.key);
    }

    /// Take in what another walk over the same store found.
    pub fn absorb(&mut self, other: Self) {
        self.objects.extend(other.objects);
        self.blobs.extend(other.blobs);
        for (pack, chunks) in other.chunks.into_iter().flatten() {
            self.chunks.get_or_insert_default().entry(pack).or_default().extend(chunks);
        }
        for (file, pages) in other.pages {
            self.pages.entry(file).or_default().extend(pages);
        }
    }

    /// The pages that were read of a file of them.
    pub fn pages_of(&self, key: &str) -> Option<&Map<u32, (u32, u64)>> {
        let id = key.strip_prefix("manifests/")?.strip_suffix(".mpk")?;
        self.pages.get(&PackId::from_str_radix(id, 16).ok()?)
    }
}

pub(crate) fn commit_key(id: &str) -> String {
    format!("commits/{id}.cbor")
}

/// The commit stored under a key.
pub(crate) fn commit_id(key: &str) -> Option<&str> {
    key.strip_prefix("commits/")?.strip_suffix(".cbor")
}

/// Every table version inside a commit.
pub(crate) fn tables(commit: &mut Commit) -> impl Iterator<Item = &mut TableRoot> {
    let outputs = commit.loop_checkpoints.values_mut().flatten().flat_map(|point| point.outputs.values_mut());
    commit.tables.values_mut().chain(commit.sys_tables.values_mut()).chain(outputs)
}

impl TableStore {
    /// This store reading a commit of `home`. A fetched commit names the store that has its data instead of 0.
    pub(crate) fn scoped(&self, home: OriginId, commit: &Commit) -> Self {
        let mut origins = commit.origin_table.clone();
        match origins.first_mut() {
            Some(first) if *first == 0 => *first = home,
            Some(_) => {}
            None => origins.push(home),
        }
        self.with_origins(&origins)
    }

    /// Add a commit, its data, and what it knows about that.
    pub(crate) async fn reach_commit(&self, id: &str, commit: &Commit, reach: &mut Reach) -> Result<()> {
        reach.objects.insert(commit_key(id));
        let scoped = self.scoped(reach.home, commit);
        let mut roots: Vec<_> = tables(&mut commit.clone()).map(|table| table.clone()).collect();
        if let Some(extent) = &commit.meta_extent {
            // The data of another store may be gone or closed to us, and it is not ours to keep.
            if scoped.place(extent).origin == reach.home {
                let (mut meta, _) = scoped.read_meta(extent, SlabTier::Bypass).await?;
                roots.extend(meta.tables_mut().map(|table| table.clone()));
            }
            reach.add(scoped.place(extent));
        }
        scoped.reach_tables(&roots, reach).await
    }

    /// Stored size of a table in this store, with its overlays and blobs but without its indexes.
    pub async fn stored_bytes(&self, root: &TableRoot) -> Result<u64> {
        let home = self.origins[0];
        let mut reach = Reach { home, chunks: Some(Map::new()), ..Reach::default() };
        self.reach_tables(std::slice::from_ref(root), &mut reach).await?;
        let chunks = reach.chunks.iter().flatten().flat_map(|(_, chunks)| chunks.values());
        let blobs = reach.blobs.values().map(|blob| blob.len);
        Ok(chunks.map(|(len, _)| len).sum::<u64>() + blobs.sum::<u64>())
    }

    /// Add what these tables have in the local store, and return what `parts` did not have before. Tree pages that
    /// `parts` has seen are not read again.
    pub async fn add_parts(&self, roots: &[TableRoot], parts: &mut Parts) -> Result<Parts> {
        parts.walked.chunks = Some(Map::new());
        self.reach_tables(roots, &mut parts.walked).await?;
        Ok(parts.gather())
    }

    /// The same for one extent of a commit.
    pub fn add_extent(&self, extent: &Extent, parts: &mut Parts) -> Parts {
        parts.walked.chunks = Some(Map::new());
        parts.walked.add(self.place(extent));
        parts.gather()
    }

    pub(crate) async fn reach_tables(&self, roots: &[TableRoot], reach: &mut Reach) -> Result<()> {
        let mut queue = Vec::new();
        for root in roots {
            match Manifest::open(root)? {
                Manifest::Inline(maps) => {
                    for (index, map) in maps {
                        for (key, value) in map {
                            self.reach_entry(index, &key, &value, reach)?;
                        }
                    }
                }
                Manifest::Trees(root) => {
                    let table = |(index, tree)| (Tree::Table(index), tree);
                    queue.extend(root.row_tree_root.map(|tree| table((Index::Rows, tree))));
                    let key = root.key_tree_root.zip(root.key_column);
                    queue.extend(key.map(|(tree, column)| table((Index::Keys(column), tree))));
                    queue.extend(
                        root.col_tree_roots.iter().map(|(i, tree)| table((Index::Column(*i), *tree))),
                    );
                    queue.extend(
                        root.blob_refs_roots.iter().map(|(i, tree)| table((Index::Blobs(*i), *tree))),
                    );
                }
            }
            queue.extend(root.refresh_base_root.map(|tree| (Tree::Table(Index::Rows), tree)));
        }
        self.reach_pages(queue, reach).await
    }

    /// Add the unit cache tree and everything its entries reuse, but for those that are `gone`.
    pub(crate) async fn reach_cache(
        &self,
        root: PagePtr,
        gone: &HashSet<Bytes>,
        reach: &mut Reach,
    ) -> Result<()> {
        self.walk_pages(vec![(Tree::Cache, root)], gone, reach).await
    }

    async fn reach_pages(&self, queue: Vec<(Tree, PagePtr)>, reach: &mut Reach) -> Result<()> {
        self.walk_pages(queue, &HashSet::new(), reach).await
    }

    async fn walk_pages(
        &self,
        mut queue: Vec<(Tree, PagePtr)>,
        gone: &HashSet<Bytes>,
        reach: &mut Reach,
    ) -> Result<()> {
        while !queue.is_empty() {
            for (tree, entries) in self.next_leaves(&mut queue, reach).await? {
                match tree {
                    Tree::Table(index) => {
                        for (key, value) in entries {
                            self.reach_entry(index, &key, &value, reach)?;
                        }
                    }
                    Tree::Cache => {
                        let kept = entries.into_iter().filter(|(key, _)| !gone.contains(key));
                        self.reach_units(kept.collect(), reach).await?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Read some pages of the queue that `reach` does not have yet. Their children join the queue.
    pub(crate) async fn next_leaves(
        &self,
        queue: &mut Vec<(Tree, PagePtr)>,
        reach: &mut Reach,
    ) -> Result<Vec<(Tree, Vec<(Bytes, Bytes)>)>> {
        let mut wanted = Vec::new();
        for (tree, page) in queue.split_off(queue.len().saturating_sub(PAGES)) {
            if !self.is_home(page.origin_idx, reach) {
                continue;
            }
            let known = reach.pages.entry(page.mpk_id).or_default();
            if known.insert(page.offset, (page.len, page.page_hash)).is_none() {
                reach.objects.insert(format!("manifests/{:032x}.mpk", page.mpk_id));
                wanted.push((tree, page));
            }
        }
        let pages: Vec<_> = wanted.iter().map(|(_, page)| *page).collect();
        let mut leaves = Vec::new();
        for ((tree, _), page) in
            wanted.into_iter().zip(self.storage.tree_pages(&pages, SlabTier::Bypass).await?)
        {
            match page {
                TreePage::Internal(children) => queue.extend(children.into_iter().map(|child| (tree, child))),
                TreePage::Leaf(entries) => leaves.push((tree, entries)),
            }
        }
        Ok(leaves)
    }

    async fn reach_units(&self, entries: Vec<(Bytes, Bytes)>, reach: &mut Reach) -> Result<()> {
        for (key, value) in entries {
            if let Some(extents) = self.reuse_extents(&key, &value, SlabTier::Bypass).await? {
                extents.into_iter().for_each(|(extent, _)| reach.add(extent));
                continue;
            }
            self.reach_unit(decode_cbor(&value)?, reach).await?;
        }
        Ok(())
    }

    pub(crate) async fn reach_unit(&self, unit: Completion, reach: &mut Reach) -> Result<()> {
        let tables = unit.ports.into_iter().map(|port| port.table);
        let tables: Vec<_> = tables.chain(unit.counts.into_values()).chain(unit.routes).collect();
        Box::pin(self.reach_tables(&tables, reach)).await
    }

    /// Whether an origin index means the walked store. A cached unit can name origins that only the commit
    /// it was made for lists, and those are other stores.
    fn is_home(&self, index: u16, reach: &Reach) -> bool {
        self.origins.get(usize::from(index)) == Some(&reach.home)
    }

    fn reach_entry(&self, index: Index, key: &[u8], value: &[u8], reach: &mut Reach) -> Result<()> {
        match index {
            Index::Rows if key.is_empty() => {}
            Index::Rows => {
                let row: RowBlock = decode(value)?;
                let patches = row.overlays.into_iter().filter_map(|slice| slice.replacement);
                patches.for_each(|extent| reach.add(self.place(&extent)));
            }
            Index::Column(_) => {
                let chunk: ColBlock = decode(value)?;
                if self.is_home(chunk.origin_idx, reach) {
                    reach.add(chunk.extent(&self.origins)?);
                }
            }
            Index::Blobs(_) => {
                let blob: BlobExtent = decode(value)?;
                if !self.is_home(blob.origin_idx, reach) {
                    return Ok(());
                }
                let extent = blob_extent(&parse_blob_key(key)?, &blob, &self.origins)?;
                if matches!(blob.location, BlobLocation::Standalone { .. }) {
                    reach.blobs.insert(extent.key.clone(), extent.clone());
                }
                reach.add(extent);
            }
            Index::Keys(_) => {}
        }
        Ok(())
    }

    /// An extent as this commit's origin table means it. Overlays name their own store by 0.
    pub(crate) fn place(&self, extent: &Extent) -> Extent {
        let origin = if extent.origin == 0 { self.origins[0] } else { extent.origin };
        Extent { origin, ..extent.clone() }
    }
}

pub(crate) fn missing_commit(id: &str) -> tl_core::Error {
    runtime(format!("commit {id} is missing"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_that_cannot_be_true_do_not_overflow() {
        let sizes = HashMap::from([("packs/a".to_owned(), HashMap::from([(0, u64::MAX), (64, 1)]))]);
        let broken = Parts { sizes, ..Parts::default() };
        assert_eq!(broken.bytes(), u64::MAX);
        assert_eq!(Parts::default().absorb(&broken), u64::MAX);
    }
}
