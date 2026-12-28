//! Every object a commit needs. Pages that versions share are read once, and past the slab, so that a
//! walk over old versions does not push out what runs use.
use std::collections::{HashMap, HashSet};

use bytes::Bytes;
use tl_core::{Map, Result, runtime};
use tl_storage::{SlabTier, TreePage};
use tl_types::{
    BlobExtent, BlobLocation, Commit, Completion, Extent, OriginId, PackId, PagePtr, RawHash, TableRoot,
};

use crate::cbor::decode_cbor;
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

/// What the leaves of a tree hold.
#[derive(Clone, Copy)]
enum Tree {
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
    /// This store reading a commit of `home`.
    pub(crate) fn scoped(&self, home: OriginId, commit: &Commit) -> Self {
        let mut origins = commit.origin_table.clone();
        match origins.first_mut() {
            Some(first) => *first = home,
            None => origins.push(home),
        }
        self.with_origins(&origins)
    }

    /// Add a commit and its data.
    pub(crate) async fn reach_commit(&self, id: &str, commit: &Commit, reach: &mut Reach) -> Result<()> {
        reach.objects.insert(commit_key(id));
        let scoped = self.scoped(reach.home, commit);
        let roots: Vec<_> = tables(&mut commit.clone()).map(|table| table.clone()).collect();
        scoped.reach_tables(&roots, reach).await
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

    /// Add the unit cache tree and everything its entries reuse.
    pub(crate) async fn reach_cache(&self, root: PagePtr, reach: &mut Reach) -> Result<()> {
        self.reach_pages(vec![(Tree::Cache, root)], reach).await
    }

    async fn reach_pages(&self, mut queue: Vec<(Tree, PagePtr)>, reach: &mut Reach) -> Result<()> {
        while !queue.is_empty() {
            let mut batch = queue.split_off(queue.len().saturating_sub(PAGES));
            let mut wanted = Vec::with_capacity(batch.len());
            for (tree, page) in batch.drain(..) {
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
            for ((tree, _), page) in
                wanted.into_iter().zip(self.storage.tree_pages(&pages, SlabTier::Bypass).await?)
            {
                match (page, tree) {
                    (TreePage::Internal(children), _) => {
                        queue.extend(children.into_iter().map(|child| (tree, child)))
                    }
                    (TreePage::Leaf(entries), Tree::Table(index)) => {
                        for (key, value) in entries {
                            self.reach_entry(index, &key, &value, reach)?;
                        }
                    }
                    (TreePage::Leaf(entries), Tree::Cache) => self.reach_units(entries, reach).await?,
                }
            }
        }
        Ok(())
    }

    async fn reach_units(&self, entries: Vec<(Bytes, Bytes)>, reach: &mut Reach) -> Result<()> {
        for (key, value) in entries {
            if let Some(extents) = self.reuse_extents(&key, &value, SlabTier::Bypass).await? {
                extents.into_iter().for_each(|extent| reach.add(extent));
                continue;
            }
            let unit: Completion = decode_cbor(&value)?;
            let tables: Vec<_> = unit.ports.into_iter().map(|port| port.table).collect();
            Box::pin(self.reach_tables(&tables, reach)).await?;
        }
        Ok(())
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
