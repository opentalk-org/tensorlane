//! The indexes of one table: maps inside the commit while they fit in 4 KiB, B+Trees after that.
pub(crate) mod diff;
pub(crate) mod entry;
pub(crate) mod rows;
pub(crate) mod spans;
pub(crate) mod visible;

use std::ops::Range;

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, future::try_join_all, stream};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_storage::{SlabTier, Storage, TreeEdit, TreeScans, TreeStream};
use tl_types::{BlobExtent, PagePtr, TableRoot, decode_cbor_compact, encode_cbor_compact};

use self::entry::{ColBlock, Header, RowBlock, decode, encode};
use crate::store::TableStore;

const MAX_INLINE: usize = 4 << 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) enum Index {
    Rows,
    Column(usize),
    Blobs(usize),
    /// Places of the primary keys in this column.
    Keys(usize),
}

type Entries = Map<Vec<u8>, Vec<u8>>;
/// Changes to one table by index. An index without edits is still created.
pub(crate) type Edits = Map<Index, Vec<TreeEdit>>;

#[derive(Clone, Debug)]
pub(crate) enum Manifest {
    Inline(Map<Index, Entries>),
    /// Without `refresh_base_root`. An edit makes that base unusable, so whoever keeps it has to say so.
    Trees(Box<TableRoot>),
}

/// Entries of several indexes side by side, each in key order.
pub(crate) enum Scans {
    Inline(Vec<std::vec::IntoIter<(Bytes, Bytes)>>),
    Trees { store: Box<TableStore>, trees: Vec<Option<(Index, PagePtr)>>, scans: TreeScans },
}

pub(crate) fn put(key: Vec<u8>, value: &impl Serialize) -> Result<TreeEdit> {
    Ok(TreeEdit { key, value: Some(encode(value)?) })
}

impl Scans {
    /// The next entry of every index, or `None` for those that have ended.
    pub async fn next(&mut self) -> Result<Vec<Option<(Bytes, Bytes)>>> {
        let (store, trees, scans) = match self {
            Self::Inline(maps) => return Ok(maps.iter_mut().map(Iterator::next).collect()),
            Self::Trees { store, trees, scans } => (store, trees, scans),
        };
        let mut entries = scans.next().await?.into_iter();
        let next = |tree: &Option<(Index, PagePtr)>| {
            let Some((index, root)) = tree else { return Ok(None) };
            let Some((key, value)) = entries.next().flatten() else { return Ok(None) };
            let value = rebase(store, root, *index, &key, value)?;
            Ok(Some((key, value)))
        };
        trees.iter().map(next).collect()
    }
}

impl Manifest {
    /// A table without any manifest is empty.
    pub fn open(root: &TableRoot) -> Result<Self> {
        match &root.inline_manifest {
            Some(data) => Ok(Self::Inline(decode_cbor_compact(data)?)),
            None if root.row_tree_root.is_none() => Ok(Self::Inline(Map::new())),
            None if root.key_tree_root.is_some() != root.key_column.is_some() => {
                Err(runtime("a table root has a key index without its column"))
            }
            None => Ok(Self::Trees(Box::new(TableRoot { refresh_base_root: None, ..root.clone() }))),
        }
    }

    pub fn contains(&self, index: Index) -> bool {
        match self {
            Self::Inline(maps) => maps.contains_key(&index),
            Self::Trees(root) => tree(root, index).is_some(),
        }
    }

    /// Whether this store has the entries of an index. A tree of another store may be out of reach.
    pub fn is_home(&self, index: Index) -> bool {
        match self {
            Self::Inline(_) => true,
            Self::Trees(root) => tree(root, index).is_none_or(|tree| tree.origin_idx == 0),
        }
    }

    /// Column numbers in use.
    pub fn columns(&self) -> Vec<usize> {
        match self {
            Self::Inline(maps) => {
                let column = |index: &Index| if let Index::Column(i) = index { Some(*i) } else { None };
                maps.keys().filter_map(column).collect()
            }
            Self::Trees(root) => root.col_tree_roots.keys().copied().collect(),
        }
    }

    /// Column of the key index, if the table has one.
    pub fn key_column(&self) -> Option<usize> {
        match self {
            Self::Inline(maps) => {
                maps.keys().find_map(|index| if let Index::Keys(i) = index { Some(*i) } else { None })
            }
            Self::Trees(root) => root.key_column,
        }
    }

    pub async fn get(&self, store: &TableStore, index: Index, key: &[u8]) -> Result<Option<Bytes>> {
        Ok(self.get_all(store, &[(index, key.to_vec())]).await?.pop().flatten())
    }

    /// Values in the order of `lookups`, with one round trip per tree level for all of them.
    pub async fn get_all(
        &self,
        store: &TableStore,
        lookups: &[(Index, Vec<u8>)],
    ) -> Result<Vec<Option<Bytes>>> {
        let root = match self {
            Self::Inline(maps) => {
                let find = |(index, key): &(Index, Vec<u8>)| {
                    maps.get(index)?.get(key).map(|value| Bytes::copy_from_slice(value))
                };
                return Ok(lookups.iter().map(find).collect());
            }
            Self::Trees(root) => root,
        };
        let present = lookups.iter().enumerate();
        let present = present.filter_map(|(i, (index, key))| Some((i, (*tree(root, *index)?, &key[..]))));
        let (places, asked): (Vec<_>, Vec<_>) = present.unzip();
        let mut found = vec![None; lookups.len()];
        let values = store.storage.tree_get_batch(&asked, SlabTier::Demand).await?;
        for ((i, (tree, key)), value) in places.into_iter().zip(&asked).zip(values) {
            found[i] = value.map(|value| rebase(store, tree, lookups[i].0, key, value)).transpose()?;
        }
        Ok(found)
    }

    /// Entries of `indexes` with `range.start <= key < range.end`, where an empty end is unbounded.
    pub fn scans(
        &self,
        store: &TableStore,
        indexes: impl IntoIterator<Item = Index>,
        range: Range<Vec<u8>>,
        tier: SlabTier,
    ) -> Scans {
        match self {
            Self::Inline(maps) => {
                let within =
                    |key: &[u8]| key >= &range.start[..] && (range.end.is_empty() || key < &range.end[..]);
                let entries = |index| {
                    let map = maps.get(&index).into_iter().flatten().filter(|(key, _)| within(key));
                    let entries = map.map(|(k, v)| (Bytes::copy_from_slice(k), Bytes::copy_from_slice(v)));
                    entries.collect::<Vec<_>>().into_iter()
                };
                Scans::Inline(indexes.into_iter().map(entries).collect())
            }
            Self::Trees(root) => {
                let find = |index| tree(root, index).map(|tree| (index, *tree));
                let trees: Vec<_> = indexes.into_iter().map(find).collect();
                let present = trees.iter().flatten().map(|(_, tree)| (*tree, range.clone()));
                let scans = store.storage.tree_scans(present, tier);
                Scans::Trees { store: Box::new(store.clone()), trees, scans }
            }
        }
    }

    /// `scans` of one index.
    pub fn scan(&self, store: &TableStore, index: Index, range: Range<Vec<u8>>) -> TreeStream {
        let scans = self.scans(store, [index], range, SlabTier::Demand);
        Box::pin(stream::try_unfold(scans, |mut scans| async move {
            Ok(scans.next().await?.pop().flatten().map(|entry| (entry, scans)))
        }))
    }

    pub async fn header(&self, store: &TableStore) -> Result<Header> {
        let header = self.get(store, Index::Rows, b"").await?;
        header.map_or_else(|| Ok(Header::default()), |value| decode(&value))
    }

    /// The table with `edits` applied. Trees are written now with one PUT, inline maps by `seal`.
    pub async fn edit(self, store: &TableStore, edits: Edits) -> Result<Self> {
        let mut root = match self {
            Self::Inline(mut maps) => {
                for (index, edits) in edits {
                    let map = maps.entry(index).or_default();
                    for TreeEdit { key, value } in edits {
                        match value {
                            Some(value) => map.insert(key, value.into()),
                            None => map.remove(&key),
                        };
                    }
                }
                return Ok(Self::Inline(maps));
            }
            Self::Trees(root) => root,
        };
        let updates = edits.into_iter().map(|(index, edits)| {
            let old = tree(&root, index).copied();
            async move {
                Ok::<_, Error>(match old {
                    Some(old) if old.origin_idx != 0 => {
                        (index, None, copied(store, &old, index, edits).await?)
                    }
                    old => (index, old, edits),
                })
            }
        });
        let updates = try_join_all(updates).await?;
        let batch: Vec<_> = updates.iter().map(|(_, old, edits)| (old.as_ref(), &edits[..])).collect();
        let trees = store.storage.tree_update_batch(&batch).await?;
        for ((index, ..), tree) in updates.iter().zip(trees) {
            set_tree(&mut root, *index, tree);
        }
        Ok(Self::Trees(root))
    }

    /// Root of the table with `rows` visible rows. Maps that fit stay inside the commit.
    pub async fn seal(self, store: &TableStore, rows: u64) -> Result<TableRoot> {
        if let Self::Inline(maps) = &self {
            let data = encode_cbor_compact(maps)?;
            if data.len() <= MAX_INLINE {
                return Ok(TableRoot { inline_manifest: Some(data), rows, ..TableRoot::default() });
            }
        }
        self.into_trees(store, rows).await
    }

    /// The same table with every index in its own tree.
    pub async fn into_trees(self, store: &TableStore, rows: u64) -> Result<TableRoot> {
        let trees = match self {
            Self::Inline(maps) => {
                let whole = |(index, map): (Index, Entries)| {
                    let edits =
                        map.into_iter().map(|(key, value)| TreeEdit { key, value: Some(value.into()) });
                    (index, edits.collect())
                };
                let mut edits: Edits = maps.into_iter().map(whole).collect();
                edits.entry(Index::Rows).or_default();
                Self::Trees(Box::default()).edit(store, edits).await?
            }
            trees => trees,
        };
        match trees {
            Self::Trees(root) => Ok(TableRoot { rows, ..*root }),
            Self::Inline(_) => Err(runtime("a table manifest was not written")),
        }
    }
}

/// Select, order and rename columns. The key index goes along with its column. Trees are shared, so this
/// reads nothing, and it writes only if repeated columns outgrow the inline limit.
pub(crate) async fn project(store: &TableStore, table: &TableRoot, columns: &[usize]) -> Result<TableRoot> {
    let missing = |i: &usize| invalid(format!("column {i} is not in the table"));
    let manifest = Manifest::open(table)?;
    let key = manifest.key_column();
    let key = key.and_then(|key| Some((key, columns.iter().position(|&column| column == key)?)));
    let maps = match manifest {
        Manifest::Inline(maps) => maps,
        Manifest::Trees(_) => {
            let mut root = TableRoot {
                col_tree_roots: Map::new(),
                blob_refs_roots: Map::new(),
                key_tree_root: table.key_tree_root.filter(|_| key.is_some()),
                key_column: key.map(|(_, to)| to),
                ..table.clone()
            };
            for (to, from) in columns.iter().enumerate() {
                let tree = table.col_tree_roots.get(from).ok_or_else(|| missing(from))?;
                root.col_tree_roots.insert(to, *tree);
                if let Some(blobs) = table.blob_refs_roots.get(from) {
                    root.blob_refs_roots.insert(to, *blobs);
                }
            }
            return Ok(root);
        }
    };
    if table.inline_manifest.is_none() {
        // A table without rows and manifest has no columns to miss.
        return Ok(table.clone());
    }
    let mut picked: Map<Index, Entries> = Map::new();
    let mut pick = |from: Index, to: Index| match maps.get(&from) {
        Some(map) => picked.insert(to, map.clone()).is_none(),
        None => false,
    };
    pick(Index::Rows, Index::Rows);
    if let Some((from, to)) = key {
        pick(Index::Keys(from), Index::Keys(to));
    }
    for (to, from) in columns.iter().enumerate() {
        if !pick(Index::Column(*from), Index::Column(to)) {
            return Err(missing(from));
        }
        pick(Index::Blobs(*from), Index::Blobs(to));
    }
    Manifest::Inline(picked).seal(store, table.rows).await
}

fn tree(root: &TableRoot, index: Index) -> Option<&PagePtr> {
    match index {
        Index::Rows => root.row_tree_root.as_ref(),
        Index::Column(i) => root.col_tree_roots.get(&i),
        Index::Blobs(i) => root.blob_refs_roots.get(&i),
        Index::Keys(i) => root.key_tree_root.as_ref().filter(|_| root.key_column == Some(i)),
    }
}

fn set_tree(root: &mut TableRoot, index: Index, tree: PagePtr) {
    match index {
        Index::Rows => root.row_tree_root = Some(tree),
        Index::Column(i) => drop(root.col_tree_roots.insert(i, tree)),
        Index::Blobs(i) => drop(root.blob_refs_roots.insert(i, tree)),
        Index::Keys(i) => (root.key_tree_root, root.key_column) = (Some(tree), Some(i)),
    }
}

/// Edits that rebuild an upstream tree locally. Its entries mean its own store by origin 0, so they
/// cannot share pages with local ones.
async fn copied(
    store: &TableStore,
    root: &PagePtr,
    index: Index,
    edits: Vec<TreeEdit>,
) -> Result<Vec<TreeEdit>> {
    let entries = store.storage.tree_scan(root, Vec::new()..Vec::new());
    let entries = entries.map(|entry| {
        let (key, value) = entry?;
        let value = rebase(store, root, index, &key, value)?;
        Ok(TreeEdit { key: key.into(), value: Some(value) })
    });
    let mut all: Vec<_> = entries.try_collect().await?;
    all.extend(edits);
    Ok(all)
}

/// Translate an entry of an upstream tree to the origin table of this commit.
fn rebase(store: &TableStore, root: &PagePtr, index: Index, key: &[u8], value: Bytes) -> Result<Bytes> {
    if root.origin_idx == 0 {
        return Ok(value);
    }
    let shift = |inner: &mut u16| match *inner {
        0 => {
            *inner = root.origin_idx;
            Ok(())
        }
        _ => Err(runtime("an upstream table that itself points upstream has to be pulled first")),
    };
    match index {
        Index::Column(_) => {
            let mut entry: ColBlock = decode(&value)?;
            shift(&mut entry.origin_idx)?;
            encode(&entry)
        }
        Index::Blobs(_) => {
            let mut entry: BlobExtent = decode(&value)?;
            shift(&mut entry.origin_idx)?;
            encode(&entry)
        }
        Index::Rows if !key.is_empty() => {
            let mut entry: RowBlock = decode(&value)?;
            let origin = entry::origin(&store.origins, root.origin_idx)?;
            for extent in entry.overlays.iter_mut().filter_map(|slice| slice.replacement.as_mut()) {
                if extent.origin == 0 {
                    extent.origin = origin;
                }
            }
            encode(&entry)
        }
        Index::Rows | Index::Keys(_) => Ok(value),
    }
}
