//! Copy some tables of a commit to another store, and nothing of its other tables or older versions.
use std::collections::HashSet;
use std::sync::Arc;

use futures_util::{StreamExt, TryStreamExt, stream};
use tl_core::{Map, Result, invalid, runtime};
use tl_objects::{Objects, Payload};
use tl_storage::{PackTrailerEntry, SlabTier, TreeEdit, pack_has_only, read_pack_trailer};
use tl_types::{OriginId, TableRoot};

use crate::blocks::pack_bytes;
use crate::gc::compact::{Moves, moved};
use crate::manifest::entry::parse_pack_key;
use crate::manifest::{Edits, Index, Manifest};
use crate::store::TableStore;
use crate::transfer::{COPIES, absent, payloads, slice};
use crate::walk::Reach;

/// Index entries that are held until they are written.
const BATCH_BYTES: usize = 4 << 20;

/// What became of an object that the other store lacked.
enum Carried {
    Whole,
    /// Its chunks that the tables use are in new packs.
    Moved(Moves),
    /// It has index pages of something else, so the tables need new ones.
    Mixed(String),
}

impl TableStore {
    /// Copy what some tables of one commit need and `to` lacks. All of it has to be in `src` itself. Objects that hold
    /// nothing else are copied as they are. Returns the tables as `to` has them and the number of its new objects. No
    /// commit there refers to them yet.
    pub async fn transfer_tables(
        &self,
        src: OriginId,
        to: &TableStore,
        roots: &[TableRoot],
    ) -> Result<(Vec<TableRoot>, u64)> {
        let from = self.router.get(src)?;
        if Arc::ptr_eq(from, to.local()) {
            return Err(invalid("a transfer needs two different stores"));
        }
        let store = self.with_origins(&[src]);
        let empty = || Reach { home: src, chunks: Some(Map::new()), ..Reach::default() };
        let (mut reach, mut used) = (empty(), Vec::with_capacity(roots.len()));
        for root in roots {
            let mut own = empty();
            store.reach_tables(std::slice::from_ref(root), &mut own).await?;
            used.push(own.objects.clone());
            reach.absorb(own);
        }
        let missing = absent(to.local(), payloads(&reach)).await?;
        let carry: Vec<_> = missing.into_iter().map(|key| self.carry(&reach, from, to, key)).collect();
        let mut carry = stream::iter(carry).buffer_unordered(COPIES);
        let (mut moves, mut mixed, mut copied) = (Moves::new(), HashSet::new(), 0);
        while let Some(carried) = carry.try_next().await? {
            match carried {
                Carried::Whole => copied += 1,
                Carried::Moved(new) => {
                    copied += new.values().map(|(pack, _)| pack).collect::<HashSet<_>>().len() as u64;
                    mixed.extend(new.keys().map(|(key, _)| key.clone()));
                    moves.extend(new);
                }
                Carried::Mixed(key) => drop(mixed.insert(key)),
            }
        }
        let mut tables = Vec::with_capacity(roots.len());
        for (root, used) in roots.iter().zip(used) {
            if used.is_disjoint(&mixed) {
                tables.push(root.clone());
                continue;
            }
            let (table, files) = store.rebuild(root, to, &moves).await?;
            copied += files;
            tables.push(table);
        }
        Ok((tables, copied))
    }

    async fn carry(
        &self,
        reach: &Reach,
        from: &Arc<dyn Objects>,
        to: &TableStore,
        key: String,
    ) -> Result<Carried> {
        if reach.blobs.contains_key(&key) {
            return self.copy(reach, from, to.local(), key).await.map(|()| Carried::Whole);
        }
        let data = self.checked(reach, from, &key).await?;
        if let Some((scope, _)) = parse_pack_key(&key) {
            let wanted = reach.chunks.as_ref().and_then(|chunks| chunks.get(&key));
            let wanted = wanted.ok_or_else(|| runtime(format!("unexpected object {key}")))?;
            let chunks = read_pack_trailer(&data)?;
            let used = |chunk: &PackTrailerEntry| wanted.get(&chunk.offset) == Some(&(chunk.len, chunk.hash));
            let whole = chunks.iter().all(used) && pack_has_only(&data, &chunks);
            if !whole {
                let body = |(&offset, &(len, hash)): (&u64, &(u64, _))| {
                    let part =
                        slice(&data, offset, len).ok_or_else(|| runtime(format!("{key} is cut off")))?;
                    Ok((data.slice_ref(part), hash))
                };
                let bodies = wanted.iter().map(body).collect::<Result<_>>()?;
                let places = pack_bytes(to, scope, bodies).await?;
                let old = wanted.keys().map(|offset| (key.clone(), *offset));
                return Ok(Carried::Moved(old.zip(places).collect()));
            }
        } else {
            // Pages lie back to back, so these are all only if they fill the file.
            let pages = reach.pages_of(&key).into_iter().flat_map(Map::values);
            if pages.map(|(len, _)| u64::from(*len)).sum::<u64>() != data.len() as u64 {
                return Ok(Carried::Mixed(key));
            }
        }
        to.local().put(&key, Payload::Bytes(data)).await?;
        Ok(Carried::Whole)
    }

    /// Write all indexes of a table anew in `to`, with moved chunks at their new places. Values, descriptors and row
    /// order stay the same. Also returns the number of files with index pages.
    async fn rebuild(&self, table: &TableRoot, to: &TableStore, moves: &Moves) -> Result<(TableRoot, u64)> {
        let manifest = Manifest::open(table)?;
        let columns = manifest.columns().into_iter().flat_map(|i| [Index::Column(i), Index::Blobs(i)]);
        let indexes = columns.chain(manifest.key_column().map(Index::Keys)).chain([Index::Rows]);
        let inline = table.inline_manifest.is_some();
        let mut new = if inline { Manifest::Inline(Map::new()) } else { Manifest::Trees(Box::default()) };
        let (mut edits, mut bytes, mut files) = (Edits::new(), 0, 0);
        for index in indexes.filter(|index| manifest.contains(*index)) {
            edits.entry(index).or_default();
            let mut entries = manifest.scans(self, [index], Vec::new()..Vec::new(), SlabTier::Bypass);
            while let Some((key, value)) = entries.next().await?.pop().flatten() {
                bytes += key.len() + value.len() + size_of::<TreeEdit>();
                let same = || TreeEdit { key: key.to_vec(), value: Some(value.clone()) };
                let edit = moved(index, &key, &value, moves)?.unwrap_or_else(same);
                edits.entry(index).or_default().push(edit);
                if bytes >= BATCH_BYTES {
                    new = new.edit(to, std::mem::take(&mut edits)).await?;
                    (bytes, files) = (0, files + 1);
                }
            }
        }
        if !edits.is_empty() {
            new = new.edit(to, edits).await?;
            files += 1;
        }
        let mut root = new.seal(to, table.rows).await?;
        if inline {
            files = u64::from(root.row_tree_root.is_some());
        }
        // The index behind a rollback has overlays of its own.
        if let Some(base) = table.refresh_base_root {
            let rows = TableRoot { row_tree_root: Some(base), ..TableRoot::default() };
            let (rows, more) = Box::pin(self.rebuild(&rows, to, moves)).await?;
            (root.refresh_base_root, files) = (rows.row_tree_root, files + more);
        }
        Ok((root, files))
    }
}
