//! Repack chunks out of mostly dead packs. The new commit differs only in where its data is.
use bytes::Bytes;
use tl_core::{Map, Result, runtime};
use tl_storage::{SlabTier, Storage, TreeEdit};
use tl_types::{BlobExtent, BlobLocation, Extent, PackId, RawHash, ReadSet, TableRoot};

use super::Run;
use super::pages::Pages;
use crate::CommitOutcome;
use crate::blocks::pack_bytes;
use crate::manifest::entry::{ColBlock, RowBlock, decode, pack_key, parse_pack_key};
use crate::manifest::{Edits, Index, Manifest, put};
use crate::meta::Relocated;
use crate::store::TableStore;
use crate::walk::{missing_commit, tables};

/// Source bytes held at a time.
const GROUP_BYTES: u64 = 64 << 20;

/// New places of chunks by their old pack and offset.
pub(crate) type Moves = Map<(String, u64), (PackId, Extent)>;

/// One chunk to move.
struct Live {
    scope: String,
    extent: Extent,
}

impl Run<'_> {
    pub(super) async fn compact(&mut self) -> Result<()> {
        let chunks = self.fragmented().await?;
        if chunks.is_empty() {
            return Ok(());
        }
        let mut packs: Vec<_> = chunks.iter().map(|chunk| &chunk.extent.key).collect();
        packs.dedup();
        self.report.compacted_packs = packs.len() as u64;
        if self.dry_run {
            return Ok(());
        }
        let moves = self.store.repack(chunks).await?;
        for (branch, id) in self.marks.branches.clone() {
            self.republish(&branch, &id, &moves).await?;
        }
        Ok(())
    }

    /// Used chunks of the packs that are less than half used and belong to nothing but branch tips.
    async fn fragmented(&self) -> Result<Vec<Live>> {
        let Some(used) = &self.marks.tips.chunks else { return Ok(Vec::new()) };
        let mut found = Vec::new();
        let mut pages = Pages::new("packs/");
        while let Some(page) = pages.next(&**self.store.local()).await? {
            for entry in page {
                let Some(chunks) = used.get(&entry.key) else { continue };
                let live: u64 = chunks.values().map(|(len, _)| len).sum();
                if live * 2 >= entry.len || self.marks.pinned.objects.contains(&entry.key) {
                    continue;
                }
                let scope = entry.key.strip_prefix("packs/").and_then(|key| key.rsplit_once('/'));
                let (scope, _) =
                    scope.ok_or_else(|| runtime(format!("unexpected pack name {}", entry.key)))?;
                found.extend(chunks.iter().map(|(&offset, &(len, hash))| Live {
                    scope: scope.to_owned(),
                    extent: Extent { origin: 0, key: entry.key.clone(), offset, len, hash },
                }));
            }
        }
        Ok(found)
    }

    /// Point a branch at the new places. A branch that moved on keeps its old packs until next time.
    async fn republish(&mut self, branch: &str, id: &str, moves: &Moves) -> Result<()> {
        let mut commit = self.store.stored_commit(0, id).await?.ok_or_else(|| missing_commit(id))?;
        if commit.origin_table.first().is_some_and(|origin| *origin != 0) {
            // A fetched branch reads another store, where nothing moved.
            return Ok(());
        }
        let store = self.store.scoped(0, &commit);
        let (mut changed, mut known) = (false, Relocated::default());
        for table in tables(&mut commit) {
            let moved = store.relocate_once(table, moves, &mut known).await?;
            changed |= moved != *table;
            *table = moved;
        }
        if let Some(extent) = commit.meta_extent.clone().filter(|extent| extent.origin == 0) {
            let (mut meta, _) = store.read_meta(&extent, SlabTier::Bypass).await?;
            changed |= moves.contains_key(&(extent.key.clone(), extent.offset));
            for table in meta.tables_mut().collect::<Vec<_>>() {
                let moved = store.relocate_once(table, moves, &mut known).await?;
                changed |= moved != *table;
                *table = moved;
            }
            if changed {
                let (scope, _) = parse_pack_key(&extent.key)
                    .ok_or_else(|| runtime(format!("unexpected pack name {}", extent.key)))?;
                commit.meta_extent = Some(self.store.write_meta(scope, meta, Vec::new()).await?.1);
            }
        }
        if !changed {
            return Ok(());
        }
        let (head, state) = self.store.head(branch).await?;
        if head.head.as_deref() != Some(id) {
            return Ok(());
        }
        commit.parent = Some(id.to_owned());
        commit.compacted_from = commit.parent.clone();
        commit.created_ms = self.store.local().server_time_ms().await?.max(self.now);
        let read_set =
            ReadSet { branch: branch.to_owned(), expected_head: head.head.clone(), ..ReadSet::default() };
        match self.store.publish(branch, state.token.as_ref(), &read_set, &commit, None).await? {
            CommitOutcome::Published(_) | CommitOutcome::Conflict { .. } => Ok(()),
        }
    }
}

impl TableStore {
    async fn repack(&self, chunks: Vec<Live>) -> Result<Moves> {
        let mut moves = Moves::new();
        let mut chunks = chunks.into_iter().peekable();
        while let Some(first) = chunks.next() {
            let (scope, mut bytes) = (first.scope, first.extent.len);
            let mut extents = vec![first.extent];
            while let Some(next) =
                chunks.next_if(|next| next.scope == scope && bytes + next.extent.len <= GROUP_BYTES)
            {
                bytes += next.extent.len;
                extents.push(next.extent);
            }
            let bodies = self.storage.read_with_tier(&extents, SlabTier::Bypass).await?;
            let bodies: Vec<(Bytes, RawHash)> =
                bodies.into_iter().zip(&extents).map(|(data, extent)| (data, extent.hash)).collect();
            let places = pack_bytes(self, &scope, bodies).await?;
            moves.extend(extents.into_iter().zip(places).map(|(old, new)| ((old.key, old.offset), new)));
        }
        Ok(moves)
    }

    /// `relocate` that gives equal tables equal new versions.
    async fn relocate_once(
        &self,
        table: &TableRoot,
        moves: &Moves,
        known: &mut Relocated,
    ) -> Result<TableRoot> {
        if let Some(moved) = known.get(table)? {
            return Ok(moved);
        }
        let moved = self.relocate(table, moves).await?;
        known.insert(table, &moved)?;
        Ok(moved)
    }

    /// The table with moved chunks at their new places. Values, descriptors and row order stay the same.
    async fn relocate(&self, table: &TableRoot, moves: &Moves) -> Result<TableRoot> {
        let manifest = Manifest::open(table)?;
        let columns = manifest.columns().into_iter().flat_map(|i| [Index::Column(i), Index::Blobs(i)]);
        let mut edits = Edits::new();
        // Nothing moved in other stores, and they may be out of reach.
        for index in columns.chain([Index::Rows]).filter(|index| manifest.is_home(*index)) {
            let mut entries = manifest.scans(self, [index], Vec::new()..Vec::new(), SlabTier::Bypass);
            while let Some((key, value)) = entries.next().await?.pop().flatten() {
                if let Some(edit) = moved(index, &key, &value, moves)? {
                    edits.entry(index).or_default().push(edit);
                }
            }
        }
        // The index behind a rollback shares the chunks of the columns and has overlays of its own.
        let refresh_base_root = match table.refresh_base_root {
            Some(base) if base.origin_idx == 0 => {
                let rows = TableRoot { row_tree_root: Some(base), ..TableRoot::default() };
                let rows = Box::pin(self.relocate(&rows, moves)).await?;
                rows.row_tree_root
            }
            other => other,
        };
        if edits.is_empty() {
            return Ok(TableRoot { refresh_base_root, ..table.clone() });
        }
        let root = manifest.edit(self, edits).await?.seal(self, table.rows).await?;
        Ok(TableRoot { refresh_base_root, ..root })
    }
}

/// Replacement for an entry whose data moved.
pub(crate) fn moved(index: Index, key: &[u8], value: &[u8], moves: &Moves) -> Result<Option<TreeEdit>> {
    let find = |scope: &str, pack, offset| moves.get(&(pack_key(scope, pack), offset));
    match index {
        Index::Column(_) => {
            let mut entry: ColBlock = decode(value)?;
            if entry.origin_idx == 0
                && let Some((pack_id, place)) = find(&entry.scope_id, entry.pack_id, entry.offset)
            {
                (entry.pack_id, entry.offset) = (*pack_id, place.offset);
                return put(key.to_vec(), &entry).map(Some);
            }
        }
        Index::Blobs(_) => {
            let mut entry: BlobExtent = decode(value)?;
            if let BlobLocation::Packed { pack_id, offset, .. } = &mut entry.location
                && entry.origin_idx == 0
                && let Some((pack, place)) = find(&entry.scope_id, *pack_id, *offset)
            {
                (*pack_id, *offset) = (*pack, place.offset);
                return put(key.to_vec(), &entry).map(Some);
            }
        }
        Index::Rows if !key.is_empty() => {
            let mut entry: RowBlock = decode(value)?;
            let mut changed = false;
            for extent in entry.overlays.iter_mut().filter_map(|slice| slice.replacement.as_mut()) {
                if extent.origin == 0
                    && let Some((_, place)) = moves.get(&(extent.key.clone(), extent.offset))
                {
                    (*extent, changed) = (place.clone(), true);
                }
            }
            if changed {
                return put(key.to_vec(), &entry).map(Some);
            }
        }
        Index::Rows | Index::Keys(_) => {}
    }
    Ok(None)
}
