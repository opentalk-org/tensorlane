//! What a commit knows about its tables, stored beside the system tables of its run.
use std::sync::Arc;

use bytes::Bytes;
use tl_core::{Map, Result, runtime};
use tl_objects::Tally;
use tl_storage::{SlabTier, Storage};
use tl_types::{Commit, CommitMeta, Extent, TableRoot, decode_cbor, encode_cbor};

use crate::WriteRequest;
use crate::commit::guard;
use crate::store::TableStore;

impl TableStore {
    /// The metadata of a commit, from memory if it was used lately. `None` if the commit has none.
    pub async fn commit_meta(&self, commit: &Commit) -> Result<Option<Arc<CommitMeta>>> {
        let Some(extent) = &commit.meta_extent else { return Ok(None) };
        if let Some(known) = guard(&self.metas).get(&extent.hash) {
            return Ok(Some(known));
        }
        let store = self.with_origins(&commit.origin_table);
        let (meta, bytes) = store.read_meta(extent, SlabTier::Demand).await?;
        let meta = Arc::new(meta);
        guard(&self.metas).insert(extent.hash, meta.clone(), bytes);
        Ok(Some(meta))
    }

    /// The same for a walk over old versions, which leaves what runs use in memory and in the slab as it is.
    pub async fn commit_meta_cold(&self, commit: &Commit) -> Result<Option<Arc<CommitMeta>>> {
        let Some(extent) = &commit.meta_extent else { return Ok(None) };
        if let Some(known) = guard(&self.metas).peek(&extent.hash) {
            return Ok(Some(known));
        }
        let store = self.with_origins(&commit.origin_table);
        Ok(Some(Arc::new(store.read_meta(extent, SlabTier::Bypass).await?.0)))
    }

    /// The metadata as the store has it, and its size.
    pub(crate) async fn read_meta(&self, extent: &Extent, tier: SlabTier) -> Result<(CommitMeta, usize)> {
        // It shares a pack with rows, but it is no payload, so a run that it proves complete has read none.
        let apart = Arc::new(Tally::default());
        let data = apart.count(self.storage.read_with_tier(&[self.place(extent)], tier)).await?;
        let data = data.first().ok_or_else(|| runtime("the metadata of a commit was not read"))?;
        Ok((decode_cbor(data).map_err(|e| e.context("metadata of a commit"))?, data.len()))
    }

    /// Store the metadata of a commit together with `tables`, in one pack. Returns those tables and the
    /// value of `Commit::meta_extent`.
    pub async fn write_meta(
        &self,
        scope: &str,
        meta: CommitMeta,
        tables: Vec<WriteRequest>,
    ) -> Result<(Vec<TableRoot>, Extent)> {
        let data = Bytes::from(encode_cbor(&meta)?);
        let bytes = data.len();
        let (roots, mut places) = self.write_bundle(scope, tables, vec![data]).await?;
        let extent = places.pop().ok_or_else(|| runtime("the metadata of a commit was not written"))?;
        guard(&self.metas).insert(extent.hash, Arc::new(meta), bytes);
        Ok((roots, extent))
    }
}

/// New versions of tables by their old one. A table that a commit and its metadata both name has to stay the
/// same table when its data moves.
#[derive(Default)]
pub(crate) struct Relocated(Map<Vec<u8>, TableRoot>);

impl Relocated {
    pub fn get(&self, old: &TableRoot) -> Result<Option<TableRoot>> {
        Ok(self.0.get(&encode_cbor(old)?).cloned())
    }

    pub fn insert(&mut self, old: &TableRoot, new: &TableRoot) -> Result<()> {
        self.0.insert(encode_cbor(old)?, new.clone());
        Ok(())
    }
}
