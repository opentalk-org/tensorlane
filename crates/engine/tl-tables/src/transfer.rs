//! Copy commits between stores without rewriting anything.
use std::sync::Arc;

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_core::{Map, Result, invalid, raw_hash, runtime};
use tl_objects::{Objects, Payload};
use tl_storage::{Storage, read_pack_trailer};
use tl_types::{Commit, OriginId};

use crate::store::TableStore;
use crate::walk::{Reach, commit_key, missing_commit};

const CHECKS: usize = 64;
/// Packs are held whole while they are checked.
pub(crate) const COPIES: usize = 4;

impl TableStore {
    /// Copy a commit, its history and all their objects that `dst` lacks. Data that a commit reads from
    /// further stores stays there. Commits are written last and oldest first, so that an interrupted copy
    /// leaves no commit without its data. So an ancestor that `dst` has with its data ends the walk, since all
    /// before it is there too. Collection there can keep a commit as a link without its data, which is copied again.
    /// The commit itself is always checked with its data. `vet` sees each commit up to and including that ancestor
    /// before anything is copied, and its error ends the transfer.
    pub async fn transfer_vetted(
        &self,
        src: OriginId,
        dst: OriginId,
        commit_id: &str,
        vet: &(dyn Fn(&Commit) -> Result<()> + Send + Sync),
    ) -> Result<u64> {
        if src == dst {
            return Err(invalid("a transfer needs two different stores"));
        }
        let (from, to) = (self.router.get(src)?.clone(), self.router.get(dst)?.clone());
        let mut reach = Reach { home: src, chunks: Some(Map::new()), ..Reach::default() };
        let mut commits = Vec::new();
        let mut commit =
            self.stored_commit(src, commit_id).await?.ok_or_else(|| missing_commit(commit_id))?;
        vet(&commit)?;
        self.reach_commit(commit_id, &commit, &mut reach).await?;
        commits.push(commit_id.to_owned());
        // Retention may have dropped old history.
        while let Some(id) = commit.parent.clone()
            && let Some(parent) = self.stored_commit(src, &id).await?
        {
            vet(&parent)?;
            let there = to.head(&commit_key(&id)).await?.is_some();
            // Compaction moved the data of a superseded revision, which is only a link to older ones now.
            if commit.compacted_from.as_ref() != Some(&id) {
                if there {
                    let mut own = Reach { home: src, chunks: Some(Map::new()), ..Reach::default() };
                    self.reach_commit(&id, &parent, &mut own).await?;
                    if absent(&to, payloads(&own)).await?.is_empty() {
                        break;
                    }
                }
                self.reach_commit(&id, &parent, &mut reach).await?;
            }
            if !there {
                commits.push(id);
            }
            commit = parent;
        }
        let mut copied = self.copy_missing(&reach, &from, &to).await?;
        for id in commits.iter().rev() {
            let key = commit_key(id);
            // The others are known to be absent.
            if id == commit_id && to.head(&key).await?.is_some() {
                continue;
            }
            let data = self.storage.get_commit(src, id).await?.ok_or_else(|| missing_commit(id))?;
            copied += u64::from(to.put_if_absent(&key, data).await?.is_some());
        }
        Ok(copied)
    }

    /// Copy everything found but the commits. Returns the number of objects that `to` did not have.
    async fn copy_missing(
        &self,
        reach: &Reach,
        from: &Arc<dyn Objects>,
        to: &Arc<dyn Objects>,
    ) -> Result<u64> {
        let missing = absent(to, payloads(reach)).await?;
        let copies: Vec<_> = missing.into_iter().map(|key| self.copy(reach, from, to, key)).collect();
        let copies = stream::iter(copies).buffer_unordered(COPIES);
        copies.try_fold(0, |copied, ()| std::future::ready(Ok(copied + 1))).await
    }

    pub(crate) async fn copy(
        &self,
        reach: &Reach,
        from: &Arc<dyn Objects>,
        to: &Arc<dyn Objects>,
        key: String,
    ) -> Result<()> {
        let data = match reach.blobs.get(&key) {
            // The stream fails after its last piece if the content is wrong, which discards the upload.
            Some(blob) => {
                Payload::Stream { len: blob.len, stream: self.storage.read_stream(blob, None).await? }
            }
            None => Payload::Bytes(self.checked(reach, from, &key).await?),
        };
        to.put(&key, data).await.map(drop)
    }

    /// A pack or a file of index pages, if all that was found in it has the right content.
    pub(crate) async fn checked(&self, reach: &Reach, from: &Arc<dyn Objects>, key: &str) -> Result<Bytes> {
        let (data, _) = from.get(key).await?.ok_or_else(|| runtime(format!("{key} is missing")))?;
        if key.starts_with("packs/") {
            check_pack(reach, key, &data)?;
        } else {
            check_pages(reach, key, &data)?;
        }
        Ok(data)
    }
}

/// Everything that was found but the commits, in order.
pub(crate) fn payloads(reach: &Reach) -> Vec<String> {
    let mut keys: Vec<_> = reach.objects.iter().filter(|key| !key.starts_with("commits/")).cloned().collect();
    keys.sort_unstable();
    keys
}

/// Keys that `store` does not have.
pub(crate) async fn absent(store: &Arc<dyn Objects>, keys: Vec<String>) -> Result<Vec<String>> {
    let checks = stream::iter(keys).map(|key| async move {
        let absent = store.head(&key).await?.is_none();
        Ok::<_, tl_core::Error>(absent.then_some(key))
    });
    checks.buffered(CHECKS).try_filter_map(|key| std::future::ready(Ok(key))).try_collect().await
}

fn mismatch(key: &str, offset: u64) -> tl_core::Error {
    runtime(format!("{key}: the content at byte {offset} does not match its BLAKE3 hash"))
}

pub(crate) fn slice(data: &[u8], offset: u64, len: u64) -> Option<&[u8]> {
    data.get(usize::try_from(offset).ok()?..usize::try_from(offset.checked_add(len)?).ok()?)
}

/// Compare every chunk with its hash in the trailer, and with the one that manifests ask for.
fn check_pack(reach: &Reach, key: &str, data: &Bytes) -> Result<()> {
    let matches = |offset, len, hash| slice(data, offset, len).map(raw_hash) == Some(hash);
    let mut checked = Map::new();
    for chunk in read_pack_trailer(data)? {
        if !matches(chunk.offset, chunk.len, chunk.hash) {
            return Err(mismatch(key, chunk.offset));
        }
        checked.insert(chunk.offset, (chunk.len, chunk.hash));
    }
    for (offset, wanted) in reach.chunks.iter().filter_map(|chunks| chunks.get(key)).flatten() {
        if checked.get(offset) != Some(wanted) && !matches(*offset, wanted.0, wanted.1) {
            return Err(mismatch(key, *offset));
        }
    }
    Ok(())
}

/// Compare every used page with the hash in the pointer to it.
fn check_pages(reach: &Reach, key: &str, data: &Bytes) -> Result<()> {
    for (&offset, &(len, hash)) in
        reach.pages_of(key).ok_or_else(|| runtime(format!("unexpected object {key}")))?
    {
        let page = slice(data, offset.into(), len.into()).map(raw_hash);
        if page.as_ref().and_then(|hash| hash.first_chunk()).map(|low| u64::from_le_bytes(*low)) != Some(hash)
        {
            return Err(mismatch(key, offset.into()));
        }
    }
    Ok(())
}
