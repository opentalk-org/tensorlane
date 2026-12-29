//! Results in the unit cache that no commit needs any more. An entry first expires, so that nobody finds it from
//! then on, and leaves with its data only after the grace period: a run that found it before has published by then.
use std::collections::HashSet;

use bytes::Bytes;
use futures_util::TryStreamExt;
use tl_core::Result;
use tl_refs::{RefKeys, RefListEntry};
use tl_run::Eviction;
use tl_storage::{Storage, TreeEdit};
use tl_types::{Completion, GcMode, decode_cbor, encode_cbor};

use super::{Run, roots::decode};
use crate::reuse::CacheRef;
use crate::walk::Reach;

/// Changed entries that are held in memory at once. The next collection continues with the others.
const EDITS: usize = 4096;

impl Run<'_> {
    /// Mark what the unit cache holds. Follows all other roots, because a result that one of them has stays.
    pub(super) async fn cache(&mut self, entry: &RefListEntry) -> Result<()> {
        let cache: CacheRef = decode(entry)?;
        let store = self.store.with_origins(&[]);
        let (edits, gone) = match self.report.mode {
            GcMode::Full => self.expire(&cache).await?,
            _ => Default::default(),
        };
        let mut root = cache.root;
        if !edits.is_empty() && !self.dry_run {
            root = store.storage.tree_update(Some(&cache.root), &edits).await?;
            let body = encode_cbor(&CacheRef { root })?;
            let token = entry.state.token.as_ref();
            if !self.store.refs.cas(RefKeys::cache_units(), token, Some(body.into())).await? {
                // Somebody added a result meanwhile. Everything stays until the next collection.
                let state = self.store.refs.get(RefKeys::cache_units()).await?;
                if let Some(body) = state.body {
                    let current: CacheRef = decode_cbor(&body)?;
                    store.reach_cache(current.root, &HashSet::new(), &mut self.marks.pinned).await?;
                }
                return Ok(());
            }
        }
        store.reach_cache(root, &gone, &mut self.marks.pinned).await
    }

    /// Entries to change, and the keys of those that go.
    async fn expire(&self, cache: &CacheRef) -> Result<(Vec<TreeEdit>, HashSet<Bytes>)> {
        let keep_ms = match self.policy.eviction {
            Eviction::Ttl { seconds } => self.keep_ms(seconds),
            _ => self.keep_ms(0),
        };
        let store = self.store.with_origins(&[]);
        let (mut edits, mut gone) = (Vec::new(), HashSet::new());
        let mut entries = store.storage.tree_scan(&cache.root, Vec::new()..Vec::new());
        while let Some((key, value)) = entries.try_next().await? {
            if edits.len() == EDITS {
                break;
            }
            if crate::reuse::is_segment(&key) {
                continue;
            }
            let unit: Completion = decode_cbor(&value)?;
            if self.now.saturating_sub(unit.created_ms) <= keep_ms {
                continue;
            }
            let mut own = Reach::default();
            store.reach_unit(unit.clone(), &mut own).await?;
            let used = |key: &String| {
                self.marks.pinned.objects.contains(key) || self.marks.tips.objects.contains(key)
            };
            if !own.objects.is_empty() && own.objects.iter().all(used) {
                continue;
            }
            let value = match unit.expired_ms {
                Some(expired) if self.old(expired) => {
                    gone.insert(key.clone());
                    None
                }
                Some(_) => continue,
                None => Some(encode_cbor(&Completion { expired_ms: Some(self.now), ..unit })?.into()),
            };
            edits.push(TreeEdit { key: key.to_vec(), value });
        }
        Ok((edits, gone))
    }
}
