//! Owner-authorized direct blob writes with short-TTL pending GC protection,
//! range reads, and blind media reader authorization.
use crate::{MediaReader, Store};
use arrow_array::{Array, RecordBatch, UInt64Array};
use arrow_row::{RowConverter, SortField};
use arrow_select::{concat::concat_batches, take::take_record_batch};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{future::Future, ops::Range, sync::Arc};
use tl_core::{Error, Result, invalid};
use tl_db::{Relation, Transaction};
use tl_graph::TargetPort;
use tl_owner::{PackRecord, payload_location};
use tl_pack::{Blob, Location};
use tl_run::{ArtifactId, CommitId, GitRevision, GitRun};
use tl_storage::ObjectStore;

const PENDING_PREFIX: &str = "pending-blob/";
const MAX_PENDING_TTL_S: u64 = 24 * 3600;

/// Receipt for a content-addressed blob written directly to the store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectBlobReceipt {
    pub descriptor: Vec<u8>,
    pub hash: String,
    pub length: u64,
}

/// Catalog record keeping an uploaded blob protected from GC until `expires_at_s`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingBlob {
    pub artifact: ArtifactId,
    pub length: u64,
    pub expires_at_s: u64,
}

/// Store-level streaming, direct-blob, changefeed, and compaction interface
/// consumed by `tl-coord` without coupling it to `tl-storage`.
pub trait StreamingStore: Sync {
    fn put_blob_direct(
        &self,
        bytes: &[u8],
        ttl_s: u64,
    ) -> impl Future<Output = Result<DirectBlobReceipt>> + Send;

    fn is_blob_protected(&self, hash: &str, now_s: u64) -> Result<bool>;

    fn sweep_expired_pending_blobs(&self, now_s: u64) -> Result<u64>;

    fn read_blob_range(
        &self,
        descriptor: &[u8],
        range: Range<u64>,
    ) -> impl Future<Output = Result<Bytes>> + Send;

    fn authorize_blob_descriptor(&self, descriptor: &[u8]) -> Result<(u64, MediaReader)>;

    fn commit_deltas(
        &self,
        branch: &str,
        table_port: TargetPort,
        since: Option<&CommitId>,
    ) -> impl Future<Output = Result<Vec<(crate::StoreCommitDelta, Vec<RecordBatch>)>>> + Send;

    fn compact_external(
        &self,
        branch: &str,
        target: TargetPort,
        min_blocks: usize,
    ) -> impl Future<Output = Result<Option<CommitId>>> + Send;

    fn publish_edit_reusing_parent(&self, edit: crate::StagedEdit, parent_commit: &str) -> Result<CommitId>;
}

fn pending_key(hash: &str) -> String {
    format!("{PENDING_PREFIX}{hash}")
}

fn has_committed_link(tx: &dyn Transaction, hash: &str, pending_parent: &str) -> Result<bool> {
    let prefix = format!("{hash}:");
    let mut cursor = String::new();
    loop {
        let links = tx.page(Relation::Link, &prefix, &cursor)?;
        if links.iter().any(|key| &key[prefix.len()..] != pending_parent) {
            return Ok(true);
        }
        let Some(last) = links.into_iter().last() else {
            return Ok(false);
        };
        cursor = last;
    }
}

fn parse_descriptor(descriptor: &[u8]) -> Result<([u8; 52], ArtifactId, u64)> {
    let id: [u8; 52] = descriptor.try_into().map_err(|_| invalid("expected 52-byte blob descriptor"))?;
    let hash = blake3::Hash::from_bytes(id[..32].try_into().unwrap()).to_hex().to_string();
    let length = u64::from_le_bytes(id[44..].try_into().unwrap());
    Ok((id, ArtifactId(hash), length))
}

impl<S: ObjectStore + Clone + 'static> Store<S> {
    /// Write content-addressed bytes into blob storage and record short-TTL
    /// pending protection so GC cannot reclaim the blob before commit.
    pub async fn put_blob_direct(&self, bytes: &[u8], ttl_s: u64) -> Result<DirectBlobReceipt> {
        self.owner.check_grants()?;
        if ttl_s == 0 || ttl_s > MAX_PENDING_TTL_S {
            return Err(invalid("pending blob ttl_s must be in 1..=86400"));
        }
        let mut packed = self.owner.pack_blobs(&[Bytes::copy_from_slice(bytes)], false).await?;
        let Some(Blob::Descriptor(descriptor)) = packed.pop() else {
            return Err(Error::PlanStale);
        };
        let (_, artifact, length) = parse_descriptor(&descriptor)?;
        let now_s = tl_owner::unix_now();
        let expires_at_s = now_s.saturating_add(ttl_s);
        let key = pending_key(&artifact.0);
        self.owner.write(|tx, _| {
            let next_expiry = tx
                .get::<PendingBlob>(Relation::Authority, &key)?
                .map_or(expires_at_s, |prev| prev.expires_at_s.max(expires_at_s));
            let record = PendingBlob { artifact: artifact.clone(), length, expires_at_s: next_expiry };
            tx.put(Relation::Authority, &key, &record)?;
            // Attach a reverse edge in `Relation::Link` so GC's `exclusive_columns`
            // sees a live non-eligible holder until pending protection expires.
            tx.attach(&key, &[artifact.0.as_str()])
        })?;
        Ok(DirectBlobReceipt { descriptor: descriptor.to_vec(), hash: artifact.0, length })
    }

    /// Returns true if `hash` is currently protected either by an unexpired
    /// pending-blob TTL or by any committed column reference in `Relation::Link`.
    pub fn is_blob_protected(&self, hash: &str, now_s: u64) -> Result<bool> {
        blake3::Hash::from_hex(hash).map_err(|_| invalid("invalid blob hash"))?;
        let key = pending_key(hash);
        self.owner.read(|tx, _| {
            if let Some(pending) = tx.get::<PendingBlob>(Relation::Authority, &key)?
                && pending.expires_at_s > now_s
            {
                return Ok(true);
            }
            has_committed_link(tx, hash, &key)
        })
    }

    /// Reclaims expired pending blob markers. Blobs still referenced by a
    /// committed column survive; unreferenced orphans have their locations
    /// removed and empty packs moved to `Relation::Retired` for deletion.
    /// Returns the number of orphan payload bytes reclaimed.
    pub fn sweep_expired_pending_blobs(&self, now_s: u64) -> Result<u64> {
        self.owner.check_grants()?;
        let expired = self.owner.read(|tx, _| {
            let mut due = Vec::new();
            let mut cursor = String::new();
            loop {
                let keys = tx.page(Relation::Authority, PENDING_PREFIX, &cursor)?;
                let Some(last) = keys.last().cloned() else { break };
                for key in keys {
                    if let Some(pending) = tx.get::<PendingBlob>(Relation::Authority, &key)?
                        && pending.expires_at_s <= now_s
                    {
                        due.push((key, pending));
                    }
                }
                cursor = last;
            }
            Ok(due)
        })?;
        if expired.is_empty() {
            return Ok(0);
        }
        let _exclusive = self.owner.exclusive()?;
        self.owner.write(|tx, f| {
            let mut reclaimed = 0u64;
            let mut retired_any = false;
            for (key, pending) in expired {
                let Some(current) = tx.get::<PendingBlob>(Relation::Authority, &key)? else {
                    continue;
                };
                if current.expires_at_s > now_s {
                    continue;
                }
                let hash = &pending.artifact.0;
                tx.remove(Relation::Authority, &key)?;
                tx.erase(Relation::Link, &format!("{hash}:{key}"))?;
                if has_committed_link(tx, hash, &key)? {
                    continue;
                }
                let Some(loc) = tx.get::<Location>(Relation::Location, hash)? else {
                    continue;
                };
                tx.remove(Relation::Location, hash)?;
                reclaimed = reclaimed.saturating_add(loc.len);
                retired_any = true;
                if let Some(mut pack) = tx.get::<PackRecord>(Relation::Pack, &loc.key)? {
                    pack.ids.retain(|id| id.0 != *hash);
                    if pack.ids.is_empty() {
                        pack.eligible_at = None;
                        tx.put(Relation::Retired, &loc.key, &pack)?;
                        tx.remove(Relation::Pack, &loc.key)?;
                    } else {
                        tx.put(Relation::Pack, &loc.key, &pack)?;
                        tx.put(Relation::Authority, &format!("compact/{}", loc.key), &pack.etag)?;
                    }
                }
            }
            if retired_any {
                tl_owner::advance_epoch(tx, f)?;
            }
            Ok(reclaimed)
        })
    }

    /// Perform a verified Range read against a 52-byte blob descriptor.
    pub async fn read_blob_range(&self, descriptor: &[u8], range: Range<u64>) -> Result<Bytes> {
        let (id, _, _) = parse_descriptor(descriptor)?;
        self.blob_range(&Blob::Descriptor(id), range).await
    }

    /// Authorize a 52-byte blob descriptor against the catalog and return its
    /// verified length plus a Range-capable `MediaReader` for blind serving.
    pub fn authorize_blob_descriptor(&self, descriptor: &[u8]) -> Result<(u64, MediaReader)> {
        self.owner.check_grants()?;
        let (id, artifact, len) = parse_descriptor(descriptor)?;
        self.owner.read(|tx, f| {
            let loc = payload_location(tx, &artifact)?;
            tl_owner::check_blob(&loc, f.id(), &artifact, len)
        })?;
        let store = self.clone();
        let reader = MediaReader::Local(Arc::new(move |range| {
            let store = store.clone();
            Box::pin(async move { store.blob_range(&Blob::Descriptor(id), range).await })
        }));
        Ok((len, reader))
    }

    /// Publish a staged edit reusing the parent commit's `git_sha` (data-only
    /// fast commit, zero new Git commits created).
    pub(crate) fn publish_edit_reusing_parent(
        &self,
        edit: crate::StagedEdit,
        parent_commit: &str,
    ) -> Result<CommitId> {
        use crate::Editable;
        let parent = self.history().snapshot(parent_commit)?;
        GitRevision::parse(&parent.git.git_sha)?;
        let git = GitRun {
            git_sha: parent.git.git_sha,
            base_git_sha: parent.git.base_git_sha,
            dirty_worktree: parent.git.dirty_worktree,
            ..Default::default()
        };
        self.publish_edit(edit, git)
    }
}

impl<S: ObjectStore + Clone + 'static> StreamingStore for Store<S> {
    async fn put_blob_direct(&self, bytes: &[u8], ttl_s: u64) -> Result<DirectBlobReceipt> {
        Store::put_blob_direct(self, bytes, ttl_s).await
    }

    fn is_blob_protected(&self, hash: &str, now_s: u64) -> Result<bool> {
        Store::is_blob_protected(self, hash, now_s)
    }

    fn sweep_expired_pending_blobs(&self, now_s: u64) -> Result<u64> {
        Store::sweep_expired_pending_blobs(self, now_s)
    }

    async fn read_blob_range(&self, descriptor: &[u8], range: Range<u64>) -> Result<Bytes> {
        Store::read_blob_range(self, descriptor, range).await
    }

    fn authorize_blob_descriptor(&self, descriptor: &[u8]) -> Result<(u64, MediaReader)> {
        Store::authorize_blob_descriptor(self, descriptor)
    }

    async fn commit_deltas(
        &self,
        branch: &str,
        table_port: TargetPort,
        since: Option<&CommitId>,
    ) -> Result<Vec<(crate::StoreCommitDelta, Vec<RecordBatch>)>> {
        Store::commit_deltas(self, branch, table_port, since).await
    }

    async fn compact_external(
        &self,
        branch: &str,
        target: TargetPort,
        min_blocks: usize,
    ) -> Result<Option<CommitId>> {
        self.collector().compact_external(branch, target, min_blocks).await
    }

    fn publish_edit_reusing_parent(&self, edit: crate::StagedEdit, parent_commit: &str) -> Result<CommitId> {
        Store::publish_edit_reusing_parent(self, edit, parent_commit)
    }
}

/// Concatenate coalesced edit batches into one consolidated `RecordBatch` so
/// concurrent writers land in a single Lance block. When `dedup_last_wins` is
/// true and `schema` declares key columns, keeps only the latest row for any
/// key repeated across concurrent upsert writers.
pub fn coalesce_edit_batches(
    schema: &tl_graph::Schema,
    batches: Vec<RecordBatch>,
    dedup_last_wins: bool,
) -> Result<RecordBatch> {
    let non_empty: Vec<RecordBatch> = batches.into_iter().filter(|b| b.num_rows() > 0).collect();
    if non_empty.is_empty() {
        return Err(invalid("empty coalesced edit"));
    }
    let arrow_schema = non_empty[0].schema();
    let combined = if non_empty.len() == 1 {
        non_empty.into_iter().next().unwrap()
    } else {
        concat_batches(&arrow_schema, non_empty.iter()).map_err(|e| Error::Schema(e.to_string()))?
    };
    if !dedup_last_wins {
        return Ok(combined);
    }
    let key_indices: Vec<usize> = schema.iter().enumerate().filter(|(_, f)| f.key).map(|(i, _)| i).collect();
    if key_indices.is_empty() || combined.num_rows() <= 1 {
        return Ok(combined);
    }
    let key_cols: Vec<_> = key_indices.iter().map(|&i| combined.column(i).clone()).collect();
    let fields = key_cols.iter().map(|c| SortField::new(c.data_type().clone())).collect();
    let converter = RowConverter::new(fields).map_err(|e| Error::Runtime(e.to_string()))?;
    let rows = converter.convert_columns(&key_cols).map_err(|e| Error::Runtime(e.to_string()))?;
    let mut last_pos = tl_core::Map::<Vec<u8>, usize>::new();
    for (idx, row) in rows.iter().enumerate() {
        last_pos.insert(row.as_ref().to_vec(), idx);
    }
    if last_pos.len() == combined.num_rows() {
        return Ok(combined);
    }
    let mut keep: Vec<u64> = last_pos.into_values().map(|i| i as u64).collect();
    keep.sort_unstable();
    let idx = UInt64Array::from(keep);
    take_record_batch(&combined, &idx).map_err(|e| Error::Schema(e.to_string()))
}
