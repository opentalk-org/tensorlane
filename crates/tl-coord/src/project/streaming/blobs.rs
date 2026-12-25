//! Direct blob ingress (`put_blob`) with short-TTL pending protection and
//! blind media descriptor authorization (`sign_blob_descriptor`).
use super::now_s;
use crate::project::Project;
use tl_api::BlobReceipt;
use tl_core::{Result, invalid};
use tl_pack::ArtifactReader;
use tl_run::Caller;
use tl_store::{MediaReader, Store, StreamingStore};

const DEFAULT_PENDING_TTL_S: u64 = 1800;

impl<S> Project<S>
where
    Store<S>: StreamingStore + ArtifactReader + Clone + Send + 'static,
{
    /// Write content-addressed blob bytes directly to the store with short-TTL
    /// pending GC protection and return a 52-byte descriptor receipt.
    pub async fn put_blob(&self, caller: &Caller, data: Vec<u8>, ttl_s: Option<u64>) -> Result<BlobReceipt> {
        self.known(caller)?;
        let ttl = ttl_s.unwrap_or(DEFAULT_PENDING_TTL_S);
        if ttl == 0 {
            return Err(invalid("blob pending ttl_s must be positive"));
        }
        let receipt = self.store.put_blob_direct(&data, ttl).await?;
        let expires_at_s = now_s().saturating_add(ttl);
        self.streaming.record_pending_blob(receipt.hash.clone(), expires_at_s);
        Ok(BlobReceipt { descriptor: receipt.descriptor, hash: receipt.hash, length: receipt.length })
    }

    /// Look up a 52-byte blob descriptor in the store, for a caller that the
    /// server lets open it, and return its
    /// verified length plus a Range-capable `MediaReader` for blind serving.
    pub fn sign_blob_descriptor(&self, caller: &Caller, descriptor: &[u8]) -> Result<(u64, MediaReader)> {
        self.known(caller)?;
        self.store.authorize_blob_descriptor(descriptor)
    }

    /// Reclaim expired unreferenced pending blobs while preserving any blobs
    /// referenced by committed tables.
    pub fn sweep_expired_pending_blobs(&self, caller: &Caller, now: u64) -> Result<u64> {
        self.authorize(caller)?;
        let bytes = self.store.sweep_expired_pending_blobs(now)?;
        self.streaming.sweep_pending_registry(now);
        Ok(bytes)
    }
}
