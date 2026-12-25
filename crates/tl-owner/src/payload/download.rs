//! Copies a granted blob into a pending object of this store.
use crate::Owner;
use futures::{StreamExt, TryStreamExt, stream};
use tl_core::{Result, invalid};
use tl_pack::{PART_BYTES, ReadGrant};
use tl_storage::{Multipart, ObjectStore};

impl<S: ObjectStore> Owner<S> {
    /// Stream directly to a pending object. The complete extent is authenticated
    /// before the destination can install any location for the descriptor.
    pub async fn download_blob(&self, grant: ReadGrant) -> Result<()> {
        let len = grant.bytes();
        if len.div_ceil(PART_BYTES) != grant.parts() as u64 || len.div_ceil(PART_BYTES) > 512 {
            return Err(invalid("invalid blob part count"));
        }
        let mut chunks = stream::iter(0..grant.parts()).map(|i| grant.part(i)).buffered(3);
        let mut pending = self.reserve_payload("blobs/standalone")?;
        let upload = pending.begin(self).await?;
        let result = async {
            let mut parts = Vec::new();
            let mut hash = blake3::Hasher::new();
            while let Some(bytes) = chunks.try_next().await? {
                hash.update(&bytes);
                parts.push(upload.upload(parts.len() as u32 + 1, &bytes).await?);
            }
            let digest = hash.finalize();
            if digest.to_hex().as_str() != grant.checksum() {
                return Err(invalid("blob checksum mismatch"));
            }
            Ok((parts, digest))
        }
        .await;
        let (parts, hash) = match result {
            Ok(valid) => valid,
            Err(error) => {
                upload.abort().await?;
                return Err(error);
            }
        };
        let meta = upload.complete(parts).await?;
        drop(chunks);
        let id = tl_run::ArtifactId(grant.checksum().clone());
        self.write(|tx, f| pending.attach(tx, f, meta, &[(&id, len, hash)], false))
    }
}
