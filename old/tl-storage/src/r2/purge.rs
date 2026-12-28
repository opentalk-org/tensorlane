//! Deleting by key, without an object generation, for a retired store only.
//! R2 has no version selector, so GC can never delete there (`delete.rs`).
//! A retired store is different: nothing can be issued under its prefix any
//! more, so a key there names only bytes that will never be read again.
//! The capability is scoped to one prefix and refuses every other key; the
//! store layer mints it solely from a durable retirement record.
use super::R2;
use crate::{ObjectDeleter, ObjectMeta};
use reqwest::{Method, header::HeaderMap};
use tl_core::{Error, Result, invalid, runtime};

/// Objects deleted concurrently per page.
const PARALLEL: usize = 8;

pub struct Unversioned {
    store: R2,
    prefix: String,
}

impl Unversioned {
    /// Scope deletion to `prefix`, which must be one non-empty path segment
    /// followed by `/` (a store UUID prefix).
    pub fn scoped(store: R2, prefix: String) -> Result<Self> {
        let segment = prefix.strip_suffix('/').unwrap_or_default();
        if segment.is_empty() || segment.contains('/') || segment.contains("..") {
            return Err(invalid("purge requires a store prefix"));
        }
        Ok(Self { store, prefix })
    }

    async fn delete_key(store: R2, key: String) -> Result<u64> {
        match store.request(Method::DELETE, &key, &[], HeaderMap::new(), &[]).await {
            Ok(reply) if reply.response.status().is_success() => Ok(1),
            Ok(_) => Err(runtime("unexpected deletion response")),
            Err(Error::NotFound(_)) => Ok(0),
            Err(error) => Err(error),
        }
    }
}

impl ObjectDeleter for Unversioned {
    fn namespace(&self) -> Option<&str> {
        crate::ObjectStore::namespace(&self.store)
    }

    /// Bytes of the listed objects removed; an already absent key counts zero.
    async fn delete(&mut self, objects: &[ObjectMeta]) -> Result<u64> {
        if objects.len() > 1024 {
            return Err(invalid("delete batch too large"));
        }
        if let Some(outside) = objects.iter().find(|o| !o.key.starts_with(&self.prefix)) {
            return Err(invalid(format!("purge refuses a key outside its store prefix: {}", outside.key)));
        }
        let mut tasks = tokio::task::JoinSet::new();
        let (mut pending, mut total) = (objects.iter(), 0u64);
        loop {
            for object in pending.by_ref().take(PARALLEL - tasks.len()) {
                let (store, key, size) = (self.store.clone(), object.key.clone(), object.size);
                tasks.spawn(async move { Self::delete_key(store, key).await.map(|n| n * size) });
            }
            let Some(done) = tasks.join_next().await else { return Ok(total) };
            total = total.saturating_add(done.map_err(runtime)??);
        }
    }
}
