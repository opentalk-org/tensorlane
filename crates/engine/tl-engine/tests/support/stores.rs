//! Other stores, and other backends for the refs of one.
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use tl_core::{Error, Map, Result, runtime};
use tl_engine::{MigratableRefs, RefsOpener, RemoteOpener, RemoteStore, TransferRequest};
use tl_objects::Objects;
use tl_refs::{ObjectRefs, PostgresRefs, PostgresRefsConfig, RefListEntry, RefState, Refs, RefsBackend};
use tl_run::StoreId;
use tl_types::CasToken;

use super::rig::objects;

/// Stores by their address. One with a file `id` says what it is.
#[derive(Default)]
pub struct Stores(pub Map<String, std::path::PathBuf>);

#[async_trait]
impl RemoteOpener for Stores {
    async fn open(&self, url: &str) -> Result<RemoteStore> {
        let dir = self.0.get(url).ok_or_else(|| Error::NotFound(url.into()))?;
        let objects = objects(dir);
        let store_id = std::fs::read_to_string(dir.join("id")).ok().map(StoreId);
        Ok(RemoteStore { refs: Arc::new(ObjectRefs::new(objects.clone())), objects, store_id })
    }
}

pub fn request(slice: Option<&str>) -> TransferRequest {
    TransferRequest {
        remote: "up".into(),
        remote_url: "store://up".into(),
        branch: "main".into(),
        slice_sql: slice.map(str::to_owned),
        tables: Vec::new(),
    }
}

/// Commits that a backend keeps itself, as a database can.
pub type Kept = Arc<Mutex<Map<String, Bytes>>>;

/// Object refs in the role of either backend.
struct Side {
    refs: ObjectRefs,
    backend: RefsBackend,
    kept: Kept,
    /// Whether it loses its connection when a head is copied.
    broken: Arc<AtomicBool>,
}

#[async_trait]
impl Refs for Side {
    async fn get(&self, key: &str) -> Result<RefState> {
        self.refs.get(key).await
    }
    async fn swap(
        &self,
        key: &str,
        expected: Option<&CasToken>,
        value: Option<Bytes>,
    ) -> Result<Option<CasToken>> {
        self.refs.swap(key, expected, value).await
    }
    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<RefListEntry>> {
        self.refs.list(prefix, after, limit).await
    }
    async fn batch_get(&self, keys: &[&str]) -> Result<Vec<Option<Bytes>>> {
        self.refs.batch_get(keys).await
    }
    async fn batch_put(&self, entries: &[(&str, Bytes)]) -> Result<()> {
        self.refs.batch_put(entries).await
    }
}

#[async_trait]
impl MigratableRefs for Side {
    fn backend(&self) -> RefsBackend {
        self.backend
    }
    async fn close(&self, target: &str) -> Result<()> {
        self.refs.close(target).await
    }
    async fn migrate_in(
        &self,
        key: &str,
        old: Option<&CasToken>,
        new: Option<Bytes>,
        generation: u64,
    ) -> Result<bool> {
        if self.broken.load(SeqCst) && key.starts_with("refs/heads/") {
            return Err(runtime("the connection is gone"));
        }
        self.refs.migrate_in(key, old, new, generation).await
    }
    async fn versions(&self, after: Option<&str>, limit: usize) -> Result<Vec<RefListEntry>> {
        self.refs.versions(after, limit).await
    }
    async fn read_commit(&self, id: &str) -> Result<Option<Bytes>> {
        let kept = self.kept.lock().unwrap().get(id).cloned();
        match kept {
            Some(commit) => Ok(Some(commit)),
            None => self.refs.read_commit(id).await,
        }
    }
    async fn mirror_commit(&self, id: &str, cbor: Bytes) -> Result<()> {
        self.refs.mirror_commit(id, cbor).await
    }
}

pub struct Backends {
    pub first: Arc<dyn Objects>,
    pub second: Arc<dyn Objects>,
    pub kept: Kept,
    pub broken: Arc<AtomicBool>,
    pub postgres: Option<String>,
}

impl Backends {
    /// Object refs in both places.
    pub fn between(first: Arc<dyn Objects>, second: Arc<dyn Objects>) -> Self {
        Self { first, second, kept: Kept::default(), broken: Arc::default(), postgres: None }
    }
}

#[async_trait]
impl RefsOpener for Backends {
    async fn open(&self, backend: RefsBackend) -> Result<Arc<dyn MigratableRefs>> {
        if let (RefsBackend::Postgres, Some(url)) = (backend, &self.postgres) {
            let config = PostgresRefsConfig { url: url.clone(), max_conns: 4 };
            return Ok(Arc::new(PostgresRefs::connect(&config, self.first.clone()).await?));
        }
        let (objects, kept) = match backend {
            RefsBackend::Object => (&self.first, self.kept.clone()),
            RefsBackend::Postgres => (&self.second, Kept::default()),
        };
        let refs = ObjectRefs::new(objects.clone());
        Ok(Arc::new(Side { refs, backend, kept, broken: self.broken.clone() }))
    }
}
