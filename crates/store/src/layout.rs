use std::path::{Path, PathBuf};
use std::sync::Arc;

use fg_core::{Error, Result};
use object_store::local::LocalFileSystem;
use object_store::{ObjectStore, ObjectStoreExt};

use crate::BlobStore;
use crate::credentials::{Credentials, S3Credentials, StoreOptions};

/// Version of the reading contract written to `store/_fieldgraph.json`.
pub const CONTRACT_VERSION: u32 = 1;

/// Where a project's data lives. Paths follow the reading contract and never change.
#[derive(Clone)]
pub struct Store {
    uri: String,
    local: Option<PathBuf>,
    objects: Arc<dyn ObjectStore>,
    prefix: object_store::path::Path,
    blobs: BlobStore,
    /// Set for a store opened with credentials that are not the process environment's.
    credentials: Option<Arc<Credentials>>,
}

/// Options of an S3 store that are settings, not credentials.
const LOCATION_OPTIONS: [&str; 3] = ["aws_endpoint", "aws_region", "allow_http"];

impl Store {
    /// Open (and initialise) a store at a local directory or an object-store URL.
    /// `cache_dir` holds downloaded blobs for remote stores.
    pub async fn open(uri: &str, cache_dir: &Path) -> Result<Store> {
        Store::open_with(uri, cache_dir, None).await
    }

    /// Open an `s3://` store with `credentials` instead of the process environment's.
    pub async fn open_with(
        uri: &str,
        cache_dir: &Path,
        credentials: Option<Arc<Credentials>>,
    ) -> Result<Store> {
        let (objects, prefix, local): (Arc<dyn ObjectStore>, _, _) = if let Some(c) = &credentials {
            let url = url::Url::parse(uri).map_err(Error::storage)?;
            if url.scheme() != "s3" {
                return Err(Error::Storage(format!(
                    "{uri}: stores with their own credentials are s3:// buckets"
                )));
            }
            let first = c.options().await?;
            let mut b = object_store::aws::AmazonS3Builder::new().with_url(uri);
            for k in LOCATION_OPTIONS {
                if let Some(v) = first.get(k) {
                    b = b.with_config(k.parse().map_err(Error::storage)?, v);
                }
            }
            let s3 = b
                .with_credentials(Arc::new(S3Credentials(c.clone())))
                .build()
                .map_err(Error::storage)?;
            let prefix =
                object_store::path::Path::from_url_path(url.path()).map_err(Error::storage)?;
            (Arc::new(s3), prefix, None)
        } else if uri.contains("://") {
            let url = url::Url::parse(uri).map_err(Error::storage)?;
            let (store, path) = object_store::parse_url(&url).map_err(Error::storage)?;
            (Arc::from(store), path, None)
        } else {
            let dir = PathBuf::from(uri);
            std::fs::create_dir_all(&dir)?;
            let dir = dir.canonicalize()?;
            (
                Arc::new(LocalFileSystem::new()),
                object_store::path::Path::from_filesystem_path(&dir).map_err(Error::storage)?,
                Some(dir),
            )
        };
        let uri = match &local {
            Some(dir) => dir.to_string_lossy().into_owned(),
            None => uri.trim_end_matches('/').to_string(),
        };
        let blobs = BlobStore::new(
            objects.clone(),
            prefix.clone().join("blobs"),
            local.as_ref().map(|d| d.join("blobs")),
            cache_dir.join("blobs"),
        );
        let store = Store {
            uri,
            local,
            objects,
            prefix,
            blobs,
            credentials,
        };
        store.write_contract().await?;
        Ok(store)
    }

    pub fn uri(&self) -> &str {
        &self.uri
    }

    /// The local directory of a test-mode / single-machine store.
    pub fn local_dir(&self) -> Option<&Path> {
        self.local.as_deref()
    }

    /// Options for Lance to open this store's datasets with, when the store has its own
    /// credentials (they are refreshed before they expire).
    pub async fn dataset_options(&self) -> Result<Option<StoreOptions>> {
        match &self.credentials {
            Some(c) => Ok(Some(c.options().await?)),
            None => Ok(None),
        }
    }

    pub fn blobs(&self) -> &BlobStore {
        &self.blobs
    }

    /// `store/tables/<table>.lance`
    pub fn table_uri(&self, table: &str) -> String {
        format!("{}/tables/{table}.lance", self.uri)
    }

    /// `store/cache/<op>.lance`: an op's cache entries.
    pub fn cache_uri(&self, op: &str) -> String {
        format!("{}/cache/{op}.lance", self.uri)
    }

    /// `store/system/<name>.lance`: `fg.calls`, `fg.logs`, `fg.errors`.
    pub fn system_uri(&self, name: &str) -> String {
        format!("{}/system/{name}.lance", self.uri)
    }

    async fn write_contract(&self) -> Result<()> {
        let path = self.prefix.clone().join("_fieldgraph.json");
        if self.objects.head(&path).await.is_ok() {
            return Ok(());
        }
        let body = serde_json::json!({
            "contract": CONTRACT_VERSION,
            "lance_format": "2.1",
            "tables": "tables/<table>.lance",
            "blobs": "blobs/<blake3 hex>",
            "system_columns": {
                "_id": "utf8", "_pos": "list<uint64>", "_job": "utf8",
                "_parent": "utf8", "_call": "utf8",
                "_cursor": "list<struct<param: utf8, table: utf8, version: uint64, pass: uint64, offset: uint64>>"
            },
            "internal_columns": "__fg_*",
            "versions": "each commit is a Lance version; job and call ids are Lance tags"
        });
        let bytes = serde_json::to_vec_pretty(&body).map_err(Error::storage)?;
        self.objects
            .put(&path, bytes.into())
            .await
            .map_err(Error::storage)?;
        Ok(())
    }
}
