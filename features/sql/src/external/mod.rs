//! External tables at a named snapshot (design §3.7): Iceberg, Delta and Parquet, read
//! through DataFusion's Parquet listing provider. Each reader turns (location, snapshot)
//! into the data files of that snapshot; the snapshot id is the input's version.
//!
//! Names in SQL:
//! - `iceberg.<namespace>.<table>`: found through the pyiceberg SQL catalog named by
//!   `FG_ICEBERG_CATALOG` (`sqlite:///<path>`), else under the warehouse
//!   `FG_ICEBERG_WAREHOUSE` (`<wh>/<namespace>.db/<table>` or `<wh>/<namespace>/<table>`).
//! - `iceberg."<table location>"`, `delta."<table location>"`, `parquet."<file or dir>"`.
//!
//! A Parquet dataset's snapshot id is the first 8 bytes (little endian) of the BLAKE3 hash
//! of its file listing (path, size, last modified), so a changed file changes the id; reading
//! an id that no longer matches fails and names the current one.

mod avro;
mod delta;
mod iceberg;
mod parquet;

use std::sync::Arc;

use datafusion::common::TableReference;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::{MemTable, TableProvider};
use datafusion::prelude::SessionContext;
use datafusion_object_store::path::Path as ObjectPath;
use datafusion_object_store::{ObjectStore, ObjectStoreExt};
use fg_core::{Error, Result};
use url::Url;

/// The kinds of external table, by the first part of their SQL name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExternalKind {
    Iceberg,
    Delta,
    Parquet,
}

impl ExternalKind {
    pub fn prefix(self) -> &'static str {
        match self {
            ExternalKind::Iceberg => "iceberg",
            ExternalKind::Delta => "delta",
            ExternalKind::Parquet => "parquet",
        }
    }
}

/// An external table named in SQL: `<kind>.<rest>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalTable {
    pub kind: ExternalKind,
    pub name: String,
}

/// `iceberg.db.events` → (Iceberg, "db.events"); project tables give `None`.
pub fn parse_external(name: &str) -> Option<ExternalTable> {
    let (head, rest) = name.split_once('.')?;
    let kind = match head.to_ascii_lowercase().as_str() {
        "iceberg" => ExternalKind::Iceberg,
        "delta" => ExternalKind::Delta,
        "parquet" => ExternalKind::Parquet,
        _ => return None,
    };
    (!rest.is_empty()).then(|| ExternalTable {
        kind,
        name: rest.to_string(),
    })
}

/// The data files of one snapshot.
pub struct Resolved {
    pub snapshot: u64,
    pub files: Vec<Url>,
}

pub(crate) fn ext_err(msg: impl std::fmt::Display) -> Error {
    Error::Sql(msg.to_string())
}

/// A location (a local path or a URL) as a URL.
pub(crate) fn location_url(loc: &str) -> Result<Url> {
    if loc.contains("://") {
        return Url::parse(loc).map_err(|e| ext_err(format!("bad location {loc}: {e}")));
    }
    let path = std::path::absolute(loc).map_err(ext_err)?;
    Url::from_file_path(&path).map_err(|_| ext_err(format!("bad path {loc}")))
}

/// The object store holding a URL and the path inside it. S3 and GCS read their settings
/// from the usual environment variables (`AWS_*`, `GOOGLE_*`).
pub(crate) fn store_for(url: &Url) -> Result<(Arc<dyn ObjectStore>, ObjectPath)> {
    let path = ObjectPath::from_url_path(url.path()).map_err(ext_err)?;
    let store: Arc<dyn ObjectStore> = match url.scheme() {
        "file" => Arc::new(datafusion_object_store::local::LocalFileSystem::new()),
        "s3" | "s3a" => Arc::new(
            datafusion_object_store::aws::AmazonS3Builder::from_env()
                .with_url(url.as_str())
                .build()
                .map_err(ext_err)?,
        ),
        "gs" => Arc::new(
            datafusion_object_store::gcp::GoogleCloudStorageBuilder::from_env()
                .with_url(url.as_str())
                .build()
                .map_err(ext_err)?,
        ),
        other => return Err(ext_err(format!("unsupported URL scheme {other}"))),
    };
    Ok((store, path))
}

/// The URL of a store's root (`s3://bucket/`, `file:///`), under which DataFusion finds it.
fn store_root(url: &Url) -> Url {
    let mut root = url.clone();
    root.set_path("/");
    root.set_query(None);
    root
}

pub(crate) async fn read_bytes(url: &Url) -> Result<Vec<u8>> {
    let (store, path) = store_for(url)?;
    let r = store
        .get(&path)
        .await
        .map_err(|e| ext_err(format!("reading {url}: {e}")))?;
    Ok(r.bytes().await.map_err(ext_err)?.to_vec())
}

/// Resolve an external table at `snapshot`, or at its current snapshot.
pub async fn resolve(t: &ExternalTable, snapshot: Option<u64>) -> Result<Resolved> {
    match t.kind {
        ExternalKind::Iceberg => iceberg::resolve(&t.name, snapshot).await,
        ExternalKind::Delta => delta::resolve(&location_url(&t.name)?, snapshot).await,
        ExternalKind::Parquet => parquet::resolve(&location_url(&t.name)?, snapshot).await,
    }
}

/// The current snapshot of the external table named `name` in SQL (`parquet."/d"`).
pub async fn current_snapshot(name: &str) -> Result<u64> {
    let t =
        parse_external(name).ok_or_else(|| ext_err(format!("{name} is not an external table")))?;
    Ok(resolve(&t, None).await?.snapshot)
}

/// Register an external table under `name` in `ctx`; returns the snapshot read.
pub async fn register(
    ctx: &SessionContext,
    name: &str,
    t: &ExternalTable,
    snapshot: Option<u64>,
) -> Result<u64> {
    let resolved = resolve(t, snapshot).await?;
    let provider = provider(ctx, &resolved.files).await?;
    ctx.register_table(TableReference::bare(name), provider)
        .map_err(Error::sql)?;
    Ok(resolved.snapshot)
}

async fn provider(ctx: &SessionContext, files: &[Url]) -> Result<Arc<dyn TableProvider>> {
    if files.is_empty() {
        let schema = Arc::new(arrow::datatypes::Schema::empty());
        return Ok(Arc::new(
            MemTable::try_new(schema, vec![vec![]]).map_err(Error::sql)?,
        ));
    }
    let mut urls = Vec::with_capacity(files.len());
    for f in files {
        let (store, _) = store_for(f)?;
        ctx.register_object_store(&store_root(f), store);
        urls.push(ListingTableUrl::parse(f.as_str()).map_err(Error::sql)?);
    }
    let options = ListingOptions::new(Arc::new(ParquetFormat::default())).with_file_extension("");
    let config = ListingTableConfig::new_with_multi_paths(urls)
        .with_listing_options(options)
        .infer_schema(&ctx.state())
        .await
        .map_err(Error::sql)?;
    Ok(Arc::new(ListingTable::try_new(config).map_err(Error::sql)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_names() {
        assert_eq!(
            parse_external("iceberg.db.events"),
            Some(ExternalTable {
                kind: ExternalKind::Iceberg,
                name: "db.events".into()
            })
        );
        assert_eq!(
            parse_external("delta./data/t").map(|t| t.kind),
            Some(ExternalKind::Delta)
        );
        assert_eq!(parse_external("tts_train"), None);
        assert_eq!(parse_external("fg.jobs"), None);
    }
}
