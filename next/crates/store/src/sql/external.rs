//! External tables at a named snapshot (design §3.7, open-fixes §2): Iceberg, Delta and
//! Parquet, read through DataFusion's Parquet listing provider by the node itself. Each
//! reader turns (location, snapshot) into the data files of that snapshot.
//!
//! Names in SQL: `iceberg.<namespace>.<table>` (through the pyiceberg SQL catalog of
//! `FG_ICEBERG_CATALOG`, else under `FG_ICEBERG_WAREHOUSE`), `iceberg."<location>"`,
//! `delta."<location>"`, `parquet."<file or dir>"`. A Parquet dataset's snapshot id is the
//! first 8 bytes of the BLAKE3 hash of its file listing (path, size, last modified).

use std::sync::Arc;

use datafusion::common::TableReference;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::{MemTable, TableProvider};
use datafusion::prelude::SessionContext;
use datafusion_object_store::path::Path as ObjectPath;
use datafusion_object_store::{ClientOptions, ObjectStore, ObjectStoreExt, RetryConfig};
use fg_core::{Error, Result};
use url::Url;

use crate::auth::registry::{Access, Grant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExternalKind {
    Iceberg,
    Delta,
    Parquet,
}

impl ExternalKind {
    pub fn prefix(self) -> &'static str {
        ["iceberg", "delta", "parquet"][self as usize]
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
    let kind = [
        ExternalKind::Iceberg,
        ExternalKind::Delta,
        ExternalKind::Parquet,
    ]
    .into_iter()
    .find(|k| k.prefix().eq_ignore_ascii_case(head))?;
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

/// Whether `access` is permitted to use local filesystem paths and server-env credentials.
fn is_privileged(access: &Access) -> bool {
    matches!(
        access,
        Access::Local
            | Access::Token {
                grant: Grant::Owner,
                ..
            }
    )
}

/// Checks whether `access` (and its org's `allowed_prefixes`) may read `url`.
fn check_url_access(url: &Url, access: &Access, allowed_prefixes: &[String]) -> Result<()> {
    if is_privileged(access) {
        return Ok(());
    }
    match url.scheme() {
        "file" => Err(Error::PermissionDenied(format!(
            "external local path {url} is not permitted for organization-scoped credentials"
        ))),
        "s3" | "s3a" | "gs" => {
            let s = url.as_str();
            if allowed_prefixes.iter().any(|p| {
                let p = p.trim_end_matches('/');
                !p.is_empty() && (s == p || s.starts_with(&format!("{p}/")))
            }) {
                Ok(())
            } else {
                Err(Error::PermissionDenied(format!(
                    "external location {url} is outside the permitted store policy"
                )))
            }
        }
        other => Err(ext_err(format!("unsupported URL scheme {other}"))),
    }
}

/// The object store holding a URL and the path inside it; enforces caller `access` / store
/// policy so non-local, non-owner callers cannot read local files or arbitrary buckets via
/// server-env AWS/GCP credentials. Sets `max_retries = 0` and 24 h `pool_idle_timeout`.
pub(crate) fn store_for(
    url: &Url,
    access: &Access,
    allowed_prefixes: &[String],
) -> Result<(Arc<dyn ObjectStore>, ObjectPath)> {
    check_url_access(url, access, allowed_prefixes)?;
    let path = ObjectPath::from_url_path(url.path()).map_err(ext_err)?;
    let retry = RetryConfig {
        max_retries: 0,
        ..Default::default()
    };
    let allow_http = std::env::var("AWS_ALLOW_HTTP")
        .or_else(|_| std::env::var("ALLOW_HTTP"))
        .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false);
    let client = ClientOptions::new()
        .with_pool_idle_timeout(crate::layout::POOL_IDLE)
        .with_allow_http(allow_http);
    let store: Arc<dyn ObjectStore> = match url.scheme() {
        "file" => Arc::new(datafusion_object_store::local::LocalFileSystem::new()),
        "s3" | "s3a" => Arc::new(
            datafusion_object_store::aws::AmazonS3Builder::from_env()
                .with_url(url.as_str())
                .with_retry(retry)
                .with_client_options(client)
                .build()
                .map_err(ext_err)?,
        ),
        "gs" => Arc::new(
            datafusion_object_store::gcp::GoogleCloudStorageBuilder::from_env()
                .with_url(url.as_str())
                .with_retry(retry)
                .with_client_options(client)
                .build()
                .map_err(ext_err)?,
        ),
        other => return Err(ext_err(format!("unsupported URL scheme {other}"))),
    };
    Ok((store, path))
}

/// `url` with the path `/<path>`.
fn with_path(url: &Url, path: &str) -> Url {
    let mut u = url.clone();
    u.set_path(&format!("/{path}"));
    u
}

pub(crate) async fn read_bytes(
    url: &Url,
    access: &Access,
    allowed_prefixes: &[String],
) -> Result<Vec<u8>> {
    let (store, path) = store_for(url, access, allowed_prefixes)?;
    let r = store
        .get(&path)
        .await
        .map_err(|e| ext_err(format!("reading {url}: {e}")))?;
    Ok(r.bytes().await.map_err(ext_err)?.to_vec())
}

/// Every object under a URL prefix.
async fn list(
    url: &Url,
    access: &Access,
    allowed_prefixes: &[String],
) -> Result<Vec<datafusion_object_store::ObjectMeta>> {
    use futures::TryStreamExt;
    let (store, prefix) = store_for(url, access, allowed_prefixes)?;
    store
        .list(Some(&prefix))
        .try_collect()
        .await
        .map_err(|e| ext_err(format!("listing {url}: {e}")))
}

/// `base` as a directory URL joined with `rel`.
fn child(base: &Url, rel: &str) -> Result<Url> {
    let mut b = base.clone();
    if !b.path().ends_with('/') {
        b.set_path(&format!("{}/", b.path()));
    }
    b.join(rel).map_err(ext_err)
}

/// Resolve an external table at `snapshot`, or at its current snapshot, enforcing caller
/// `access` and permitted external URI prefixes.
pub async fn resolve(
    t: &ExternalTable,
    snapshot: Option<u64>,
    access: &Access,
    allowed_prefixes: &[String],
) -> Result<Resolved> {
    match t.kind {
        ExternalKind::Iceberg => iceberg::resolve(&t.name, snapshot, access, allowed_prefixes).await,
        ExternalKind::Delta => {
            delta::resolve(&location_url(&t.name)?, snapshot, access, allowed_prefixes).await
        }
        ExternalKind::Parquet => {
            parquet::resolve(&location_url(&t.name)?, snapshot, access, allowed_prefixes).await
        }
    }
}

/// The current snapshot of the external table named `name` in SQL (`parquet."/d"`).
pub async fn current_snapshot(
    name: &str,
    access: &Access,
    allowed_prefixes: &[String],
) -> Result<u64> {
    let t =
        parse_external(name).ok_or_else(|| ext_err(format!("{name} is not an external table")))?;
    Ok(resolve(&t, None, access, allowed_prefixes).await?.snapshot)
}

/// Registers the table under `name` at `snapshot` (else the current one); returns the
/// snapshot read.
pub async fn register(
    ctx: &SessionContext,
    name: &str,
    t: &ExternalTable,
    snapshot: Option<u64>,
    access: &Access,
    allowed_prefixes: &[String],
) -> Result<u64> {
    let resolved = resolve(t, snapshot, access, allowed_prefixes).await?;
    ctx.register_table(
        TableReference::bare(name),
        provider(ctx, &resolved.files, access, allowed_prefixes).await?,
    )
    .map_err(Error::sql)?;
    Ok(resolved.snapshot)
}

async fn provider(
    ctx: &SessionContext,
    files: &[Url],
    access: &Access,
    allowed_prefixes: &[String],
) -> Result<Arc<dyn TableProvider>> {
    if files.is_empty() {
        let schema = Arc::new(arrow::datatypes::Schema::empty());
        return Ok(Arc::new(
            MemTable::try_new(schema, vec![vec![]]).map_err(Error::sql)?,
        ));
    }
    let mut urls = Vec::with_capacity(files.len());
    for f in files {
        let (store, _) = store_for(f, access, allowed_prefixes)?;
        // DataFusion's registry keys a store by scheme and host only (`get_url_key`).
        ctx.register_object_store(f, store);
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

/// Iceberg: metadata JSON → the snapshot's manifest list → manifests → live data files.
/// Tables with delete files are refused rather than read wrong.
mod iceberg {
    use serde_json::Value;

    use super::*;

    async fn metadata_location(
        name: &str,
        access: &Access,
        allowed_prefixes: &[String],
    ) -> Result<Url> {
        if name.contains('/') || name.contains("://") {
            return latest_metadata(&location_url(name)?, access, allowed_prefixes).await;
        }
        if !is_privileged(access) {
            return Err(Error::PermissionDenied(format!(
                "iceberg.{name}: server-configured Iceberg catalogs are not permitted for organization-scoped credentials"
            )));
        }
        let (namespace, table) = name.rsplit_once('.').ok_or_else(|| {
            ext_err(format!(
                "iceberg.{name}: expected iceberg.<namespace>.<table>"
            ))
        })?;
        if let Ok(catalog) = std::env::var("FG_ICEBERG_CATALOG") {
            return from_sql_catalog(&catalog, namespace, table).await;
        }
        if let Ok(wh) = std::env::var("FG_ICEBERG_WAREHOUSE") {
            // Two layouts; the error is the second one's.
            let base = location_url(&wh)?;
            let first = latest_metadata(
                &child(&base, &format!("{namespace}.db/{table}"))?,
                access,
                allowed_prefixes,
            )
            .await;
            if first.is_ok() {
                return first;
            }
            return latest_metadata(
                &child(&base, &format!("{}/{table}", namespace.replace('.', "/")))?,
                access,
                allowed_prefixes,
            )
            .await;
        }
        Err(ext_err(format!(
            "iceberg.{name}: set FG_ICEBERG_CATALOG (a pyiceberg SQL catalog, sqlite:///<path>) or FG_ICEBERG_WAREHOUSE, or name the table by location: iceberg.\"<path>\""
        )))
    }

    async fn from_sql_catalog(url: &str, namespace: &str, table: &str) -> Result<Url> {
        use sqlx::Row;
        let opts = url
            .parse::<sqlx::sqlite::SqliteConnectOptions>()
            .map_err(ext_err)?
            .read_only(true);
        let catalog_err = |e: sqlx::Error| ext_err(format!("iceberg catalog {url}: {e}"));
        let mut conn = sqlx::ConnectOptions::connect(&opts)
            .await
            .map_err(catalog_err)?;
        let query = sqlx::query(
            "SELECT metadata_location FROM iceberg_tables WHERE table_namespace = ? AND table_name = ?",
        );
        let row = query
            .bind(namespace)
            .bind(table)
            .fetch_optional(&mut conn)
            .await
            .map_err(catalog_err)?
            .ok_or_else(|| {
                ext_err(format!(
                    "iceberg catalog {url} has no table {namespace}.{table}"
                ))
            })?;
        location_url(&row.try_get::<String, _>(0).map_err(ext_err)?)
    }

    /// The newest `metadata/*.metadata.json` of a table directory.
    async fn latest_metadata(
        table: &Url,
        access: &Access,
        allowed_prefixes: &[String],
    ) -> Result<Url> {
        let meta_dir = child(table, "metadata/")?;
        let version = |p: &str| -> Option<u64> {
            let name = p.rsplit('/').next()?.strip_suffix(".metadata.json")?;
            name.strip_prefix('v')
                .unwrap_or(name)
                .split('-')
                .next()?
                .parse()
                .ok()
        };
        let listed = list(&meta_dir, access, allowed_prefixes).await?;
        let newest = listed
            .iter()
            .filter_map(|m| version(m.location.as_ref()).map(|v| (v, m.location.to_string())))
            .max()
            .ok_or_else(|| ext_err(format!("{table} is not an Iceberg table (no metadata)")))?;
        Ok(with_path(&meta_dir, &newest.1))
    }

    pub(super) async fn resolve(
        name: &str,
        snapshot: Option<u64>,
        access: &Access,
        allowed_prefixes: &[String],
    ) -> Result<Resolved> {
        let loc = metadata_location(name, access, allowed_prefixes).await?;
        let meta: Value =
            serde_json::from_slice(&read_bytes(&loc, access, allowed_prefixes).await?)
                .map_err(ext_err)?;
        let current = meta
            .get("current-snapshot-id")
            .and_then(Value::as_i64)
            .filter(|s| *s >= 0);
        let Some(id) = snapshot.or(current.map(|s| s as u64)) else {
            return Ok(Resolved {
                snapshot: 0,
                files: vec![],
            });
        };
        let snapshots = meta
            .get("snapshots")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let snap = snapshots
            .iter()
            .find(|s| s.get("snapshot-id").and_then(Value::as_u64) == Some(id))
            .ok_or_else(|| {
                let known: Vec<String> = snapshots
                    .iter()
                    .filter_map(|s| s.get("snapshot-id").map(|v| v.to_string()))
                    .collect();
                ext_err(format!(
                    "iceberg.{name} has no snapshot {id} (snapshots: {})",
                    known.join(", ")
                ))
            })?;
        let list_url = snap
            .get("manifest-list")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                ext_err("iceberg: v1 tables without a manifest list are not supported")
            })?;
        let deletes = || {
            ext_err(format!(
                "iceberg.{name}: tables with delete files are not supported"
            ))
        };
        let no_deletes = |v: &Value| {
            (v.get("content").and_then(Value::as_i64).unwrap_or(0) == 0)
                .then_some(())
                .ok_or_else(deletes)
        };
        let mut files = Vec::new();
        for m in super::avro::read_container(
            &read_bytes(&location_url(list_url)?, access, allowed_prefixes).await?,
        )? {
            no_deletes(&m)?;
            let path = m
                .get("manifest_path")
                .and_then(Value::as_str)
                .ok_or_else(|| ext_err("iceberg manifest list entry without manifest_path"))?;
            let entries = super::avro::read_container(
                &read_bytes(&location_url(path)?, access, allowed_prefixes).await?,
            )?;
            // Status 2: a deleted entry.
            for e in entries
                .iter()
                .filter(|e| e.get("status").and_then(Value::as_i64) != Some(2))
            {
                let df = e
                    .get("data_file")
                    .ok_or_else(|| ext_err("iceberg manifest entry without data_file"))?;
                no_deletes(df)?;
                let format = df
                    .get("file_format")
                    .and_then(Value::as_str)
                    .unwrap_or("PARQUET");
                if !format.eq_ignore_ascii_case("parquet") {
                    return Err(ext_err(format!(
                        "iceberg.{name}: {format} data files are not supported"
                    )));
                }
                let p = df
                    .get("file_path")
                    .and_then(Value::as_str)
                    .ok_or_else(|| ext_err("iceberg data file without file_path"))?;
                files.push(location_url(p)?);
            }
        }
        Ok(Resolved {
            snapshot: id,
            files,
        })
    }
}

/// An Avro object container reader, enough for Iceberg manifest lists and manifests: every
/// schema type; the `null`, `deflate`, `snappy` and `zstandard` codecs. Records decode to
/// JSON objects keyed by field name. (The plan's `manifest_entries` tuple form would drop
/// the manifest list's fields; the JSON form serves both files.)
mod avro {
    use std::io::Read;

    use fg_core::{Error, Result};
    use serde_json::{Map, Value};

    fn bad(msg: impl std::fmt::Display) -> Error {
        Error::Sql(format!("avro: {msg}"))
    }

    struct Cursor<'a> {
        buf: &'a [u8],
        at: usize,
    }

    impl<'a> Cursor<'a> {
        fn take(&mut self, n: usize) -> Result<&'a [u8]> {
            let end = self
                .at
                .checked_add(n)
                .filter(|e| *e <= self.buf.len())
                .ok_or_else(|| bad("unexpected end of data"))?;
            let s = &self.buf[self.at..end];
            self.at = end;
            Ok(s)
        }
        fn long(&mut self) -> Result<i64> {
            let mut v = 0u64;
            for shift in (0..64).step_by(7) {
                let b = self.take(1)?[0];
                v |= u64::from(b & 0x7f) << shift;
                if b & 0x80 == 0 {
                    return Ok(((v >> 1) as i64) ^ -((v & 1) as i64));
                }
            }
            Err(bad("varint too long"))
        }
        fn bytes(&mut self) -> Result<&'a [u8]> {
            let n = self.long()?;
            self.take(usize::try_from(n).map_err(|_| bad("negative length"))?)
        }
        fn string(&mut self) -> Result<String> {
            String::from_utf8(self.bytes()?.to_vec()).map_err(bad)
        }
        /// The items of an array or map: blocks of `item`s up to a block of count 0.
        fn blocks<T>(&mut self, mut item: impl FnMut(&mut Self) -> Result<T>) -> Result<Vec<T>> {
            let mut out = Vec::new();
            loop {
                let n = self.long()?;
                if n == 0 {
                    return Ok(out);
                }
                if n < 0 {
                    self.long()?; // block size in bytes
                }
                for _ in 0..n.abs() {
                    out.push(item(&mut *self)?);
                }
            }
        }
    }

    /// Named types seen so far, for schemas that refer to a record by name (a lookup by
    /// `<namespace>.<name>` matches on its last part).
    #[derive(Default)]
    struct Names(Vec<(String, Value)>);

    impl Names {
        fn register(&mut self, schema: &Value) {
            if let Some(name) = schema.get("name").and_then(Value::as_str) {
                self.0.push((name.to_string(), schema.clone()));
            }
        }
        fn get(&self, name: &str) -> Option<Value> {
            let short = name.rsplit('.').next().unwrap_or(name);
            self.0
                .iter()
                .rev()
                .find(|(n, _)| n == name || n == short)
                .map(|(_, s)| s.clone())
        }
    }

    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }

    fn decode(c: &mut Cursor<'_>, schema: &Value, names: &mut Names) -> Result<Value> {
        let o = match schema {
            Value::String(t) => return primitive(c, t, names),
            Value::Array(branches) => {
                let i = usize::try_from(c.long()?).map_err(|_| bad("bad union index"))?;
                return decode(
                    c,
                    branches
                        .get(i)
                        .ok_or_else(|| bad("union index out of range"))?,
                    names,
                );
            }
            Value::Object(o) => o,
            _ => return Err(bad(format!("unsupported schema {schema}"))),
        };
        let t = o.get("type").ok_or_else(|| bad("schema without a type"))?;
        match t.as_str() {
            Some("record") => {
                names.register(schema);
                let mut out = Map::new();
                for f in o
                    .get("fields")
                    .and_then(Value::as_array)
                    .ok_or_else(|| bad("record without fields"))?
                {
                    let name = f
                        .get("name")
                        .and_then(Value::as_str)
                        .ok_or_else(|| bad("field without a name"))?;
                    let ft = f.get("type").ok_or_else(|| bad("field without a type"))?;
                    out.insert(name.to_string(), decode(c, ft, names)?);
                }
                Ok(Value::Object(out))
            }
            Some("array") => {
                let items = o.get("items").ok_or_else(|| bad("array without items"))?;
                Ok(Value::Array(c.blocks(|c| decode(c, items, names))?))
            }
            Some("map") => {
                let values = o.get("values").ok_or_else(|| bad("map without values"))?;
                Ok(Value::Object(
                    c.blocks(|c| Ok((c.string()?, decode(c, values, names)?)))?
                        .into_iter()
                        .collect(),
                ))
            }
            Some("enum") => {
                names.register(schema);
                let i = usize::try_from(c.long()?).map_err(|_| bad("bad enum index"))?;
                o.get("symbols")
                    .and_then(Value::as_array)
                    .and_then(|s| s.get(i))
                    .cloned()
                    .ok_or_else(|| bad("enum index out of range"))
            }
            Some("fixed") => {
                names.register(schema);
                let size = o.get("size").and_then(Value::as_u64).unwrap_or(0) as usize;
                Ok(Value::String(hex(c.take(size)?)))
            }
            Some(other) => primitive(c, other, names),
            None => decode(c, t, names),
        }
    }

    fn primitive(c: &mut Cursor<'_>, t: &str, names: &mut Names) -> Result<Value> {
        Ok(match t {
            "null" => Value::Null,
            "boolean" => Value::Bool(c.take(1)?[0] != 0),
            "int" | "long" => Value::from(c.long()?),
            "float" => Value::from(f64::from(f32::from_le_bytes(
                c.take(4)?.try_into().map_err(bad)?,
            ))),
            "double" => Value::from(f64::from_le_bytes(c.take(8)?.try_into().map_err(bad)?)),
            "bytes" => Value::String(hex(c.bytes()?)),
            "string" => Value::String(c.string()?),
            other => {
                return decode(
                    c,
                    &names
                        .get(other)
                        .ok_or_else(|| bad(format!("unknown type {other}")))?,
                    names,
                );
            }
        })
    }

    fn decompress(codec: &str, data: &[u8]) -> Result<Vec<u8>> {
        match codec {
            "null" => Ok(data.to_vec()),
            "deflate" => {
                let mut out = Vec::new();
                flate2::read::DeflateDecoder::new(data)
                    .read_to_end(&mut out)
                    .map_err(bad)?;
                Ok(out)
            }
            "snappy" => {
                // The last 4 bytes are a CRC32 of the uncompressed data.
                let body = data
                    .get(..data.len().saturating_sub(4))
                    .ok_or_else(|| bad("short snappy block"))?;
                snap::raw::Decoder::new().decompress_vec(body).map_err(bad)
            }
            "zstandard" => zstd::stream::decode_all(data).map_err(bad),
            other => Err(bad(format!("unsupported codec {other}"))),
        }
    }

    /// Every record of an object container file.
    pub(super) fn read_container(data: &[u8]) -> Result<Vec<Value>> {
        let mut c = Cursor { buf: data, at: 0 };
        if c.take(4)? != b"Obj\x01" {
            return Err(bad("not an Avro object container file"));
        }
        let meta: Map<String, Value> = c
            .blocks(|c| {
                Ok((
                    c.string()?,
                    Value::String(String::from_utf8_lossy(c.bytes()?).into_owned()),
                ))
            })?
            .into_iter()
            .collect();
        let schema: Value = serde_json::from_str(
            meta.get("avro.schema")
                .and_then(Value::as_str)
                .ok_or_else(|| bad("no avro.schema"))?,
        )
        .map_err(bad)?;
        let codec = meta
            .get("avro.codec")
            .and_then(Value::as_str)
            .unwrap_or("null")
            .to_string();
        let sync = c.take(16)?.to_vec();
        let (mut out, mut names) = (Vec::new(), Names::default());
        while c.at < c.buf.len() {
            let count = c.long()?;
            let size = usize::try_from(c.long()?).map_err(|_| bad("negative block size"))?;
            let block = decompress(&codec, c.take(size)?)?;
            let mut bc = Cursor { buf: &block, at: 0 };
            for _ in 0..count {
                out.push(decode(&mut bc, &schema, &mut names)?);
            }
            if c.take(16)? != sync.as_slice() {
                return Err(bad("sync marker mismatch"));
            }
        }
        Ok(out)
    }
}

/// Delta Lake: the data files of a version, from the newest checkpoint at or before it plus
/// the JSON commits after it (`_delta_log/`).
mod delta {
    use std::collections::BTreeSet;

    use arrow::array::{Array, AsArray, StructArray};
    use fg_core::Result;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use serde_json::Value;
    use url::Url;

    use super::{Resolved, child, ext_err, list, read_bytes};

    pub(super) fn log_version(file: &str) -> Option<(u64, bool)> {
        let name = file.rsplit('/').next()?;
        if let Some(v) = name.strip_suffix(".json") {
            return v.parse().ok().map(|v| (v, false));
        }
        name.strip_suffix(".checkpoint.parquet")?
            .parse()
            .ok()
            .map(|v| (v, true))
    }

    /// One action applied to the live files; refuses what this reader cannot honor.
    pub(super) fn apply(action: &Value, files: &mut BTreeSet<String>) -> Result<()> {
        let add = action.get("add");
        if add
            .and_then(|a| a.get("deletionVector"))
            .is_some_and(|d| !d.is_null())
        {
            return Err(ext_err("delta: deletion vectors are not supported"));
        }
        if let Some(p) = add.and_then(|a| a.get("path")).and_then(Value::as_str) {
            files.insert(p.to_string());
        }
        if let Some(p) = action
            .get("remove")
            .and_then(|r| r.get("path"))
            .and_then(Value::as_str)
        {
            files.remove(p);
        }
        if let Some(meta) = action.get("metaData") {
            if meta
                .get("partitionColumns")
                .and_then(Value::as_array)
                .is_some_and(|c| !c.is_empty())
            {
                return Err(ext_err("delta: partitioned tables are not supported"));
            }
            let mapping = meta
                .get("configuration")
                .and_then(|c| c.get("delta.columnMapping.mode"))
                .and_then(Value::as_str);
            if mapping.is_some_and(|m| m != "none") {
                return Err(ext_err("delta: column mapping is not supported"));
            }
        }
        Ok(())
    }

    fn checkpoint_files(data: Vec<u8>, files: &mut BTreeSet<String>) -> Result<()> {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(data))
            .map_err(ext_err)?
            .build()
            .map_err(ext_err)?;
        for batch in reader {
            let batch = batch.map_err(ext_err)?;
            // Also inspect `metaData` in checkpoints so partitioned / column-mapped Delta
            // tables never bypass refusal after log compaction.
            if let Some(meta_col) = batch.column_by_name("metaData")
                && let Some(meta) = meta_col.as_struct_opt()
            {
                let part_cols = meta
                    .column_by_name("partitionColumns")
                    .and_then(|c| c.as_list_opt::<i32>());
                let config = meta
                    .column_by_name("configuration")
                    .and_then(|c| c.as_map_opt());
                for i in (0..meta.len()).filter(|i| !meta.is_null(*i)) {
                    if let Some(pc) = part_cols
                        && !pc.is_null(i)
                        && !pc.value(i).is_empty()
                    {
                        return Err(ext_err("delta: partitioned tables are not supported"));
                    }
                    if let Some(cfg) = config
                        && !cfg.is_null(i)
                    {
                        let st = cfg.value(i);
                        if let (Some(ks), Some(vs)) = (
                            st.column(0).as_string_opt::<i32>(),
                            st.column(1).as_string_opt::<i32>(),
                        ) {
                            for j in 0..st.len() {
                                if !ks.is_null(j)
                                    && ks.value(j) == "delta.columnMapping.mode"
                                    && !vs.is_null(j)
                                    && vs.value(j) != "none"
                                {
                                    return Err(ext_err(
                                        "delta: column mapping is not supported",
                                    ));
                                }
                            }
                        }
                    }
                }
            }
            let Some(add) = batch.column_by_name("add") else {
                continue;
            };
            let add: &StructArray = add.as_struct();
            let paths = add
                .column_by_name("path")
                .ok_or_else(|| ext_err("delta checkpoint without add.path"))?
                .as_string::<i32>();
            let dv = add.column_by_name("deletionVector");
            for i in (0..add.len()).filter(|i| !add.is_null(*i) && !paths.is_null(*i)) {
                if dv.is_some_and(|d| d.is_valid(i)) {
                    return Err(ext_err("delta: deletion vectors are not supported"));
                }
                files.insert(paths.value(i).to_string());
            }
        }
        Ok(())
    }

    pub(super) async fn resolve(
        table: &Url,
        version: Option<u64>,
        access: &crate::auth::registry::Access,
        allowed_prefixes: &[String],
    ) -> Result<Resolved> {
        let log = child(table, "_delta_log/")?;
        let versions: Vec<(u64, bool)> = list(&log, access, allowed_prefixes)
            .await?
            .iter()
            .filter_map(|m| log_version(m.location.as_ref()))
            .collect();
        let commits: Vec<u64> = versions.iter().filter(|v| !v.1).map(|v| v.0).collect();
        let latest = commits
            .iter()
            .max()
            .copied()
            .ok_or_else(|| ext_err(format!("{table} is not a Delta table")))?;
        let version = version.unwrap_or(latest);
        if version > latest {
            return Err(ext_err(format!(
                "delta table {table} has no version {version} (latest is {latest})"
            )));
        }
        let start = versions
            .iter()
            .filter(|v| v.1 && v.0 <= version)
            .map(|v| v.0)
            .max();
        let mut files = BTreeSet::new();
        if let Some(c) = start {
            checkpoint_files(
                read_bytes(
                    &child(&log, &format!("{c:020}.checkpoint.parquet"))?,
                    access,
                    allowed_prefixes,
                )
                .await?,
                &mut files,
            )?;
        }
        for v in start.map(|c| c + 1).unwrap_or(0)..=version {
            if !commits.contains(&v) {
                return Err(ext_err(format!(
                    "delta table {table}: commit {v} is missing (removed by log cleanup?)"
                )));
            }
            let data = read_bytes(
                &child(&log, &format!("{v:020}.json"))?,
                access,
                allowed_prefixes,
            )
            .await?;
            for line in String::from_utf8_lossy(&data)
                .lines()
                .filter(|l| !l.trim().is_empty())
            {
                apply(&serde_json::from_str(line).map_err(ext_err)?, &mut files)?;
            }
        }
        let url = |f: &String| match percent_decode(f) {
            d if d.contains("://") => Url::parse(&d).map_err(ext_err),
            _ => child(table, f),
        };
        Ok(Resolved {
            snapshot: version,
            files: files.iter().map(url).collect::<Result<_>>()?,
        })
    }

    pub(super) fn percent_decode(s: &str) -> String {
        let b = s.as_bytes();
        let (mut out, mut i) = (Vec::with_capacity(b.len()), 0);
        while i < b.len() {
            if b[i] == b'%'
                && i + 2 < b.len()
                && let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16)
            {
                out.push(v);
                i += 3;
                continue;
            }
            out.push(b[i]);
            i += 1;
        }
        String::from_utf8_lossy(&out).into_owned()
    }
}

/// Plain Parquet datasets (a file or a directory); the snapshot id hashes the listing.
mod parquet {
    use super::*;

    pub(super) async fn resolve(
        location: &Url,
        snapshot: Option<u64>,
        access: &Access,
        allowed_prefixes: &[String],
    ) -> Result<Resolved> {
        let (store, path) = store_for(location, access, allowed_prefixes)?;
        let stamp = |m: &datafusion_object_store::ObjectMeta| {
            (
                m.location.to_string(),
                m.size,
                m.last_modified.timestamp_nanos_opt().unwrap_or_default(),
            )
        };
        let mut entries: Vec<(String, u64, i64)> = match store.head(&path).await {
            Ok(meta) if !location.path().ends_with('/') => vec![stamp(&meta)],
            _ => list(location, access, allowed_prefixes)
                .await?
                .iter()
                .filter(|m| m.location.as_ref().ends_with(".parquet"))
                .map(stamp)
                .collect(),
        };
        if entries.is_empty() {
            return Err(ext_err(format!("no Parquet files at {location}")));
        }
        entries.sort();
        let current = listing_id(&entries);
        if let Some(s) = snapshot
            && s != current
        {
            return Err(ext_err(format!(
                "parquet dataset {location} changed since snapshot {s}: its current snapshot is {current}"
            )));
        }
        Ok(Resolved {
            snapshot: current,
            files: entries
                .iter()
                .map(|(p, _, _)| with_path(location, p))
                .collect(),
        })
    }

    pub(super) fn listing_id(entries: &[(String, u64, i64)]) -> u64 {
        let mut h = blake3::Hasher::new();
        for (p, size, modified) in entries {
            h.update(p.as_bytes());
            h.update(&[0]);
            h.update(&size.to_le_bytes());
            h.update(&modified.to_le_bytes());
        }
        u64::from_le_bytes(h.finalize().as_bytes()[..8].try_into().expect("8 bytes"))
    }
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

    #[test]
    fn delta_log_and_actions() {
        assert_eq!(
            delta::log_version("t/_delta_log/00000000000000000003.json"),
            Some((3, false))
        );
        assert_eq!(
            delta::log_version("00000000000000000010.checkpoint.parquet"),
            Some((10, true))
        );
        let mut f = std::collections::BTreeSet::new();
        delta::apply(&serde_json::json!({"add": {"path": "a.parquet"}}), &mut f).unwrap();
        delta::apply(
            &serde_json::json!({"remove": {"path": "a.parquet"}}),
            &mut f,
        )
        .unwrap();
        assert!(f.is_empty());
        assert_eq!(delta::percent_decode("x%20y.parquet"), "x y.parquet");
    }

    #[test]
    fn parquet_listing_id_changes_with_any_file() {
        let a = vec![("d/a.parquet".to_string(), 10, 1)];
        let b = vec![("d/a.parquet".to_string(), 11, 1)];
        assert_ne!(parquet::listing_id(&a), parquet::listing_id(&b));
    }
}
