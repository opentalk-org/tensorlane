//! Store roots (spec 5.1): paths under a root, the store contract, the commit claim, and
//! the store's client, Lance session and pipes. Every GET and PUT goes through the two pipes
//! (dedup H11); LIST and DELETE through `Retry::run(Retry::STORE, ..)` (spec 3.8).

use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use fg_core::{Error, Result};
use fg_protocol::{Pipe, Retry};
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::local::LocalFileSystem;
use object_store::multipart::MultipartStore;
use object_store::path::{Path, PathPart};
use object_store::{ClientOptions, GetOptions, ObjectMeta, ObjectStore, PutMode, RetryConfig};

use crate::catalog::db::Catalog;
use crate::credentials::{Credentials, LanceCredentials, S3Credentials, StoreOptions};
use crate::disk::{BlockCache, PutDone, PutReq, StorePut, StoreRead, store_pipes};
use crate::session::LanceSession;
use crate::tables::Placed;

/// Version of the reading contract written to `_fieldgraph.json` (contract 4 kept).
pub const CONTRACT_VERSION: u32 = 4;
/// Lance file format of every dataset Fieldgraph creates.
pub const LANCE_FORMAT: &str = "2.2";
/// The file at a store root that describes it (and names it: `store_id`).
const CONTRACT_FILE: &str = "_fieldgraph.json";
/// The coordinator that commits this store.
const COMMITTER_FILE: &str = "_coordinator.json";
/// object_store and Lance clients keep idle connections this long (interfaces §2.1).
pub const POOL_IDLE: Duration = Duration::from_secs(24 * 3600);

/// `object_store`: the raw client, rooted as Lance's object store sees paths (bucket, or `/`
/// for a local directory), `max_retries` 0 (spec 3.7); `lance`: the shared Lance session,
/// object-store registry and `HeadsHandler`; `local`: the store's directory when it is a local
/// path (test mode); `multipart`: the same client as `MultipartStore` for S3 and GCS (spec
/// 3.8a), None otherwise. plan gap: private fields the plan's `Store` lacks: the root's object
/// path (for `path`), the options Lance opens datasets with, and the one wrapper allocation
/// (Lance's registry keys object stores by it).
pub struct Store {
    pub root: String,
    pub object_store: Arc<dyn ObjectStore>,
    pub cache: Arc<BlockCache>,
    pub lance: LanceSession,
    pub local: Option<PathBuf>,
    pub multipart: Option<Arc<dyn MultipartStore>>,
    pub reads: Pipe<StoreRead>,
    pub puts: Pipe<StorePut>,
    prefix: Path,
    options: Option<StoreOptions>,
    creds: Option<Arc<Credentials>>,
    wrapper: Arc<dyn lance::io::WrappingObjectStore>,
}

/// What `options` built.
struct Built {
    raw: Arc<dyn ObjectStore>,
    multipart: Option<Arc<dyn MultipartStore>>,
    prefix: Path,
    local: Option<PathBuf>,
    root: String,
}

impl Store {
    /// Opens a store root: the raw client (24 h idle pool, no client retries), the pipes,
    /// the Lance session. A local root is created and gets its contract here; a remote root
    /// makes no request (its contract is written by `write_contract`).
    /// `creds` are read once here for the location options; an S3 client also gets them as
    /// its credential provider (`S3Credentials`), so short-lived credentials are refreshed.
    pub async fn open(
        uri: &str,
        creds: Option<&Credentials>,
        cache: Arc<BlockCache>,
    ) -> Result<Store> {
        let options = match creds {
            Some(c) => Some(c.options().await?),
            None => crate::auth::stores::resolve_from_env_file(uri)?,
        };
        let shared_creds = creds.map(Credentials::shared);
        let b = self::options(uri, options.as_ref(), shared_creds.clone())?;
        let (reads, puts) = store_pipes(b.raw.clone(), b.multipart.clone(), cache.clone());
        let store = Store {
            root: b.root,
            object_store: b.raw,
            wrapper: cache.wrap(),
            cache,
            lance: LanceSession::default(),
            local: b.local,
            multipart: b.multipart,
            reads,
            puts,
            prefix: b.prefix,
            options,
            creds: shared_creds,
        };
        if store.local.is_some() {
            store.write_contract().await?;
        }
        Ok(store)
    }

    pub fn table_uri(&self, table: &str) -> String {
        format!("{}/tables/{table}.lance", self.root)
    }

    pub fn cache_uri(&self, op: &str) -> String {
        format!("{}/cache/{op}.lance", self.root)
    }

    pub fn system_uri(&self, name: &str) -> String {
        format!("{}/system/{name}.lance", self.root)
    }

    pub fn blobs_uri(&self) -> String {
        format!("{}/blobs.lance", self.root)
    }

    /// `blobs/<first hex digit of name>/<name>.pack`.
    pub fn pack_path(&self, name: &str) -> Path {
        self.path(&format!(
            "blobs/{}/{name}.pack",
            name.get(..1).unwrap_or("0")
        ))
    }

    /// `<table dir>/_indices/<segment>/page_lookup.lance` (spec 5.30).
    pub fn page_lookup_path(&self, table: &str, segment: &str) -> Path {
        let dir = match (table, crate::system::system_table(table)) {
            ("blobs.lance", _) => "blobs.lance".to_string(),
            (t, _) if t.starts_with("cache:") => format!("cache/{}.lance", &t["cache:".len()..]),
            (_, Some(s)) => format!("system/{s}.lance"),
            (t, None) => format!("tables/{t}.lance"),
        };
        self.path(&format!("{dir}/_indices/{segment}/page_lookup.lance"))
    }

    /// Writes `{contract: 4, store_id, format}` if absent (1 GET + ≤ 1 PUT).
    pub async fn write_contract(&self) -> Result<()> {
        if self.read_contract().await?.is_some() {
            return Ok(());
        }
        let body = serde_json::json!({
            "contract": CONTRACT_VERSION,
            "store_id": fg_core::new_store_id(),
            "lance_format": LANCE_FORMAT,
            "tables": "tables/<table>.lance",
            "blobs": {"dataset": "blobs.lance", "packs": "blobs/<x>/<uuid>.pack"},
            "system_columns": {
                "_id": "utf8", "_pos": "list<int64>", "_job": "utf8", "_parent": "utf8",
                "_call": "utf8", "_cursor": "list<struct>", "_source": "utf8"
            },
            "internal_columns": "__fg_*",
            "versions": "each commit is a Lance version; job ids are Lance tags"
        });
        let bytes = serde_json::to_vec_pretty(&body).map_err(Error::storage)?;
        // A second opener racing this one loses the Create and keeps the first id.
        self.put(&self.path(CONTRACT_FILE), bytes.into(), PutMode::Create)
            .await
            .map(drop)
    }

    /// The root's `store_id` from `_fieldgraph.json` (1 GET).
    pub async fn store_id(&self) -> Result<String> {
        let root = &self.root;
        let v = self
            .read_contract()
            .await?
            .ok_or_else(|| Error::NotFound(format!("store {root}: no {CONTRACT_FILE}")))?;
        let id = v["store_id"].as_str().map(str::to_string);
        id.ok_or_else(|| Error::Storage(format!("store {root}: {CONTRACT_FILE} has no store_id")))
    }

    /// Records that `owner` (a cluster coordinator) commits this root's tables.
    pub async fn claim_commits(&self, owner: &str) -> Result<()> {
        let body =
            serde_json::to_vec(&serde_json::json!({ "owner": owner })).map_err(Error::storage)?;
        self.put(&self.path(COMMITTER_FILE), body.into(), PutMode::Overwrite)
            .await
            .map(drop)
    }

    /// Refuses a direct writer while a coordinator commits this root.
    pub async fn check_not_claimed(&self) -> Result<()> {
        let Some(b) = self.get_whole(&self.path(COMMITTER_FILE)).await? else {
            return Ok(());
        };
        let v: serde_json::Value = serde_json::from_slice(&b).unwrap_or_default();
        let owner = v["owner"].as_str().unwrap_or("a cluster coordinator");
        Err(Error::PermissionDenied(format!(
            "{owner} commits the store {}: run this with FG_CLUSTER=<its address>; if no \
             coordinator uses the store any more, delete {}/{COMMITTER_FILE}",
            self.root, self.root
        )))
    }

    /// The object path of `rel` under the root (`tables/t.lance/...`); a full URI under the
    /// root is taken as well.
    pub fn path(&self, rel: &str) -> Path {
        let rel = rel
            .strip_prefix(self.root.as_str())
            .map(|r| r.trim_start_matches('/'))
            .unwrap_or(rel);
        rel.split('/')
            .filter(|p| !p.is_empty())
            .fold(self.prefix.clone(), |path, part| {
                let p = PathPart::parse(part).unwrap_or_else(|_| PathPart::from(part));
                path.join(p)
            })
    }

    pub(crate) fn credentials(&self) -> Option<&Credentials> {
        self.creds.as_deref()
    }

    /// Lance's open and write parameters: `BlockCache::wrap`, `client_max_retries` 0,
    /// `lance_aimd_max_retries` 0, `pool_idle_timeout` 24h, and a refreshing
    /// `StorageOptionsProvider` when short-lived credentials are present.
    /// Note: Lance 13 takes the commit handler on the dataset builder and write params, not
    /// here: callers pass `self.lance.commit_handler()`.
    pub async fn object_params(&self) -> Result<lance::io::ObjectStoreParams> {
        let base: HashMap<String, String> = [
            ("client_max_retries", "0"),
            ("lance_aimd_max_retries", "0"),
            ("pool_idle_timeout", "24h"),
        ]
        .into_iter()
        .map(|(k, v)| (k.into(), v.into()))
        .collect();
        let accessor = if let Some(creds) = &self.creds {
            let mut initial = base.clone();
            initial.extend(creds.options().await?);
            let provider = Arc::new(LanceCredentials::new(
                creds.clone(),
                base,
                self.root.clone(),
            ));
            Arc::new(lance::io::StorageOptionsAccessor::with_initial_and_provider(
                initial, provider,
            ))
        } else {
            let mut o = base;
            if let Some(opts) = &self.options {
                o.extend(opts.clone());
            }
            Arc::new(lance::io::StorageOptionsAccessor::with_static_options(o))
        };
        Ok(lance::io::ObjectStoreParams {
            object_store_wrapper: Some(self.wrapper.clone()),
            storage_options_accessor: Some(accessor),
            ..Default::default()
        })
    }

    /// One `PutReq::Whole` through `puts`: true when written, false when `Create` found the
    /// object present.
    pub async fn put(&self, path: &Path, bytes: Bytes, mode: PutMode) -> Result<bool> {
        match self
            .puts
            .call(PutReq::Whole {
                path: path.clone(),
                bytes,
                mode,
            })
            .await?
        {
            PutDone::Whole { created } => Ok(created),
            PutDone::Part(_) => Err(Error::Storage(format!(
                "{path}: a whole PUT answered as a part"
            ))),
        }
    }

    /// Writes an object at `path`, using 16 MiB multipart uploads when larger than `BLOCK` and
    /// the store supports multipart.
    pub async fn put_object(&self, path: &Path, bytes: Bytes) -> Result<u64> {
        crate::disk::put_object_ref(self, path, bytes).await
    }

    /// One ranged read through the block cache (a point read, exact range kept).
    pub async fn get_range(&self, path: &Path, range: Range<u64>) -> Result<Bytes> {
        self.cache
            .fill(&self.object_store, path, range, false)
            .await
    }

    /// LIST of one prefix, all pages.
    pub async fn list(&self, prefix: &Path) -> Result<Vec<ObjectMeta>> {
        let list = || {
            let (s, p) = (self.object_store.clone(), prefix.clone());
            async move {
                s.list(Some(&p))
                    .try_collect::<Vec<_>>()
                    .await
                    .map_err(store_err)
            }
            .boxed()
        };
        Retry::STORE.run(list).await
    }

    /// Deletes, batched by `delete_stream`; an absent object is no error.
    pub async fn delete(&self, paths: Vec<Path>) -> Result<()> {
        if paths.is_empty() {
            return Ok(());
        }
        let delete = || {
            let (s, ps) = (self.object_store.clone(), paths.clone());
            async move {
                let mut out =
                    s.delete_stream(futures::stream::iter(ps.into_iter().map(Ok)).boxed());
                while let Some(r) = out.next().await {
                    match r {
                        Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                        Err(e) => return Err(store_err(e)),
                    }
                }
                Ok(())
            }
            .boxed()
        };
        Retry::STORE.run(delete).await
    }

    /// Deletes every object under `prefix` (relative to the root; "" for the whole root).
    pub async fn delete_tree(&self, prefix: &str) -> Result<()> {
        self.lance.forget_heads(prefix);
        let listed = self.list(&self.path(prefix)).await?;
        self.delete(listed.into_iter().map(|m| m.location).collect())
            .await?;
        if let Some(d) = self
            .local
            .as_ref()
            .map(|dir| dir.join(prefix))
            .filter(|d| !prefix.is_empty() && d.is_dir())
        {
            let _ = std::fs::remove_dir_all(d);
        }
        Ok(())
    }

    /// Writes the smoothed rtt of `reads` for the next start's `lance_settings`; nothing
    /// before the first GET completed.
    pub fn save_rtt(&self, state_dir: &std::path::Path) -> Result<()> {
        let rtt = self.reads.rtt();
        if rtt.is_zero() {
            Ok(())
        } else {
            fg_core::save_store_rtt(state_dir, rtt)
        }
    }

    async fn read_contract(&self) -> Result<Option<serde_json::Value>> {
        let b = self.get_whole(&self.path(CONTRACT_FILE)).await?;
        b.map(|b| serde_json::from_slice(&b).map_err(Error::storage))
            .transpose()
    }

    /// A small mutable object of unknown size (contract, claim): one GET on the raw client
    /// under the `STORE` retry, None when absent. plan gap: such objects are mutable and of
    /// unknown size, so they bypass the block cache and `reads`.
    async fn get_whole(&self, path: &Path) -> Result<Option<Bytes>> {
        let get = || {
            let (s, p) = (self.object_store.clone(), path.clone());
            async move {
                match s.get_opts(&p, GetOptions::default()).await {
                    Ok(r) => r.bytes().await.map(Some).map_err(store_err),
                    Err(object_store::Error::NotFound { .. }) => Ok(None),
                    Err(e) => Err(store_err(e)),
                }
            }
            .boxed()
        };
        Retry::STORE.run(get).await
    }
}

/// Reads catalog `stores` and `locations` of `project`; opens each other root once and
/// checks its `store_id`; a root that fails maps its names to `Placed::Lost{uri, why}`.
pub async fn open_placed(
    catalog: &Catalog,
    project: &str,
    cache: &Arc<BlockCache>,
    creds: Option<&Credentials>,
) -> Result<HashMap<String, Placed>> {
    open_placed_with_resolver(catalog, project, cache, creds, None).await
}

/// Like [`open_placed`], resolving per-URI credentials through `resolver` when present
/// (falling back to `default_creds`).
pub async fn open_placed_with_resolver(
    catalog: &Catalog,
    project: &str,
    cache: &Arc<BlockCache>,
    default_creds: Option<&Credentials>,
    resolver: Option<&dyn crate::credentials::StoreResolver>,
) -> Result<HashMap<String, Placed>> {
    let stores: BTreeMap<String, String> = catalog.stores(project).await?.into_iter().collect();
    let mut roots: HashMap<String, std::result::Result<Arc<Store>, String>> = HashMap::new();
    let mut out = HashMap::new();
    for (name, uri) in catalog.locations(project).await? {
        if !roots.contains_key(&uri) {
            let opened = match stores.get(&uri) {
                None => Err(format!("store {uri} is not in the catalog")),
                Some(want) => {
                    let per_uri = match resolver {
                        Some(r) => match r.credentials_for(&uri).await {
                            Ok(c) => Ok(c),
                            Err(e) => Err(e.to_string()),
                        },
                        None => Ok(None),
                    };
                    match per_uri {
                        Err(why) => Err(why),
                        Ok(resolved) => {
                            let use_creds = resolved.as_ref().or(default_creds);
                            match Store::open(&uri, use_creds, cache.clone()).await {
                                Err(e) => Err(e.to_string()),
                                Ok(s) => match s.store_id().await {
                                    Ok(id) if &id == want => Ok(Arc::new(s)),
                                    Ok(id) => Err(format!("different store_id ({id})")),
                                    Err(e) => Err(e.to_string()),
                                },
                            }
                        }
                    }
                }
            };
            roots.insert(uri.clone(), opened);
        }
        let placed = match &roots[&uri] {
            Ok(s) => Placed::In(s.clone()),
            Err(why) => Placed::Lost {
                uri: uri.clone(),
                why: why.clone(),
            },
        };
        out.insert(name, placed);
    }
    Ok(out)
}

/// The raw client of `uri` with `creds` (S3/GCS/local by scheme, others by
/// `object_store::parse_url`), with no client retries and a 24 h idle pool. Note: returns
/// the multipart client and root prefix too (the plan's `(store, local)` pair cannot build
/// `Store.multipart` and `Store::path`).
fn options(
    uri: &str,
    creds: Option<&StoreOptions>,
    refresh: Option<Arc<Credentials>>,
) -> Result<Built> {
    let retry = RetryConfig {
        max_retries: 0,
        ..Default::default()
    };
    let allow_http = std::env::var("AWS_ALLOW_HTTP")
        .or_else(|_| std::env::var("ALLOW_HTTP"))
        .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false)
        || creds
            .and_then(|c| c.get("allow_http").or_else(|| c.get("aws_allow_http")))
            .is_some_and(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"));
    let client = ClientOptions::new()
        .with_pool_idle_timeout(POOL_IDLE)
        .with_allow_http(allow_http);
    if !uri.contains("://") || uri.starts_with("file://") {
        let dir = PathBuf::from(uri.strip_prefix("file://").unwrap_or(uri));
        std::fs::create_dir_all(&dir)?;
        let dir = dir.canonicalize()?;
        let prefix = Path::from_filesystem_path(&dir).map_err(Error::storage)?;
        let root = dir.to_string_lossy().into_owned();
        return Ok(Built {
            raw: Arc::new(LocalFileSystem::new()),
            multipart: None,
            prefix,
            root,
            local: Some(dir),
        });
    }
    let url = url::Url::parse(uri).map_err(Error::storage)?;
    let prefix = Path::from_url_path(url.path()).map_err(Error::storage)?;
    let root = uri.trim_end_matches('/').to_string();
    let (raw, multipart): (Arc<dyn ObjectStore>, Option<Arc<dyn MultipartStore>>) =
        match url.scheme() {
            "s3" | "s3a" => {
                // Start clean (not `from_env`) whenever explicit credentials or endpoint are
                // configured for this store so process-global `AWS_ENDPOINT_URL` / keys never
                // leak into a different bucket/account.
                let explicit = creds.is_some_and(|c| {
                    c.contains_key("aws_access_key_id") || c.contains_key("aws_endpoint")
                });
                let mut b = if explicit {
                    object_store::aws::AmazonS3Builder::new()
                } else {
                    object_store::aws::AmazonS3Builder::from_env()
                }
                .with_url(uri)
                .with_retry(retry)
                .with_client_options(client);
                for (key, v) in creds.into_iter().flatten().filter_map(|(k, v)| {
                    Some((k.parse::<object_store::aws::AmazonS3ConfigKey>().ok()?, v))
                }) {
                    b = b.with_config(key, v);
                }
                if let Some(c) = refresh {
                    b = b.with_credentials(Arc::new(S3Credentials(c)));
                }
                let s3 = Arc::new(b.build().map_err(Error::storage)?);
                (s3.clone(), Some(s3))
            }
            "gs" => {
                let mut b = object_store::gcp::GoogleCloudStorageBuilder::from_env()
                    .with_url(uri)
                    .with_retry(retry)
                    .with_client_options(client);
                for (key, v) in creds.into_iter().flatten().filter_map(|(k, v)| {
                    Some((k.parse::<object_store::gcp::GoogleConfigKey>().ok()?, v))
                }) {
                    b = b.with_config(key, v);
                }
                let gcs = Arc::new(b.build().map_err(Error::storage)?);
                (gcs.clone(), Some(gcs))
            }
            // Azure is not among the workspace's object_store features ("aws", "gcp").
            _ => (
                Arc::from(object_store::parse_url(&url).map_err(Error::storage)?.0),
                None,
            ),
        };
    Ok(Built {
        raw,
        multipart,
        prefix,
        local: None,
        root,
    })
}

// Crate-private helpers every file shares (no plan row: error mapping and unique names),
// re-exported at the crate root.

/// A Lance error as `Error::Storage` with Lance's text.
pub(crate) fn lance_err(e: lance::Error) -> Error {
    Error::Storage(e.to_string())
}

/// `Some(status)` when `e` or an error in its source chain is transient: a connection-kind
/// HTTP error (status None) or an object_store error naming HTTP 429 / 503 (spec 6.13a).
pub(crate) fn transient(e: &(dyn std::error::Error + 'static)) -> Option<Option<u16>> {
    use object_store::client::HttpErrorKind as K;
    let mut src = Some(e);
    while let Some(s) = src {
        if let Some(h) = s.downcast_ref::<object_store::client::HttpError>()
            && matches!(
                h.kind(),
                K::Connect | K::Request | K::Timeout | K::Interrupted
            )
        {
            return Some(None);
        }
        let text = s
            .downcast_ref::<object_store::Error>()
            .map(|o| o.to_string())
            .unwrap_or_default();
        for (status, words) in [
            (429u16, ["429", "Too Many Requests"]),
            (500, ["500", "Internal Server Error"]),
            (502, ["502", "Bad Gateway"]),
            (503, ["503", "Service Unavailable"]),
            (504, ["504", "Gateway Timeout"]),
        ] {
            if words.iter().any(|w| text.contains(w)) {
                return Some(Some(status));
            }
        }
        let lower = text.to_ascii_lowercase();
        if [
            "body error",
            "connection reset",
            "broken pipe",
            "unexpected end of file",
            "timed out",
        ]
        .iter()
        .any(|w| lower.contains(w))
        {
            return Some(None);
        }
        src = s.source();
    }
    None
}

/// An object_store error: HTTP 429/503 and connection errors are `Transient{status, message}`
/// (signatures-store "Conventions"), a missing object `NotFound`, the rest `Storage`.
pub(crate) fn store_err(e: object_store::Error) -> Error {
    if let object_store::Error::NotFound { path, .. } = &e {
        return Error::NotFound(path.clone());
    }
    transient(&e).map_or_else(
        || Error::Storage(e.to_string()),
        |status| Error::transient(status, e.to_string()),
    )
}

/// A random UUID-shaped name (8-4-4-4-12 hex) for data files, packs and segments.
pub(crate) fn new_uuid() -> String {
    let h = fg_core::new_store_id();
    format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}
