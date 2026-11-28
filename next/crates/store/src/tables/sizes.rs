//! What a table takes in the store, from manifest metadata (`file_size_bytes`,
//! `physical_rows`), and a sample of its blobs' sizes and of its rows; each answer cached by
//! version (memory note `ui-scale`: no O(rows) per refresh). The data node's `sizes`,
//! `storage`, `sample` requests and `fg ui`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, LazyLock};

use arrow::array::AsArray;
use arrow::datatypes::UInt64Type;
use fg_core::{Error, Key, Result};
use futures::{StreamExt, TryStreamExt, stream};
use lance::Dataset;
use parking_lot::Mutex;
use serde::Serialize;
use serde_json::{Value, json};

use crate::lance_err;
use crate::layout::Store;
use crate::tables::columns::is_internal;
use crate::tables::{Placed, Tables};

/// Live rows of a manifest; a fragment whose deletion count is unknown counts its physical rows.
fn live_rows(m: &lance_table::format::Manifest) -> u64 {
    m.fragments
        .iter()
        .map(|f| f.num_rows().or(f.physical_rows).unwrap_or(0) as u64)
        .sum()
}
use object_store::ObjectStore;

/// Rows whose blobs `blob_bytes` sizes, evenly spaced over the table.
pub const BLOB_SAMPLE: usize = 256;
/// Rows `sample` reads.
pub const ROW_SAMPLE: usize = 200;

/// The latest version of a table: its rows, and its data files' bytes in all and per
/// column. Internal columns count in `bytes` only.
#[derive(Clone, Debug, Serialize)]
pub struct DiskBytes {
    pub version: u64,
    pub rows: u64,
    pub bytes: u64,
    pub columns: Vec<(String, u64)>,
}

/// Bytes of the blobs a table's columns reference, estimated from `sampled` of its `rows`.
#[derive(Clone, Debug, Serialize)]
pub struct BlobBytes {
    pub rows: u64,
    pub sampled: u64,
    pub columns: Vec<(String, u64)>,
}

/// Answers by (dataset, version).
struct SizeCache {
    by_version: Mutex<HashMap<(String, u64), Value>>,
}

/// Answers kept at most; past it the cache starts again.
const KEPT: usize = 4096;

static CACHE: LazyLock<SizeCache> = LazyLock::new(|| SizeCache {
    by_version: Mutex::new(HashMap::new()),
});

impl SizeCache {
    fn get(&self, key: &str, version: u64) -> Option<Value> {
        self.by_version
            .lock()
            .get(&(key.to_string(), version))
            .cloned()
    }
    /// Keeps `v` and returns it.
    fn put(&self, key: &str, version: u64, v: Value) -> Value {
        let mut m = self.by_version.lock();
        if m.len() > KEPT {
            m.clear();
        }
        m.insert((key.to_string(), version), v.clone());
        v
    }
}

/// Concurrency limit for S3/Lance metadata calls during `sizes()` / `storage()`.
const STORAGE_CONCURRENCY: usize = 16;

impl Tables {
    /// `{"tables": {name: {"version", "rows", "bytes", "columns", "blobs"}}}` for each of
    /// `names` (tables or `cache:<op>`) that has been written.
    pub async fn sizes(&self, names: &[String]) -> Result<Value> {
        let entries: Vec<Option<(String, Value)>> = stream::iter(names.iter().cloned())
            .map(|t| async move {
                let Some(ds) = self.latest(&t).await? else {
                    return Ok(None);
                };
                let version = ds.version().version;
                let key = format!("sizes\0{}", self.uri(&t)?);
                let v = match CACHE.get(&key, version) {
                    Some(v) => v,
                    None => {
                        let d = disk_bytes_of(&ds);
                        let blobs = self.blob_bytes_of(&t, &ds).await?.map(|b| {
                            json!({"rows": b.rows, "sampled": b.sampled, "columns": by_name(b.columns)})
                        });
                        CACHE.put(
                            &key,
                            version,
                            json!({"version": d.version, "rows": d.rows, "bytes": d.bytes, "columns": by_name(d.columns), "blobs": blobs}),
                        )
                    }
                };
                Ok::<_, Error>(Some((t, v)))
            })
            .buffer_unordered(STORAGE_CONCURRENCY)
            .try_collect()
            .await?;
        let mut out = serde_json::Map::new();
        for (t, v) in entries.into_iter().flatten() {
            out.insert(t, v);
        }
        Ok(json!({"tables": out}))
    }

    /// Everything the project's store holds: `sizes` of every dataset with `"on_disk"`, the
    /// bytes of all its versions; `"system_tables"`; `"blobs"` and `"system"`. One listing
    /// per dataset.
    pub async fn storage(&self) -> Result<Value> {
        let unique_stores: Vec<Arc<Store>> = {
            let mut m: BTreeMap<String, Arc<Store>> = BTreeMap::new();
            m.insert(self.store.root.clone(), self.store.clone());
            for p in self.placed.read().values() {
                if let Placed::In(s) = p {
                    m.entry(s.root.clone()).or_insert_with(|| s.clone());
                }
            }
            m.into_values().collect()
        };
        let blob_roots: Vec<(Arc<Store>, String)> = unique_stores
            .iter()
            .flat_map(|s| {
                [
                    (s.clone(), "blobs.lance".to_string()),
                    (s.clone(), "blobs".to_string()),
                ]
            })
            .collect();
        let (names, dirs, blob_parts, system_bytes) = tokio::try_join!(
            self.datasets(),
            list_dirs(&self.store, "system"),
            async {
                stream::iter(blob_roots)
                    .map(|(s, rel)| async move { bytes_under(&s, &rel).await })
                    .buffer_unordered(STORAGE_CONCURRENCY)
                    .try_collect::<Vec<u64>>()
                    .await
            },
            bytes_under(&self.store, "system"),
        )?;
        let has_calls_recent = dirs.iter().any(|d| d == "calls_recent.lance");
        let system: Vec<String> = dirs
            .iter()
            .filter_map(|d| d.strip_suffix(".lance"))
            .filter(|n| *n != "calls_recent")
            .map(|n| format!("fg.{n}"))
            .collect();
        let mut sys_size_names = system.clone();
        if has_calls_recent {
            sys_size_names.push("calls_recent".into());
        }
        let mut sys_disk_targets: Vec<(String, String)> = system
            .iter()
            .map(|n| (n.clone(), format!("system/{}.lance", &n[3..])))
            .collect();
        if has_calls_recent {
            sys_disk_targets.push(("calls_recent".into(), "system/calls_recent.lance".into()));
        }

        let (mut v, on_disk, sys_sizes, sys_on_disk) = tokio::try_join!(
            self.sizes(&names),
            async {
                stream::iter(names.iter().cloned())
                    .map(|n| async move {
                        let b = self.bytes_of_all_versions(&n).await?;
                        Ok::<_, Error>((n, b))
                    })
                    .buffer_unordered(STORAGE_CONCURRENCY)
                    .try_collect::<Vec<(String, u64)>>()
                    .await
            },
            self.sizes(&sys_size_names),
            async {
                stream::iter(sys_disk_targets)
                    .map(|(n, rel)| async move {
                        let b = bytes_under(&self.store, &rel).await?;
                        Ok::<_, Error>((n, b))
                    })
                    .buffer_unordered(STORAGE_CONCURRENCY)
                    .try_collect::<Vec<(String, u64)>>()
                    .await
            },
        )?;

        for (n, bytes) in on_disk {
            if let Some(t) = v["tables"].get_mut(&n) {
                t["on_disk"] = json!(bytes);
                if let Ok(store) = self.store_for(&n) {
                    t["store"] = json!(store.root);
                }
            }
        }
        let mut tables = sys_sizes["tables"].clone();
        let mut sys_disk: HashMap<String, u64> = sys_on_disk.into_iter().collect();
        for n in &system {
            if let Some(t) = tables.get_mut(n) {
                t["on_disk"] = json!(sys_disk.remove(n).unwrap_or(0));
            }
        }
        if has_calls_recent
            && let Some(mut r) = tables
                .as_object_mut()
                .and_then(|m| m.remove("calls_recent"))
        {
            let r_disk = sys_disk.remove("calls_recent").unwrap_or(0);
            if let Some(c) = tables.get_mut("fg.calls") {
                c["rows"] =
                    json!(c["rows"].as_u64().unwrap_or(0) + r["rows"].as_u64().unwrap_or(0));
                c["bytes"] =
                    json!(c["bytes"].as_u64().unwrap_or(0) + r["bytes"].as_u64().unwrap_or(0));
                c["on_disk"] = json!(c["on_disk"].as_u64().unwrap_or(0) + r_disk);
            } else if let Some(obj) = tables.as_object_mut() {
                r["on_disk"] = json!(r_disk);
                obj.insert("fg.calls".into(), r);
            }
        }
        v["system_tables"] = tables;
        v["store"] = json!(self.store.root);
        v["blobs"] = json!(blob_parts.into_iter().sum::<u64>());
        v["system"] = json!(system_bytes);
        Ok(v)
    }

    /// The project's tables and op caches (`cache:<op>`) that have a dataset: those in its
    /// store, one listing per directory, and those placed in other store roots.
    pub async fn datasets(&self) -> Result<Vec<String>> {
        let (tables, caches) = tokio::try_join!(
            list_dirs(&self.store, "tables"),
            list_dirs(&self.store, "cache"),
        )?;
        let mut out: Vec<String> = tables
            .iter()
            .filter_map(|n| n.strip_suffix(".lance"))
            .map(str::to_string)
            .chain(
                caches
                    .iter()
                    .filter_map(|n| n.strip_suffix(".lance"))
                    .map(|n| format!("cache:{n}")),
            )
            .collect();
        out.extend(self.placed.read().keys().cloned());
        out.sort();
        out.dedup();
        Ok(out)
    }

    /// The bytes of every file of the dataset of `name`: all its versions until gc removes
    /// them, indexes and manifests. One listing.
    pub async fn bytes_of_all_versions(&self, name: &str) -> Result<u64> {
        let store = self.store_for(name)?;
        let uri = self.uri(name)?;
        let rel = uri
            .strip_prefix(&format!("{}/", store.root))
            .unwrap_or(&uri)
            .to_string();
        bytes_under(&store, &rel).await
    }

    /// `DiskBytes` of `table` from its manifest, or `None` if it has never been written.
    pub async fn disk_bytes(&self, table: &str) -> Result<Option<DiskBytes>> {
        Ok(self.latest(table).await?.map(|ds| disk_bytes_of(&ds)))
    }

    /// `BlobBytes` of the columns of `table` that hold blobs, or `None` if it has none or
    /// has never been written: one take of `BLOB_SAMPLE` rows and one `hash_idx` probe of
    /// `blobs.lance` for their `len` (not the packs).
    pub async fn blob_bytes(&self, table: &str) -> Result<Option<BlobBytes>> {
        let Some(ds) = self.latest(table).await? else {
            return Ok(None);
        };
        self.blob_bytes_of(table, &ds).await
    }

    /// `{"version", "rows", "spaced", "sample": [row, ...]}`: `ROW_SAMPLE` rows of the latest
    /// version (its `columns`, else every column but the internal ones), evenly spaced and
    /// its last row last, or for a view kept as references its first rows (`rows` null).
    /// Null if it has never been written.
    pub async fn sample(&self, table: &str, columns: Option<Vec<String>>) -> Result<Value> {
        let Some(ds) = self.latest(table).await? else {
            return Ok(Value::Null);
        };
        let version = ds.version().version;
        let key = format!(
            "sample\0{}\0{}",
            self.uri(table)?,
            columns.as_deref().unwrap_or_default().join(",")
        );
        if let Some(v) = CACHE.get(&key, version) {
            return Ok(v);
        }
        let (rows, batches) = match crate::tables::refs::RefTarget::of(&ds) {
            Some(target) => {
                // plan gap: the ref's input version is opened from the input's latest by
                // `checkout_version` (its manifest size is not on the view).
                let latest = self.latest(&target.table).await?.ok_or_else(|| {
                    Error::VersionGone(format!("{} of view {table}", target.table))
                })?;
                let input = latest
                    .checkout_version(target.version)
                    .await
                    .map_err(lance_err)?;
                let (_, stream) = crate::tables::refs::read_refs(ds, input, target, columns)?;
                let mut stream = std::pin::pin!(stream);
                let (mut out, mut n) = (Vec::new(), 0);
                while n < ROW_SAMPLE
                    && let Some(b) = stream.try_next().await?
                {
                    let b = b.slice(0, b.num_rows().min(ROW_SAMPLE - n));
                    n += b.num_rows();
                    out.push(b);
                }
                (None, out)
            }
            None => {
                let rows = live_rows(ds.manifest());
                let n = rows.min(ROW_SAMPLE as u64);
                let at: Vec<u64> = match n {
                    0 => Vec::new(),
                    1 => vec![rows - 1],
                    _ => (0..n).map(|i| i * (rows - 1) / (n - 1)).collect(),
                };
                let all = || {
                    ds.schema()
                        .fields
                        .iter()
                        .filter(|f| !is_internal(&f.name))
                        .map(|f| f.name.clone())
                        .collect()
                };
                let names: Vec<String> = columns.unwrap_or_else(all);
                let proj = ds.schema().project(&names).map_err(lance_err)?;
                let batches = crate::tables::read::take_batches(&ds, &at, &proj).await?;
                (Some(rows), batches)
            }
        };
        let mut w = arrow::json::ArrayWriter::new(Vec::new());
        for b in &batches {
            w.write(b).map_err(Error::storage)?;
        }
        w.finish().map_err(Error::storage)?;
        let bytes = w.into_inner();
        let sample: Value = if bytes.is_empty() {
            json!([])
        } else {
            serde_json::from_slice(&bytes).map_err(Error::protocol)?
        };
        Ok(CACHE.put(
            &key,
            version,
            json!({"version": version, "rows": rows, "spaced": rows.is_some(), "sample": sample}),
        ))
    }

    /// The latest version of `name`: the held head on the coordinator, else one open through
    /// the default listing; None for a dataset never written.
    async fn latest(&self, name: &str) -> Result<Option<Dataset>> {
        if let Some(h) = self.held(name) {
            return Ok(Some(h.dataset));
        }
        match self
            .open_builder(&*self.store_for(name)?, name)
            .await?
            .load()
            .await
        {
            Ok(ds) => Ok(Some(ds)),
            Err(lance::Error::DatasetNotFound { .. }) => Ok(None),
            Err(e) => Err(lance_err(e)),
        }
    }

    async fn blob_bytes_of(&self, table: &str, ds: &Dataset) -> Result<Option<BlobBytes>> {
        if table == "blobs.lance" {
            return Ok(None);
        }
        let schema = arrow_schema::Schema::from(ds.schema());
        let blob_column =
            |f: &&arrow_schema::FieldRef| !is_internal(f.name()) && crate::refs::has_blob_fields(f);
        let names: Vec<&str> = schema
            .fields()
            .iter()
            .filter(blob_column)
            .map(|f| f.name().as_str())
            .collect();
        if names.is_empty() {
            return Ok(None);
        }
        let rows = live_rows(ds.manifest());
        let n = rows.min(BLOB_SAMPLE as u64);
        let at: Vec<u64> = (0..n).map(|i| i * rows / n.max(1)).collect();
        let proj = ds.schema().project(&names).map_err(lance_err)?;
        let batches = crate::tables::read::take_batches(ds, &at, &proj).await?;
        let mut per_column: Vec<(String, Vec<Key>)> = names
            .iter()
            .map(|name| ((*name).to_string(), Vec::new()))
            .collect();
        for batch in &batches {
            for (i, f) in batch.schema().fields().iter().enumerate() {
                if let Some((_, keys)) = per_column.get_mut(i) {
                    crate::refs::blob_hashes(batch.column(i), f, keys);
                }
            }
        }
        let mut all: Vec<Key> = per_column
            .iter()
            .flat_map(|(_, k)| k.iter().copied())
            .collect();
        all.sort_unstable_by_key(|a| a.0);
        all.dedup_by(|a, b| a.0 == b.0);
        // plan gap: a table placed in another root sizes its blobs from the project's
        // `blobs.lance` (the moved table's blobs are copied into its root, spec 5.66).
        let lens = self.blob_lens(&all).await?;
        let estimate = |sampled: u64| {
            if n == 0 {
                0
            } else {
                (sampled as u128 * rows as u128 / n as u128) as u64
            }
        };
        let columns = per_column
            .into_iter()
            .map(|(name, keys)| {
                (
                    name,
                    estimate(keys.iter().filter_map(|k| lens.get(&k.0)).sum()),
                )
            })
            .collect();
        Ok(Some(BlobBytes {
            rows,
            sampled: n,
            columns,
        }))
    }

    /// `len` of each hash in `blobs.lance`: one `hash_idx` probe, one take of the hits.
    async fn blob_lens(&self, hashes: &[Key]) -> Result<HashMap<[u8; 32], u64>> {
        let mut out = HashMap::new();
        if hashes.is_empty() {
            return Ok(out);
        }
        let Some(blobs) = self.latest("blobs.lance").await? else {
            return Ok(out);
        };
        let unindexed = crate::tables::read::unindexed_fragments(&blobs, "hash_idx").await?;
        let keys: Vec<&[u8]> = hashes.iter().map(|k| &k.0[..]).collect();
        let hits =
            crate::cache::store::probe_index(&blobs, "hash_idx", "hash", &keys, &unindexed, None)
                .await?;
        let addrs: Vec<u64> = hits.iter().flatten().copied().collect();
        if addrs.is_empty() {
            return Ok(out);
        }
        let proj = blobs.schema().project(&["hash", "len"]).map_err(lance_err)?;
        let batches = crate::tables::read::take_rows_batches(&blobs, &addrs, &proj).await?;
        for batch in batches {
            let hash = batch
                .column(0)
                .as_fixed_size_binary_opt()
                .ok_or_else(|| {
                    Error::Storage("blobs.lance: hash is not FixedSizeBinary(32)".into())
                })?;
            let len = batch
                .column(1)
                .as_primitive_opt::<UInt64Type>()
                .ok_or_else(|| Error::Storage("blobs.lance: len is not UInt64".into()))?;
            for i in 0..batch.num_rows() {
                if let Ok(h) = <[u8; 32]>::try_from(hash.value(i)) {
                    out.entry(h).or_insert(len.value(i));
                }
            }
        }
        Ok(out)
    }
}

/// `DiskBytes` from the manifest alone: each data file's `file_size_bytes`, shared equally by
/// the top-level columns it holds (Lance's per-column statistics would read every footer).
fn disk_bytes_of(ds: &Dataset) -> DiskBytes {
    let schema = ds.schema();
    let mut top: HashMap<i32, usize> = HashMap::new();
    for (i, f) in schema.fields.iter().enumerate() {
        let mut stack = vec![f];
        while let Some(x) = stack.pop() {
            top.insert(x.id, i);
            stack.extend(x.children.iter());
        }
    }
    let mut per = vec![0u64; schema.fields.len()];
    let mut bytes = 0u64;
    for file in ds.fragments().iter().flat_map(|f| f.files.iter()) {
        let size = file.file_size_bytes.get().map(u64::from).unwrap_or(0);
        bytes += size;
        let cols: BTreeSet<usize> = file
            .fields
            .iter()
            .filter_map(|id| top.get(id).copied())
            .collect();
        for c in &cols {
            per[*c] += size / cols.len() as u64;
        }
    }
    let columns = schema
        .fields
        .iter()
        .zip(per)
        .filter(|(f, _)| !is_internal(&f.name))
        .map(|(f, b)| (f.name.clone(), b))
        .collect();
    DiskBytes {
        version: ds.version().version,
        rows: live_rows(ds.manifest()),
        bytes,
        columns,
    }
}

/// Names of the directories right under `rel` (one LIST with a delimiter).
/// plan gap: `Store` has no delimited listing; this one runs on the raw client under the
/// `STORE` retry, as `Store::list` does.
async fn list_dirs(store: &Arc<Store>, rel: &str) -> Result<Vec<String>> {
    let prefix = store.path(rel);
    let listed = fg_protocol::Retry::STORE
        .run(|| {
            let (prefix, os) = (prefix.clone(), store.object_store.clone());
            Box::pin(async move {
                os.list_with_delimiter(Some(&prefix))
                    .await
                    .map_err(crate::store_err)
            })
        })
        .await;
    match listed {
        Ok(l) => Ok(l
            .common_prefixes
            .iter()
            .filter_map(|p| p.filename().map(str::to_string))
            .collect()),
        Err(Error::NotFound(_)) => Ok(Vec::new()),
        Err(e) => Err(e),
    }
}

/// Bytes of every object under `rel`.
async fn bytes_under(store: &Arc<Store>, rel: &str) -> Result<u64> {
    match store.list(&store.path(rel)).await {
        Ok(metas) => Ok(metas.iter().map(|m| m.size).sum()),
        Err(Error::NotFound(_)) => Ok(0),
        Err(e) => Err(e),
    }
}

fn by_name(columns: Vec<(String, u64)>) -> Value {
    Value::Object(columns.into_iter().map(|(c, b)| (c, json!(b))).collect())
}
