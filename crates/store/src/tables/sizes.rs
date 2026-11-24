//! What a table takes on disk, from metadata: Lance's per-file statistics, and the sizes
//! of a sample of its blobs. Neither reads a column's values or a blob's bytes, so the cost
//! follows the number of data files and `BLOB_SAMPLE`, not rows or bytes. And a sample of
//! a table's rows, read by position: its cost follows the sample, not the table.

use std::sync::Arc;

use fg_core::{Error, Result};
use lance::dataset::ProjectionRequest;
use lance::dataset::statistics::DatasetStatisticsExt;
use serde_json::{Value, json};

use crate::tables::Tables;
use crate::tables::columns::is_internal;

/// Rows whose blobs `blob_bytes` sizes, evenly spaced over the table.
pub const BLOB_SAMPLE: usize = 256;

/// Rows `sample` reads.
pub const ROW_SAMPLE: usize = 200;

/// The latest version of a table: its rows, and its data files' bytes (after compression)
/// in all and per column. Internal columns count in `bytes` only.
pub struct DiskBytes {
    pub version: u64,
    pub rows: u64,
    pub bytes: u64,
    pub columns: Vec<(String, u64)>,
}

/// Bytes of the blobs a table's columns reference, estimated from `sampled` of its `rows`
/// (exact when they are equal). A blob referenced twice counts twice.
pub struct BlobBytes {
    pub rows: u64,
    pub sampled: u64,
    pub columns: Vec<(String, u64)>,
}

impl Tables {
    /// `{"tables": {name: {"version", "rows", "bytes", "columns", "blobs"}}}` for each of
    /// `names` (tables or `cache:<op>`) that has been written: `DiskBytes`, and `BlobBytes`
    /// as `{"rows", "sampled", "columns"}` or null. Kept until a dataset's version changes.
    pub async fn sizes(&self, names: &[String]) -> Result<Value> {
        let mut out = serde_json::Map::new();
        for t in names {
            let Some(version) = self.latest_version(t).await? else {
                continue;
            };
            let known = match self.sizes.lock().unwrap().get(t) {
                Some((v, value)) if *v == version => Some(value.clone()),
                _ => None,
            };
            let v = match known {
                Some(v) => v,
                None => {
                    let Some(d) = self.disk_bytes(t).await? else {
                        continue;
                    };
                    let blobs = self.blob_bytes(t).await?.map(|b| {
                        json!({"rows": b.rows, "sampled": b.sampled, "columns": by_name(b.columns)})
                    });
                    let v = json!({"version": d.version, "rows": d.rows, "bytes": d.bytes,
                        "columns": by_name(d.columns), "blobs": blobs});
                    self.sizes
                        .lock()
                        .unwrap()
                        .insert(t.clone(), (d.version, v.clone()));
                    v
                }
            };
            out.insert(t.clone(), v);
        }
        Ok(json!({"tables": out}))
    }

    /// Everything the project's store holds: `sizes` of every dataset, each with
    /// `"on_disk"`, the bytes of all its versions; `"system_tables"`, the same of each system
    /// table (`fg.calls`, …); and `"blobs"` and `"system"`, the bytes of `blobs.lance` and of
    /// the system tables. One listing per dataset.
    pub async fn storage(&self) -> Result<Value> {
        let names = self.datasets().await?;
        let mut v = self.sizes(&names).await?;
        let on_disk =
            futures::future::try_join_all(names.iter().map(|n| self.bytes_of_all_versions(n)))
                .await?;
        for (n, bytes) in names.iter().zip(on_disk) {
            if let Some(t) = v["tables"].get_mut(n) {
                t["on_disk"] = json!(bytes);
            }
        }
        let system: Vec<String> = self
            .store()
            .list_dirs("system")
            .await?
            .iter()
            .filter_map(|d| {
                d.trim_end_matches('/')
                    .rsplit('/')
                    .next()?
                    .strip_suffix(".lance")
            })
            .map(|n| format!("fg.{n}"))
            .collect();
        let mut tables = self.sizes(&system).await?["tables"].take();
        for n in &system {
            let rel = format!("system/{}.lance", &n[3..]);
            if let Some(t) = tables.get_mut(n) {
                t["on_disk"] = json!(self.store().bytes_under(&rel).await?);
            }
        }
        v["system_tables"] = tables;
        v["blobs"] = json!(self.store().bytes_under("blobs.lance").await?);
        v["system"] = json!(self.store().bytes_under("system").await?);
        Ok(v)
    }

    /// The project's tables and op caches (`cache:<op>`) that have a dataset: those in its
    /// store, one listing per directory, and those kept in other store roots.
    pub async fn datasets(&self) -> Result<Vec<String>> {
        let mut out = Vec::new();
        for (dir, prefix) in [("tables", ""), ("cache", "cache:")] {
            for d in self.store().list_dirs(dir).await? {
                let name = d.trim_end_matches('/').rsplit('/').next().unwrap_or("");
                if let Some(name) = name.strip_suffix(".lance") {
                    out.push(format!("{prefix}{name}"));
                }
            }
        }
        out.extend(self.placed_names());
        out.sort();
        out.dedup();
        Ok(out)
    }

    /// The bytes of every file of the dataset of `name` (a table or `cache:<op>`): all its
    /// versions until retention or `fg gc` removes them, indexes and manifests. One listing.
    pub async fn bytes_of_all_versions(&self, name: &str) -> Result<u64> {
        let rel = match name.strip_prefix("cache:") {
            Some(op) => format!("cache/{op}.lance"),
            None => format!("tables/{name}.lance"),
        };
        match self.store_of(name)? {
            Some(s) => s.bytes_under(&rel).await,
            None => self.store().bytes_under(&rel).await,
        }
    }

    /// `DiskBytes` of `table`, or `None` if it has never been written.
    pub async fn disk_bytes(&self, table: &str) -> Result<Option<DiskBytes>> {
        let Some(ds) = self.latest(table).await? else {
            return Ok(None);
        };
        let ds = Arc::new(ds);
        let stats = ds.calculate_data_stats().await.map_err(Error::storage)?;
        let by_id: std::collections::HashMap<i32, u64> = stats
            .fields
            .iter()
            .map(|f| (f.id as i32, f.bytes_on_disk))
            .collect();
        fn sum(f: &lance::datatypes::Field, by_id: &std::collections::HashMap<i32, u64>) -> u64 {
            by_id.get(&f.id).copied().unwrap_or(0)
                + f.children.iter().map(|c| sum(c, by_id)).sum::<u64>()
        }
        let columns = ds
            .schema()
            .fields
            .iter()
            .filter(|f| !is_internal(&f.name))
            .map(|f| (f.name.clone(), sum(f, &by_id)))
            .collect();
        Ok(Some(DiskBytes {
            version: ds.version().version,
            rows: ds.count_rows(None).await.map_err(Error::storage)? as u64,
            bytes: by_id.values().sum(),
            columns,
        }))
    }

    /// `BlobBytes` of the columns of `table` that hold blobs, or `None` if it has none or
    /// has never been written: one take of `BLOB_SAMPLE` rows and one lookup of their blobs.
    pub async fn blob_bytes(&self, table: &str) -> Result<Option<BlobBytes>> {
        let Some(ds) = self.latest(table).await? else {
            return Ok(None);
        };
        let schema = arrow::datatypes::Schema::from(ds.schema());
        let names: Vec<&str> = schema
            .fields()
            .iter()
            .filter(|f| !is_internal(f.name()) && crate::has_blob_fields(f))
            .map(|f| f.name().as_str())
            .collect();
        if names.is_empty() {
            return Ok(None);
        }
        let rows = ds.count_rows(None).await.map_err(Error::storage)? as u64;
        let n = rows.min(BLOB_SAMPLE as u64);
        let at: Vec<u64> = (0..n).map(|i| i * rows / n.max(1)).collect();
        let batch = ds
            .take(&at, ProjectionRequest::from_columns(&names, ds.schema()))
            .await
            .map_err(Error::storage)?;
        let mut per_column = Vec::new();
        for (i, f) in batch.schema().fields().iter().enumerate() {
            let mut keys = Vec::new();
            crate::blob_hashes(batch.column(i), f, &mut keys);
            per_column.push((f.name().clone(), keys));
        }
        let mut all: Vec<String> = per_column
            .iter()
            .flat_map(|(_, k)| k.iter().map(fg_core::Key::to_hex))
            .collect();
        all.sort_unstable();
        all.dedup();
        let sizes = self
            .with_store(table, |s| s.blobs().clone())?
            .sizes(&all)
            .await?;
        let columns = per_column
            .into_iter()
            .map(|(name, keys)| {
                let sampled: u64 = keys.iter().filter_map(|k| sizes.get(&k.to_hex())).sum();
                let estimate = if n == 0 {
                    0
                } else {
                    (sampled as u128 * rows as u128 / n as u128) as u64
                };
                (name, estimate)
            })
            .collect();
        Ok(Some(BlobBytes {
            rows,
            sampled: n,
            columns,
        }))
    }
}

impl Tables {
    /// `{"version", "rows", "spaced", "sample": [row, ...]}`: `ROW_SAMPLE` rows of the
    /// latest version of `table` (its `columns`, else every column but the internal ones),
    /// evenly spaced over it and its last row last (`spaced`), or for a view kept as
    /// references its first rows (`rows` null). Null if it has never been written. Kept
    /// until its version changes.
    pub async fn sample(&self, table: &str, columns: Option<Vec<String>>) -> Result<Value> {
        let Some(ds) = self.latest(table).await? else {
            return Ok(Value::Null);
        };
        let version = ds.version().version;
        let key = format!(
            "{table}\0{}",
            columns.as_deref().unwrap_or_default().join(",")
        );
        if let Some((v, value)) = self.samples.lock().unwrap().get(&key)
            && *v == version
        {
            return Ok(value.clone());
        }
        let (rows, batches) = match crate::tables::refs::RefTarget::of(&ds) {
            Some(target) => {
                use futures::TryStreamExt;
                let input = self.at(&target.table, target.version).await?;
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
                let rows = ds.count_rows(None).await.map_err(Error::storage)? as u64;
                let n = rows.min(ROW_SAMPLE as u64);
                let at: Vec<u64> = match n {
                    0 => Vec::new(),
                    1 => vec![rows - 1],
                    _ => (0..n).map(|i| i * (rows - 1) / (n - 1)).collect(),
                };
                let names: Vec<String> = match columns {
                    Some(c) => c,
                    None => ds
                        .schema()
                        .fields
                        .iter()
                        .filter(|f| !is_internal(&f.name))
                        .map(|f| f.name.clone())
                        .collect(),
                };
                let batch = ds
                    .take(&at, ProjectionRequest::from_columns(&names, ds.schema()))
                    .await
                    .map_err(Error::storage)?;
                (Some(rows), vec![batch])
            }
        };
        let mut w = arrow::json::ArrayWriter::new(Vec::new());
        for b in &batches {
            w.write(b).map_err(Error::storage)?;
        }
        w.finish().map_err(Error::storage)?;
        let bytes = w.into_inner();
        let sample: Value = match bytes.is_empty() {
            true => json!([]),
            false => serde_json::from_slice(&bytes).map_err(Error::protocol)?,
        };
        let v =
            json!({"version": version, "rows": rows, "spaced": rows.is_some(), "sample": sample});
        self.samples
            .lock()
            .unwrap()
            .insert(key, (version, v.clone()));
        Ok(v)
    }
}

fn by_name(columns: Vec<(String, u64)>) -> Value {
    Value::Object(columns.into_iter().map(|(c, b)| (c, json!(b))).collect())
}
