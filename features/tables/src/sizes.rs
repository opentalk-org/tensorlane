//! What a table takes on disk, from metadata: Lance's per-file statistics, and the sizes
//! of a sample of its blobs. Neither reads a column's values or a blob's bytes, so the cost
//! follows the number of data files and `BLOB_SAMPLE`, not rows or bytes.

use std::sync::Arc;

use fg_core::{Error, Result};
use lance::dataset::ProjectionRequest;
use lance::dataset::statistics::DatasetStatisticsExt;

use crate::Tables;
use crate::columns::is_internal;

/// Rows whose blobs `blob_bytes` sizes, evenly spaced over the table.
pub const BLOB_SAMPLE: usize = 256;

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
            .filter(|f| !is_internal(f.name()) && fg_store::has_blob_fields(f))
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
            fg_store::blob_hashes(batch.column(i), f, &mut keys);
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
