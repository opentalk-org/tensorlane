use arrow::array::{Array, RecordBatch};
use fg_core::{Error, Key, Result};
use fg_tables::{Tables, key_at};
use futures::TryStreamExt;
use lance::Dataset;
use lance::deps::datafusion::common::ScalarValue;
use lance::deps::datafusion::prelude::{col, lit};
use lance::index::DatasetIndexExt;
use lance_index::IndexType;
use lance_index::optimize::OptimizeOptions;
use lance_index::scalar::ScalarIndexParams;

/// Column holding the cell (or parent) key of a cache entry (32 bytes).
pub const CACHE_KEY: &str = "__fg_key";
/// Name of the scalar index over `__fg_key`.
pub const CACHE_INDEX: &str = "__fg_key_idx";

const LOOKUP_CHUNK: usize = 2048;

/// One op's cache entries (`store/cache/<op>.lance`). Entries are independent of the table a
/// cell was computed for, so any table's rows can hit them.
///
/// A job probes the entries as they were when it opened the cache, with the key index
/// brought up to date then: entries the job writes itself are never probed, so the probe
/// reads the index and never a tail that grows with the job.
#[derive(Clone)]
pub struct OpCache {
    op: String,
    snapshot: Option<Dataset>,
}

impl OpCache {
    pub async fn open(tables: &Tables, op: &str) -> Result<OpCache> {
        let table = format!("cache:{op}");
        if tables.latest(&table).await?.is_some() {
            index(tables, &table).await?;
        }
        Ok(OpCache {
            op: op.to_string(),
            snapshot: tables.latest(&table).await?,
        })
    }

    pub fn op_name(&self) -> &str {
        &self.op
    }

    /// Entries whose key is in `keys` (any order; a key may appear more than once if two
    /// jobs computed it concurrently: the values are equal by construction of the key).
    pub async fn lookup(&self, keys: &[Key]) -> Result<Vec<RecordBatch>> {
        let Some(ds) = &self.snapshot else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for chunk in keys.chunks(LOOKUP_CHUNK) {
            let list = chunk
                .iter()
                .map(|k| lit(ScalarValue::FixedSizeBinary(32, Some(k.0.to_vec()))))
                .collect();
            let mut sc = ds.scan();
            sc.filter_expr(col(CACHE_KEY).in_list(list, false));
            sc.batch_size(8192);
            let found: Vec<RecordBatch> = sc
                .try_into_stream()
                .await
                .map_err(Error::storage)?
                .try_collect()
                .await
                .map_err(Error::storage)?;
            out.extend(found);
        }
        Ok(out)
    }
}

/// Bring the key index of `cache:<op>` up to date (a job that ended normally already did).
pub async fn index(tables: &Tables, table: &str) -> Result<()> {
    match index_now(tables, table).await {
        // Another process (a node runtime on another partition) maintained it first.
        Err(e) if fg_tables::is_commit_conflict(&e) => Ok(()),
        r => r,
    }
}

async fn index_now(tables: &Tables, table: &str) -> Result<()> {
    let Some(mut ds) = tables.latest(table).await? else {
        return Ok(());
    };
    let has = ds
        .load_indices()
        .await
        .map_err(Error::storage)?
        .iter()
        .any(|i| i.name == CACHE_INDEX);
    if has {
        let stats: serde_json::Value = serde_json::from_str(
            &ds.index_statistics(CACHE_INDEX)
                .await
                .map_err(Error::storage)?,
        )
        .map_err(Error::storage)?;
        if stats["num_unindexed_rows"].as_u64().unwrap_or(0) > 0 {
            ds.optimize_indices(&OptimizeOptions::default())
                .await
                .map_err(Error::storage)?;
        }
    } else {
        ds.create_index(
            &[CACHE_KEY],
            IndexType::BTree,
            Some(CACHE_INDEX.to_string()),
            &ScalarIndexParams::default(),
            true,
        )
        .await
        .map_err(Error::storage)?;
    }
    Ok(())
}

/// The keys of an entries batch.
pub fn entry_keys(batch: &RecordBatch) -> Vec<Option<Key>> {
    match batch.column_by_name(CACHE_KEY) {
        Some(col) => (0..col.len()).map(|i| key_at(col.as_ref(), i)).collect(),
        None => vec![None; batch.num_rows()],
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array};

    use super::*;

    #[tokio::test]
    async fn insert_lookup_index() {
        let tmp = fg_testing::TempStore::new();
        let store = fg_store::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let tables = Tables::new(store);
        let keys: Vec<Key> = (0..10u8).map(|i| Key::of(&[i])).collect();
        let batch = RecordBatch::try_from_iter([
            (
                CACHE_KEY,
                fg_tables::key_array(keys.iter().copied().map(Some)),
            ),
            (
                "value",
                Arc::new(Int64Array::from((0..10).collect::<Vec<i64>>())) as ArrayRef,
            ),
        ])
        .unwrap();
        tables
            .append_rows("cache:count", vec![batch])
            .await
            .unwrap();
        let cache = OpCache::open(&tables, "count").await.unwrap();
        let got = cache
            .lookup(&[keys[3], keys[7], Key::of(b"missing")])
            .await
            .unwrap();
        let n: usize = got.iter().map(|b| b.num_rows()).sum();
        assert_eq!(n, 2);
        let k = entry_keys(&got[0]);
        assert!(k.iter().all(|k| k.is_some()));
    }
}
