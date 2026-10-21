use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch};
use fg_core::{Error, Key, Result};
use fg_tables::Tables;
use lance::index::DatasetIndexExt;
use lance_index::IndexType;
use lance_index::optimize::OptimizeOptions;
use lance_index::scalar::ScalarIndexParams;

/// Column holding the cell (or parent) key of a cache entry, hex encoded.
pub const CACHE_KEY: &str = "__fg_key";
/// Name of the scalar index over `__fg_key`.
pub const CACHE_INDEX: &str = "__fg_key_idx";

const LOOKUP_CHUNK: usize = 2048;

/// One op's cache entries (`store/cache/<op>.lance`). Entries are independent of the table a
/// cell was computed for, so any table's rows can hit them.
#[derive(Clone)]
pub struct OpCache {
    tables: Arc<Tables>,
    op: String,
    table: String,
}

impl OpCache {
    pub fn new(tables: Arc<Tables>, op: &str) -> OpCache {
        OpCache {
            tables,
            op: op.to_string(),
            table: format!("cache:{op}"),
        }
    }

    pub fn op_name(&self) -> &str {
        &self.op
    }

    /// Entries whose key is in `keys` (any order; a key may appear more than once if two
    /// jobs computed it concurrently: the values are equal by construction of the key).
    pub async fn lookup(&self, keys: &[Key]) -> Result<Vec<RecordBatch>> {
        let Some(ds) = self.tables.latest(&self.table).await? else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for chunk in keys.chunks(LOOKUP_CHUNK) {
            let list = chunk
                .iter()
                .map(|k| format!("'{}'", k.to_hex()))
                .collect::<Vec<_>>()
                .join(",");
            out.extend(
                self.tables
                    .scan(&ds, None, Some(&format!("{CACHE_KEY} IN ({list})")), 8192)
                    .await?,
            );
        }
        Ok(out)
    }

    pub async fn insert(&self, entries: Vec<RecordBatch>) -> Result<()> {
        self.tables.append_rows(&self.table, entries).await?;
        Ok(())
    }

    /// Bring the key index up to date (new entries are probed without it until then).
    pub async fn optimize(&self) -> Result<()> {
        let Some(mut ds) = self.tables.latest(&self.table).await? else {
            return Ok(());
        };
        let has = ds
            .load_indices()
            .await
            .map_err(Error::storage)?
            .iter()
            .any(|i| i.name == CACHE_INDEX);
        if has {
            ds.optimize_indices(&OptimizeOptions::default())
                .await
                .map_err(Error::storage)?;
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
}

/// The hex keys of an entries batch.
pub fn entry_keys(batch: &RecordBatch) -> Vec<Option<Key>> {
    let Some(col) = batch.column_by_name(CACHE_KEY) else {
        return vec![None; batch.num_rows()];
    };
    let s = col.as_string::<i32>();
    (0..s.len())
        .map(|i| {
            if s.is_null(i) {
                None
            } else {
                Key::from_hex(s.value(i))
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, Int64Array, StringArray};

    use super::*;

    #[tokio::test]
    async fn insert_lookup_index() {
        let tmp = fg_testing::TempStore::new();
        let store = fg_store::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let cache = OpCache::new(Arc::new(Tables::new(store)), "count");
        let keys: Vec<Key> = (0..10u8).map(|i| Key::of(&[i])).collect();
        let batch = RecordBatch::try_from_iter([
            (
                CACHE_KEY,
                Arc::new(StringArray::from(
                    keys.iter().map(|k| k.to_hex()).collect::<Vec<_>>(),
                )) as ArrayRef,
            ),
            (
                "value",
                Arc::new(Int64Array::from((0..10).collect::<Vec<i64>>())) as ArrayRef,
            ),
        ])
        .unwrap();
        cache.insert(vec![batch]).await.unwrap();
        cache.optimize().await.unwrap();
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
