use arrow::array::{ArrayRef, StringArray};

use super::*;
use crate::tables::indexes::ID_INDEX_MIN_ROWS;

#[tokio::test]
async fn tables_without_ids_are_not_indexed() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    let keys: Vec<String> = (0..ID_INDEX_MIN_ROWS + 1).map(|i| i.to_string()).collect();
    let b =
        RecordBatch::try_from_iter([("__fg_key", Arc::new(StringArray::from(keys)) as ArrayRef)])
            .unwrap();
    t.append_rows("cache:op", vec![b]).await.unwrap();
    let ds = t.latest("cache:op").await.unwrap().unwrap();
    assert!(ds.load_indices().await.unwrap().is_empty());
}
