use super::*;
use arrow_array::Int64Array;
use std::sync::Arc;
use tl_graph::{Field, TypeSpec};
use tl_storage::Local;

#[tokio::test]
async fn exhausted_ids_fail_before_persisting() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let store = Store::create(dir.path().join("catalog"), objects)?;
    let fields = vec![Field::new("x", TypeSpec::Int)];
    let mut t = Table::new(&LineageId("source".into()), &fields)?;
    t.next_id = u64::MAX - 1;
    let batch =
        RecordBatch::try_from_iter([("x", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef)]).unwrap();
    let before = store.traffic();
    let result = store.append_blocks(&mut t, &batch).await;
    assert!(
        matches!(result, Err(Error::Definition(msg)) if msg.contains("row ID")),
        "row ID exhaustion accepted"
    );
    assert_eq!(store.traffic().requests, before.requests);
    assert_eq!(t.next_id, u64::MAX - 1);
    store.append_blocks(&mut t, &batch.slice(0, 1)).await?;
    assert_eq!(t.next_id, u64::MAX);
    Ok(())
}
