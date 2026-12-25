use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use std::sync::Arc;
use tl_graph::{Field, Schema, TypeSpec};
use tl_storage::Local;
use tl_store::Store;
pub fn store() -> (tempfile::TempDir, Store<Local>) {
    let root = tempfile::tempdir().unwrap();
    let (local, _) = Local::open(root.path().join("objects"), 4, 128 << 20).unwrap();
    let db = Store::create(root.path().join("catalog"), local).unwrap();
    (root, db)
}
pub fn schema() -> Schema {
    let mut key = Field::new("id", TypeSpec::Int);
    key.key = true;
    vec![key, Field::new("v", TypeSpec::Int)]
}
pub fn batch(ids: Vec<i64>, values: Vec<i64>) -> RecordBatch {
    let array = |values| Arc::new(Int64Array::from(values)) as ArrayRef;
    RecordBatch::try_from_iter([("id", array(ids)), ("v", array(values))]).unwrap()
}
