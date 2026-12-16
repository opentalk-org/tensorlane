use arrow_array::{ArrayRef, Int64Array};
use std::sync::Arc;
use tl_core::{Map, Result};
use tl_exec::Invocation;
use tl_graph::Runtime;
use tl_job::Execution;
use tl_store::RecordBatch;

#[test]
fn bind_only_the_assigned_batches_and_actor() -> Result<()> {
    for data in [
        include_str!("../../../contracts/execution/expand.json"),
        include_str!("../../../contracts/execution/reduce.json"),
    ] {
        let job: serde_json::Value = serde_json::from_str(data).unwrap();
        let work: Execution = serde_json::from_value(job["task"]["Execute"].clone()).unwrap();
        work.validate()?;
        let op = &work.operation;
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let batch = RecordBatch::try_from_iter([("value", values)]).unwrap();
        let mut batches = Map::from([("pos:0".to_owned(), batch.clone())]);
        let call = Invocation::bind(op, None, batches.clone())?;
        assert_eq!(call.runtime, Runtime::Python);
        assert_eq!(call.call.file, "ops.py");
        assert_eq!(call.batches.len(), 1);
        assert!(Invocation::bind(op, None, Map::new()).is_err());
        assert!(Invocation::bind(op, Some(&"stranger".into()), batches.clone()).is_err());
        batches.insert("extra".into(), batch);
        assert!(Invocation::bind(op, None, batches).is_err());
    }
    Ok(())
}
