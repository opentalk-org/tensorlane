use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use std::sync::Arc;
use tl_core::{Map, Result, Set};
use tl_exec::{Invocation, Task};
use tl_graph::{OpNode, Runtime};
use tl_work::{StageWork, UnitKey};

fn fields(data: &str) -> (OpNode, StageWork, Set<UnitKey>) {
    let json: serde_json::Value = serde_json::from_str(data).unwrap();
    let task = &json["task"]["Execute"];
    (
        serde_json::from_value(task["operation"].clone()).unwrap(),
        serde_json::from_value(task["stage"].clone()).unwrap(),
        serde_json::from_value(task["units"].clone()).unwrap(),
    )
}

#[test]
fn bind_only_the_assigned_batches_and_actor() -> Result<()> {
    for data in [
        include_str!("../../../contracts/execution/expand.json"),
        include_str!("../../../contracts/execution/reduce.json"),
    ] {
        let (op, _, _) = fields(data);
        let op = &op;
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

#[test]
fn reads_are_scoped_to_assigned_units_and_checkpoint_buckets() -> Result<()> {
    use tl_exec::Read;
    use tl_run::ArtifactId;
    use tl_work::{CheckpointRef, ChunkVersion, WorkKind, WorkVolume};

    let (operation, mut stage, mut units) = fields(include_str!("../../../contracts/execution/expand.json"));
    let slot = "pos:0".to_owned();
    let WorkKind::Chunked(chunks) = &mut stage.work else { panic!() };
    chunks.push(ChunkVersion { hash: "second".into(), rows: 1, ..Default::default() });
    stage.volume = WorkVolume::Exact { chunks: 2, rows_upper_bound: 3 };
    let second = UnitKey::Chunk("second".into());
    units.insert(second.clone());
    let task = Task { operation: &operation, stage: &stage, units: &units };
    Read::Unit { slot: &slot, unit: &second }.validate(task)?;
    assert!(Read::Unit { slot: &slot, unit: &UnitKey::Global }.validate(task).is_err());
    assert!(Read::Unit { slot: &"absent".into(), unit: &second }.validate(task).is_err());

    let (operation, mut stage, units) = fields(include_str!("../../../contracts/execution/reduce.json"));
    let bucket = "b".to_owned();
    let task = Task { operation: &operation, stage: &stage, units: &units };
    assert!(Read::Checkpoint(&bucket).validate(task).is_err());
    stage.checkpoints.insert(
        bucket.clone(),
        CheckpointRef { state: ArtifactId("checkpoint".into()), input_digest: "digest".into(), position: 2 },
    );
    let task = Task { operation: &operation, stage: &stage, units: &units };
    assert!(!operation.inputs.contains_key(&bucket));
    Read::Checkpoint(&bucket).validate(task)
}
