use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use std::sync::Arc;
use tl_core::{Map, Result};
use tl_exec::Invocation;
use tl_graph::Runtime;
use tl_job::Execution;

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

#[test]
fn reads_are_scoped_to_assigned_units_and_checkpoint_buckets() -> Result<()> {
    use tl_exec::Read;
    use tl_job::JobInput;
    use tl_run::ArtifactId;
    use tl_work::{CheckpointRef, ChunkVersion, UnitKey, WorkKind, WorkVolume};

    let job: serde_json::Value =
        serde_json::from_str(include_str!("../../../contracts/execution/expand.json")).unwrap();
    let mut work: Execution = serde_json::from_value(job["task"]["Execute"].clone()).unwrap();
    let slot = "pos:0".to_owned();
    let JobInput::Stored(artifacts) = work.inputs.get_mut(&slot).unwrap() else { panic!() };
    artifacts.push(ArtifactId("second".into()));
    let WorkKind::Chunked(chunks) = &mut work.stage.work else { panic!() };
    chunks.push(ChunkVersion { hash: "second".into(), rows: 1, ..Default::default() });
    work.stage.volume = WorkVolume::Exact { chunks: 2, rows_upper_bound: 3 };
    let second = UnitKey::Chunk("second".into());
    work.units.insert(second.clone());
    work.validate()?;
    Read::Unit { slot: &slot, unit: &second }.validate(&work)?;
    assert!(Read::Unit { slot: &slot, unit: &UnitKey::Global }.validate(&work).is_err());
    assert!(Read::Unit { slot: &"absent".into(), unit: &second }.validate(&work).is_err());

    let job: serde_json::Value =
        serde_json::from_str(include_str!("../../../contracts/execution/reduce.json")).unwrap();
    let mut work: Execution = serde_json::from_value(job["task"]["Execute"].clone()).unwrap();
    let bucket = "b".to_owned();
    assert!(Read::Checkpoint(&bucket).validate(&work).is_err());
    work.stage.checkpoints.insert(
        bucket.clone(),
        CheckpointRef { state: ArtifactId("checkpoint".into()), input_digest: "digest".into(), position: 2 },
    );
    work.validate()?;
    assert!(!work.inputs.contains_key(&bucket));
    Read::Checkpoint(&bucket).validate(&work)
}
