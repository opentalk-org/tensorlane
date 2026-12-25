#[path = "../../tl-work/tests/support/branch.rs"]
mod branch;
#[path = "../../tl-graph/tests/support/cogroup.rs"]
mod groups;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use std::sync::Arc;
use tl_core::{Map, Result, Set};
use tl_exec::{Invocation, Task};
use tl_graph::{ComputeShape, OpKind, OpNode, Runtime};
use tl_work::{StageWork, UnitKey};

fn task_for<'a>(operation: &'a OpNode, stage: &'a StageWork, units: &'a Set<UnitKey>) -> Task<'a> {
    Task { execution: "execution", dependencies: "projected", attempt: 2, operation, stage, units }
}

#[test]
fn bind_only_the_assigned_batches_and_actor() -> Result<()> {
    for shape in [ComputeShape::Expand1ToN, ComputeShape::Reduce] {
        let (op, _, _) = branch::task(shape);
        let op = &op;
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let batch = RecordBatch::try_from_iter([("pos:0", values)]).unwrap();
        let mut batches: Map<_, _> = op
            .inputs
            .keys()
            .map(|k| (k.clone(), if k == "pos:0" { batch.clone() } else { batch.project(&[]).unwrap() }))
            .collect();
        let call = Invocation::bind(op, None, batches.clone())?;
        assert_eq!(call.runtime(), Runtime::Python);
        assert_eq!(call.call().file, "ops.py");
        assert_eq!(call.batches().len(), 2);
        assert!(call.batches().contains_key("pos:0"));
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

    let (operation, mut stage, mut units) = branch::task(ComputeShape::Expand1ToN);
    let slot = "pos:0".to_owned();
    let WorkKind::Chunked(chunks) = &mut stage.work else { panic!() };
    chunks.push(ChunkVersion { hash: "second".into(), rows: 1, ..Default::default() });
    stage.volume = WorkVolume::Exact { chunks: 2, rows_upper_bound: 3 };
    let second = UnitKey::Chunk("second".into());
    units.insert(second.clone());
    let task = task_for(&operation, &stage, &units);
    Read::Unit { slot: &slot, unit: &second }.validate(task)?;
    assert!(Read::Unit { slot: &slot, unit: &UnitKey::Global }.validate(task).is_err());
    assert!(Read::Unit { slot: &"absent".into(), unit: &second }.validate(task).is_err());

    let (operation, mut stage, units) = branch::task(ComputeShape::Reduce);
    let bucket = UnitKey::Global.key().to_owned();
    let prefix = |name: &String| {
        (name.clone(), tl_work::Cursor { position: 0, digest: "empty".into(), closed: false })
    };
    let task = task_for(&operation, &stage, &units);
    assert!(Read::Checkpoint(&bucket).validate(task).is_err());
    stage.checkpoints.insert(
        bucket.clone(),
        CheckpointRef {
            state: ArtifactId("checkpoint".into()),
            input_digest: "digest".into(),
            sequence: 2,
            attempt: 1,
            executable: operation.op_hash.clone(),
            context: "context".into(),
            consumed: operation.inputs.keys().map(prefix).collect(),
            emitted: operation.outputs.keys().map(prefix).collect(),
            routing: None,
        },
    );
    let task = task_for(&operation, &stage, &units);
    assert!(!operation.inputs.contains_key(&bucket));
    Read::Checkpoint(&bucket).validate(task)?;
    stage.checkpoints.get_mut(&bucket).unwrap().emitted.clear();
    assert!(Read::Checkpoint(&bucket).validate(task_for(&operation, &stage, &units)).is_err());
    Ok(())
}

#[test]
fn checkpoint_identity_is_local_to_the_group_and_includes_replay() -> Result<()> {
    use tl_exec::InvocationId;
    use tl_graph::InputOrder;
    let (mut graph, id) = groups::cogroup(&[""]);
    let mut op = graph.nodes.remove(&id).unwrap();
    op.inputs.insert("side:pos:2".into(), op.inputs["pos:0"].clone());
    let (_, mut stage, units) = branch::task(ComputeShape::Reduce);
    stage.canonical_op_hash = op.op_hash.clone();
    stage.node_id = op.id.clone();
    let mut a: Map<_, _> = op.inputs.keys().map(|k| (k.clone(), format!("a:{k}"))).collect();
    let b = a.clone();
    let digest = |operation: &OpNode, key, slots: &Map<String, String>, order| {
        task_for(operation, &stage, &units).input_digest(InvocationId::Group(key), slots, order)
    };
    let original = digest(&op, "A", &a, None)?;
    let untouched = digest(&op, "B", &b, None)?;
    assert_ne!(original, untouched);
    for slot in ["pos:0", "pos:1", "group:0.by:0", "group:1.by:0", "side:pos:2"] {
        a.insert(slot.into(), "changed".to_owned());
        assert_ne!(original, digest(&op, "A", &a, None)?);
        assert_eq!(untouched, digest(&op, "B", &b, None)?);
        a = b.clone();
    }
    a.remove("group:0");
    assert!(digest(&op, "A", &a, None).is_err());
    let OpKind::Compute { call, .. } = &mut op.kind else { panic!() };
    call.order = InputOrder::Ready;
    assert!(digest(&op, "B", &b, None).is_err());
    let first = "0,1".into();
    let second = "1,0".into();
    assert_ne!(digest(&op, "B", &b, Some(&first))?, digest(&op, "B", &b, Some(&second))?);
    Ok(())
}

#[test]
fn vectorized_worker_receives_width_and_all_schemas() -> Result<()> {
    use tl_graph::{Arg, Delivery, TypeSpec};
    let mut op = branch::numbers::compute(ComputeShape::Expand1ToN);
    let OpKind::Compute { call, .. } = &mut op.kind else { panic!() };
    call.symbol = "tokens".into();
    let Arg::Input { delivery, .. } = call.args.get_mut("pos:0").unwrap() else { panic!() };
    *delivery = Delivery::Batch;
    op.outputs.get_mut("").unwrap()[0].ty = TypeSpec::Str;
    op.hints.insert("batch".into(), "8".into());
    let batches: Map<_, _> = op
        .inputs
        .keys()
        .map(|k| {
            let data: ArrayRef = Arc::new(arrow_array::StringArray::from(vec!["first", "second"]));
            let page = RecordBatch::try_from_iter([("pos:0", data)]).unwrap();
            (k.clone(), if k == "pos:0" { page } else { page.project(&[]).unwrap() })
        })
        .collect();
    let input = Invocation::bind(&op, None, batches.clone())?;
    assert_eq!(input.outputs(), &op.outputs);
    assert_eq!(input.width(), Some(op.hints["batch"].parse().unwrap()));
    op.hints.remove("batch");
    assert!(Invocation::bind(&op, None, batches).is_err());
    Ok(())
}

#[test]
fn shaped_tensor_output_types_and_widths() -> Result<()> {
    use arrow_schema::DataType as D;
    use tl_graph::{Field, TypeSpec};
    for (name, dtype) in [
        ("bool", D::Boolean),
        ("f16", D::Float16),
        ("f32", D::Float32),
        ("f64", D::Float64),
        ("i8", D::Int8),
        ("i16", D::Int16),
        ("i32", D::Int32),
        ("i64", D::Int64),
        ("u8", D::UInt8),
        ("u16", D::UInt16),
        ("u32", D::UInt32),
        ("u64", D::UInt64),
    ] {
        let tensor = TypeSpec::Tensor(vec![name.into(), "2".into(), "3".into()]);
        let fields = tl_exec::worker_fields(&[Field::new("x", TypeSpec::Nullable(Box::new(tensor)))])?;
        assert!(fields[0].is_nullable());
        assert_eq!(fields[0].metadata()["tl.tensor"], format!(r#"["{name}","2","3"]"#));
        let D::FixedSizeList(item, 6) = fields[0].data_type() else { panic!("{fields:?}") };
        assert_eq!(item.data_type(), &dtype);
        assert!(!item.is_nullable());
    }
    for (dtype, size) in [("u64", "0"), ("bool", "2147483647"), ("f24", "2")] {
        let shape = TypeSpec::Tensor(vec![dtype.into(), size.into(), "2".into()]);
        assert!(tl_exec::worker_fields(&[Field::new("x", shape)]).is_err());
    }
    Ok(())
}
