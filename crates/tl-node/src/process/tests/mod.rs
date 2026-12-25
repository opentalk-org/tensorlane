use super::{ipc, output};
use crate::assignment::branch::numbers;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, memfd_create};
use std::collections::HashMap;
use std::fs::File;
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use tl_core::{Map, Result};
use tl_exec::{CheckedOutput, Emission, Invocation, Output, WorkerCall};
use tl_graph::ComputeShape;
use tl_net::Sealed;
use tokio::sync::Semaphore;

fn batch(name: &str, port: &str, n: usize) -> RecordBatch {
    let schema = Schema::new_with_metadata(
        vec![Field::new(name, DataType::Int64, false)],
        HashMap::from([("tl.port".into(), port.into())]),
    );
    let values: ArrayRef = Arc::new(Int64Array::from_iter_values(0..(n as i64)));
    RecordBatch::try_new(Arc::new(schema), vec![values]).unwrap()
}

#[test]
fn rejects_duplicate_missing_foreign_and_mistyped_terminal_fields() {
    for raw in [
        r#"{"scopes":0,"scopes":0,"rows":{"":0}}"#,
        r#"{"scopes":0,"rows":{"":1,"":0}}"#,
        r#"{"scopes":0,"rows":{"":0},"other":false}"#,
        r#"{"scopes":false,"rows":{"":0}}"#,
        r#"{"scopes":0,"rows":{"":0.0}}"#,
        r#"{"scopes":0,"rows":{"":-1}}"#,
        r#"{"scopes":0,"rows":{"":18446744073709551616}}"#,
        r#"{"scopes":0,"rows":{}}"#,
        r#"{"scopes":0,"rows":{"":0,"unassigned":0}}"#,
        r#"{"scopes":0,"rows":{"":1}}"#,
        r#"{"scopes":1,"rows":{"":0}}"#,
    ] {
        assert!(output::finish(raw.as_bytes(), 0, &Map::from([(String::new(), 0)])).is_err(), "{raw}");
    }
    output::finish(br#"{"scopes":0,"rows":{"":0}}"#, 0, &Map::from([(String::new(), 0)])).unwrap();
}

struct Peer<'a> {
    frames: Vec<RecordBatch>,
    terminal: &'a [u8],
}

impl WorkerCall for Peer<'_> {
    async fn call(&mut self, _: Invocation<'_>, out: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
        for frame in self.frames.drain(..) {
            out.emit(output::emission(frame)?).await?;
        }
        output::finish(self.terminal, out.scopes(), out.rows()).map(drop)
    }
    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn cancelled(&self) -> bool {
        false
    }
    fn actor_log(&self) -> &Map<tl_work::BucketKey, tl_work::CheckpointRef> {
        panic!()
    }
}

struct Sink(Vec<Emission>);
impl Output for Sink {
    async fn emit(&mut self, item: Emission) -> Result<()> {
        self.0.push(item);
        Ok(())
    }
}

async fn check(
    op: &tl_graph::OpNode,
    frames: Vec<RecordBatch>,
    terminal: &[u8],
) -> (Result<()>, Vec<Emission>) {
    let input = Map::from([
        (
            "row".into(),
            RecordBatch::try_new_with_options(
                Arc::new(Schema::empty()),
                vec![],
                &arrow_array::RecordBatchOptions::new().with_row_count(Some(2)),
            )
            .unwrap(),
        ),
        ("pos:0".into(), batch("pos:0", "", 2)),
    ]);
    let mut sink = Sink(vec![]);
    let call = Invocation::bind(op, None, input).unwrap();
    let result = call.invoke(&mut Peer { frames, terminal }, &mut sink).await;
    (result, sink.0)
}

#[tokio::test]
async fn checks_declared_schema_and_coverage_before_success() {
    let op = numbers::compute(ComputeShape::Map1To1);
    let ok = br#"{"scopes":2,"rows":{"":2}}"#;
    let mut missing = batch("value", "", 2);
    missing.schema_metadata_mut().clear();
    let mut extra = batch("value", "", 2);
    extra.schema_metadata_mut().insert("tl.state".into(), "hidden".into());
    for (frame, reason) in [
        (batch("wrong", "", 2), "unexpected worker output schema"),
        (batch("value", "foreign", 2), "unassigned worker port"),
        (batch("value", "", 3), "too many worker output rows"),
        (missing, "missing worker port"),
        (extra, "unexpected worker metadata"),
    ] {
        let (result, sink) = check(&op, vec![frame], ok).await;
        assert!(result.is_err_and(|e| e.to_string().contains(reason)), "{reason}");
        assert!(sink.is_empty());
    }
    let (result, sink) = check(&op, vec![batch("value", "", 2)], ok).await;
    result.unwrap();
    assert_eq!(sink.len(), 1);
    assert!(sink[0].parent.is_none());
    assert!(sink[0].port.is_none());
    let short = br#"{"scopes":2,"rows":{"":1}}"#;
    let (result, sink) = check(&op, vec![batch("value", "", 1)], short).await;
    assert_eq!(sink.len(), 1);
    assert!(result.unwrap_err().to_string().contains("missing worker output rows"));
}

#[tokio::test]
async fn keeps_tuple_cardinality_and_route_order_distinct() {
    let mut op = numbers::compute(ComputeShape::Map1To1);
    let schema = op.outputs.remove("").unwrap();
    op.outputs.insert("0".into(), schema.clone());
    op.outputs.insert("1".into(), schema.clone());
    let missing = br#"{"scopes":2,"rows":{"0":2,"1":0}}"#;
    let (result, sink) = check(&op, vec![batch("value", "0", 2)], missing).await;
    assert_eq!(sink[0].port.as_deref(), Some("0"));
    assert!(result.unwrap_err().to_string().contains("missing worker output rows"));
    op.outputs.clear();
    op.outputs.insert("A".into(), schema.clone());
    op.outputs.insert("B".into(), schema);
    let routed = |port: &str, index: &str| {
        let mut b = batch("value", port, 1);
        b.schema_metadata_mut().insert("tl.parent".into(), index.into());
        b
    };
    let terminal = br#"{"scopes":2,"rows":{"A":1,"B":1}}"#;
    for frames in [vec![routed("A", "1")], vec![routed("A", "0"), routed("A", "0")]] {
        let (result, _) = check(&op, frames, terminal).await;
        assert!(result.unwrap_err().to_string().contains("invalid worker parent position"));
    }
    let (result, sink) = check(&op, vec![routed("A", "0"), routed("B", "1")], terminal).await;
    result.unwrap();
    assert_eq!(sink[0].parent, Some(0));
    assert_eq!(sink[1].parent, Some(1));
}

fn sealed(data: &[u8]) -> Sealed {
    let fd = memfd_create("test", MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING).unwrap();
    let mut file = File::from(fd);
    file.write_all(data).unwrap();
    fcntl_add_seals(&file, SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK | SealFlags::SEAL).unwrap();
    Sealed::new(file).unwrap()
}

#[tokio::test]
async fn requires_one_full_bounded_stream_and_mapping_lifetime_credit() {
    let original = batch("value", "", 3);
    let frame = ipc::encode(&original, 4096).unwrap();
    let size = frame.size() as usize;
    let mut data = vec![0; size];
    frame.file().read_exact_at(&mut data, 0).unwrap();
    assert!(ipc::encode(&original, size - 1).is_err());
    let credit = Arc::new(Semaphore::new(size));
    assert!(ipc::decode(sealed(&data), &credit, size - 1).await.is_err());
    let mut oversized = data.clone();
    oversized[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
    for bytes in [
        vec![],
        data[..size - 8].to_vec(),
        [&data[..], b"tail"].concat(),
        [&data[..size - 8], &data].concat(),
        oversized,
    ] {
        let credit = Arc::new(Semaphore::new(bytes.len()));
        assert!(ipc::decode(sealed(&bytes), &credit, bytes.len()).await.is_err());
        assert_eq!(credit.available_permits(), bytes.len());
    }
    let decoded = ipc::decode(frame, &credit, size).await.unwrap();
    assert_eq!(decoded, original);
    assert_eq!(credit.available_permits(), 0);
    let held = decoded.slice(1, 1);
    drop(decoded);
    assert_eq!(credit.available_permits(), 0);
    drop(held);
    assert_eq!(credit.available_permits(), size);
}

#[test]
fn project_shared_values_once_with_exact_lengths() -> Result<()> {
    use arrow_array::{Array, RecordBatchOptions};
    use tl_graph::{Arg, Delivery, OpKind, Projection};
    let mut op = numbers::compute(ComputeShape::Map1To1);
    let OpKind::Compute { call, .. } = &mut op.kind else { panic!() };
    let name = "kw:shared";
    let side = "side:kw:shared";
    op.inputs.insert(name.into(), op.inputs["pos:0"].clone());
    op.inputs.insert(side.into(), op.inputs["row"].clone());
    call.args.insert(
        name.into(),
        Arg::Input { value: Projection::Slot(name.into()), domain: side.into(), delivery: Delivery::Value },
    );
    let domain = |n| {
        RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(n)),
        )
        .unwrap()
    };
    let slots = |n| {
        Map::from([
            ("row".into(), domain(3)),
            ("pos:0".into(), batch("pos:0", "foreign", 3)),
            (side.into(), domain(n)),
            (name.into(), batch(name, "foreign", n)),
        ])
    };
    for n in [0, 2, 3] {
        assert!(Invocation::bind(&op, None, slots(n)).is_err(), "accepted {n} shared rows");
    }
    let page = ipc::project(Invocation::bind(&op, None, slots(1))?, &Default::default())?;
    assert_eq!(page.num_rows(), 3);
    assert_eq!(
        page.schema().metadata(),
        &HashMap::from([("tl.lengths".into(), r#"{"side:kw:shared":1}"#.into())])
    );
    let values = page.column_by_name(name).unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(values.null_count(), 2);
    assert_eq!(values, &Int64Array::from(vec![Some(0), None, None]));
    assert_eq!(page.column_by_name("pos:0").unwrap().as_ref(), &Int64Array::from(vec![0, 1, 2]));
    Ok(())
}

fn children(parent: u32, rows: usize, closed: bool) -> RecordBatch {
    let mut b = batch("value", "", rows);
    let meta = b.schema_metadata_mut();
    meta.insert("tl.parent".into(), parent.to_string());
    if closed {
        meta.insert("tl.done".into(), "1".into());
    }
    b
}

#[tokio::test]
async fn expansion_requires_every_parent_including_empty() {
    let op = numbers::compute(ComputeShape::Expand1ToN);
    for frames in [
        vec![children(0, 2, false)],
        vec![children(1, 1, false), children(2, 1, false)],
        vec![children(0, 1, false), batch("value", "", 1)],
        vec![children(0, 2, false), children(1, 0, false)],
        vec![children(0, 2, false), children(1, 0, true), children(1, 0, true)],
        vec![children(0, 1, false), children(1, 0, true), children(1, 1, false)],
    ] {
        let (r, _) = check(&op, frames, br#"{"scopes":2,"rows":{"":2}}"#).await;
        assert!(r.is_err(), "accepted incomplete or malformed parent coverage");
    }
}

#[tokio::test]
async fn expansion_preserves_empty_and_split_siblings() {
    let op = numbers::compute(ComputeShape::Expand1ToN);
    let frames = vec![children(0, 0, true), children(1, 1, false), children(1, 3, false)];
    let (r, sink) = check(&op, frames, br#"{"scopes":2,"rows":{"":4}}"#).await;
    r.unwrap();
    let actual = sink.iter().map(|f| (f.parent, f.batch.num_rows())).collect::<Vec<_>>();
    assert_eq!(actual, [(Some(0), 0), (Some(1), 1), (Some(1), 3)]);
}

fn grouped() -> (tl_graph::OpNode, Map<String, RecordBatch>) {
    use tl_graph::{Field as Logical, InvocationScope, OpKind, TypeSpec};
    let mut op = numbers::compute(ComputeShape::Reduce);
    let OpKind::Compute { call, .. } = &mut op.kind else { panic!() };
    call.scope = InvocationScope::Keyed { keys: 1 };
    let slot = "group:0.by:0";
    op.inputs.insert(slot.into(), op.inputs["pos:0"].clone());
    op.outputs.get_mut("").unwrap().insert(0, Logical::new("k", TypeSpec::Int));
    let domain = RecordBatch::try_new_with_options(
        Arc::new(Schema::empty()),
        vec![],
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(3)),
    )
    .unwrap();
    let keys: ArrayRef = Arc::new(Int64Array::from(vec![2, 1, 2]));
    let values = RecordBatch::try_from_iter([(slot, keys)]).unwrap();
    let pages = Map::from([
        ("group:0".into(), domain),
        (slot.into(), values),
        ("pos:0".into(), batch("pos:0", "", 3)),
    ]);
    (op, pages)
}

#[tokio::test]
async fn requires_group_keys_in_membership_order_and_complete_scope_count() {
    let (op, pages) = grouped();
    let output = |index: u64, key: i64| {
        let schema = Schema::new_with_metadata(
            tl_exec::worker_fields(&op.outputs[""]).unwrap(),
            HashMap::from([("tl.port".into(), String::new()), ("tl.parent".into(), index.to_string())]),
        );
        let k: ArrayRef = Arc::new(Int64Array::from(vec![key]));
        let value: ArrayRef = Arc::new(Int64Array::from(vec![11]));
        RecordBatch::try_new(Arc::new(schema), vec![k, value]).unwrap()
    };
    for (keys, terminal, reason) in [
        (vec![2, 1], r#"{"scopes":2,"rows":{"":2}}"#, ""),
        (vec![1, 2], r#"{"scopes":2,"rows":{"":2}}"#, "wrong worker group key"),
        (vec![2], r#"{"scopes":1,"rows":{"":1}}"#, "worker completion differs"),
        (vec![2, 1, 2], r#"{"scopes":3,"rows":{"":3}}"#, "invalid worker parent position"),
    ] {
        let frames = keys.into_iter().enumerate().map(|(i, k)| output(i as u64, k)).collect();
        let mut sink = Sink(vec![]);
        let mut peer = Peer { frames, terminal: terminal.as_bytes() };
        let result = Invocation::bind(&op, None, pages.clone()).unwrap().invoke(&mut peer, &mut sink).await;
        if reason.is_empty() {
            result.unwrap();
            assert_eq!(sink.0.len(), 2);
        } else {
            assert!(result.is_err_and(|e| e.to_string().contains(reason)), "{reason}");
        }
    }
}

#[test]
fn blob_upload_opens_only_descendants_without_links() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("assigned");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(temp.path().join("elsewhere"), b"file").unwrap();
    std::os::unix::fs::symlink("../elsewhere", root.join("alias")).unwrap();
    std::fs::write(root.join("owned"), b"bytes").unwrap();
    let dir = File::open(root).unwrap();
    let open = |name| super::blob::open(&dir, std::path::Path::new(name));
    assert!(open("owned").is_ok());
    assert!(open("../elsewhere").is_err());
    assert!(open("alias").is_err());
}
