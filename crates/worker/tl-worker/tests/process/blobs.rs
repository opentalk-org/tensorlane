//! Blobs through a real process: ranges, files, uploads, and what a worker must not open.
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray, RecordBatch};
use bytes::Bytes;
use tl_core::raw_hash;
use tl_graph::{ComputeShape, Field, OpNode, PersistMode, Runtime, TypeSpec};
use tl_storage::Storage;
use tl_tables::{BlobRefs, BlobValue, WriteContext, WriteRequest};
use tl_types::{BlobLocation, TableRoot};
use tl_worker::{FrameMode, FusedStage, Operator, StageSpec, SubprocessOp};

use crate::support::store::Store;
use crate::support::{by_row, compute, config, fixture, soon, table, target, unit};
use crate::{children, peer, process};

fn blob(name: &str) -> Field {
    Field::new(name, TypeSpec::Blob)
}

fn body() -> Bytes {
    (0..100_000_u32).map(|i| (i % 251) as u8).collect::<Vec<_>>().into()
}

/// A table with one stored blob.
async fn input(store: &Store) -> TableRoot {
    let value = store.tables.write_blob_value("main", body()).await.unwrap();
    let BlobValue::Stored { descriptor, key, extent } = value else { panic!("the blob is not inline") };
    let column = FixedSizeBinaryArray::try_from_iter(std::iter::once(descriptor)).unwrap();
    let batch = RecordBatch::try_from_iter([("blob", Arc::new(column) as ArrayRef)]).unwrap();
    let request = WriteRequest {
        scope: "main".into(),
        schema: vec![blob("blob")],
        persist: PersistMode::Stored,
        batches: vec![batch],
    };
    let blobs = [(0, BlobRefs::from([(key, extent)]))].into();
    store.tables.write_table_with(request, &WriteContext { blobs, ..Default::default() }).await.unwrap()
}

fn operation(name: &str, source: &str, outputs: &[&str]) -> OpNode {
    let mut op = compute(name, source, ComputeShape::Map1To1, Runtime::Rust);
    op.outputs.insert(String::new(), outputs.iter().map(|name| blob(name)).collect());
    op
}

fn raw(op: &OpNode, mode: &str) -> Arc<SubprocessOp> {
    process(op.clone(), |config| {
        config.launch.env = peer::env(mode);
        config.frames = FrameMode::Inline;
        config.memory_bytes = 128 << 20;
    })
}

fn stage(op: &OpNode, process: &Arc<SubprocessOp>, root: Option<&TableRoot>) -> StageSpec {
    let mut spec = by_row(op.clone(), 1);
    if let Some(root) = root {
        let mut input = table(root, 0..1);
        input.schema = vec![blob("blob")];
        spec.inputs.insert(target("numbers"), input);
    }
    spec.operator = Some(Operator::Process(process.clone()));
    spec
}

/// The stored content that `refs` lists for a descriptor.
async fn load(store: &Store, refs: &BlobRefs, descriptor: &[u8]) -> Bytes {
    let len = u64::from_le_bytes(std::array::from_fn(|i| descriptor[44 + i]));
    let (_, extent) = refs.iter().find(|(key, _)| key.blake3[..] == descriptor[..32]).unwrap();
    let extent = match &extent.location {
        BlobLocation::Standalone { key, len } => {
            tl_types::Extent { key: key.clone(), len: *len, ..Default::default() }
        }
        BlobLocation::Packed { pack_id, offset, len } => tl_types::Extent {
            key: format!("packs/main/{pack_id:032x}.pk"),
            offset: *offset,
            len: *len,
            ..Default::default()
        },
    };
    let extent = tl_types::Extent { hash: descriptor[..32].try_into().unwrap(), ..extent };
    let data = store.storage.read(&[extent]).await.unwrap().pop().unwrap();
    assert_eq!((data.len() as u64, raw_hash(&data)[..] == descriptor[..32]), (len, true));
    data
}

pub async fn a_worker_reads_mounts_and_writes_blobs() {
    let fixture = fixture(config());
    let root = input(&fixture.store).await;
    let op = operation("blobs", "numbers", &["small", "large", "tree"]);
    let process = raw(&op, "blobs");
    let schema = op.outputs[""].clone();
    fixture.stages.add("blobs", move || stage(&op, &process, Some(&root)));
    // Twice, because the second unit gets the warm process, whose files of the first are gone.
    for run in ["first", "second"] {
        let report = soon(fixture.worker.run_unit(unit(run, "blobs", PersistMode::Stored))).await.unwrap();
        assert_eq!(report.blobs.len(), 3);
        let outputs = [(String::new(), schema.clone())].into();
        let pages = tl_worker::read_receipt(&fixture.store.storage, &report.receipt, &outputs).await.unwrap();
        let mut bodies = Vec::new();
        for column in pages[""][0].columns() {
            assert_eq!(column.len(), 1);
            let descriptor = column.as_fixed_size_binary().value(0);
            bodies.push(load(&fixture.store, &report.blobs, descriptor).await);
        }
        assert_eq!(bodies[0], [&body()[..], b" and more"].concat());
        assert_eq!(bodies[1], vec![b'x'; peer::LARGE]);
        let tree = &bodies[2];
        assert_eq!(&tree[257..262], b"ustar");
        assert!(tree.windows(6).any(|part| part == b"a leaf"));
    }
    assert_eq!(children().len(), 1);
    // The receipt itself says where the new blobs are.
    let unit = unit("third", "blobs", PersistMode::Stored);
    let receipt = soon(tl_worker::Worker::execute_unit(&*fixture.worker, unit)).await.unwrap();
    assert_eq!(receipt.details.blobs.len(), 3);
}

pub async fn foreign_blobs_are_refused() {
    let fixture = fixture(config());
    let root = input(&fixture.store).await;
    let op = operation("blobs", "numbers", &["blob"]);
    let process = raw(&op, "foreign");
    fixture.stages.add("blobs", move || stage(&op, &process, Some(&root)));
    let error = soon(fixture.worker.run_unit(unit("run", "blobs", PersistMode::Stored))).await.unwrap_err();
    assert!(error.to_string().contains("not in its input"), "{error}");
    assert_eq!(children(), [""; 0]);
}

pub async fn temporary_blobs_become_durable_with_the_stage_that_stores_them() {
    let fixture = fixture(config());
    let root = input(&fixture.store).await;
    let first = operation("tiny", "numbers", &["blob"]);
    let second = operation("echo", "tiny", &["blob"]);
    let processes = [raw(&first, "tiny"), raw(&second, "echo")];
    let [write, echo] = processes;
    let schema = second.outputs[""].clone();
    fixture.stages.add("tiny", move || stage(&first, &write, Some(&root)));
    fixture.stages.add("echo", move || stage(&second, &echo, None));
    let before = fixture.store.objects.packs();
    let fused = FusedStage {
        stages: vec![unit("run", "tiny", PersistMode::Ephemeral), unit("run", "echo", PersistMode::Stored)],
        micro_batch_rows: 10,
        micro_batch_bytes: 1 << 20,
    };
    let reports = soon(fixture.worker.run_fused(fused)).await.unwrap();
    assert!(reports[0].blobs.is_empty(), "a temporary stage stores nothing");
    // One pack for the rows and one for the blob.
    assert_eq!(fixture.store.objects.packs(), before + 2);
    let outputs = [(String::new(), schema)].into();
    let pages = tl_worker::read_receipt(&fixture.store.storage, &reports[1].receipt, &outputs).await.unwrap();
    let descriptor = pages[""][0].column(0).as_fixed_size_binary().value(0).to_vec();
    assert_eq!(load(&fixture.store, &reports[1].blobs, &descriptor).await, "tiny");
}
