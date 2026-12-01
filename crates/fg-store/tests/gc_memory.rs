//! The GC sweep's memory over many blob keys: the hashes it locates stream in chunks, never one
//! in-memory set of them all. Its own binary, so the process's peak memory is this test's.

use arrow_array::{ArrayRef, FixedSizeBinaryArray, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType, Field};
use fg_model::ids::{FileId, Key, Pos};
use fg_store::blobs::PackWriter;
use fg_store::catalog::{Catalog, RoundRecord};
use fg_store::gc::{GcPlan, sweep};
use fg_store::objstore::Store;
use fg_store::tables::{Change, commit_with, write_fragment};
use fg_testkit::TempStore;
use std::sync::Arc;

/// A line of `/proc/self/status`, in MiB.
fn status(key: &str) -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find(|l| l.starts_with(key)).unwrap();
    line.split_whitespace().nth(1).unwrap().parse::<u64>().unwrap() >> 10
}

/// `n` rows whose blob cells name hashes `from..from + n` by hash only (no location).
fn rows(from: usize, n: usize) -> RecordBatch {
    let fields = vec![
        Field::new("hash", DataType::Utf8, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("at", DataType::FixedSizeBinary(16), true),
    ];
    let hash = StringArray::from_iter_values((from..from + n).map(|i| format!("{i:064x}")));
    let name: ArrayRef = Arc::new(StringArray::from_iter_values((0..n).map(|_| "b")));
    let at = FixedSizeBinaryArray::try_from_sparse_iter_with_size((0..n).map(|_| None::<[u8; 16]>), 16);
    let parts: Vec<ArrayRef> = vec![Arc::new(hash), name, Arc::new(at.unwrap())];
    let f: ArrayRef = Arc::new(StructArray::try_new(fields.into(), parts, None).unwrap());
    let ids: ArrayRef = Arc::new(StringArray::from_iter_values((from..from + n).map(|i| i.to_string())));
    let pos: Vec<Pos> = (from..from + n).map(|i| Pos(vec![i as i64])).collect();
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&pos));
    RecordBatch::try_from_iter([("_id", ids), ("_pos", pos), ("f", f)]).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn gc_live_sets_stream_without_an_in_memory_set() {
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let t = catalog.create_table("t").await.unwrap();
    let mut w = PackWriter::new(FileId(1));
    w.push(Key([0; 16]), bytes::Bytes::from_static(b"blob"));
    let p = w.finish(&store).await.unwrap();
    let (size, tail_start, tail_end) = (p.size, p.tail.start, p.tail.end);
    let pack = fg_model::fleet::Pack { id: p.id, table_id: Some(t), size, tail_start, tail_end, version: 1 };
    // 10M hashes over 1,000 fragments: even one set of their 16-byte keys takes > 150 MiB.
    let (n, per) = (10_000_000, 10_000);
    let mut files = vec![];
    for (i, from) in (0..n).step_by(per).enumerate() {
        files.push(write_fragment(&store, t, FileId(16 + i as u64), &rows(from, per)).await.unwrap());
    }
    let change = [Change { table: t, files, deletes: vec![], job: None }];
    commit_with(&store, &catalog, &change, RoundRecord { packs: vec![pack], ..Default::default() })
        .await
        .unwrap();
    std::fs::write("/proc/self/clear_refs", "5").unwrap(); // resets the peak (VmHWM) to now
    let base = status("VmRSS:");
    let plan = GcPlan { before: i64::MAX as u64, ..Default::default() };
    sweep(&store, &catalog, &plan).await.unwrap();
    let peak = status("VmHWM:") - base;
    assert!(peak < 48, "the sweep peaked at {peak} MiB over its start");
}
