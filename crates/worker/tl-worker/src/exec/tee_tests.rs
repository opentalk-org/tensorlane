use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array};
use tl_graph::{Field, Schema, TypeSpec};
use tl_storage::Storage;

use super::*;

#[path = "../../tests/support/store.rs"]
mod store;
use store::Store;

const LIMIT: Duration = Duration::from_secs(30);

fn batch(first: i64) -> RecordBatch {
    let column: ArrayRef = Arc::new(Int64Array::from_iter_values(first..first + 128));
    RecordBatch::try_from_iter([("value", column)]).unwrap()
}

/// 4 KiB of RAM, and packs of one 1 KiB block.
fn tee(store: &Store, metrics: &MetricCollector, disk: u64) -> Tee {
    let limits =
        Limits { block_rows: 128, block_bytes: 1024, pack_bytes: 1, pack_chunks: 1, encoders: 1, uploads: 1 };
    Tee::open(TeeConfig {
        shelf: Shelf { storage: store.storage.clone(), mesh: None, scope: "main".into() },
        ports: 1,
        share: Share { ram: 4096, disk },
        dir: store.dir.path().join("scratch"),
        limits,
        metrics: metrics.clone(),
    })
    .unwrap()
}

async fn stored(store: &Store, packed: &Packed) -> Vec<i64> {
    let schema: Schema = vec![Field::new("value", TypeSpec::Int)];
    let mut rows = Vec::new();
    for data in store.storage.read(&packed.extents).await.unwrap() {
        let array = tl_columns::decode_column(data).await.unwrap();
        let page = tl_columns::project_batch(&schema, &[0], vec![array]).unwrap();
        rows.extend(page.column(0).as_primitive::<Int64Type>().values());
    }
    rows
}

#[tokio::test]
async fn output_overflows_to_disk_and_is_durable_after_finish() {
    let (store, metrics) = (store::store(), MetricCollector::default());
    let mut tee = tee(&store, &metrics, 1 << 20);
    store.objects.close();
    for index in 0..100 {
        // The disk takes what the RAM cannot, so this never waits for the store.
        tokio::time::timeout(LIMIT, tee.push(0, batch(128 * index))).await.unwrap().unwrap();
    }
    assert!(metrics.snapshot().tee_spilled_bytes > 50 * 1024);
    assert_eq!(store.objects.packs(), 0);

    let finish = tokio::spawn(tee.finish());
    tokio::task::yield_now().await;
    assert!(!finish.is_finished(), "nothing is durable yet");
    store.objects.open();
    let packed = tokio::time::timeout(LIMIT, finish).await.unwrap().unwrap().unwrap();
    assert_eq!(packed[0].extents.len(), 100);
    assert_eq!(store.objects.packs(), 100);
    assert_eq!(stored(&store, &packed[0]).await, (0..12_800).collect::<Vec<_>>());
}

#[tokio::test]
async fn without_disk_the_stage_waits_for_the_store() {
    let (store, metrics) = (store::store(), MetricCollector::default());
    let mut tee = tee(&store, &metrics, 0);
    store.objects.close();
    let pushed = Arc::new(AtomicI64::new(0));
    let progress = pushed.clone();
    let mut stage = tokio::spawn(async move {
        for index in 0..40 {
            tee.push(0, batch(128 * index)).await.unwrap();
            progress.fetch_add(1, Ordering::SeqCst);
        }
        tee
    });
    // Nothing leaves the store's gate, so a stage that did not stop would be done long before this.
    assert!(tokio::time::timeout(Duration::from_millis(300), &mut stage).await.is_err());
    let fitted = pushed.load(Ordering::SeqCst);
    // Four batches in the queue, and the few that the writer took out of it.
    assert!((4..16).contains(&fitted), "{fitted} batches of 1 KiB fit into 4 KiB");
    assert_eq!(metrics.snapshot().tee_spilled_bytes, 0);
    store.objects.open();
    let tee = tokio::time::timeout(LIMIT, stage).await.unwrap().unwrap();
    let packed = tokio::time::timeout(LIMIT, tee.finish()).await.unwrap().unwrap();
    assert_eq!(stored(&store, &packed[0]).await, (0..5120).collect::<Vec<_>>());
}
