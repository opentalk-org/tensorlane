//! Value rows waiting for a segment are carried by the next result pack.
use crate::tables::tables;
use arrow_array::{ArrayRef, FixedSizeBinaryArray, Int64Array, RecordBatch, StringArray};
use bytes::Bytes;
use std::sync::Arc;
use tl_core::{Result, digest};
use tl_db::Relation;
use tl_owner::{Owner, ValueIndex, value_segments};
use tl_pack::{Blob, ValueEntry, ValueLookup};
use tl_storage::Local;

fn open() -> Result<(tempfile::TempDir, Owner<Local>)> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(dir.path().join("objects"), 3, 32 << 20)?;
    let owner = Owner::create(dir.path().join("catalog"), objects)?;
    Ok((dir, owner))
}

fn files(dir: &std::path::Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else { return 0 };
    entries.flatten().map(|e| if e.path().is_dir() { files(&e.path()) } else { 1 }).sum()
}

fn entry(i: usize, value: ArrayRef) -> ValueEntry {
    let output = RecordBatch::try_from_iter([("value", value)]).unwrap();
    ValueEntry { arg_digest: digest("arg", [i.to_le_bytes()]), key_bytes: i.to_le_bytes().to_vec(), output }
}

fn query(i: usize) -> (String, Vec<u8>) {
    (digest("arg", [i.to_le_bytes()]), i.to_le_bytes().to_vec())
}

#[tokio::test]
async fn level0_rides_in_the_next_result_pack() -> Result<()> {
    let (dir, store) = open()?;
    let index = ValueIndex::new(store.clone());
    let long = "x".repeat(100);
    index.record("op", &[entry(1, Arc::new(StringArray::from(vec![long.as_str()])))]).await?;
    assert!(store.read(|tx, _| value_segments(tx, "op"))?.is_empty(), "registered with its pack");
    let result: ArrayRef = Arc::new(Int64Array::from_iter_values(0..10));
    tables(&store).persist_columns(&[result]).await?;
    assert_eq!(files(&dir.path().join("objects")), 1, "one PUT carries results and L0");
    let fresh = ValueIndex::new(store.clone());
    let found = fresh.probe("op", &[query(1)]).await?;
    let column = found[0].as_ref().expect("chunk hit").column(0).clone();
    assert_eq!(column.as_ref(), &StringArray::from(vec![long.as_str()]) as &dyn arrow_array::Array);
    // Losing the chunk's location costs reuse only: the reply has no row.
    let segments = store.read(|tx, _| value_segments(tx, "op"))?;
    let chunk = segments[0].directory[0].1.clone();
    store.write(|tx, _| tx.remove(Relation::Location, &chunk.0))?;
    let lost = ValueIndex::new(store.clone()).probe("op", &[query(1)]).await?;
    assert_eq!(lost[0].as_ref().map(RecordBatch::num_rows), Some(0));
    Ok(())
}

#[tokio::test]
async fn a_result_whose_blob_was_collected_is_a_miss() -> Result<()> {
    // Regression: after `tl gc --drop` the entry still named the deleted
    // blob, so every later run of the table failed with "missing artifact".
    let (_dir, store) = open()?;
    let blobs = [Bytes::from(vec![1; 4096]), Bytes::from(vec![2; 4096])];
    let stored = store.pack_blobs(&blobs, false).await?;
    let index = ValueIndex::new(store.clone());
    for (i, blob) in stored.iter().enumerate() {
        let Blob::Descriptor(data) = blob else { panic!("stored outside its row") };
        let column = FixedSizeBinaryArray::try_from_iter(std::iter::once(data.to_vec())).unwrap();
        index.record("op", &[entry(i, Arc::new(column))]).await?;
    }
    store.flush_values().await?;
    let both = [query(0), query(1)];
    let found = ValueIndex::new(store.clone()).probe("op", &both).await?;
    assert!(found.iter().all(Option::is_some));
    let gone = tl_pack::blob_address(*blake3::hash(&blobs[0]).as_bytes());
    store.write(|tx, _| tx.remove(Relation::Location, &gone.0))?;
    let found = ValueIndex::new(store).probe("op", &both).await?;
    let rows: Vec<_> = found.iter().map(|b| b.as_ref().map(RecordBatch::num_rows)).collect();
    assert_eq!(rows, [Some(0), Some(1)]);
    Ok(())
}
