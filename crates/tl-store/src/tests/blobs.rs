use super::*;
use crate::db::Relation;
fn id(bytes: &[u8]) -> ArtifactId {
    address(*blake3::hash(bytes).as_bytes())
}
use serde_json::Value;
use std::{sync::mpsc, time::Duration};
use tl_storage::Local;

fn store() -> Result<(tempfile::TempDir, Store<Local>)> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(dir.path().join("objects"), 3, 32 * MIB)?;
    let store = Store::create(dir.path().join("catalog"), objects)?;
    Ok((dir, store))
}

#[test]
fn revoke_during_get_withholds_bytes_and_stops_followup_reads() -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread().max_blocking_threads(1).build().unwrap();
    runtime.block_on(async {
        let (_dir, mut owner) = store()?;
        let len = 16 * MIB + 1;
        let blob = owner.blobs(&[Bytes::from(vec![11; len])]).await?.remove(0);
        let reader = owner.clone();

        // Occupy the sole file I/O thread before queuing three real GETs.
        let (ready, started) = mpsc::channel();
        let (resume, blocked) = mpsc::channel();
        let gate = tokio::task::spawn_blocking(move || {
            ready.send(()).unwrap();
            blocked.recv_timeout(Duration::from_secs(10)).unwrap();
        });
        started.recv_timeout(Duration::from_secs(10)).unwrap();
        let mut whole = std::pin::pin!(reader.read_blob(&blob));
        let mut range = std::pin::pin!(reader.blob_range(&blob, 0..len as u64));
        let mut part = std::pin::pin!(reader.blob_range(&blob, 1..2));
        assert!(futures::poll!(&mut whole).is_pending());
        assert!(futures::poll!(&mut range).is_pending());
        assert!(futures::poll!(&mut part).is_pending());
        assert_eq!((owner.traffic().gets, owner.traffic().bytes_read), (3, 0));
        owner.revoke()?;
        resume.send(()).unwrap();
        gate.await.unwrap();
        let (whole, range, part) = futures::join!(whole, range, part);
        assert!(matches!(part, Err(Error::PlanStale)));
        assert!(matches!(whole, Err(Error::PlanStale)));
        assert!(matches!(range, Err(Error::PlanStale)));
        assert_eq!((owner.traffic().gets, owner.traffic().bytes_read), (3, (32 * MIB + 1) as u64));
        assert_eq!(owner.blob_range(&blob, 1..2).await?.as_ref(), &[11]);
        Ok(())
    })
}

#[tokio::test]
async fn revoked_reader_cannot_serve_inline_bytes() -> Result<()> {
    let (_dir, mut owner) = store()?;
    let inline = Blob::Inline(Bytes::from_static(b"inline"));
    let reader = owner.clone();
    owner.revoke()?;
    assert_eq!(reader.read_blob(&inline).await, Err(Error::PlanStale));
    assert_eq!(reader.blob_range(&inline, 0..1).await, Err(Error::PlanStale));
    assert_eq!(owner.read_blob(&inline).await?.as_ref(), b"inline");
    assert_eq!(owner.traffic().requests, 0);
    Ok(())
}

#[tokio::test]
async fn copying_a_location_between_stores_cannot_authorize_reads_or_reuse() -> Result<()> {
    let (_src, src) = store()?;
    let (_dst, dst) = store()?;
    let values = [Bytes::from(vec![23; 65_537])];
    let blobs = src.blobs(&values).await?;
    let hash = id(&values[0]).0;
    let record = src.read(|tx, _| tx.lookup(Relation::Location, &hash))?.unwrap();
    dst.write(|tx, _| tx.save(Relation::Location, &hash, &record))?;
    assert_eq!(dst.blobs(&values).await, Err(Error::PlanStale));
    assert!(matches!(dst.blob_range(&blobs[0], 0..1).await, Err(Error::PlanStale)));
    assert_eq!(dst.traffic().requests, 0);
    Ok(())
}

#[tokio::test]
async fn invalid_second_descriptor_rolls_back_sibling_links() -> Result<()> {
    use arrow_array::{ArrayRef, FixedSizeBinaryArray, RecordBatch};
    use std::sync::Arc;
    use tl_graph::{Field, LineageId, TypeSpec};

    let (_dir, store) = store()?;
    let data = [Bytes::from(vec![3; 65_537]), Bytes::from(vec![7; 65_537])];
    let blobs = store.blobs(&data).await?;
    let descriptors = blobs.iter().map(|blob| {
        let Blob::Descriptor(bytes) = blob else { panic!() };
        bytes
    });
    let arr = FixedSizeBinaryArray::try_from_iter(descriptors).unwrap();
    let batch = RecordBatch::try_from_iter([("audio", Arc::new(arr) as ArrayRef)]).unwrap();
    let schema = vec![Field::new("audio", TypeSpec::Blob)];
    let second = id(&data[1]).0;
    let original = store.write(|tx, _| {
        let mut record = tx.get::<Value>(Relation::Location, &second)?.unwrap();
        let original = record.clone();
        record["generation"] = 2.into();
        tx.put(Relation::Location, &second, &record)?;
        Ok(original)
    })?;
    let key = LineageId("clips".into());
    let links = || store.read(|tx, _| tx.page(Relation::Link, &format!("{}:", id(&data[0])), ""));
    assert!(matches!(store.ingest(&key, &schema, &batch).await, Err(Error::PlanStale)));
    assert!(links()?.is_empty());
    store.write(|tx, _| tx.put(Relation::Location, &second, &original))?;
    store.ingest(&key, &schema, &batch).await?;
    assert_eq!(links()?.len(), 1);
    assert_eq!(store.traffic().gets, 0);
    Ok(())
}

#[tokio::test]
async fn replacement_generation_is_checked_before_attachment() -> Result<()> {
    let (_dir, store) = store()?;
    let column = ArtifactId("column".into());
    let item = (column.clone(), Bytes::from_static(b"column data"));
    store.upload("tables", std::slice::from_ref(&item), false).await?;
    store.write(|tx, _| {
        let mut record = tx.get::<Value>(Relation::Location, &column.0)?.unwrap();
        assert!(record.get("blob_binding").is_none());
        record["generation"] = u64::MAX.into();
        tx.put(Relation::Location, &column.0, &record)
    })?;
    assert_eq!(store.upload("tables", std::slice::from_ref(&item), true).await, Err(Error::PlanStale));
    assert_eq!(store.read(|tx, _| location(tx, &item.0))?.generation, u64::MAX);
    Ok(())
}

#[tokio::test]
async fn last_read_window_is_clamped_before_adding_its_size() -> Result<()> {
    let (_dir, store) = store()?;
    let values = [Bytes::from(vec![47; 65_537])];
    store.blobs(&values).await?;
    let loc = store.read(|tx, _| location(tx, &id(&values[0])))?;
    // The local provider rejects the range because the actual file is shorter.
    let last = store.read_extent(&loc, u64::MAX - 1, u64::MAX).await;
    assert!(matches!(last, Err(Error::VersionGone(_))));
    assert_eq!((store.traffic().gets, store.traffic().bytes_read), (1, 0));
    Ok(())
}

async fn descriptor_cost(rows: usize, unique: usize) -> Result<(u64, u64, u64)> {
    use arrow_array::{ArrayRef, FixedSizeBinaryArray, RecordBatch};
    use std::sync::Arc;
    use tl_graph::{Field, LineageId, TypeSpec};

    let (_dir, store) = store()?;
    let data: Vec<_> = (0..unique).map(|i| Bytes::from(vec![i as u8; 65_537])).collect();
    let blobs = store.blobs(&data).await?;
    let start = store.stats();
    let inputs = data.iter().cycle().take(rows).cloned().collect::<Vec<_>>();
    let repeated = store.blobs(&inputs).await?;
    let queries = store.stats().queries - start.queries;
    let descriptors = repeated.iter().enumerate().map(|(i, blob)| {
        assert_eq!(blob, &blobs[i % unique]);
        let Blob::Descriptor(bytes) = blob else { panic!() };
        let mut bytes = *bytes;
        bytes[32..40].copy_from_slice(&(i as u64).to_le_bytes());
        bytes
    });
    let arr = FixedSizeBinaryArray::try_from_iter(descriptors).unwrap();
    let batch = RecordBatch::try_from_iter([("audio", Arc::new(arr) as ArrayRef)]).unwrap();
    let schema = vec![Field::new("audio", TypeSpec::Blob)];
    let start = store.stats();
    store.ingest(&LineageId("clips".into()), &schema, &batch).await?;
    let end = store.stats();
    for bytes in &data {
        let prefix = format!("{}:", id(bytes));
        let links = store.read(|tx, _| tx.page(Relation::Link, &prefix, ""))?;
        assert_eq!(links.len(), 1);
    }
    assert_eq!((store.traffic().gets, store.traffic().requests), (0, 2));
    Ok((queries, end.queries - start.queries, end.bytes_written - start.bytes_written))
}

#[tokio::test]
async fn repeated_descriptors_share_metadata_work() -> Result<()> {
    let one = descriptor_cost(1, 1).await?;
    let many = descriptor_cost(2048, 1).await?;
    eprintln!("single {one:?} repeated {many:?}");
    assert_eq!((many.0, many.1), (one.0, one.1), "per-row descriptor queries");
    // Encoded row and byte counts can need additional decimal digits.
    assert!(many.2 <= one.2 + 128, "repeated link writes");
    Ok(())
}

#[tokio::test]
async fn distinct_descriptors_use_batched_queries() -> Result<()> {
    let one = descriptor_cost(1, 1).await?;
    let many = descriptor_cost(128, 128).await?;
    eprintln!("single {one:?} distinct {many:?}");
    assert_eq!((many.0, many.1), (one.0, one.1), "per-artifact descriptor queries");
    Ok(())
}

#[path = "blob_cells.rs"]
mod cells;
