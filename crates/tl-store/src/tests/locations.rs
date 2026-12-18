use super::*;
use crate::availability::{Pack, link, missing};
use tl_storage::Local;

fn store() -> Result<(tempfile::TempDir, Store<Local>)> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(dir.path().join("objects"), 2, 64 * MIB)?;
    let store = Store::create(dir.path().join("catalog"), objects)?;
    Ok((dir, store))
}

fn item(i: u16) -> (ArtifactId, Bytes) {
    let bytes = Bytes::copy_from_slice(&i.to_le_bytes());
    (ArtifactId(blake3::hash(&bytes).to_hex().to_string()), bytes)
}

#[tokio::test]
async fn distinct_uploads_batch_location_checks_and_writes() -> Result<()> {
    let (_dir, store) = store()?;
    let values = (0..129).map(|i| Bytes::from(vec![i; 65_537])).collect::<Vec<_>>();
    let start = store.stats();
    let blobs = store.blobs(&values).await?;
    let end = store.stats();
    assert_eq!((store.traffic().requests, store.traffic().puts), (1, 1));
    assert_eq!(store.traffic().bytes_written, 129 * 65_537);
    assert_eq!((end.transactions - start.transactions, end.writes - start.writes), (4, 2));
    // Two batches of at most 128, each with a prior lookup and a location insert.
    assert_eq!(end.queries - start.queries, 14, "per-location SQL calls");
    let written = store.read(|tx, _| {
        let [key]: [String; 1] = tx.page(Relation::Pack, "", "")?.try_into().unwrap();
        let mut size = tx.lookup(Relation::Pack, &key)?.unwrap().len();
        for value in &values {
            let id = blake3::hash(value).to_hex();
            size += tx.lookup(Relation::Location, &id)?.unwrap().len();
        }
        // The only transient payload is the upload registration (term, epoch).
        Ok((size + b"[1,1]".len()) as u64)
    })?;
    assert_eq!(end.bytes_written - start.bytes_written, written);
    for i in [0, 127, 128] {
        assert_eq!(store.read_blob(&blobs[i]).await?, values[i]);
    }
    Ok(())
}

#[test]
fn insert_requires_write_access_and_bounded_new_records() -> Result<()> {
    let (_dir, store) = store()?;
    let a = item(0).0;
    let b = item(1).0;
    let rows = [(a.0.as_str(), vec![1]), (b.0.as_str(), vec![2])];
    let read = store.read(|tx, _| tx.insert_locations(&rows));
    assert!(matches!(read, Err(Error::PermissionDenied(_))));
    store.write(|tx, _| {
        assert!(tx.insert_locations(&[(a.0.as_str(), vec![0; MIB + 1])]).is_err());
        let mut large = rows.clone();
        large[0].1.resize(64 * 1024, 0);
        assert!(tx.insert_locations(&large).is_err());
        tx.insert_locations(&[(a.0.as_str(), vec![0; 64 * 1024 + 1])])?;
        Ok(())
    })?;
    let conflict = store.write(|tx, _| {
        tx.put(Relation::Pin, "before", &1u64)?;
        let result = tx.insert_locations(&[rows[1].clone(), rows[0].clone()]);
        if result.is_err() {
            // The conflict must abort the earlier statement too, even before
            // this closure propagates the error to the transaction wrapper.
            assert!(
                tx.lookup(Relation::Pin, "before")?.is_none(),
                "location conflict left its transaction active"
            );
        }
        result
    });
    assert!(conflict.is_err());
    store.read(|tx, _| {
        assert_eq!(tx.lookup(Relation::Location, &a.0)?.unwrap(), vec![0; 64 * 1024 + 1]);
        assert!(tx.lookup(Relation::Location, &b.0)?.is_none());
        Ok(())
    })
}

#[tokio::test]
async fn partial_winner_preserves_generation_and_restores_only_missing_artifacts() -> Result<()> {
    let (_dir, store) = store()?;
    let old = [item(0), item(1)];
    store.upload("tables", &old, false).await?;
    store.write(|tx, _| {
        for (id, _) in &old {
            link(tx, &id.0, "parent")?;
        }
        Ok(())
    })?;
    store.lost(&store.read(|tx, _| location(tx, &old[0].0))?)?;
    let winner = [item(2)];
    store.upload("tables", &winner, false).await?;
    store.upload("tables", &winner, true).await?;
    let prior = store.read(|tx, _| location(tx, &winner[0].0))?;
    assert_eq!(prior.generation, 2);
    // A competing upload already attached 2. Repeating 0 keeps its first bytes.
    let items = [item(2), item(0), item(0), item(3)];
    store.upload("tables", &items, false).await?;
    store.read(|tx, _| {
        let intact = location(tx, &winner[0].0)?;
        assert_eq!((intact.key, intact.etag, intact.generation), (prior.key, prior.etag, 2));
        assert!(!missing(tx, &old[0].0.0)? && missing(tx, &old[1].0.0)?);
        assert_eq!(tx.get::<u64>(Relation::Lost, "parent")?, Some(1));
        let restored = location(tx, &old[0].0)?;
        let fresh = location(tx, &items[3].0)?;
        assert_eq!((restored.offset, fresh.offset, fresh.generation), (2, 6, 1));
        let pack = tx.get::<Pack>(Relation::Pack, &fresh.key)?.unwrap();
        assert_eq!(pack.ids, [item(0).0, item(3).0]);
        Ok(())
    })?;
    store.upload("tables", &[item(0), item(1)], false).await?;
    store.read(|tx, _| {
        assert!(!missing(tx, "parent")?);
        Ok(())
    })
}

#[tokio::test]
async fn late_corrupt_location_rolls_back_earlier_batches() -> Result<()> {
    let (_dir, store) = store()?;
    let items = (0..129).map(item).collect::<Vec<_>>();
    let last = &items[128].0.0;
    store.write(|tx, _| tx.save(Relation::Location, last, b"broken"))?;
    let result = store.upload("tables", &items, false).await;
    assert!(matches!(result, Err(Error::Runtime(message)) if message == "corrupt catalog record"));
    store.read(|tx, _| {
        assert_eq!(tx.page(Relation::Location, "", "")?, [last.as_str()]);
        assert!(tx.page(Relation::Pack, "", "")?.is_empty());
        assert_eq!(tx.page(Relation::Upload, "", "")?.len(), 1);
        Ok(())
    })
}
