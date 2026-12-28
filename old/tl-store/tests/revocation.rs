mod common;

use common::{batch, schema, store};
use futures::TryStreamExt;
use std::{sync::mpsc, time::Duration};
use tl_core::{Error, Result};
use tl_graph::LineageId;
use tl_pack::ArtifactReader;
use tl_work::Scan;

#[test]
fn owner_and_grant_counters_cannot_wrap() -> Result<()> {
    for field in ["term", "grants"] {
        let (dir, initial) = store();
        drop(initial);
        let catalog = dir.path().join("catalog");
        let db = rusqlite::Connection::open(catalog.join("catalog.sqlite")).unwrap();
        let bytes: Vec<u8> =
            db.query_row("SELECT body FROM authority WHERE id='owner'", [], |row| row.get(0)).unwrap();
        let mut fence: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        fence[field] = u64::MAX.into();
        db.execute("UPDATE authority SET body=?1 WHERE id='owner'", [serde_json::to_vec(&fence).unwrap()])
            .unwrap();
        drop(db);
        let (objects, _) = tl_storage::Local::open(dir.path().join("objects"), 1, 1024)?;
        let opened = tl_store::Store::open(&catalog, objects);
        if field == "term" {
            assert!(matches!(opened, Err(Error::PlanStale)));
        } else {
            let mut store = opened?;
            let before = store.head("main")?;
            assert_eq!(store.revoke(), Err(Error::PlanStale));
            assert_eq!(store.head("main")?, before);
        }
    }
    Ok(())
}

#[tokio::test]
async fn revocation_fences_prefetched_and_zero_column_batches() -> Result<()> {
    let (_dir, mut store) = store();
    let data = batch((0..2049).collect(), (1..=2049).collect());
    let schema = schema();
    let root = store.tables().ingest(&LineageId("pairs".into()), &schema, &data).await?;
    let old = store.clone();
    let scan = |projection: &[usize]| old.scan(Scan { root: &root.content, schema: &schema, projection });
    let mut buffered = scan(&[0, 1]);
    let mut cardinality = scan(&[]);
    let mut untouched = scan(&[0]);
    let empty = store.tables().ingest(&LineageId("empty".into()), &schema, &data.slice(0, 0)).await?;
    assert_eq!(empty.blocks, 0);
    let mut empty_count = old.scan(Scan { root: &empty.content, schema: &schema, projection: &[] });
    assert_eq!(buffered.try_next().await?.unwrap().num_rows(), 2048);
    store.revoke()?;
    let before = store.traffic();
    for (name, stream) in [
        ("buffered", &mut buffered),
        ("count", &mut cardinality),
        ("cold", &mut untouched),
        ("empty count", &mut empty_count),
    ] {
        assert!(matches!(stream.try_next().await, Err(Error::PlanStale)), "{name}");
        assert!(stream.try_next().await?.is_none());
    }
    let mut stale = old.clone();
    assert_eq!(stale.revoke(), Err(Error::PlanStale));
    assert_eq!(store.traffic().requests, before.requests);
    let mut fresh = store.scan(Scan { root: &root.content, schema: &schema, projection: &[] });
    assert_eq!(fresh.try_next().await?.unwrap().num_rows(), 2049);
    assert_eq!(store.traffic().requests, before.requests);
    store.revoke()?;
    assert_eq!(stale.revoke(), Err(Error::PlanStale));
    assert!(matches!(fresh.try_next().await, Err(Error::PlanStale)));
    Ok(())
}

#[test]
fn revocation_during_an_object_read_withholds_the_batch() -> Result<()> {
    // Block the single file I/O thread until the real store has admitted the GET.
    let runtime = tokio::runtime::Builder::new_current_thread().max_blocking_threads(1).build().unwrap();
    runtime.block_on(async {
        let (_dir, mut store) = store();
        let root =
            store.tables().ingest(&LineageId("data".into()), &schema(), &batch(vec![3], vec![7])).await?;
        let mut scan = store.scan(Scan { root: &root.content, schema: &schema(), projection: &[0] });
        let (start, started) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let gate = tokio::task::spawn_blocking(move || {
            start.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(10)).unwrap();
        });
        started.recv_timeout(Duration::from_secs(10)).unwrap();
        let mut read = Box::pin(scan.try_next());
        assert!(futures::poll!(&mut read).is_pending());
        assert_eq!(store.traffic().gets, 1);
        assert_eq!(store.traffic().bytes_read, 0);
        store.revoke()?;
        release.send(()).unwrap();
        gate.await.unwrap();
        assert!(matches!(read.await, Err(Error::PlanStale)));
        assert!(store.traffic().bytes_read > 0);
        assert_eq!(store.traffic().gets, 1);
        Ok(())
    })
}

#[tokio::test]
async fn prefetched_batches_do_not_poll_the_catalog() -> Result<()> {
    let (_dir, store) = store();
    let data = batch((0..5000).collect(), (1..=5000).collect());
    let root = store.tables().ingest(&LineageId("pairs".into()), &schema(), &data).await?;
    let mut stream = store.scan(Scan { root: &root.content, schema: &schema(), projection: &[0, 1] });
    let mut offset = stream.try_next().await?.unwrap().num_rows();
    let ready = store.stats();
    while let Some(block) = stream.try_next().await? {
        assert_eq!(block.column(0), &data.column(0).slice(offset, block.num_rows()));
        offset += block.num_rows();
    }
    assert_eq!(offset, 5000);
    assert_eq!(store.stats().transactions, ready.transactions);
    assert_eq!(store.stats().queries, ready.queries);
    assert_eq!(store.traffic().gets, 1);
    Ok(())
}
