use tl_core::{Error, Result, Set, digest};
use tl_run::GitRun;
use tl_storage::Local;
use tl_store::Store;

#[tokio::test]
async fn protected_capture_blocks_deletion_and_is_bound_to_one_owner() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let catalog = dir.path().join("catalog");
    let (objects, mut deleter) = Local::open(dir.path().join("objects"), 2, 32 << 20)?;
    let owner = Store::create(&catalog, objects.clone())?;
    let snapshot = owner.history().read_branch("main")?;
    assert!(owner.collector().sweep(&mut deleter).await.is_err());
    let other = Store::create(dir.path().join("other"), objects.clone())?;
    assert!(matches!(other.history().read_tables(&snapshot, &Set::new()), Err(Error::PlanStale)));
    drop(owner);
    let reopened = Store::open(&catalog, objects)?;
    assert!(matches!(reopened.history().read_tables(&snapshot, &Set::new()), Err(Error::PlanStale)));
    drop(snapshot);
    assert_eq!(reopened.collector().sweep(&mut deleter).await?, 0);
    Ok(())
}

#[tokio::test]
async fn interrupted_runs_are_recovered_in_pages_once_without_advancing_main() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let catalog = dir.path().join("catalog");
    let (objects, _) = Local::open(dir.path().join("objects"), 2, 32 << 20)?;
    let owner = Store::create(&catalog, objects.clone())?;
    let main = owner.head("main")?;
    for i in 0..130 {
        let run_id = format!("run-{i}");
        let git_sha = digest("revision", [&run_id])[..40].to_owned();
        owner.begin_run(&main, &GitRun { run_id, git_sha, ..Default::default() }, None, None)?;
    }
    assert!(matches!(owner.recover_local_runs(), Err(Error::PlanStale)));
    drop(owner);
    // A pre-index catalog has registered runs but no active keys.
    let conn = rusqlite::Connection::open(catalog.join("catalog.sqlite")).unwrap();
    assert_eq!(conn.execute("DELETE FROM authority WHERE id LIKE 'active%'", []).unwrap(), 131);
    drop(conn);
    let reopened = Store::open(&catalog, objects.clone())?;
    assert_eq!(reopened.recover_local_runs()?, 130);
    assert_eq!(reopened.head("main")?.expected, None);
    for i in 0..130 {
        let failed = reopened.history().snapshot(&format!("failed/run-{i}"))?;
        assert_eq!(failed.status, "failed");
        assert_eq!(failed.git.run_id, format!("run-{i}"));
    }
    drop(reopened);
    let again = Store::open(&catalog, objects)?;
    assert_eq!(again.recover_local_runs()?, 0);
    assert_eq!(again.head("failed/run-129")?.generation, 1);
    Ok(())
}

#[tokio::test]
async fn simultaneous_columns_leave_nothing_to_delete_on_the_next_open() -> Result<()> {
    use arrow_array::{Int64Array, RecordBatch};
    use std::{pin::pin, sync::Arc};
    use tl_graph::{Field, LineageId, TypeSpec};
    let dir = tempfile::tempdir().unwrap();
    let catalog = dir.path().join("catalog");
    let (objects, mut deleter) = Local::open(dir.path().join("objects"), 4, 32 << 20)?;
    let owner = Store::create(&catalog, objects.clone())?;
    let fields = vec![Field::new("x", TypeSpec::Int)];
    let batch = |x| {
        RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from(vec![x, x + 1])) as arrow_array::ArrayRef,
        )])
        .unwrap()
    };
    let shared = batch(31_i64);
    let unrelated = batch(71_i64);
    let a = LineageId("a".into());
    let b = LineageId("b".into());
    let c = LineageId("c".into());
    {
        let barrier = std::fs::File::open(dir.path().join("objects")).unwrap();
        barrier.lock().unwrap();
        let mut first = pin!(owner.tables().ingest(&a, &fields, &shared));
        let mut second = pin!(owner.tables().ingest(&b, &fields, &shared));
        // Stop both writers before either can finish its location transaction.
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
        drop(barrier);
        let other = owner.tables().ingest(&c, &fields, &unrelated).await?;
        let (left, right) = tokio::try_join!(first, second)?;
        assert_ne!(left.domain, right.domain);
        assert_eq!(left.columns, right.columns);
        assert_ne!(left.columns, other.columns);
    }
    drop(owner);
    let reopened = Store::open(&catalog, objects)?;
    let puts = reopened.traffic().puts;
    let before = reopened.traffic();
    assert!(reopened.collector().recover_uploads("").await?.is_none());
    let retired = reopened.collector().sweep(&mut deleter).await?;
    assert_eq!(retired, 0, "successful work left duplicate packs for a cached restart");
    assert_eq!(puts, 2, "each distinct artifact needs one installation");
    assert_eq!(reopened.traffic().requests, before.requests);
    Ok(())
}

#[tokio::test]
async fn cancelled_column_owner_releases_its_waiter() -> Result<()> {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use std::{pin::pin, sync::Arc};
    use tl_graph::{Field, LineageId, TypeSpec};
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(dir.path().join("objects"), 4, 32 << 20)?;
    let owner = Store::create(dir.path().join("catalog"), objects)?;
    let shared = Arc::new(Int64Array::from(vec![41, 42])) as ArrayRef;
    let unique = Arc::new(Int64Array::from(vec![91, 92])) as ArrayRef;
    let a = LineageId("a".into());
    let b = LineageId("b".into());
    let one = vec![Field::new("x", TypeSpec::Int)];
    let both = vec![Field::new("x", TypeSpec::Int), Field::new("y", TypeSpec::Int)];
    let first = RecordBatch::try_from_iter([("x", shared.clone())]).unwrap();
    let next = RecordBatch::try_from_iter([("x", shared), ("y", unique)]).unwrap();
    let mut second = pin!(owner.tables().ingest(&b, &both, &next));
    {
        let barrier = std::fs::File::open(dir.path().join("objects")).unwrap();
        barrier.lock().unwrap();
        let mut original = pin!(owner.tables().ingest(&a, &one, &first));
        // A held physical install keeps both uploads in flight. The
        // second writer must start y even though its x is already claimed.
        for (writer, expected) in [(original.as_mut(), 1), (second.as_mut(), 2)] {
            let mut writer = writer;
            std::future::poll_fn(|cx| {
                assert!(writer.as_mut().poll(cx).is_pending());
                if owner.traffic().puts >= expected {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            })
            .await;
        }
        drop(barrier);
    }
    let table = second.await?;
    assert_eq!(table.rows, 2);
    assert_eq!(owner.traffic().puts, 3);
    let sibling = owner.tables().ingest(&a, &one, &first).await?;
    assert_eq!(table.columns[0], sibling.columns[0]);
    assert_eq!(owner.traffic().puts, 3);
    Ok(())
}
