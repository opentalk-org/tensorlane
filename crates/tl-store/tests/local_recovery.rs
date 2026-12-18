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
    let snapshot = owner.read_branch("main")?;
    assert!(owner.sweep(&mut deleter).await.is_err());
    let other = Store::create(dir.path().join("other"), objects.clone())?;
    assert!(matches!(other.read_tables(&snapshot, &Set::new()), Err(Error::PlanStale)));
    drop(owner);
    let reopened = Store::open(&catalog, objects)?;
    assert!(matches!(reopened.read_tables(&snapshot, &Set::new()), Err(Error::PlanStale)));
    drop(snapshot);
    assert_eq!(reopened.sweep(&mut deleter).await?, 0);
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
        let failed = reopened.snapshot(&format!("failed/run-{i}"))?;
        assert_eq!(failed.status, "failed");
        assert_eq!(failed.git.run_id, format!("run-{i}"));
    }
    drop(reopened);
    let again = Store::open(&catalog, objects)?;
    assert_eq!(again.recover_local_runs()?, 0);
    assert_eq!(again.head("failed/run-129")?.generation, 1);
    Ok(())
}
