use super::*;
use std::os::unix::fs::symlink;
use tokio::time::advance;

#[tokio::test]
async fn admission_requires_the_local_principal_store_and_permission() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let host = LocalRegistry { project: open(dir.path()).await?, principal: "uid:7".into() };
    let id = host.project.store();
    let credential = Credential("uid:7".into());
    let (owner, caller) = host.authorize(&credential, id, Permission::Read)?;
    assert_eq!(caller.store, *owner.store());
    assert_eq!(caller.principal, "uid:7");
    assert!(host.authorize(&Credential("uid:8".into()), id, Permission::Read).is_err());
    let wrong = StoreId("another".into());
    assert!(host.authorize(&credential, &wrong, Permission::Read).is_err());
    assert!(owner.health(&Caller { store: wrong, ..caller }).is_err());
    for operation in [
        Permission::Edit,
        Permission::Join,
        Permission::Collect,
        Permission::Manage,
        Permission::Publish,
        Permission::Run,
    ] {
        assert!(host.authorize(&credential, id, operation).is_err());
    }
    Ok(())
}

#[tokio::test]
async fn lock_covers_replacement_and_cleanup() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let socket = root.join("host.sock");
    let lock = acquire(root)?.unwrap();
    let stale = UnixListener::bind(&socket).unwrap();
    drop(stale);
    assert!(acquire(root)?.is_none());
    assert!(socket.exists());
    let binding = bind(root, lock)?;
    assert!(acquire(root)?.is_none());
    fs::remove_file(&socket).unwrap();
    fs::write(&socket, "other file").unwrap();
    drop(binding);
    assert!(bind(root, acquire(root)?.unwrap()).is_err());
    assert_eq!(fs::read_to_string(&socket).unwrap(), "other file");
    Ok(())
}

#[tokio::test]
async fn never_recreate_an_incomplete_catalog_or_follow_a_lock_symlink() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::create_dir(root.join("objects")).unwrap();
    assert!(open(root).await.is_err());
    assert!(!root.join("catalog").exists());
    fs::create_dir(root.join("catalog")).unwrap();
    assert!(open(root).await.is_err());
    assert!(!root.join("catalog/catalog.sqlite").exists());
    fs::write(root.join("existing"), "untouched").unwrap();
    symlink("existing", root.join("host.lock")).unwrap();
    assert!(acquire(root).is_err());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn exit_at_sixty_idle_seconds() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let lock = acquire(root)?.unwrap();
    let owner = open(root).await?;
    let task = tokio::spawn(serve(bind(root, lock)?, owner, std::future::pending()));
    tokio::task::yield_now().await;
    advance(IDLE - Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    advance(Duration::from_secs(1)).await;
    tokio::time::timeout(Duration::from_millis(5), task).await.unwrap().unwrap()?;
    assert!(!root.join("host.sock").exists());
    assert!(acquire(root)?.is_some());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn work_without_a_client_defers_the_entire_idle_period() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let lock = acquire(root)?.unwrap();
    let owner = open(root).await?;
    let caller = Caller { principal: "local".into(), store: owner.store().clone() };
    let query = tl_api::Query { statement: "SELECT 1".into(), parameters: Default::default() };
    let work = owner.sql(&caller, "main".into(), query).await?;
    let task = tokio::spawn(serve(bind(root, lock)?, owner, std::future::pending()));
    tokio::task::yield_now().await;
    advance(IDLE * 2).await;
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    drop(work);
    tokio::task::yield_now().await;
    advance(IDLE - Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    advance(Duration::from_secs(1)).await;
    tokio::time::timeout(Duration::from_millis(5), task).await.unwrap().unwrap()?;
    Ok(())
}

#[tokio::test]
async fn saturated_queries_wait_without_holding_up_control_or_cancellation() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let owner = open(dir.path()).await?;
    let caller = Caller { principal: "local".into(), store: owner.store().clone() };
    let read = || {
        owner.sql(
            &caller,
            "main".into(),
            tl_api::Query { statement: "SELECT 1".into(), parameters: Default::default() },
        )
    };
    let mut held = Vec::new();
    for _ in 0..8 {
        held.push(read().await?);
    }
    let mut cancelled = Box::pin(read());
    let mut waiting = Box::pin(read());
    assert!(futures::poll!(&mut cancelled).is_pending());
    assert!(futures::poll!(&mut waiting).is_pending());
    assert_eq!(owner.health(&caller)?.borrow().active_queries, 8);
    drop(cancelled);
    held.pop();
    let admitted = tokio::time::timeout(Duration::from_secs(5), waiting).await.unwrap()?;
    assert_eq!(owner.health(&caller)?.borrow().active_queries, 8);
    drop((held, admitted));
    assert_eq!(owner.health(&caller)?.borrow().active_queries, 0);
    Ok(())
}
