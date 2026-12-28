use super::*;
use crate::Ask;
use tl_api::{Access, Permission};
use std::os::unix::fs::symlink;
use tokio::time::advance;

/// Test roots sit below a guard marker that forbids implicit nested
/// repositories, so create the Git checkout explicitly first.
fn init_repo(path: &std::path::Path) -> Result<std::path::PathBuf> {
    let git = std::process::Command::new("git").args(["init", "-q"]).current_dir(path).status();
    assert!(git.is_ok_and(|s| s.success()), "git init");
    tl_repo::init(path)
}

#[tokio::test]
async fn admission_requires_the_local_principal_store_and_permission() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let host = LocalRegistry {
        account: Access::preset("viewer")?,
        ..LocalRegistry::new(open(dir.path(), false).await?, dir.path(), false)
    };
    let id = host.project.store();
    let credential = Credential(host.principal.clone());
    let read = Ask::Whole(&[Permission::Read]);
    let (owner, caller) = host.authorize(&credential, id, read)?;
    assert!(std::ptr::eq(owner, &*host.project));
    assert_eq!(caller.store, *owner.store());
    assert_eq!(caller.principal, host.principal);
    assert!(host.authorize(&Credential("uid:another".into()), id, read).is_err());
    let wrong = StoreId("another".into());
    assert!(host.authorize(&credential, &wrong, read).is_err());
    assert!(owner.health(&Caller { store: wrong, ..caller }).is_err());
    for permission in Permission::ALL.into_iter().filter(|p| *p != Permission::Read) {
        assert!(host.authorize(&credential, id, Ask::Whole(&[permission])).is_err());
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
    assert!(open(root, false).await.is_err());
    assert!(!root.join("catalog").exists());
    fs::create_dir(root.join("catalog")).unwrap();
    assert!(open(root, false).await.is_err());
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
    let owner = open(root, false).await?;
    let task = tokio::spawn(serve(
        bind(root, lock)?,
        LocalRegistry::new(owner, root, false),
        false,
        None,
        std::future::pending(),
    ));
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
    let owner =
        open(root, false).await?.with_query_node(std::sync::Arc::new(tl_node::query_worker(256 << 20, 2)?));
    let caller = Caller::unlimited("local", owner.store().clone());
    let query = tl_api::Query { statement: "SELECT 1".into(), parameters: Default::default() };
    let work = owner.sql(&caller, "main".into(), query).await?;
    let task = tokio::spawn(serve(
        bind(root, lock)?,
        LocalRegistry::new(owner, root, false),
        false,
        None,
        std::future::pending(),
    ));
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
    let owner = open(dir.path(), false)
        .await?
        .with_query_node(std::sync::Arc::new(tl_node::query_worker(256 << 20, 2)?));
    let caller = Caller::unlimited("local", owner.store().clone());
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

#[tokio::test]
async fn inherited_descriptor_does_not_extend_socket_ownership() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let lock = acquire(root)?.unwrap();
    let inherited = lock.try_clone().unwrap();
    let binding = bind(root, lock)?;
    assert!(acquire(root)?.is_none());
    drop(binding);
    assert!(!root.join("host.sock").exists());
    let next = acquire(root)?.expect("inherited descriptor extended host lock");
    drop(inherited);
    assert!(acquire(root)?.is_none());
    drop(next);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn detached_run_keeps_the_host_alive_through_publication() -> Result<()> {
    use tl_api::{Plan, Run, Selection, Target};
    use tl_repo::{GitRepository, Repository};
    use tokio::sync::Notify;
    static BLOCKED: Notify = Notify::const_new();
    static RELEASE: Notify = Notify::const_new();

    let directory = tempfile::tempdir().unwrap();
    let repo_dir = init_repo(directory.path())?;
    fs::write(repo_dir.join("flow.tlane"), "let answer = [17]\n").unwrap();
    let repo = GitRepository::open(&repo_dir)?;
    let source = repo.working_tree(&Default::default())?.preview();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (objects, _) = Local::open(root.join("objects"), 4, 64 << 20)?;
    let store = Store::create(root.join("catalog"), Provider::Local(objects))?;
    let project = Project::new(store.clone(), repo_dir, root.into())?.with_node(
        |_| {
            Ok(Arc::new(|_, _, _, _, events| {
                Box::pin(async move {
                    let _events = events;
                    BLOCKED.notify_one();
                    RELEASE.notified().await;
                    Err(runtime("test interrupted upload"))
                })
            }))
        },
        None,
        (
            tl_job::Capacity {
                cpu_millis: 1000,
                ram_bytes: 1 << 30,
                disk_bytes: 4 << 30,
                ..Default::default()
            },
            tl_node::usage,
            tl_node::external_version,
        ),
    );
    let caller = Caller::unlimited("owner", project.store().clone());
    let request = Run {
        plan: Plan {
            source,
            overrides: Default::default(),
            selection: Selection {
                target: Target::File { path: "flow.tlane".into(), names: vec!["answer".into()] },
                from_ref: None,
                cache: None,
            },
            locked: false,
            branch: None,
            local_branch: None,
            user_branch: None,
        },
        expected_plan_hash: None, trial: None,
        message: "detached".into(),
        detach: true,
    };
    let job = project.run(&caller, request).await?;
    tokio::time::timeout(IDLE, BLOCKED.notified()).await.unwrap();
    let task = tokio::spawn(serve(
        bind(root, acquire(root)?.unwrap())?,
        LocalRegistry::new(project, root, false),
        false,
        None,
        std::future::pending(),
    ));
    tokio::task::yield_now().await;
    advance(IDLE * 2).await;
    tokio::task::yield_now().await;
    assert!(!task.is_finished(), "idle host exited while detached worker was blocked");
    RELEASE.notify_one();
    tokio::time::timeout(IDLE * 2, task).await.unwrap().unwrap()?;
    assert_eq!(store.history().snapshot(&format!("failed/{}", job.progress.run))?.status, "failed");
    assert!(store.head("main")?.expected.is_none());
    Ok(())
}

#[tokio::test]
async fn cancelled_job_relinquishes_its_grant_before_terminal_publication() -> Result<()> {
    use tl_api::{Plan, Run, RunState, Selection, Target};
    use tl_repo::{GitRepository, Repository};
    use tokio::sync::Notify;
    static BLOCKED: Notify = Notify::const_new();
    static DRAINED: Notify = Notify::const_new();
    // A single-thread runtime makes drop order directly observable, even
    // when the scheduler would otherwise reschedule the test after shutdown.
    thread_local! {
        static CHECK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    }
    struct PendingUpload;
    impl Drop for PendingUpload {
        fn drop(&mut self) {
            CHECK.with(|check| check.take().unwrap()());
            DRAINED.notify_one();
        }
    }

    let directory = tempfile::tempdir().unwrap();
    let repo_dir = init_repo(directory.path())?;
    let repo = GitRepository::open(&repo_dir)?;
    let source = repo.working_tree(&Default::default())?.preview();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (objects, _) = Local::open(root.join("objects"), 4, 64 << 20)?;
    let store = Store::create(root.join("catalog"), Provider::Local(objects))?;
    let project = Project::new(store.clone(), repo_dir, root.into())?.with_node(
        |_| {
            Ok(Arc::new(|_, _, grant, _, events| {
                Box::pin(async move {
                    let _upload = PendingUpload;
                    let _keep_alive = (grant, events);
                    BLOCKED.notify_one();
                    std::future::pending().await
                })
            }))
        },
        None,
        (
            tl_job::Capacity {
                cpu_millis: 1000,
                ram_bytes: 1 << 30,
                disk_bytes: 4 << 30,
                ..Default::default()
            },
            tl_node::usage,
            tl_node::external_version,
        ),
    );
    let caller = Caller::unlimited("owner", project.store().clone());
    let request = Run {
        plan: Plan {
            source,
            overrides: Default::default(),
            selection: Selection {
                target: Target::File { path: "pipeline.tlane".into(), names: vec!["samples".into()] },
                from_ref: None,
                cache: None,
            },
            locked: false,
            branch: None,
            local_branch: None,
            user_branch: None,
        },
        expected_plan_hash: None, trial: None,
        message: "cancel".into(),
        detach: true,
    };
    let job = project.run(&caller, request).await?;
    let id = job.progress.run;
    tokio::time::timeout(IDLE, BLOCKED.notified()).await.unwrap();
    let mut observer = project.observe(&caller, "main", None)?;
    assert_eq!(observer.borrow().progress.run, id);
    assert_eq!(observer.borrow().progress.state, RunState::Running);
    let at_drop = std::rc::Rc::new(std::cell::Cell::new(false));
    let before = at_drop.clone();
    let db = store.clone();
    let failed = format!("failed/{id}");
    CHECK.with(|check| {
        check.replace(Some(Box::new(move || {
            before.set(db.head(&failed).unwrap().expected.is_none());
        })))
    });
    let denied = Caller::unlimited(String::new(), caller.store.clone());
    assert!(matches!(project.cancel(&denied, &id), Err(Error::PermissionDenied(_))));
    assert!(project.cancel(&caller, &id)?);
    assert!(!project.cancel(&caller, &id)?);
    tokio::time::timeout(IDLE, DRAINED.notified()).await.unwrap();
    assert!(at_drop.get(), "terminal record visible before blocked upload dropped");
    let done = tokio::time::timeout(IDLE, observer.wait_for(|i| i.progress.state.terminal()))
        .await
        .unwrap()
        .unwrap()
        .clone();
    assert_eq!(done.progress.state, RunState::Cancelled);
    assert!(store.head("main")?.expected.is_none());
    assert_eq!(store.history().snapshot(&format!("failed/{id}"))?.status, "cancelled");
    assert_eq!(project.observe(&caller, "main", Some(id))?.borrow().progress, done.progress);
    Ok(())
}

mod fleet;
mod http;
mod overview;
mod permissions;
mod release;
mod remove;
mod workbench;
