//! Following a live run reads the owner's snapshot, never the store, and a
//! run of the branch can be stopped whatever commit the page shows.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use tl_api::{OpState, Plan, Run, Selection, Target};
use tl_repo::{GitRepository, Repository};
use tokio::sync::Notify;

static LAUNCHED: AtomicUsize = AtomicUsize::new(0);
static BLOCKED: Notify = Notify::const_new();

#[test]
fn watching_a_live_run_reads_no_store_and_cancel_ignores_the_shown_commit() -> Result<()> {
    on_worker_stack(scenario())
}

async fn scenario() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let checkout = dir.path().join("checkout");
    std::fs::create_dir(&checkout).unwrap();
    let git = std::process::Command::new("git").args(["init", "-q"]).current_dir(&checkout).status();
    assert!(git.is_ok_and(|s| s.success()), "git init");
    let repo_dir = tl_repo::init(&checkout)?;
    std::fs::write(repo_dir.join("flow.tlane"), "let first = [1, 2, 3]\nlet second = [4, 5, 6]\n").unwrap();
    let source = GitRepository::open(&repo_dir)?.working_tree(&Default::default())?.preview();
    let (objects, _) = tl_storage::Local::open(dir.path().join("objects"), 4, 64 << 20)?;
    let store = tl_store::Store::create(dir.path().join("catalog"), objects)?;
    let capacity =
        tl_job::Capacity { cpu_millis: 1000, ram_bytes: 1 << 30, disk_bytes: 4 << 30, ..Default::default() };
    // The first assignment executes for real; the second holds its grant
    // until the run is cancelled, so the run stays live with one of each.
    let launch: tl_coord::Launch<tl_storage::Local> = |_| {
        Ok(Arc::new(|job, source, access, stop, events| {
            Box::pin(async move {
                if LAUNCHED.fetch_add(1, Ordering::SeqCst) == 0 {
                    return tl_node::launch(job, source, access, stop, events).await;
                }
                let _held = (job, events);
                BLOCKED.notify_one();
                std::future::pending().await
            })
        }))
    };
    let owner = Project::new(store.clone(), repo_dir, dir.path().into())?
        .with_node(launch, None, (capacity, tl_node::usage, tl_node::external_version))
        .with_query_node(Arc::new(tl_node::query_worker(64 << 20, 1)?));
    let caller = Caller::unlimited("local", owner.store().clone());
    let names = vec!["first".into(), "second".into()];
    let selection =
        Selection { target: Target::File { path: "flow.tlane".into(), names }, from_ref: None, cache: None };
    let plan = Plan {
        source,
        overrides: Default::default(),
        selection,
        locked: false,
        branch: None,
        local_branch: None,
        user_branch: None,
    };
    let request = Run { plan, expected_plan_hash: None, trial: None, message: "live".into(), detach: true };
    let id = owner.run(&caller, request).await?.progress.run;
    tokio::time::timeout(Duration::from_secs(60), BLOCKED.notified()).await.unwrap();

    // The executed operation is done with its sealed rows; the held one runs.
    let (queries, requests) = (store.stats().queries, store.traffic().requests);
    let mut states = Vec::new();
    for _ in 0..20 {
        let run = owner.observe(&caller, "main", Some(id.clone()))?.borrow().clone();
        let run = crate::session::observation::sample(run, || owner.resources(&caller))?;
        states = run
            .live
            .expect("a live run")
            .ops
            .into_values()
            .map(|op| (op.state, op.calls, op.rows_sealed))
            .collect();
        states.sort_by_key(|(state, ..)| *state != OpState::Done);
    }
    assert_eq!(
        (store.stats().queries - queries, store.traffic().requests - requests),
        (0, 0),
        "a watch tick must not reach the catalog or object storage"
    );
    // Either operation may run first; both have three rows.
    assert_eq!(states, [(OpState::Done, 1, 3), (OpState::Running, 1, 0)]);
    // The counters do see this store: the `calls` read each tick used to make does reach it.
    let statement =
        format!("SELECT op, status, count(*) AS calls FROM calls WHERE job = '{id}' GROUP BY op, status");
    let query = tl_api::Query { statement, parameters: Default::default() };
    futures::TryStreamExt::try_collect::<Vec<_>>(owner.sql(&caller, "main".into(), query).await?.batches())
        .await?;
    let (sql_queries, sql_requests) = (store.stats().queries - queries, store.traffic().requests - requests);
    eprintln!("one calls read: {sql_queries} catalog queries, {sql_requests} object requests");
    assert!(sql_queries + sql_requests > 0, "the store counters observe a calls read");

    // A run of `main` is not reachable by a token for another branch.
    let elsewhere = tl_run::Scope {
        branches: Some(tl_core::Set::from(["other".into()])),
        ..(*tl_run::Scope::everything()).clone()
    };
    let limited = Caller { scope: std::sync::Arc::new(elsewhere), ..caller.clone() };
    assert!(owner.observe(&limited, "other", Some(id.clone())).is_err(), "reading it");
    assert!(owner.cancel(&limited, &id).is_err(), "stopping it");
    assert!(owner.cancel(&caller, &id)?);
    let mut observer = owner.observe(&caller, "main", Some(id.clone()))?;
    let done =
        tokio::time::timeout(Duration::from_secs(60), observer.wait_for(|i| i.progress.state.terminal()))
            .await
            .unwrap()
            .map_err(runtime)?
            .clone();
    assert_eq!(done.progress.state, tl_api::RunState::Cancelled);
    assert!(done.live.is_none(), "the live map ends with the run");
    assert!(!owner.cancel(&caller, &id)?);
    Ok(())
}
