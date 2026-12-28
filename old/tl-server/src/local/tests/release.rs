//! Owners are given back: an idle owned store at the cap or once unused,
//! an attached grant once unused, and any local owner steps down for a
//! client of another build only while it is idle.
use super::{
    workbench::{embedded, refuse},
    *,
};
use crate::local::{
    AttachFuture, Ended,
    workbench::{LocalProject, Owners, Reached},
};
use std::path::PathBuf;
use tl_api::{Operation, PROTOCOL_VERSION, Reply, Request};
use tl_net::{Channel, Payload, PeerStream};
use tokio::time::timeout;

type Lanes = Vec<Channel<Payload>>;

/// `count` projects with stores, as a first `tl` command leaves them.
async fn projects(dir: &Path, count: usize) -> Result<Vec<LocalProject>> {
    let mut projects = Vec::new();
    for index in 0..count {
        let name = format!("p{index}");
        let root = dir.join(&name);
        let store = root.join(".tensorlane");
        fs::create_dir_all(&store).unwrap();
        fs::set_permissions(&store, fs::Permissions::from_mode(0o700)).unwrap();
        drop(open(&store, false).await?);
        projects.push(LocalProject { name, store: Some(store), root, branch: "main".into() });
    }
    Ok(projects)
}

fn store(project: &LocalProject) -> PathBuf {
    project.store.clone().unwrap()
}

/// Released: no file below the store is open in this process, and its
/// lock is free (taken and dropped at once).
fn released(store: &Path) -> bool {
    let open_here = fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|fd| fs::read_link(fd.ok()?.path()).ok())
        .any(|target| target.starts_with(store));
    !open_here && acquire(store).unwrap().is_some()
}

async fn eventually_released(store: &Path) {
    timeout(Duration::from_secs(10), async {
        while !released(store) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the store was not released");
}

async fn reply(lane: &Channel<Payload>) -> Result<Reply> {
    let packet = lane.receive().await?.ok_or_else(|| runtime("the owner closed the lane"))?;
    let Payload::Bytes(bytes) = &*packet else { return Err(invalid("expected a reply")) };
    Ok(serde_json::from_slice(bytes).unwrap())
}

/// A `tl` client session on the store socket, after its handshake.
async fn client(store: &Path) -> Result<(Lanes, StoreId)> {
    let socket = tokio::net::UnixStream::connect(store.join("host.sock")).await.map_err(runtime)?;
    let lanes = tl_net::unix(socket, geteuid().as_raw(), &session::windows(true))?;
    lanes[0].send(Payload::Bytes(serde_json::to_vec(&PROTOCOL_VERSION).unwrap().into())).await?;
    let Reply::Ready { store, build, .. } = reply(&lanes[0]).await? else { panic!("expected Ready") };
    assert_eq!(
        build,
        Some(tl_api::Build::new(tl_net::current_executable_id()?.into())),
        "a local owner names its build"
    );
    Ok((lanes, store))
}

async fn ask(lanes: &Lanes, store: &StoreId, operation: Operation) -> Result<Reply> {
    let request = Request { store: store.clone(), operation };
    lanes[1].send(Payload::Bytes(serde_json::to_vec(&request).unwrap().into())).await?;
    reply(&lanes[1]).await
}

/// Step down as a client of another build would, returning the refusal.
async fn step_down(store: &Path) -> Result<std::result::Result<(), String>> {
    let (lanes, id) = client(store).await?;
    Ok(match ask(&lanes, &id, Operation::StepDown).await {
        // An owner stopping may close the link before its answer is read;
        // `tl` treats that as stepping down too, and the store tells.
        Ok(Reply::Done) | Err(Error::Runtime(_)) => Ok(()),
        Err(error) => return Err(error),
        Ok(Reply::Failed(error)) => Err(error.to_string()),
        Ok(other) => panic!("unexpected step-down reply {other:?}"),
    })
}

/// A private host as `tl __host` runs it, exiting after `idle`.
async fn private_host(store: &Path, idle: Option<Duration>) -> Result<tokio::task::JoinHandle<Result<()>>> {
    let binding = bind(store, acquire(store)?.unwrap())?;
    let (local, releases) =
        session::http::Local::new(LocalRegistry::new(open(store, false).await?, store, false))?;
    let serve = serve_sessions(binding, local, releases, false, None, idle, std::future::pending());
    Ok(tokio::spawn(serve))
}

fn owned(reached: Reached) -> crate::local::workbench::Opened {
    match reached {
        Reached::Owned(opened) => opened,
        Reached::Attached(_) => panic!("expected this process to own the store"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn opening_past_the_cap_releases_the_least_recently_used_idle_owner() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let projects = projects(dir.path(), 10).await?;
    let stores: Vec<_> = projects.iter().map(store).collect();
    let (stop, stopped) = watch::channel(());
    let owners = Owners::new(projects, embedded(), refuse, None, Default::default(), stopped)?;
    for index in 0..10 {
        let opened = owned(owners.reach(index).await?);
        opened.project().refs(&opened.caller())?;
    }
    // p0 and p1 were used least recently, so they made room for p8 and p9.
    for (index, store) in stores.iter().enumerate() {
        assert_eq!(released(store), index < 2, "p{index}");
    }
    let listed = owners.list(&[], &session::ui::Reach::All).await;
    assert_eq!(listed.iter().filter(|p| p["state"] == "open").count(), 8);
    // A released project opens again on its next request, releasing p2.
    let again = owned(owners.reach(0).await?);
    again.project().refs(&again.caller())?;
    assert!(released(&stores[2]) && !released(&stores[0]));
    drop((again, stop));
    owners.close().await?;
    assert!(stores.iter().all(|store| released(store)), "shutdown releases every store");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_workbench_of_busy_owners_names_each_reason() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let projects = projects(dir.path(), 9).await?;
    let stores: Vec<_> = projects.iter().map(store).collect();
    let (stop, stopped) = watch::channel(());
    let owners = Owners::new(projects, embedded(), refuse, None, Default::default(), stopped)?;
    // Eight Workbench requests in flight, except that p3 serves a `tl` client.
    let mut requests = Vec::new();
    for index in 0..8 {
        requests.push(owned(owners.reach(index).await?));
    }
    requests.remove(3);
    let (cli, _) = client(&stores[3]).await?;
    let error = owners.reach(8).await.err().expect("no owner can be released").to_string();
    assert!(error.contains("at most 8 projects stay open"), "{error}");
    assert!(error.contains("p0 is busy with 1 Workbench request"), "{error}");
    assert!(error.contains("p3 is busy with 1 other connected tl client"), "{error}");
    assert!(stores[..8].iter().all(|store| !released(store)), "no busy owner was touched");
    // Once p0's request finishes, it makes room.
    requests.remove(0);
    owned(owners.reach(8).await?);
    assert!(released(&stores[0]));
    drop((requests, cli, stop));
    owners.close().await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_release_racing_a_request_never_serves_a_closing_owner() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let projects = projects(dir.path(), 1).await?;
    let store = store(&projects[0]);
    let (stop, stopped) = watch::channel(());
    let owners = Arc::new(Owners::new(projects, embedded(), refuse, None, Default::default(), stopped)?);
    // The two orders, one at a time: a request in flight refuses the release,
    let request = owned(owners.reach(0).await?);
    owners.release_idle(Duration::ZERO).await;
    assert!(!released(&store));
    request.project().refs(&request.caller())?;
    drop(request);
    // and a release that went first leaves the next request to reopen the store.
    owners.release_idle(Duration::ZERO).await;
    assert!(released(&store));
    drop(owned(owners.reach(0).await?));
    let mut reopened = 0;
    for round in 0..30 {
        let releasing = tokio::spawn({
            let owners = owners.clone();
            async move { owners.release_idle(Duration::ZERO).await }
        });
        // Staggered, so the request also lands while the owner is closing.
        let reaching = tokio::spawn({
            let owners = owners.clone();
            async move {
                tokio::time::sleep(Duration::from_micros(round * 50)).await;
                owners.reach(0).await.map(owned)
            }
        });
        let opened = reaching.await.map_err(runtime)??;
        // Whichever won, the request holds a live owner of the store.
        opened.project().refs(&opened.caller())?;
        assert!(!released(&store), "a request was served by a released owner");
        // Either the release went first and the request waited and reopened
        // the store, or the request entered first and the release was refused.
        reopened += releasing.await.map_err(runtime)?;
        assert!(!released(&store), "a release took the store from a request in flight");
        drop(opened);
    }
    eprintln!("{reopened} of 30 releases left the store to reopen");
    drop(stop);
    owners.close().await?;
    assert!(released(&store));
    Ok(())
}

/// A Workbench grant from the owner, as `tl_cli::attach_workbench` takes it:
/// the session stays open, and so the owner stays, until the grant ends.
fn grant(store: PathBuf, _: PathBuf, branch: String, _: tl_api::Visitors) -> AttachFuture {
    Box::pin(async move {
        let (lanes, id) = client(&store).await?;
        let Reply::Ui(url) = ask(
            &lanes,
            &id,
            Operation::Ui { listen: "127.0.0.1:0".into(), branch, visitors: Default::default() },
        )
        .await?
        else {
            return Err(invalid("expected a Workbench grant"));
        };
        let ended: Ended = Box::pin(async move {
            let _ = lanes[1].receive().await;
        });
        Ok((url, ended))
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unused_grant_is_dropped_so_the_private_host_exits() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let projects = projects(dir.path(), 1).await?;
    let store = store(&projects[0]);
    let idle = Duration::from_millis(300);
    let host = private_host(&store, Some(idle)).await?;
    let (stop, stopped) = watch::channel(());
    let owners = Owners::new(projects, embedded(), grant, None, Default::default(), stopped)?;
    let Reached::Attached(attached) = owners.reach(0).await? else { panic!("expected to attach") };
    drop(attached);
    // The grant keeps a session open: the private host stays past its idle time.
    tokio::time::sleep(idle * 3).await;
    assert!(!host.is_finished(), "the private host exited under a held grant");
    owners.release_idle(Duration::from_secs(60)).await;
    assert!(!host.is_finished(), "a recently used grant is kept");
    owners.release_idle(Duration::ZERO).await;
    timeout(Duration::from_secs(10), host)
        .await
        .expect("the private host did not exit")
        .map_err(runtime)??;
    assert!(released(&store));
    assert_eq!(owners.list(&[], &session::ui::Reach::All).await[0]["state"], "ready");
    // The next request becomes the owner.
    owned(owners.reach(0).await?);
    drop(stop);
    owners.close().await
}

#[tokio::test(flavor = "multi_thread")]
async fn an_owner_steps_down_for_another_build_only_when_idle() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let projects = projects(dir.path(), 2).await?;
    let (workbench, private) = (store(&projects[0]), store(&projects[1]));
    let (stop, stopped) = watch::channel(());
    let owners = Owners::new(projects, embedded(), refuse, None, Default::default(), stopped)?;

    // A Workbench owner: a request in flight or another client keeps it.
    let request = owned(owners.reach(0).await?);
    let refused = step_down(&workbench).await?.unwrap_err();
    assert_eq!(refused, "busy with 1 Workbench request");
    drop(request);
    let (other, _) = client(&workbench).await?;
    let refused = step_down(&workbench).await?.unwrap_err();
    assert_eq!(refused, "busy with 1 other connected tl client");
    drop(other);
    timeout(Duration::from_secs(10), async {
        while step_down(&workbench).await.unwrap().is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the idle owner did not step down");
    eventually_released(&workbench).await;
    assert_eq!(owners.list(&[], &session::ui::Reach::All).await[0]["state"], "ready");
    // The next Workbench request owns the store again.
    let again = owned(owners.reach(0).await?);
    again.project().refs(&again.caller())?;
    drop(again);

    // A private host steps down at once instead of waiting for its idle exit.
    let host = private_host(&private, None).await?;
    step_down(&private).await?.expect("an idle private host steps down");
    timeout(Duration::from_secs(10), host).await.expect("the host did not stop").map_err(runtime)??;
    assert!(released(&private));
    drop(stop);
    owners.close().await
}

#[tokio::test]
async fn a_continuous_runner_keeps_its_owner() -> Result<()> {
    // Regression: the owner left after its idle time and ended the runner
    // without a word.
    let dir = tempfile::tempdir().unwrap();
    let checkout = tempfile::tempdir().unwrap();
    let repository = init_repo(checkout.path())?;
    fs::write(repository.join("flow.tlane"), "let numbers=[1]\nlet copy=numbers\n").unwrap();
    let root = dir.path();
    let lock = acquire(root)?.unwrap();
    let project = open_at(root, false, repository.clone(), None).await?.0;
    let source =
        tl_repo::Repository::working_tree(&tl_repo::GitRepository::open(&repository)?, &Default::default())?
            .preview();
    let caller = Caller::unlimited("local", project.store().clone());
    let target = tl_api::Target::File { path: "flow.tlane".into(), names: vec!["copy".into()] };
    let plan = tl_api::Plan {
        source,
        overrides: Default::default(),
        selection: tl_api::Selection { target, from_ref: None, cache: None },
        branch: Some("main".into()),
        local_branch: None,
        user_branch: None,
        locked: false,
    };
    let run =
        tl_api::Run { plan, message: String::new(), detach: false, expected_plan_hash: None, trial: None };
    // The runner ends by itself after two seconds, the owner one later.
    let options = tl_api::ContinuousOptions { debounce_ms: 10, idle_ttl_s: Some(2) };
    project.run_continuous(&caller, tl_api::ContinuousRun { run, options }, std::future::pending()).await?;
    let (local, releases) = session::http::Local::new(LocalRegistry::new(project, root, false))?;
    let idle = Some(Duration::from_secs(1));
    let binding = bind(root, lock)?;
    let task =
        tokio::spawn(serve_sessions(binding, local, releases, false, None, idle, std::future::pending()));
    tokio::time::sleep(Duration::from_millis(1700)).await;
    assert!(!task.is_finished());
    tokio::time::timeout(Duration::from_secs(20), task).await.unwrap().unwrap()?;
    Ok(())
}
