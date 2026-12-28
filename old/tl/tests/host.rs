//! Exercise the real launcher, Unix transport, catalog owner and SQL engine.
#![cfg(target_os = "linux")]
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use std::{
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Arc,
    time::{Duration, Instant},
};
use tempfile::TempDir;
use tl_api::{Operation, Query, Reply, Request};
use tl_cli::Session;
use tl_core::{Error, Result};
use tl_graph::TargetPort;
use tl_net::{Credit, Payload, PeerStream};
use tl_repo::{Capture, GitRepository, Repository, RunHistory};
use tl_run::StoreId;
use tl_storage::Local;
use tl_store::{CommitManifest, Publication, PublicationStore, Store};
use tokio::{net::UnixStream, time::timeout};

const TL: &str = env!("CARGO_BIN_EXE_tl");
const LIMIT: Duration = Duration::from_secs(10);

struct Host {
    project: TempDir,
    root: PathBuf,
    pid: Option<i32>,
}

impl Host {
    fn new() -> Self {
        let project = tempfile::tempdir().unwrap();
        Self { root: project.path().join(".tensorlane"), project, pid: None }
    }

    /// Give every root a `tl.lock` ID, as a user does after editing sources.
    fn update_lock(&self) {
        let out = self.cli().args(["check", "--update-lock"]).output().unwrap();
        assert!(out.status.success(), "{out:?}");
    }

    fn cli(&self) -> Command {
        let mut cmd = Command::new(TL);
        cmd.current_dir(self.project.path())
            .env("HOME", self.project.path())
            .env_remove("TL_STORE")
            .env_remove("TL_BRANCH");
        cmd
    }

    fn socket(&self) -> PathBuf {
        self.root.join("host.sock")
    }

    async fn connect(&mut self) -> Result<Session> {
        let session = Session::connect(&self.root, Some(Path::new(TL))).await?;
        let socket = UnixStream::connect(self.socket()).await.unwrap();
        self.pid = Some(socket.peer_cred().unwrap().pid().unwrap());
        Ok(session)
    }

    fn signal(&mut self, signal: &str) {
        let pid = self.pid.take().unwrap();
        assert!(pid > 1);
        assert!(Command::new("kill").args([signal, &pid.to_string()]).status().unwrap().success());
    }

    async fn terminate(&mut self) {
        self.signal("-TERM");
        timeout(LIMIT, async {
            while self.socket().exists() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        if let Some(pid) = self.pid
            && pid > 1
        {
            let _ = Command::new("kill").args(["-TERM", &pid.to_string()]).status();
        }
    }
}

fn query(text: &str) -> Query {
    Query { statement: text.into(), parameters: Default::default() }
}

#[tokio::test]
async fn first_openers_detach_and_reconnect_after_a_crash() -> Result<()> {
    let mut host = Host::new();
    let children: Vec<_> = (0..12)
        .map(|_| {
            host.cli()
                .args(["sql", "SELECT $1 AS n", "--params", "[7]", "--json"])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    for child in children {
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        assert_eq!(String::from_utf8(out.stdout).unwrap().trim(), r#"[{"n":7}]"#);
    }
    let first = host.connect().await?;
    let pid = host.pid.unwrap();
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let sid = stat.rsplit_once(')').unwrap().1.split_whitespace().nth(3).unwrap();
    assert_eq!(sid, pid.to_string());
    let state = first.health().await?;
    assert_eq!(state.owner_term, 1);
    let meta = fs::metadata(host.socket()).unwrap();
    assert_eq!(meta.mode() & 0o777, 0o600);
    let losing = host.cli().arg("__host").arg(&host.root).output().unwrap();
    assert!(losing.status.success());
    assert_eq!(meta.ino(), fs::metadata(host.socket()).unwrap().ino());
    let (fs, _) = Local::open(host.root.join("objects"), 2, 32 << 20)?;
    assert!(Store::open(host.root.join("catalog"), fs).is_err());
    host.signal("-KILL");
    assert!(timeout(LIMIT, first.health()).await.unwrap().is_err());
    assert!(host.socket().exists());
    let second = host.connect().await?;
    let next = second.health().await?;
    assert_eq!(state.store, next.store);
    assert_eq!(next.owner_term, 2);
    host.terminate().await;
    assert!(second.health().await.is_err());

    // A previous owner may accept the connection and die before Ready.
    // Leave its stale socket behind to exercise the pre-request retry.
    let old = tokio::net::UnixListener::bind(host.socket()).unwrap();
    let interrupted = async move {
        let (socket, _) = old.accept().await.unwrap();
        drop(old);
        drop(socket);
    };
    let (connected, ()) = tokio::join!(host.connect(), interrupted);
    let restored = connected?.health().await?;
    assert_eq!(restored.store, state.store);
    assert_eq!(restored.owner_term, 3);
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn backpressure_allows_control_other_reads_and_cancellation() -> Result<()> {
    let mut host = Host::new();
    let start = Instant::now();
    let session = host.connect().await?;
    let mut events = session.watch().await?;
    assert_eq!(events.next().await?.unwrap().active_queries, 0);
    eprintln!("cold open to first update {:?}", start.elapsed());
    let blocked = session.sql("main".into(), query("SELECT repeat('x', 3000000) AS huge")).await?;
    timeout(LIMIT, async {
        assert_eq!(events.next().await?.unwrap().active_queries, 1);
        let mut samples = Vec::new();
        for _ in 0..50 {
            let now = Instant::now();
            assert_eq!(session.health().await?.active_queries, 1);
            samples.push(now.elapsed());
        }
        samples.sort_unstable();
        eprintln!("health under backpressure p50 {:?} p95 {:?}", samples[25], samples[47]);
        let mut fast = session.sql("main".into(), query("SELECT 12 AS n")).await?;
        assert!(session.watch().await.is_err());
        let batch = fast.next().await?.unwrap();
        assert_eq!(batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 12);
        assert!(fast.next().await?.is_none());
        assert_eq!(session.health().await?.active_queries, 1);
        drop(blocked);
        while events.next().await?.unwrap().active_queries != 0 {}
        let mut denied = session.sql("main".into(), query("DROP TABLE samples")).await?;
        assert!(denied.next().await.is_err());
        let mut again = session.sql("main".into(), query("SELECT repeat('x', 3000000) AS huge")).await?;
        assert!(again.next().await?.unwrap().column(0).get_array_memory_size() >= 3000000);
        assert!(again.next().await?.is_none());
        Ok::<_, Error>(())
    })
    .await
    .unwrap()?;
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn reject_foreign_scopes_bad_json_and_partial_frames() -> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut host = Host::new();
    let session = host.connect().await?;
    let uid = fs::metadata(&host.root).unwrap().uid();
    let windows: [Credit; tl_api::SESSION_STREAMS] = std::array::from_fn(|i| Credit {
        frames: tl_api::WINDOW_FRAMES,
        bytes: tl_api::session_window_bytes(true, i),
    });
    let socket = UnixStream::connect(host.socket()).await.unwrap();
    assert!(tl_net::unix(socket, uid.wrapping_add(1), &windows).is_err());
    // Version 3 clients expect commit-only edit replies. Reject them before
    // opening an operation that could publish and then fail to decode.
    let socket = UnixStream::connect(host.socket()).await.unwrap();
    let old = tl_net::unix(socket, uid, &windows)?;
    old[0].send(Payload::Bytes(b"3".to_vec().into())).await?;
    assert!(timeout(LIMIT, old[0].receive()).await.unwrap().is_err());
    let socket = UnixStream::connect(host.socket()).await.unwrap();
    let lanes = tl_net::unix(socket, uid, &windows)?;
    let lane = &lanes[0];
    lane.send(Payload::Bytes(serde_json::to_vec(&tl_api::PROTOCOL_VERSION).unwrap().into())).await?;
    drop(lane.receive().await?.unwrap());
    let req = Request { store: StoreId("foreign".into()), operation: Operation::Health { watch: false } };
    lane.send(Payload::Bytes(serde_json::to_vec(&req).unwrap().into())).await?;
    let frame = lane.receive().await?.unwrap();
    let Payload::Bytes(data) = &*frame else { panic!() };
    assert!(matches!(serde_json::from_slice(data).unwrap(), Reply::Failed(Error::PermissionDenied(_))));
    assert!(lane.send(Payload::Bytes(vec![0; tl_api::FRAME_BYTES + 1].into())).await.is_err());
    lane.send(Payload::Bytes(b"{".to_vec().into())).await?;
    assert!(timeout(LIMIT, lane.receive()).await.unwrap().is_err());
    // Echo the negotiated tl-net preface then send an oversized DATA
    // header or truncate its body. A dead socket is never an operation.
    for size in [tl_api::FRAME_BYTES as u64 + 1, 16] {
        let mut raw = UnixStream::connect(host.socket()).await.unwrap();
        let mut preface = [0; 64];
        raw.read_exact(&mut preface).await.unwrap();
        raw.write_all(&preface).await.unwrap();
        let mut header = [0; 16];
        header[2] = 1;
        header[8..].copy_from_slice(&size.to_be_bytes());
        raw.write_all(&header).await.unwrap();
        if size == 16 {
            raw.write_all(b"partial").await.unwrap();
            raw.shutdown().await.unwrap();
        }
        let mut byte = [0];
        let closed = timeout(LIMIT, raw.read(&mut byte)).await.unwrap();
        assert!(matches!(closed, Ok(0) | Err(_)));
    }
    assert_eq!(session.health().await?.active_queries, 0);
    drop(lanes);
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn protected_published_table_survives_interrupted_run_and_source_edits() -> Result<()> {
    let mut host = Host::new();
    let project = host.project.path();
    assert!(Command::new("git").current_dir(project).args(["init", "-q"]).status().unwrap().success());
    fs::write(project.join("pipeline.tlane"), "external samples: { x: int }\n").unwrap();
    host.update_lock();
    let mut repo = GitRepository::open(project)?;
    let tree = repo.working_tree(&Default::default())?;
    let capture = |run: &str| Capture { run: run.into(), message: "test".into(), deps_overridden: false };
    let git = repo.capture(&tree, capture("success"))?;
    let interrupted = repo.capture(&tree, capture("interrupted"))?;
    let compiled = tl_lang::Frontend::new(tl_sql::validate_view).compile(&tree)?;
    let table = &compiled.names.tables["pipeline.tlane:samples"];
    let node = &table.row.node;
    let connect =
        || Local::open(project.join(".tensorlane/objects"), 2, 32 << 20).map(|(storage, _)| storage);
    let db = Store::create(host.root.join("catalog"), connect()?)?;
    let values = Arc::new(Int64Array::from_iter_values(1..=20000)) as ArrayRef;
    let data = RecordBatch::try_from_iter([("x", values)]).unwrap();
    let root = db.tables().ingest(node, &table.schema, &data).await?;
    db.history().put_source(&db.head("main")?, node, &root)?;
    let head = db.head("main")?;
    db.begin_run(&head, &git, head.expected.clone(), None)?;
    let manifest = CommitManifest {
        nodes: db.history().snapshot("main")?.nodes,
        targets: vec![TargetPort { node: node.clone(), port: None }],
        git,
        parent: head.expected.clone(),
        eviction_epoch: head.eviction_epoch,
        branch: "main".into(),
        status: "complete".into(),
        ..Default::default()
    };
    assert!(matches!(db.publish(head, manifest).await?, Publication::Advanced(_)));
    let head = db.head("main")?;
    db.begin_run(&head, &interrupted, head.expected.clone(), None)?;
    drop(db);
    let preview = plan::plan(&host, &["pipeline.tlane:samples", "--branch", "feature", "--from", "main"]);
    assert_eq!(preview["seed"].as_str(), head.expected.as_deref());
    assert!(preview["destination"].is_null());
    assert_eq!(preview["cached"], 1);
    assert_eq!(preview["stages"].as_array().unwrap().len(), 0);
    fs::write(project.join("pipeline.tlane"), "this is no longer valid source").unwrap();
    let session = host.connect().await?;
    let mut rows = session.sql("main".into(), query(r#"SELECT x FROM "pipeline.tlane:samples""#)).await?;
    let mut total = 0;
    let mut batches = 0;
    while let Some(batch) = rows.next().await? {
        total += batch.num_rows();
        batches += 1;
    }
    assert_eq!(total, 20000);
    assert!(batches > 1);
    let out = host
        .cli()
        .args(["sql", r#"SELECT sum(x) AS total FROM "pipeline.tlane:samples""#, "--format", "csv"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(String::from_utf8(out.stdout).unwrap(), "total\n200010000\n");
    host.terminate().await;
    let (objects, _) = Local::open(host.root.join("objects"), 2, 32 << 20)?;
    let db = Store::open(host.root.join("catalog"), objects)?;
    assert_eq!(db.head("main")?.expected, head.expected);
    assert_eq!(db.history().snapshot("failed/interrupted")?.status, "failed");
    assert_eq!(db.recover_local_runs()?, 0);
    Ok(())
}

#[test]
fn launcher_refuses_unsafe_or_incomplete_storage_without_replacing_it() {
    let host = Host::new();
    fs::create_dir(&host.root).unwrap();
    let data = host.root.join("unrecognized");
    fs::write(&data, "existing").unwrap();
    let failed = host.cli().args(["sql", "SELECT 1"]).output().unwrap();
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("refusing to initialize"));
    assert_eq!(fs::read_to_string(&data).unwrap(), "existing");
    assert!(!host.root.join("catalog").exists());
    fs::write(host.socket(), "occupied").unwrap();
    let failed = host.cli().args(["sql", "SELECT 1"]).output().unwrap();
    assert!(!failed.status.success());
    assert_eq!(fs::read_to_string(host.socket()).unwrap(), "occupied");
    let remote = host.cli().args(["--store", "example:other", "sql", "SELECT 1"]).output().unwrap();
    assert!(!remote.status.success());
    assert!(!host.project.path().join("example:other").exists());
}

/// The detached owner outlives the CLI that launched it. Its stderr must
/// stay writable after that launcher exits, or a later diagnostic would
/// panic inside the owner, possibly while it holds the catalog lock.
#[tokio::test]
async fn owner_stderr_stays_writable_after_its_launcher_exits() -> Result<()> {
    use std::io::Write;
    let mut host = Host::new();
    let first = host.cli().args(["sql", "SELECT 1 AS n", "--json"]).output().unwrap();
    assert!(first.status.success(), "{}", String::from_utf8_lossy(&first.stderr));
    let session = host.connect().await?;
    let pid = host.pid.unwrap();
    let target = fs::read_link(format!("/proc/{pid}/fd/2")).unwrap();
    assert!(!target.to_string_lossy().starts_with("pipe:"), "owner stderr is {target:?}");
    // Write through the owner's own descriptor, as a late diagnostic would.
    let mut stderr = fs::OpenOptions::new().append(true).open(format!("/proc/{pid}/fd/2")).unwrap();
    stderr.write_all(b"late owner diagnostic\n").unwrap();
    let state = session.health().await?;
    let again = host.cli().args(["sql", "SELECT 2 AS n", "--json"]).output().unwrap();
    assert!(again.status.success(), "{}", String::from_utf8_lossy(&again.stderr));
    assert_eq!(String::from_utf8(again.stdout).unwrap().trim(), r#"[{"n":2}]"#);
    assert_eq!(session.health().await?.owner_term, state.owner_term);
    host.terminate().await;
    Ok(())
}

#[path = "host/plan.rs"]
mod plan;

#[path = "host/persist.rs"]
mod persist;

#[path = "host/pilot.rs"]
mod pilot;

#[path = "host/read.rs"]
mod read;

#[path = "host/shm.rs"]
mod shm;

#[test]
fn authenticated_queries_require_a_joined_node() {
    assert!(
        Command::new("python3")
            .args(["-I", "-B", "-c", include_str!("host/hosted.py"), TL])
            .status()
            .unwrap()
            .success()
    );
}

#[path = "host/scan.rs"]
mod scan;
