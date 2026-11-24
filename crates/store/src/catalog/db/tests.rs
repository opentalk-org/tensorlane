use super::*;
use crate::catalog::WorkerStatus;

/// `(table, column)` of every catalog table, sorted.
async fn columns(cat: &Catalog, sql: &'static str) -> Vec<(String, String)> {
    let rows = sqlx::query(sql).fetch_all(&cat.pool).await.unwrap();
    let mut out: Vec<(String, String)> = rows
        .iter()
        .map(|r| (r.try_get(0).unwrap(), r.try_get(1).unwrap()))
        .collect();
    out.sort();
    out
}

/// A Postgres server of its own in `dir` (initdb and pg_ctl from PATH), stopped on drop.
struct Postgres {
    dir: std::path::PathBuf,
    port: u16,
}

/// Run a command quietly; the server pg_ctl starts must not hold our pipes.
fn run(cmd: &str, args: &[&str]) -> bool {
    std::process::Command::new(cmd)
        .args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

impl Postgres {
    fn start(dir: &std::path::Path) -> Option<Postgres> {
        let data = dir.join("pg");
        let ok = run(
            "initdb",
            &["-D", data.to_str()?, "--auth=trust", "-U", "fg"],
        );
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .ok()?
            .local_addr()
            .ok()?
            .port();
        let opts = format!("-h 127.0.0.1 -p {port} -k {}", dir.display());
        let log = dir.join("pg.log");
        let started = ok
            && run(
                "pg_ctl",
                &[
                    "-D",
                    data.to_str()?,
                    "-o",
                    &opts,
                    "-l",
                    log.to_str()?,
                    "-w",
                    "start",
                ],
            );
        started.then(|| Postgres { dir: data, port })
    }
}

impl Drop for Postgres {
    fn drop(&mut self) {
        run(
            "pg_ctl",
            &["-D", self.dir.to_str().unwrap(), "-m", "immediate", "stop"],
        );
    }
}

#[tokio::test]
async fn postgres_and_sqlite_migrate_to_the_same_schema() {
    let dir = tempfile::tempdir().unwrap();
    let Some(pg) = Postgres::start(dir.path()) else {
        eprintln!("SKIPPED: no initdb/pg_ctl on PATH to start a Postgres");
        return;
    };
    let url = format!("postgres://fg@127.0.0.1:{}/postgres", pg.port);
    let on_pg = Catalog::open(&url, "p", "/s").await.unwrap();
    let sqlite = format!("sqlite://{}", dir.path().join("c.db").display());
    let on_sqlite = Catalog::open(&sqlite, "p", "/s").await.unwrap();
    let pg_columns = columns(
        &on_pg,
        "SELECT table_name::text, column_name::text FROM information_schema.columns WHERE table_schema = 'public'",
    )
    .await;
    let sqlite_columns = columns(
        &on_sqlite,
        "SELECT m.name, c.name FROM sqlite_master m JOIN pragma_table_info(m.name) c WHERE m.type = 'table'",
    )
    .await;
    assert!(!pg_columns.is_empty());
    assert_eq!(pg_columns, sqlite_columns);
}

#[tokio::test]
async fn content_version_skips_commits_of_excepted_columns() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("c.db").display());
    let cat = Catalog::open(&url, "p", "/s").await.unwrap();
    let frames = ["frames".to_string()];
    cat.record_commit("t", 1, None, 4, None).await.unwrap();
    cat.record_commit("t", 2, Some("job-1"), 4, Some(&frames))
        .await
        .unwrap();
    cat.record_commit("t", 3, Some("job-2"), 4, Some(&["label".to_string()]))
        .await
        .unwrap();
    cat.record_commit("t", 4, Some("job-3"), 4, Some(&frames))
        .await
        .unwrap();
    assert_eq!(cat.content_version("t", 4, &frames).await.unwrap(), 3);
    assert_eq!(cat.content_version("t", 2, &frames).await.unwrap(), 1);
    assert_eq!(cat.content_version("t", 4, &[]).await.unwrap(), 4);
}

#[tokio::test]
async fn forget_workers_removes_exited_workers_started_before_the_window() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("c.db").display());
    let cat = Catalog::open(&url, "p", "/s").await.unwrap();
    let worker = |process: &str, started, status| WorkerRow {
        name: "w".into(),
        process: process.into(),
        host: "h".into(),
        env: None,
        cpu: 1.0,
        gpu: 0.0,
        memory: "1G".into(),
        ops: "[]".into(),
        transport: "shm".into(),
        started,
        alive: false,
        status,
        reason: None,
    };
    for w in [
        worker("old-exited", 1, WorkerStatus::Exited),
        worker("old-running", 1, WorkerStatus::Running),
        worker("new-exited", 10, WorkerStatus::Exited),
    ] {
        cat.upsert_worker(&w).await.unwrap();
    }
    assert_eq!(cat.forget_workers(5).await.unwrap(), 1);
    let left: Vec<String> = cat
        .workers()
        .await
        .unwrap()
        .into_iter()
        .map(|w| w.process)
        .collect();
    assert_eq!(left, ["old-running", "new-exited"]);
}

#[tokio::test]
async fn sequence_and_jobs() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("c.db").display());
    let cat = Catalog::open(&url, "p", "/s").await.unwrap();
    assert_eq!(cat.next("commit").await.unwrap(), 1);
    assert_eq!(cat.next("commit").await.unwrap(), 2);
    cat.ensure_table("t", "editable").await.unwrap();
    assert_eq!(cat.reserve_positions("t", 3).await.unwrap(), 0);
    assert_eq!(cat.reserve_positions("t", 2).await.unwrap(), 3);
    let job = JobRow {
        id: "job-1".into(),
        name: None,
        status: "queued".into(),
        submitted: 1,
        started: None,
        finished: None,
        git_commit: None,
        git_dirty_hash: None,
        bundle: None,
        client_host: None,
        targets: "[]".into(),
        pinned: false,
        inputs: "[]".into(),
        error: None,
    };
    cat.insert_job(&job).await.unwrap();
    cat.set_job_status("job-1", "running", None).await.unwrap();
    cat.set_job_status("job-1", "succeeded", None)
        .await
        .unwrap();
    let j = cat.job("job-1").await.unwrap().unwrap();
    assert_eq!(j.status, "succeeded");
    assert!(j.started.is_some() && j.finished.is_some());
    let other = Catalog::open(&url, "q", "/s").await.unwrap();
    assert!(
        other.job("job-1").await.unwrap().is_none(),
        "projects are isolated"
    );
}

/// Graphs come in submit order whichever process recorded them, past one query's worth
/// of ids, and a forgotten job's graph leaves the listing.
#[tokio::test]
async fn job_graphs_in_submit_order_across_processes() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("c.db").display());
    let (writer, reader) = (
        Catalog::open(&url, "p", "/s").await.unwrap(),
        Catalog::open(&url, "p", "/s").await.unwrap(),
    );
    let n = GRAPHS_PER_QUERY + 5;
    for i in 0..n {
        let id = format!("job-{i:03}");
        writer
            .insert_job(&JobRow {
                id: id.clone(),
                name: None,
                status: "succeeded".into(),
                submitted: i as i64,
                started: None,
                finished: None,
                git_commit: None,
                git_dirty_hash: None,
                bundle: None,
                client_host: None,
                targets: "[]".into(),
                pinned: false,
                inputs: "[]".into(),
                error: None,
            })
            .await
            .unwrap();
        writer
            .set_job_graph(&id, &format!("{{\"n\":{i}}}"))
            .await
            .unwrap();
    }
    writer.set_job_progress("job-001", "{}").await.unwrap();
    let first = reader.job_graphs().await.unwrap();
    assert_eq!(first.len(), n);
    for (i, (job, graph)) in first.iter().enumerate() {
        assert_eq!(job, &format!("job-{i:03}"));
        assert_eq!(&**graph, format!("{{\"n\":{i}}}"));
    }
    writer.forget_jobs(&["job-002".into()]).await.unwrap();
    let again = reader.job_graphs().await.unwrap();
    assert_eq!(again.len(), n - 1);
    assert!(again.iter().all(|(j, _)| j != "job-002"));
    assert_eq!(
        reader.job_graph("job-003").await.unwrap().as_deref(),
        Some("{\"n\":3}")
    );
    let progress = reader.job_progresses().await.unwrap();
    assert_eq!(progress.keys().collect::<Vec<_>>(), ["job-001"]);
}
