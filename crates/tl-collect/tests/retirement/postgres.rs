//! A purge on a PostgreSQL catalog survives the owner's crash: a new
//! process resumes from the durable cursor. The backend requires a
//! synchronous streaming standby, so the test runs a private primary and
//! standby on Unix sockets, as `crates/tl/tests/host/r2/postgres.py` does.
use super::stub::{AT, LATER, Stub, listed, put};
use std::{
    net::TcpListener,
    path::Path,
    process::{Command, Output},
};
use tl_collect::{PurgeStep, Retired, Standing, store_standing};
use tl_db::PostgresConfig;
use tl_owner::Owner;
use tl_pack::Scoped;

struct Cluster {
    dir: tempfile::TempDir,
    port: u16,
}

fn run(dir: &Path, args: &[&str]) -> Output {
    let output = Command::new(args[0])
        .args(&args[1..])
        .env("PGHOST", dir)
        .env("PGUSER", "test_owner")
        .env("PGDATABASE", "postgres")
        .output()
        .unwrap_or_else(|e| panic!("{} is required for the PostgreSQL test: {e}", args[0]));
    assert!(output.status.success(), "{args:?}: {}", String::from_utf8_lossy(&output.stderr));
    output
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

impl Cluster {
    fn start() -> Self {
        // Short path: a Unix socket path is limited to about 100 bytes.
        let dir = tempfile::Builder::new().prefix("pg").tempdir_in("/tmp").unwrap();
        let (root, port, standby) = (dir.path().to_owned(), free_port(), free_port());
        let root = root.as_path();
        let data = |name: &str| root.join(name).to_str().unwrap().to_owned();
        run(
            root,
            &[
                "initdb",
                "--username=test_owner",
                "--encoding=UTF8",
                "--locale=C",
                "--auth-local=trust",
                "--auth-host=reject",
                &data("primary"),
            ],
        );
        let cluster = Cluster { dir, port };
        cluster.server("primary", port, "start");
        run(root, &["pg_basebackup", "-p", &port.to_string(), "-D", &data("standby"), "-X", "stream", "-R"]);
        cluster.server("standby", standby, "start");
        cluster.sql("ALTER SYSTEM SET synchronous_standby_names='*'");
        cluster.sql("SELECT pg_reload_conf()");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while cluster.sql("SELECT COUNT(*) FROM pg_stat_replication WHERE sync_state='sync'") != "1" {
            assert!(std::time::Instant::now() < deadline, "the standby never became synchronous");
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        cluster
    }

    fn server(&self, name: &str, port: u16, action: &str) {
        let root = self.dir.path();
        let (data, log) = (root.join(name), root.join(format!("{name}.log")));
        let options = format!("-k {} -p {port} -h ''", root.display());
        let mut args =
            vec!["pg_ctl", "-D", data.to_str().unwrap(), "-l", log.to_str().unwrap(), "-w", action];
        if action == "start" {
            args.extend(["-o", &options]);
        } else {
            args.extend(["-m", "immediate"]);
        }
        run(root, &args);
    }

    fn sql(&self, statement: &str) -> String {
        let port = self.port.to_string();
        let output =
            run(self.dir.path(), &["psql", "-XAtw", "-p", &port, "-v", "ON_ERROR_STOP=1", "-c", statement]);
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }

    fn config(&self) -> PostgresConfig {
        serde_json::from_value(serde_json::json!({
            "socket": self.dir.path(), "port": self.port, "user": "test_owner", "database": "postgres",
        }))
        .unwrap()
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for name in ["standby", "primary"] {
            if self.dir.path().join(name).join("postmaster.pid").exists() {
                self.server(name, 0, "stop");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_postgres_purge_resumes_from_the_cursor_after_a_crash() {
    let (cluster, stub) = (Cluster::start(), Stub::start());
    let r2 = stub.r2();
    let dir = tempfile::tempdir().unwrap();
    let catalog = dir.path().join("catalog");
    let store = Owner::postgres(&catalog, r2.clone(), &cluster.config()).unwrap();
    let id = store.store().0.clone();
    put(&r2, (0..1500).map(|i| format!("{id}/data/maps/{i:05}"))).await;
    put(&r2, ["other-store/data/x".to_owned()]).await;

    let retired = Retired::begin(store, AT, false).unwrap();
    let mut purger = retired.purger().unwrap();
    assert_eq!(retired.purge(&mut purger, AT).await.unwrap(), PurgeStep::Objects(1000));
    drop((purger, retired));
    assert!(Owner::postgres(&catalog, r2.clone(), &cluster.config()).is_err(), "no owner of a retired store");
    assert_eq!(store_standing(&catalog, Some(&cluster.config())).unwrap(), Standing::Retired);
    let retired = Retired::open_postgres(&catalog, r2.clone(), &cluster.config()).unwrap();
    assert_eq!(retired.record().unwrap().cursor, Some(format!("{id}/data/maps/00999")));
    let mut purger = retired.purger().unwrap();
    assert_eq!(retired.purge(&mut purger, LATER).await.unwrap(), PurgeStep::Objects(500));
    loop {
        match retired.purge(&mut purger, LATER).await.unwrap() {
            PurgeStep::Done => break,
            PurgeStep::WaitUntil(_) => panic!("the quiet period has passed"),
            _ => {}
        }
    }
    assert_eq!(listed(&r2, &format!("{id}/")).await, 0);
    assert_eq!(listed(&r2, "other-store/").await, 1);
    assert_eq!(cluster.sql("SELECT count(*) FROM tensorlane.authority"), "0");
    drop(retired);
    assert_eq!(store_standing(&catalog, Some(&cluster.config())).unwrap(), Standing::Purged);
}
