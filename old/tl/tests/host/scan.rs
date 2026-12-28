//! `tl ui --scan` owns each opened store in one process. `tl` commands in
//! that checkout reach it; another checkout is still refused.
use super::*;
use std::io::{BufRead, BufReader, Read, Write};

fn cli(dir: &Path, home: &Path) -> Command {
    let mut cmd = Command::new(TL);
    cmd.current_dir(dir).env("HOME", home).env_remove("TL_STORE").env_remove("TL_BRANCH");
    cmd
}

fn sql(dir: &Path, home: &Path, extra: &[&str]) -> std::process::Output {
    cli(dir, home).args(extra).args(["sql", "SELECT 7 AS n", "--json"]).output().unwrap()
}

/// Stop the private host that a first command left running, if any.
async fn stop_host(store: &Path) {
    let Ok(socket) = UnixStream::connect(store.join("host.sock")).await else { return };
    let pid = socket.peer_cred().unwrap().pid().unwrap();
    drop(socket);
    assert!(Command::new("kill").args(["-TERM", &pid.to_string()]).status().unwrap().success());
    let deadline = Instant::now() + LIMIT;
    while store.join("host.sock").exists() {
        assert!(Instant::now() < deadline, "private host did not exit");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Interrupt the Workbench even when an assertion fails first.
struct Workbench(std::process::Child);

impl Drop for Workbench {
    fn drop(&mut self) {
        let _ = Command::new("kill").args(["-INT", &self.0.id().to_string()]).status();
        let _ = self.0.wait();
    }
}

const HEALTH: &str = r#"{"watch":false}"#;

fn post(origin: &str, path: &str, body: &str) -> String {
    let address = origin.strip_prefix("http://").unwrap();
    let mut stream = std::net::TcpStream::connect(address).unwrap();
    write!(
        stream,
        "POST {path} HTTP/1.1\r\nHost: {address}\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut reply = String::new();
    stream.read_to_string(&mut reply).unwrap();
    reply
}

#[tokio::test]
async fn commands_in_a_scanned_checkout_reach_the_workbench_owner() {
    let scan = tempfile::tempdir().unwrap();
    let base = scan.path().canonicalize().unwrap();
    let (a, b) = (base.join("a"), base.join("b"));
    for dir in [&a, &b] {
        fs::create_dir(dir).unwrap();
        fs::write(dir.join("tl.toml"), "").unwrap();
        // A first command creates the store with a private host, as usual.
        let out = sql(dir, &base, &[]);
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        stop_host(&dir.join(".tensorlane")).await;
    }

    let mut ui = Workbench(
        cli(&base, &base)
            .args(["--json", "ui", "--port", "0", "--scan"])
            .arg(&base)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut line = String::new();
    BufReader::new(ui.0.stdout.take().unwrap()).read_line(&mut line).unwrap();
    let url: serde_json::Value = serde_json::from_str(&line).unwrap();
    let origin = url["url"].as_str().unwrap().strip_suffix('/').unwrap();

    let state = post(origin, "/v1/a/Health", HEALTH);
    assert!(state.starts_with("HTTP/1.1 200"), "{state}");
    let socket = UnixStream::connect(a.join(".tensorlane/host.sock")).await.unwrap();
    let owner = socket.peer_cred().unwrap().pid().unwrap();
    assert_eq!(owner as u32, ui.0.id(), "the Workbench owns the opened store");
    drop(socket);

    let reached = sql(&a, &base, &[]);
    assert!(reached.status.success(), "{}", String::from_utf8_lossy(&reached.stderr));
    assert_eq!(String::from_utf8(reached.stdout).unwrap().trim(), r#"[{"n":7}]"#);

    // The same owner, selected from another checkout, is still refused.
    let store = a.join(".tensorlane");
    let refused = sql(&b, &base, &["--store", store.to_str().unwrap()]);
    assert!(!refused.status.success());
    // `--json` reports the error on stdout.
    let error = String::from_utf8_lossy(&refused.stdout);
    assert!(error.contains("different project checkout"), "{error}");

    assert!(Command::new("kill").args(["-INT", &ui.0.id().to_string()]).status().unwrap().success());
    assert!(ui.0.wait().unwrap().success());
    assert!(!store.join("host.sock").exists());
    // After the Workbench stops, the checkout gets its own private host again.
    let again = sql(&a, &base, &[]);
    assert!(again.status.success(), "{}", String::from_utf8_lossy(&again.stderr));
    stop_host(&store).await;
}

#[path = "attach.rs"]
mod attach;
