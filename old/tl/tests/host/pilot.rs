//! End-to-end local verification of cold-start `PersistMode::Auto` pilot sampling:
//! mid-job drop with zero intermediate writes, conservative store + blob promotion,
//! single-worker fallback, and consumer-crash -> linked `tl retry` determinism.
use super::*;
use serde_json::Value;

const PILOT_PY: &str = r#"
from collections.abc import Iterator
from pathlib import Path
import os

CHUNK = 1_572_864  # 1.5 MiB per row (> 1 MiB/row threshold)

def make_blob(x: int) -> Path:
    path = Path(os.environ["TMPDIR"]) / f"pilot_{x}.bin"
    path.write_bytes(bytes([65 + (x % 26)]) + x.to_bytes(4, "little") + b"\0" * (CHUNK - 5))
    return path

def sum_blobs(xs: Iterator[Path]) -> int:
    total = 0
    for p in xs:
        assert p.stat().st_size == CHUNK
        with p.open("rb") as f:
            total += f.read(1)[0]
    return total

def sum_fail_once(xs: Iterator[Path]) -> int:
    import socket
    total = 0
    for p in xs:
        assert p.stat().st_size == CHUNK
        with p.open("rb") as f:
            total += f.read(1)[0]
    with socket.create_connection(("127.0.0.1", __FAIL_ONCE_PORT__), timeout=5) as s:
        if s.recv(1) == b"F":
            raise RuntimeError("injected consumer crash after producer streamed")
    return total
"#;

const CHEAP_CFG: &str = r#"{"mode":"break_even","min_break_even":1,"gc_pricing":{"storage_usd_per_gb_day":500,"worker_usd_per_s":0.0001,"expected_reuses":0,"retention_days":1,"min_break_even":1}}"#;
const EXPENSIVE_CFG: &str = r#"{"mode":"break_even","min_break_even":1,"gc_pricing":{"storage_usd_per_gb_day":0.01,"worker_usd_per_s":10000,"expected_reuses":2,"retention_days":1,"min_break_even":1}}"#;

fn run_ok(cmd: &mut Command) -> Vec<u8> {
    let out = cmd.output().unwrap();
    assert!(out.status.success(), "{cmd:?} {out:?}");
    out.stdout
}

fn json_ok(cmd: &mut Command) -> Value {
    serde_json::from_slice(&run_ok(cmd.arg("--json"))).unwrap()
}

fn json_err(cmd: &mut Command) -> String {
    let out = cmd.arg("--json").output().unwrap();
    assert!(!out.status.success(), "expected failure for {cmd:?}: {out:?}");
    let body: Value = serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|_| serde_json::json!({ "error": String::from_utf8_lossy(&out.stderr) }));
    body["error"].as_str().unwrap_or_default().to_owned()
}

fn dir_bytes(path: &Path) -> u64 {
    if !path.exists() {
        return 0;
    }
    let mut total = 0;
    for entry in fs::read_dir(path).unwrap() {
        let entry = entry.unwrap();
        let meta = entry.metadata().unwrap();
        total += if meta.is_file() { meta.len() } else { dir_bytes(&entry.path()) };
    }
    total
}

fn list_literal(n: usize) -> String {
    let items: Vec<String> = (0..n).map(|i| i.to_string()).collect();
    format!("[{}]", items.join(", "))
}

fn expected_sum(n: usize) -> i64 {
    (0..n).map(|i| 65 + (i % 26) as i64).sum()
}

fn setup_pilot(tlane: &str, pricing: &str, fail_port: u16) -> Host {
    let host = Host::new();
    let root = host.project.path();
    run_ok(Command::new("git").current_dir(root).args(["init", "-q"]));
    run_ok(host.cli().arg("init"));
    fs::write(root.join("pilot.py"), PILOT_PY.replace("__FAIL_ONCE_PORT__", &fail_port.to_string())).unwrap();
    fs::write(root.join("pipe.tlane"), tlane).unwrap();
    run_ok(host.cli().args(["check", "--update-lock", "--codegen"]));
    if !pricing.is_empty() {
        run_ok(host.cli().args(["gc", "--config", "set", pricing]));
    }
    host
}

#[tokio::test]
async fn cold_start_cheap_large_auto_drops_mid_job_and_reports_sql_error() -> Result<()> {
    let tlane = format!(
        r#"
from "pilot.py" import make_blob, sum_blobs
let xs = {}
let payload = make_blob(xs.value)
let answer = sum_blobs(payload.value group all)
"#,
        list_literal(64)
    );
    let mut host = setup_pilot(&tlane, CHEAP_CFG, 0);
    host.connect().await?;

    let objects = host.root.join("objects");
    let before = dir_bytes(&objects);
    let plan = json_ok(host.cli().args(["plan", "pipe.tlane:answer"]));
    let payload_mode = plan["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["name"] == "pipe.tlane:payload")
        .unwrap()["persistence"]
        .as_str()
        .unwrap();
    assert_eq!(payload_mode, "auto");

    let run = json_ok(host.cli().args(["run", "pipe.tlane:answer"]));
    assert_eq!(run["status"], "succeeded", "{run}");
    let written = dir_bytes(&objects) - before;
    // 64 rows * 1.5 MiB = 96 MiB if stored; dropping writes only source + tiny answer (< 1 MiB).
    assert!(written < (1 << 20), "expected dropped intermediate (< 1 MiB), wrote {written} bytes");

    let rows = json_ok(host.cli().args(["sql", r#"SELECT value FROM "pipe.tlane:answer""#]));
    assert_eq!(rows, serde_json::json!([{"value": expected_sum(64)}]));

    let err = json_err(host.cli().args(["sql", r#"SELECT value FROM "pipe.tlane:payload""#]));
    assert!(
        err.contains("was not stored") && err.contains("store"),
        "expected actionable SQL error for cold-start auto-dropped intermediate, got: {err}"
    );

    // Repeat run hits cache with zero leases.
    let cached = json_ok(host.cli().args(["run", "pipe.tlane:answer"]));
    assert_eq!(cached["status"], "succeeded");
    assert_eq!(cached["leases"], 0);
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn cold_start_small_or_expensive_auto_promotes_blobs_and_stores_cleanly() -> Result<()> {
    // Subcase A: 40 rows (< 64) under cheap pricing -> Window 1 closes, EOF before Window 2 -> Store + promote blobs.
    let small_tlane = format!(
        r#"
from "pilot.py" import make_blob, sum_blobs
let xs = {}
let payload = make_blob(xs.value)
let answer = sum_blobs(payload.value group all)
"#,
        list_literal(40)
    );
    let mut host = setup_pilot(&small_tlane, CHEAP_CFG, 0);
    host.connect().await?;
    let objects = host.root.join("objects");
    let before = dir_bytes(&objects);
    let run = json_ok(host.cli().args(["run", "pipe.tlane:answer"]));
    assert_eq!(run["status"], "succeeded", "{run}");
    let written = dir_bytes(&objects) - before;
    assert!(written > (50 << 20), "expected 40 promoted blobs (~60 MiB), wrote {written} bytes");
    assert_eq!(
        json_ok(host.cli().args(["sql", r#"SELECT value FROM "pipe.tlane:answer""#])),
        serde_json::json!([{"value": expected_sum(40)}])
    );
    let stored = json_ok(host.cli().args(["sql", r#"SELECT count(*) AS n FROM "pipe.tlane:payload""#]));
    assert_eq!(stored, serde_json::json!([{"n": 40}]));
    host.terminate().await;

    // Subcase B: 64 rows under expensive pricing -> Window 1 fast-exit to Store -> persists all 64 rows.
    let exp_tlane = format!(
        r#"
from "pilot.py" import make_blob, sum_blobs
let xs = {}
let payload = make_blob(xs.value)
let answer = sum_blobs(payload.value group all)
"#,
        list_literal(64)
    );
    let mut host2 = setup_pilot(&exp_tlane, EXPENSIVE_CFG, 0);
    host2.connect().await?;
    let run2 = json_ok(host2.cli().args(["run", "pipe.tlane:answer"]));
    assert_eq!(run2["status"], "succeeded", "{run2}");
    let stored2 = json_ok(host2.cli().args(["sql", r#"SELECT count(*) AS n FROM "pipe.tlane:payload""#]));
    assert_eq!(stored2, serde_json::json!([{"n": 64}]));
    host2.terminate().await;
    Ok(())
}

#[tokio::test]
async fn cold_start_without_live_consumer_stays_strictly_stored() -> Result<()> {
    let tlane = format!(
        r#"
from "pilot.py" import make_blob, sum_blobs
let xs = {}
let payload = make_blob(xs.value)
let answer = sum_blobs(payload.value group all)
"#,
        list_literal(64)
    );
    // Start a dedicated single-CPU host (`taskset -c 0`) so `worker_limit == 1`
    // prevents live-consumer attachment -> producer must stay strictly Stored.
    let mut host = setup_pilot(&tlane, "", 0);
    fs::create_dir_all(&host.root).unwrap();
    let mut daemon = Command::new("taskset")
        .args(["-c", "0", TL, "__host"])
        .arg(&host.root)
        .current_dir(host.project.path())
        .env("HOME", host.project.path())
        .env_remove("TL_STORE")
        .env_remove("TL_BRANCH")
        .spawn()
        .unwrap();
    let deadline = Instant::now() + LIMIT;
    while UnixStream::connect(host.socket()).await.is_err() {
        assert!(daemon.try_wait().unwrap().is_none() && Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    host.pid = Some(daemon.id() as i32);
    run_ok(host.cli().args(["gc", "--config", "set", CHEAP_CFG]));

    let objects = host.root.join("objects");
    let before = dir_bytes(&objects);
    let run = json_ok(host.cli().args(["run", "pipe.tlane:answer"]));
    assert_eq!(run["status"], "succeeded", "{run}");
    let written = dir_bytes(&objects) - before;
    assert!(written > (80 << 20), "expected 64 stored blobs (~96 MiB), wrote {written} bytes");
    let stored = json_ok(host.cli().args(["sql", r#"SELECT count(*) AS n FROM "pipe.tlane:payload""#]));
    assert_eq!(stored, serde_json::json!([{"n": 64}]));
    host.terminate().await;
    let _ = daemon.wait();
    Ok(())
}

#[tokio::test]
async fn consumer_crash_after_cold_start_drop_retries_without_plan_stale() -> Result<()> {
    let tlane = format!(
        r#"
from "pilot.py" import make_blob, sum_fail_once
let xs = {}
let payload = make_blob(xs.value)
let answer = sum_fail_once(payload.value group all)
"#,
        list_literal(64)
    );
    use std::io::Write;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        for reply in [b"F", b"O"] {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = stream.write_all(reply);
        }
    });
    let mut host = setup_pilot(&tlane, CHEAP_CFG, port);
    host.connect().await?;

    let out = host.cli().args(["run", "pipe.tlane:answer", "--json"]).output().unwrap();
    assert!(!out.status.success(), "expected first run to fail in consumer: {out:?}");
    let failed: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(failed["status"], "failed", "{failed}");
    let run_id = failed["run_id"].as_str().unwrap().to_owned();

    // Even if pricing flips to expensive before retry, frozen `auto_drops` keeps retry deterministic with zero PlanStale.
    run_ok(host.cli().args(["gc", "--config", "set", EXPENSIVE_CFG]));
    let objects = host.root.join("objects");
    let before = dir_bytes(&objects);
    let retry = json_ok(host.cli().args(["retry", &run_id]));
    assert_eq!(retry["status"], "succeeded", "{retry}");
    let written = dir_bytes(&objects) - before;
    assert!(written < (1 << 20), "retry must obey frozen auto_drops, wrote {written} bytes");
    assert_eq!(
        json_ok(host.cli().args(["sql", r#"SELECT value FROM "pipe.tlane:answer""#])),
        serde_json::json!([{"value": expected_sum(64)}])
    );
    server.join().unwrap();
    host.terminate().await;
    Ok(())
}
