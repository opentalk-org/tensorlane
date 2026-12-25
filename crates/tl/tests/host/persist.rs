//! End-to-end CLI verification of the 4-tier persistence ladder (`temp < auto < store < disk`),
//! store-level shared GC/auto pricing, per-worker overrides, tune overrides, and SQL errors.
use super::*;
use serde_json::Value;

const LEAF: &str = r#"
from collections.abc import Iterator

def expand(x: int, salt: int = 0) -> str:
    return chr(x + salt) * 2097152

def digest(xs: Iterator[str]) -> int:
    total = 0
    for s in xs:
        assert len(s) == 2097152
        total = total * 1000 + ord(s[0])
    return total

def digest_alt(xs: Iterator[str]) -> int:
    return digest(xs)

def use_latest(x: int, sample: str) -> int:
    return x + len(sample)

def step_len(xs: Iterator[str], s: str) -> str:
    return s
"#;

fn run_ok(cmd: &mut Command) -> Vec<u8> {
    let out = cmd.output().unwrap();
    assert!(out.status.success(), "{cmd:?} {out:?}");
    out.stdout
}

fn edit_table(host: &Host, address: &str, action: &str, jsonl: &str) {
    use std::io::Write;
    let mut child = host
        .cli()
        .args(["edit", address, action])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(jsonl.as_bytes()).unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "edit {address} {action} failed: {out:?}");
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

fn setup(tlane: &str) -> Host {
    let host = Host::new();
    let root = host.project.path();
    run_ok(Command::new("git").current_dir(root).args(["init", "-q"]));
    run_ok(host.cli().arg("init"));
    fs::write(root.join("leaf.py"), LEAF).unwrap();
    fs::write(root.join("pipe.tlane"), tlane).unwrap();
    run_ok(host.cli().args(["check", "--update-lock", "--codegen"]));
    host
}

fn persistence_of<'a>(plan: &'a Value, name: &str) -> &'a str {
    plan["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["name"] == name)
        .unwrap_or_else(|| panic!("missing node {name} in {plan}"))["persistence"]
        .as_str()
        .unwrap()
}

#[tokio::test]
async fn store_gc_pricing_drives_auto_drop_gc_break_even_and_sql_error() -> Result<()> {
    let tlane = r#"
from "leaf.py" import expand, digest, digest_alt
external raw: { x: int }
let payload = expand(raw.x)
let answer = digest(payload.value group all)
"#;
    let mut host = setup(tlane);
    let root = host.project.path().to_path_buf();

    // Run 1 (cold start, no pricing): `payload` is `auto` and retained conservatively.
    edit_table(&host, "pipe.tlane:raw", "append", "{\"x\":65}\n");
    host.connect().await?;
    let plan1 = json_ok(host.cli().args(["plan", "pipe.tlane:answer"]));
    assert_eq!(persistence_of(&plan1, "pipe.tlane:payload"), "auto");
    let run1 = json_ok(host.cli().args(["run", "pipe.tlane:answer"]));
    assert_eq!(run1["status"], "succeeded");
    let rows1 = json_ok(host.cli().args(["sql", r#"SELECT length(value) AS n FROM "pipe.tlane:payload""#]));
    assert_eq!(rows1, serde_json::json!([{"n": 2097152}]));

    // Configure store-level gc_pricing where storage is expensive and worker compute is cheap.
    let cheap_cfg = r#"{"mode":"break_even","min_break_even":1000,"gc_pricing":{"storage_usd_per_gb_day":500,"worker_usd_per_s":0.0001,"expected_reuses":0,"retention_days":1,"min_break_even":1}}"#;
    run_ok(host.cli().args(["gc", "--config", "set", cheap_cfg]));

    // Run 2 (warm telemetry + cheap pricing, fresh input + consumer, SAME op_hash): `payload` auto-drops to `temporary`.
    fs::write(
        root.join("pipe.tlane"),
        r#"
from "leaf.py" import expand, digest_alt
external raw: { x: int }
let fresh = [65, 66]
let payload = expand(fresh.value)
let answer = digest_alt(payload.value group all)
let gc_in = [90, 91]
let gc_only = expand(gc_in.value)
"#,
    )
    .unwrap();
    run_ok(host.cli().args(["check", "--update-lock", "--codegen"]));
    let plan2 = json_ok(host.cli().args(["plan", "pipe.tlane:answer"]));
    assert_eq!(persistence_of(&plan2, "pipe.tlane:payload"), "temporary");
    let run2 = json_ok(host.cli().args(["run", "pipe.tlane:answer"]));
    assert_eq!(run2["status"], "succeeded");
    let ans = json_ok(host.cli().args(["sql", r#"SELECT value FROM "pipe.tlane:answer""#]));
    assert_eq!(ans, serde_json::json!([{"value": 65066}]));

    // Querying the auto-dropped intermediate via SQL returns an actionable error.
    let sql_err = json_err(host.cli().args(["sql", r#"SELECT value FROM "pipe.tlane:payload""#]));
    assert!(
        sql_err.contains("was not stored") && sql_err.contains("store"),
        "unexpected SQL error for auto-dropped intermediate: {sql_err}"
    );

    // Same gc_pricing drives `tl gc --dry-run` break-even calculation on an unreferenced branch snapshot.
    run_ok(host.cli().args(["run", "pipe.tlane:gc_only", "--branch", "gc_probe"]));
    run_ok(host.cli().args(["branch", "-d", "gc_probe"]));
    let gc = json_ok(host.cli().args(["gc", "--dry-run"]));
    let events = gc.as_array().unwrap();
    assert!(
        events.iter().any(|e| {
            e.get("Candidate")
                .and_then(|c| c["break_even_days"].as_f64())
                .is_some_and(|d| d.is_finite() && d > 0.0)
        }),
        "expected finite GC break_even_days from shared pricing: {gc}"
    );

    // Direct run target promotes `payload` from `auto` -> `stored` even under cheap pricing.
    let target_plan = json_ok(host.cli().args(["plan", "pipe.tlane:payload"]));
    assert_eq!(persistence_of(&target_plan, "pipe.tlane:payload"), "stored");

    // Expensive worker rate in gc_pricing retains `payload` as `auto` (not dropped).
    let expensive_cfg = r#"{"mode":"break_even","min_break_even":1,"gc_pricing":{"storage_usd_per_gb_day":0.01,"worker_usd_per_s":10000,"expected_reuses":2,"retention_days":1,"min_break_even":1}}"#;
    run_ok(host.cli().args(["gc", "--config", "set", expensive_cfg]));
    let kept_plan = json_ok(host.cli().args(["plan", "pipe.tlane:answer"]));
    assert_eq!(persistence_of(&kept_plan, "pipe.tlane:payload"), "auto");
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn prefixes_tune_overrides_and_auto_promotion_work_end_to_end() -> Result<()> {
    let tlane = r#"
from "leaf.py" import expand, digest, digest_alt, use_latest, step_len
external raw: { x: int }
store let kept = expand(raw.x, 1)
disk let pinned = expand(raw.x, 2)
temp let streamed = expand(raw.x, 3)
let auto_sql = expand(raw.x, 4)
let auto_fan = expand(raw.x, 5)
let auto_lat = expand(raw.x, 6)
let auto_loop = expand(raw.x, 7)
let from_kept = digest(kept.value group all)
let from_pinned = digest(pinned.value group all)
let from_streamed = digest(streamed.value group all)
let sql_out = sql`SELECT length(value) AS n FROM ${auto_sql}`
let fan1 = digest(auto_fan.value group all)
let fan2 = digest_alt(auto_fan.value group all)
let lat_out = use_latest(raw.x, latest(auto_lat.value))
let looped = loop(max_iters = 1) {
  let state = [...auto_loop, ...next]
  let next = step_len(state.value, latest(auto_loop.value) group all)
  return state
}
"#;
    let mut host = setup(tlane);
    let root = host.project.path().to_path_buf();
    edit_table(&host, "pipe.tlane:raw", "append", "{\"x\":67}\n");
    host.connect().await?;

    // Calibrate telemetry on `expand`, then configure aggressive cheap-drop pricing.
    run_ok(host.cli().args(["run", "pipe.tlane:from_kept"]));
    let cheap_cfg = r#"{"mode":"break_even","min_break_even":1,"gc_pricing":{"storage_usd_per_gb_day":500,"worker_usd_per_s":0.0001,"expected_reuses":0,"retention_days":1,"min_break_even":1}}"#;
    run_ok(host.cli().args(["gc", "--config", "set", cheap_cfg]));

    // `store let` and `disk let` stay durable even under aggressive drop pricing; `temp let` is temporary.
    assert_eq!(
        persistence_of(&json_ok(host.cli().args(["plan", "pipe.tlane:from_kept"])), "pipe.tlane:kept"),
        "stored"
    );
    assert_eq!(
        persistence_of(&json_ok(host.cli().args(["plan", "pipe.tlane:from_pinned"])), "pipe.tlane:pinned"),
        "disk"
    );
    assert_eq!(
        persistence_of(
            &json_ok(host.cli().args(["plan", "pipe.tlane:from_streamed"])),
            "pipe.tlane:streamed"
        ),
        "temporary"
    );

    // Auto-promotion: SQL, fan-out (2 consumers), `latest(...)`, and `loop` capture promote `auto` -> `stored`.
    assert_eq!(
        persistence_of(&json_ok(host.cli().args(["plan", "pipe.tlane:sql_out"])), "pipe.tlane:auto_sql"),
        "stored"
    );
    let fan_plan = json_ok(host.cli().args(["plan", "pipe.tlane:fan1", "pipe.tlane:fan2"]));
    assert_eq!(persistence_of(&fan_plan, "pipe.tlane:auto_fan"), "stored");
    assert_eq!(
        persistence_of(&json_ok(host.cli().args(["plan", "pipe.tlane:lat_out"])), "pipe.tlane:auto_lat"),
        "stored"
    );
    assert_eq!(
        persistence_of(&json_ok(host.cli().args(["plan", "pipe.tlane:looped"])), "pipe.tlane:auto_loop"),
        "stored"
    );

    // Run `from_pinned` and `from_streamed` and verify outputs.
    assert_eq!(json_ok(host.cli().args(["run", "pipe.tlane:from_pinned"]))["status"], "succeeded");
    assert_eq!(json_ok(host.cli().args(["run", "pipe.tlane:from_streamed"]))["status"], "succeeded");
    let pinned_len =
        json_ok(host.cli().args(["sql", r#"SELECT length(value) AS n FROM "pipe.tlane:pinned""#]));
    assert_eq!(pinned_len, serde_json::json!([{"n": 2097152}]));

    // `tune { persist = ... }` overrides inline prefixes in both directions.
    let tuned = r#"
from "leaf.py" import expand, digest_alt
external raw: { x: int }
let fresh = [68, 69]
store let kept = expand(fresh.value, 3)
temp let promoted = expand(raw.x, 8)
tune kept { persist = "auto" }
tune promoted { persist = "store" }
let out_kept = digest_alt(kept.value group all)
let out_promoted = sql`SELECT length(value) AS n FROM ${promoted}`
"#;
    fs::write(root.join("pipe.tlane"), tuned).unwrap();
    run_ok(host.cli().args(["check", "--update-lock", "--codegen"]));
    assert_eq!(
        persistence_of(&json_ok(host.cli().args(["plan", "pipe.tlane:out_kept"])), "pipe.tlane:kept"),
        "temporary"
    );
    assert_eq!(
        persistence_of(&json_ok(host.cli().args(["plan", "pipe.tlane:out_promoted"])), "pipe.tlane:promoted"),
        "stored"
    );
    assert_eq!(json_ok(host.cli().args(["run", "pipe.tlane:out_promoted"]))["status"], "succeeded");
    let prom_rows = json_ok(host.cli().args(["sql", r#"SELECT n FROM "pipe.tlane:out_promoted""#]));
    assert_eq!(prom_rows, serde_json::json!([{"n": 2097152}]));

    // Reject `tune { persist = "temp" }` on an SQL input.
    let bad = r#"
from "leaf.py" import expand
external raw: { x: int }
let x = expand(raw.x, 9)
tune x { persist = "temp" }
let q = sql`SELECT length(value) AS n FROM ${x}`
"#;
    fs::write(root.join("pipe.tlane"), bad).unwrap();
    let check_out = host.cli().args(["check"]).output().unwrap();
    assert!(!check_out.status.success(), "expected check error for temp SQL input");
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&check_out.stdout),
        String::from_utf8_lossy(&check_out.stderr)
    );
    assert!(combined.contains("temp"), "expected temp durability diagnostic, got: {combined}");
    host.terminate().await;
    Ok(())
}
