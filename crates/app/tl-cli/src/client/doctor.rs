//! One explicit probe of the selected store. The owner verifies auth, the
//! catalog term, protected Git and payload access before replying; a failed
//! probe is an error. The findings below name each remaining check, and any
//! failed finding makes the command exit 1.
use super::{environment, plan, selected, workers};
use serde::Serialize;
use std::{fs, path::Path};
use tl_api::Resources;
use tl_core::{Result, invalid, runtime};

const MIN_FREE_DISK: u64 = 1 << 30;

#[derive(Serialize, PartialEq, PartialOrd)]
#[serde(rename_all = "lowercase")]
enum Level {
    Ok,
    Warn,
    Fail,
}

#[derive(Serialize)]
struct Check {
    name: &'static str,
    status: Level,
    detail: String,
}

fn check(name: &'static str, status: Level, detail: String) -> Check {
    Check { name, status, detail }
}

/// Headroom below 1 GiB cannot hold a single spilled page set. Warn
/// below 10% of a known local volume.
fn headroom(free: u64, total: Option<u64>) -> Check {
    let level = match free < MIN_FREE_DISK {
        true => Level::Fail,
        false if total.is_some_and(|t| free.saturating_mul(10) < t) => Level::Warn,
        false => Level::Ok,
    };
    check("disk_headroom", level, format!("{free} bytes free"))
}

fn findings(state: &Resources, hosted: Option<&str>) -> Vec<Check> {
    let mut checks = vec![check(
        "catalog",
        Level::Ok,
        format!("owner term {}, {} active runs", state.health.owner_term, state.health.active_runs),
    )];
    if let Some(info) = &state.recovery {
        checks.push(check("protected_git", Level::Ok, format!("{} refs verified", info.protected_git_refs)));
        checks.push(if info.synchronous_replication {
            check("replication", Level::Ok, "PostgreSQL with synchronous replication".into())
        } else {
            check("replication", Level::Warn, "SQLite with local durability".into())
        });
        checks.push(match &info.last_verified_export {
            Some(mark) => check("backup", Level::Ok, format!("last verified export {mark}")),
            None => check("backup", Level::Warn, "no verified export".into()),
        });
        checks.push(match info.longest_stall_ms {
            Some(age) => check(
                "stale_commits",
                Level::Warn,
                format!(
                    "STALL DETECTED in {} runs, longest {} s without a commit",
                    info.stalled_runs,
                    age / 1000
                ),
            ),
            None => check("stale_commits", Level::Ok, "every active run committed within 60 s".into()),
        });
    }
    if let Some(url) = hosted {
        checks.push(check("tls", Level::Ok, format!("{url} authenticated over HTTPS or a pinned loopback")));
    }
    if state.nodes.is_empty() {
        checks.push(check("workers", Level::Warn, "no execution node is connected".into()));
    }
    for (id, node) in &state.nodes {
        let usage = &node.usage;
        if hosted.is_some() {
            checks.push(headroom(usage.free_disk_bytes, None));
        }
        if let Some(us) = usage.throttled_us.filter(|&t| t > 0) {
            checks.push(check("cgroup_throttling", Level::Warn, format!("worker {id} throttled {us} µs")));
        }
        checks.push(match &usage.build_cache {
            None => check("orphaned_caches", Level::Warn, format!("worker {id} cache inventory unavailable")),
            Some(cache) if cache.invalid_references > 0 => check(
                "orphaned_caches",
                Level::Fail,
                format!("worker {id} has {} invalid build references", cache.invalid_references),
            ),
            Some(cache) if !cache.complete || cache.orphaned > 0 || cache.missing_binaries > 0 => check(
                "orphaned_caches",
                Level::Warn,
                format!(
                    "worker {id}: {} unreferenced ({} bytes), {} missing{}",
                    cache.orphaned,
                    cache.orphaned_bytes,
                    cache.missing_binaries,
                    if cache.complete { "" } else { ", scan incomplete" }
                ),
            ),
            Some(cache) => {
                check("orphaned_caches", Level::Ok, format!("worker {id}: {} binaries", cache.binaries))
            }
        });
    }
    checks
}

/// The local host inherits this process's cgroup. Hosted nodes report
/// their effective limits as slots and throttling instead.
fn cgroup() -> Check {
    let read = |file: &str| fs::read_to_string(Path::new("/sys/fs/cgroup").join(file)).ok();
    match (read("cpu.max"), read("memory.max")) {
        (Some(cpu), Some(memory)) => {
            check("cgroup_limits", Level::Ok, format!("cpu.max {} memory.max {}", cpu.trim(), memory.trim()))
        }
        _ => check("cgroup_limits", Level::Warn, "cgroup v2 limits unavailable".into()),
    }
}

pub(crate) fn doctor(store: Option<String>, branch: Option<String>, json: bool) -> Result<u8> {
    let (store, root, branch) = selected(store, branch)?;
    let dir = store.as_path();
    let state = plan::submit(dir, &root, |session| async move { session.doctor(dir, branch).await })?;
    let alias = dir.to_str().filter(|s| s.contains(':'));
    let mut checks = findings(&state, alias);
    let mut summary = serde_json::json!({"catalog":dir,"resources":state,"write_tested":false});
    if alias.is_none() {
        let disk = rustix::fs::statvfs(dir).map_err(runtime)?;
        let free = disk.f_bavail.saturating_mul(disk.f_frsize);
        checks.push(headroom(free, Some(disk.f_blocks.saturating_mul(disk.f_frsize))));
        checks.push(cgroup());
        let bucket = environment("TL_R2_BUCKET")?;
        if bucket.is_none() {
            let objects = dir.join("objects");
            if !fs::symlink_metadata(&objects).map_err(runtime)?.is_dir() {
                return Err(invalid("invalid local payload directory"));
            }
            fs::read_dir(objects).map_err(runtime)?;
        }
        let detail = match &bucket {
            Some(name) => format!("R2 bucket {name} accepted a scoped list request, writes untested"),
            None => "local payload directory is readable".into(),
        };
        checks.push(check("payload_access", Level::Ok, detail));
        summary["provider"] = serde_json::json!(if bucket.is_some() { "r2" } else { "local" });
        summary["bucket"] = serde_json::json!(bucket);
        summary["free_disk_bytes"] = serde_json::json!(free);
    } else {
        checks.push(check("payload_access", Level::Ok, "owner verified scoped payload access".into()));
    }
    let failed = checks.iter().any(|c| c.status == Level::Fail);
    crate::tools::emit(|out| {
        if json {
            summary["checks"] = serde_json::json!(checks);
            summary["ok"] = serde_json::json!(!failed);
            return writeln!(out, "{summary}");
        }
        for c in &checks {
            let level = match c.status {
                Level::Ok => "ok  ",
                Level::Warn => "warn",
                Level::Fail => "FAIL",
            };
            writeln!(out, "{level}  {:<18} {}", c.name, c.detail)?;
        }
        workers(out, &state.nodes)?;
        writeln!(out, "{} of {} worker slots free", state.available_slots, state.execution_slots)
    })?;
    Ok(u8::from(failed))
}
