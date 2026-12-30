//! Is the selected project usable? A store that does not answer is an error. The findings below name every
//! other check, and one that failed makes the command exit 1.
use std::{
    fs,
    path::{Path, PathBuf},
};

use serde::Serialize;
use serde_json::json;
use tl_api::Resources;
use tl_core::{Result, runtime};

use crate::{
    output::{emit, workers},
    place::Place,
    settings::{Location, Selected, environment},
};

/// Less cannot hold a single spilled page set.
const MIN_FREE_DISK: u64 = 1 << 30;

#[derive(Serialize, PartialEq, PartialOrd)]
#[serde(rename_all = "lowercase")]
enum Level {
    Ok,
    /// Nobody looked.
    Untested,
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

/// Warn below 10% of a known local volume.
fn headroom(free: u64, total: Option<u64>) -> Check {
    let level = match free < MIN_FREE_DISK {
        true => Level::Fail,
        false if total.is_some_and(|t| free.saturating_mul(10) < t) => Level::Warn,
        false => Level::Ok,
    };
    check("disk_headroom", level, format!("{free} bytes free"))
}

/// `opened` counts the secrets, and those of them that do not open. The names stay out of the report.
fn secrets(opened: Result<Option<(usize, usize)>>) -> Check {
    let (level, detail) = match opened {
        Ok(None) => (Level::Untested, "only the server can open them".into()),
        Ok(Some((0, _))) => (Level::Ok, "there are none".into()),
        Ok(Some((all, 0))) => (Level::Ok, format!("the key opened all {all}")),
        Ok(Some((all, sealed))) => {
            let help = "bring back the key they were set with, or set them again with tl secret set";
            (Level::Fail, format!("{sealed} of {all} do not open: {help}"))
        }
        // The error can name a secret, or quote what is in the way.
        Err(error) => (Level::Fail, format!("they cannot be read ({}): tl secret ls says why", error.code())),
    };
    check("secrets", level, detail)
}

fn findings(state: &Resources, remote: bool) -> Vec<Check> {
    let mut checks = vec![check("store", Level::Ok, format!("{} active runs", state.health.active_runs))];
    if let Some(info) = &state.recovery {
        checks.push(match info.longest_stall_ms {
            Some(age) => {
                let detail = format!("{} runs, longest {} s without a commit", info.stalled_runs, age / 1000);
                check("stale_commits", Level::Warn, detail)
            }
            None => check("stale_commits", Level::Ok, "every active run committed within 60 s".into()),
        });
    } else {
        let detail = "the store does not report when its runs last committed";
        checks.push(check("stale_commits", Level::Untested, detail.into()));
    }
    if state.nodes.is_empty() {
        checks.push(check("workers", Level::Warn, "no execution node is connected".into()));
    }
    for (id, node) in &state.nodes {
        let usage = &node.usage;
        if remote {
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

/// The directory of a cgroup v2 below `root`, from `/proc/self/cgroup`. A container may see only the root of its
/// own, where the limits are then.
fn cgroup_dir(root: &Path, membership: &str) -> PathBuf {
    let own = membership.lines().find_map(|line| line.strip_prefix("0::/"));
    own.map(|own| root.join(own)).filter(|dir| dir.join("memory.max").exists()).unwrap_or(root.to_owned())
}

/// Local work inherits the cgroup of this process. Other nodes report their limits as slots and throttling.
fn cgroup() -> Check {
    let membership = fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    let dir = cgroup_dir(Path::new("/sys/fs/cgroup"), &membership);
    let read = |file: &str| fs::read_to_string(dir.join(file)).ok();
    match (read("cpu.max"), read("memory.max")) {
        (Some(cpu), Some(memory)) => {
            check("cgroup_limits", Level::Ok, format!("cpu.max {} memory.max {}", cpu.trim(), memory.trim()))
        }
        _ => check("cgroup_limits", Level::Warn, "cgroup v2 limits unavailable".into()),
    }
}

/// Free and total bytes where the store is, or would be.
fn disk(store: &Path) -> Result<(u64, u64)> {
    let existing = store.ancestors().find(|path| path.exists()).unwrap_or(Path::new("."));
    let disk = rustix::fs::statvfs(existing).map_err(runtime)?;
    Ok((disk.f_bavail.saturating_mul(disk.f_frsize), disk.f_blocks.saturating_mul(disk.f_frsize)))
}

pub(crate) async fn doctor(place: &dyn Place, selected: &Selected, json: bool) -> Result<u8> {
    let state = place.resources().await?;
    let mut checks = findings(&state, matches!(selected.location, Location::Remote { .. }));
    let mut summary = json!({ "resources": state, "write_tested": false });
    match &selected.location {
        Location::Local(store) => {
            let (free, total) = disk(store)?;
            checks.push(headroom(free, Some(total)));
            checks.push(cgroup());
            let bucket = environment("TL_R2_BUCKET")?;
            let detail = match &bucket {
                Some(name) => format!("R2 bucket {name} answered, writes untested"),
                None => "the store directory is readable".into(),
            };
            checks.push(check("payload_access", Level::Ok, detail));
            summary["store"] = json!(store);
            summary["bucket"] = json!(bucket);
            summary["free_disk_bytes"] = json!(free);
        }
        Location::Remote { alias, project } => {
            let url = crate::auth::remote(alias)?.url;
            checks.push(check("connection", Level::Ok, format!("{url} took the credential")));
            summary["store"] = json!(format!("{alias}:{project}"));
        }
    }
    checks.push(secrets(place.sealed().await));
    let failed = checks.iter().any(|check| check.status == Level::Fail);
    summary["checks"] = json!(checks);
    summary["ok"] = json!(!failed);
    emit(|out| {
        if json {
            return writeln!(out, "{summary}");
        }
        for check in &checks {
            let level = match check.status {
                Level::Ok => "ok      ",
                Level::Untested => "untested",
                Level::Warn => "warn    ",
                Level::Fail => "FAIL    ",
            };
            writeln!(out, "{level}  {:<18} {}", check.name, check.detail)?;
        }
        workers(out, &state.nodes)?;
        writeln!(out, "{} of {} worker slots free", state.available_slots, state.execution_slots)
    })?;
    Ok(u8::from(failed))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_report_has_no_details_of_secrets_that_cannot_be_read() {
        let found = secrets(Err(tl_core::Error::PermissionDenied("BILLING_KEY at /home/me/key".into())));
        assert!(found.status == Level::Fail && found.detail.contains("PermissionDenied"), "{}", found.detail);
        assert!(!found.detail.contains("BILLING_KEY") && !found.detail.contains("/home"), "{}", found.detail);
    }

    #[test]
    fn limits_come_from_the_cgroup_of_this_process() {
        let root = tempfile::tempdir().unwrap();
        let own = root.path().join("user.slice/tl.scope");
        fs::create_dir_all(&own).unwrap();
        let membership = "1:name=systemd:/other\n0::/user.slice/tl.scope\n";
        assert_eq!(cgroup_dir(root.path(), membership), root.path(), "it says nothing about limits");
        fs::write(own.join("memory.max"), "1024\n").unwrap();
        assert_eq!(cgroup_dir(root.path(), membership), own);
        assert_eq!(cgroup_dir(root.path(), ""), root.path());
    }
}
