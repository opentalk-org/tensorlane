//! Are this machine and the selected project usable? A store that does not answer is an error. The findings below
//! name every other check, and one that failed makes the command exit 1.
use std::{path::Path, sync::Arc};

use serde::Serialize;
use serde_json::{Value, json};
use tl_api::Resources;
use tl_core::{Result, invalid, runtime};

use crate::{
    LocalHost,
    output::{emit, workers},
    place,
    settings::{Location, Selected, environment, file, selected},
};

mod system;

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

/// With `elsewhere` the store is not on a disk of this machine, which has a check of its own.
fn findings(state: &Resources, elsewhere: bool) -> Vec<Check> {
    let mut checks = vec![check("store", Level::Ok, format!("{} active runs", state.health.active_runs))];
    let stalls = state.recovery.as_ref().map(|info| (info.stalled_runs, info.longest_stall_ms));
    let (level, detail) = match stalls {
        None => (Level::Untested, "the store does not report when its runs last committed".into()),
        Some((_, None)) => (Level::Ok, "every active run committed within 60 s".into()),
        Some((runs, Some(age))) => {
            (Level::Warn, format!("{runs} runs, longest {} s without a commit", age / 1000))
        }
    };
    checks.push(check("stale_commits", level, detail));
    if state.nodes.is_empty() {
        checks.push(check("workers", Level::Warn, "no execution node is connected".into()));
    }
    for (id, node) in &state.nodes {
        let usage = &node.usage;
        if elsewhere {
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

/// Whether there is something to open: a store that somebody chose or used before, or a project that may have one.
fn has_project(selected: &Selected) -> bool {
    let Location::Local(store) = &selected.location else { return true };
    selected.root.join("tl.toml").is_file() || store.join("store.toml").is_file()
}

/// Write an object that nobody else has, and delete it. `put` says whether it made the object, `get` reads it.
async fn probe(
    sent: &[u8],
    put: impl Future<Output = Result<bool>>,
    get: impl Future<Output = Result<Option<impl AsRef<[u8]>>>>,
    delete: impl Future<Output = Result<u64>>,
) -> Result<()> {
    let made = put.await;
    // After a lost reply, an error or an object that was there before can still be this write. Only the content tells.
    let ours = match &made {
        Ok(true) => Ok(true),
        _ => get.await.map(|found| found.is_some_and(|found| found.as_ref() == sent)),
    };
    let deleted = if matches!(ours, Ok(true)) { delete.await.map(drop) } else { Ok(()) };
    if let Err(error) = made {
        let left = if ours.is_err() || deleted.is_err() { ", and the object may be left" } else { "" };
        return Err(error.context(&format!("cannot write{left}")));
    }
    if !ours.map_err(|error| error.context("cannot read what was written"))? {
        return Err(invalid("another object is in the way, which stays"));
    }
    deleted.map_err(|error| error.context("cannot delete what was written"))
}

/// Try the storage of a store that this machine opens by itself.
async fn write(host: &Arc<dyn LocalHost>, selected: &Selected) -> Result<()> {
    let objects = host.open(&selected.local("the write test")?).await?.engine.stores().objects();
    let id = uuid::Uuid::new_v4();
    let (key, sent) = (format!(".doctor-probe-{id}"), format!("tl-doctor-probe-{id}"));
    let put = async { Ok(objects.put_if_absent(&key, sent.clone().into()).await?.is_some()) };
    let get = async { Ok(objects.get(&key).await?.map(|(found, _)| found)) };
    let delete = objects.delete_batch(std::slice::from_ref(&key));
    probe(sent.as_bytes(), put, get, delete).await.map_err(|error| error.context(&key))
}

/// Free and total bytes where the store is, or would be.
fn disk(store: &Path) -> Result<(u64, u64)> {
    let existing = store.ancestors().find(|path| path.exists()).unwrap_or(Path::new("."));
    let disk = rustix::fs::statvfs(existing).map_err(runtime)?;
    Ok((disk.f_bavail.saturating_mul(disk.f_frsize), disk.f_blocks.saturating_mul(disk.f_frsize)))
}

/// What this machine can do with the data of an open store, which is in `bucket` or a directory.
async fn payloads(
    host: &Arc<dyn LocalHost>,
    selected: &Selected,
    bucket: Option<&str>,
    write_test: bool,
    summary: &mut Value,
) -> Vec<Check> {
    let detail = match bucket {
        Some(place) if write_test => format!("{place} answered"),
        Some(place) => format!("{place} answered, writes untested"),
        None => "the store directory is readable".into(),
    };
    let mut checks = vec![system::cgroup(), check("payload_access", Level::Ok, detail)];
    if write_test {
        let tried = write(host, selected).await;
        summary["write_tested"] = json!(tried.is_ok());
        let (level, said) = match tried {
            Ok(()) => (Level::Ok, "wrote and deleted an object".into()),
            Err(error) => (Level::Fail, error.to_string()),
        };
        checks.push(check("write_access", level, said));
    }
    checks
}

/// What is specific to the selected project, added to `summary`.
async fn project(
    host: &Arc<dyn LocalHost>,
    selected: &Selected,
    write_test: bool,
    summary: &mut Value,
) -> Result<(Resources, Vec<Check>)> {
    let place = place::open(selected, host).await?;
    let state = place.resources().await?;
    let mut checks = findings(&state, !matches!(selected.location, Location::Local(_)));
    match &selected.location {
        Location::Local(store) => {
            let (free, total) = disk(store)?;
            checks.push(headroom(free, Some(total)));
            // However somebody named the bucket, the directory remembers it.
            let header = file(&store.join("store.toml"))?;
            let bucket = header.get("bucket").and_then(toml::Value::as_str);
            summary["store"] = json!(store);
            let name = bucket.and_then(|url| url.split("://").nth(1)?.split('/').next());
            summary["bucket"] = json!(name);
            summary["free_disk_bytes"] = json!(free);
            checks.extend(payloads(host, selected, bucket, write_test, summary).await);
        }
        Location::Bucket(name) => {
            let bucket = format!("bucket:{name}");
            summary["store"] = json!(bucket);
            checks.extend(payloads(host, selected, Some(&bucket), write_test, summary).await);
        }
        Location::Remote { alias, project } => {
            let url = crate::auth::remote(alias)?.url;
            checks.push(check("connection", Level::Ok, format!("{url} took the credential")));
            if write_test {
                let detail = "only the server writes to its storage, run this test there";
                checks.push(check("write_access", Level::Untested, detail.into()));
            }
            summary["store"] = json!(format!("{alias}:{project}"));
        }
    }
    checks.push(secrets(place.sealed().await));
    Ok((state, checks))
}

/// Outside a project this looks at the machine only, and creates nothing.
pub(crate) async fn doctor(
    host: &Arc<dyn LocalHost>,
    (store, branch): (Option<String>, Option<String>),
    write_test: bool,
    json: bool,
) -> Result<u8> {
    let chosen = store.is_some() || environment("TL_STORE")?.is_some();
    let selected = selected(store, branch)?;
    let mut summary = json!({ "resources": null, "store": null, "write_tested": false });
    let mut checks = system::checks(&selected.root).await?;
    let mut state = None;
    if chosen || has_project(&selected) {
        let (resources, found) = project(host, &selected, write_test, &mut summary).await?;
        summary["resources"] = json!(resources);
        checks.extend(found);
        state = Some(resources);
    } else {
        let detail = "no tl.toml here, so no store was looked at: start one with tl init, or use --store";
        checks.push(check("project", Level::Untested, detail.into()));
        if write_test {
            let detail = "--write-test needs a project or --store, so nothing was written";
            checks.push(check("write_access", Level::Untested, detail.into()));
        }
    }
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
        let Some(state) = &state else { return Ok(()) };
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

    /// What `probe` says, and whether it deletes.
    async fn tried(put: Result<bool>, found: Result<Option<&str>>) -> (Result<()>, bool) {
        let mut deleted = false;
        let delete = async {
            deleted = true;
            Ok(1)
        };
        let said = probe(b"ours", async { put }, async { found }, delete).await;
        (said, deleted)
    }

    #[tokio::test]
    async fn the_write_test_deletes_only_what_it_wrote() {
        let lost = || Err(runtime("the reply was lost"));
        assert!(matches!(tried(Ok(true), lost().map(|()| None)).await, (Ok(()), true)), "nobody reads it");
        assert!(
            matches!(tried(Ok(false), Ok(Some("ours"))).await, (Ok(()), true)),
            "only the reply was lost"
        );
        for found in [Some("theirs"), None] {
            assert!(matches!(tried(Ok(false), Ok(found)).await, (Err(_), false)), "{found:?}");
            assert!(matches!(tried(lost().map(|()| true), Ok(found)).await, (Err(_), false)), "{found:?}");
        }
        assert!(matches!(tried(lost().map(|()| true), Ok(Some("ours"))).await, (Err(_), true)));
        let (said, deleted) = tried(lost().map(|()| true), lost().map(|()| None)).await;
        assert!(said.unwrap_err().to_string().contains("may be left") && !deleted);
    }
}
