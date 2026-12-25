//! Removing a hosted project's data (`Operation::Remove`). It retires the
//! store once `confirm` is the project's name and `token` the preview's.
//! Retirement advances the owner fence, so every session, lease and grant of
//! the store is stale at once and no owner term is issued again. The R2 prefix
//! is then purged in the background, and the local store directory goes last. A server restarted mid-purge finishes
//! it before serving the project (`resume`). `force` drops backup exports'
//! claim on the payloads; the exported backups themselves are never touched.
use super::Hosted;
use crate::{local::remove, retirement};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tl_api::{Removal, RemovalPreview};
use tl_coord::Project;
use tl_core::{Result, invalid, runtime};
use tl_run::Caller;
use tl_storage::Provider;
use tl_store::{Retired, Standing, StoreRetirement, Usage};

/// The removal of one hosted project, shared with its purge task.
pub(crate) struct Purge {
    /// The store directory: catalog binding, `host.lock`.
    root: PathBuf,
    phase: Mutex<Phase>,
}

#[derive(Clone, serde::Serialize)]
#[serde(tag = "state", rename_all = "lowercase")]
enum Phase {
    Serving,
    Removing { objects: u64, bytes: u64 },
    Removed { objects: u64, bytes: u64 },
    Failed { error: String },
}

impl Purge {
    pub(crate) fn new(root: PathBuf) -> Arc<Self> {
        Arc::new(Purge { root, phase: Mutex::new(Phase::Serving) })
    }

    fn phase(&self) -> Phase {
        self.phase.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn set(&self, phase: Phase) {
        *self.phase.lock().unwrap_or_else(|e| e.into_inner()) = phase;
    }

    /// Whether the project still serves sessions and Workbench routes.
    pub(crate) fn serving(&self) -> bool {
        matches!(self.phase(), Phase::Serving)
    }

    /// The listing's view of a project being or already removed.
    pub(crate) fn listing(&self) -> Option<Value> {
        let phase = self.phase();
        (!matches!(phase, Phase::Serving)).then(|| json!(phase))
    }
}

/// Before a project is opened: finish a removal a crash interrupted, with
/// the store's `host.lock` held. Afterwards the directory holds no store,
/// and opening it creates a fresh one.
pub(crate) async fn resume(
    name: &str,
    root: &Path,
    objects: impl FnOnce() -> Result<Provider>,
    postgres: Option<&tl_store::PostgresConfig>,
) -> Result<()> {
    let catalog = root.join("catalog");
    match tl_store::store_standing(&catalog, postgres)? {
        Standing::Absent | Standing::Live => return Ok(()),
        Standing::Purged => {}
        Standing::Retired => {
            let retired = match postgres {
                Some(cfg) if catalog.join("postgres").exists() => {
                    Retired::open_postgres(&catalog, objects()?, cfg)?
                }
                _ => Retired::open(&catalog, objects()?)?,
            };
            let record = retirement::drive(&retired, |record, at| log(name, record, at)).await?;
            eprintln!("{name}: removed {} payload objects ({} bytes)", record.objects, record.bytes);
        }
    }
    let root = root.to_owned();
    tokio::task::spawn_blocking(move || remove::discard(&root, "purged")).await.map_err(runtime)?
}

fn log(name: &str, record: &StoreRetirement, at: u64) {
    match retirement::waiting_line(record, at) {
        Ok(line) => eprintln!("{name}: {line}"),
        Err(error) => eprintln!("{name}: {error}"),
    }
}

pub(crate) async fn answer(
    name: &str,
    host: &Hosted,
    caller: &Caller,
    request: &Removal,
) -> Result<RemovalPreview> {
    match request.confirmed()? {
        None => preview(name, &host.project, caller).await,
        Some((confirm, token)) => retire(name, host, caller, confirm, token, request.force).await,
    }
}

/// What removal deletes, from the owner's own catalog: payload objects and
/// bytes by its accounting, runs, branches and commits.
async fn preview(name: &str, project: &Project<Provider>, caller: &Caller) -> Result<RemovalPreview> {
    let queries = project.health(caller)?.borrow().active_queries;
    let store = project.catalog().clone();
    let (census, footprint) =
        tokio::task::spawn_blocking(move || Ok::<_, tl_core::Error>((store.census()?, store.footprint()?)))
            .await
            .map_err(runtime)??;
    let objects = footprint.kinds.values().chain([&footprint.retired]);
    let (files, bytes) = objects.fold((0u64, 0u64), |(n, b), o| (n + o.count, b.saturating_add(o.bytes)));
    if queries != 0 {
        return Err(invalid(format!("{name} is busy with {queries} active queries; retry once they finish")));
    }
    Ok(RemovalPreview {
        project: name.into(),
        store: name.into(),
        store_id: census.store.0,
        bytes,
        files,
        runs: census.runs,
        branches: census.branches,
        commits: census.commits,
        live: true,
        active_runs: census.active,
        active_count: census.active_count,
        consumers: Vec::new(),
        bucket: census.bucket,
        token: census.token,
    })
}

async fn retire(
    name: &str,
    host: &Hosted,
    caller: &Caller,
    confirm: &str,
    token: &str,
    force: bool,
) -> Result<RemovalPreview> {
    if confirm != name {
        return Err(invalid(format!("type {name} to confirm; nothing was removed")));
    }
    let preview = preview(name, &host.project, caller).await?;
    if preview.token != token {
        return Err(invalid(
            "the store changed since the preview (a run, commit or branch move); preview again",
        ));
    }
    preview.check_idle()?;
    let removal = host.removal.clone();
    {
        let mut phase = removal.phase.lock().unwrap_or_else(|e| e.into_inner());
        if !matches!(*phase, Phase::Serving) {
            return Err(invalid(format!("{name} is already being removed")));
        }
        *phase = Phase::Removing { objects: 0, bytes: 0 };
    }
    let store = host.project.catalog().clone();
    let now = retirement::now_s()?;
    let retired =
        match tokio::task::spawn_blocking(move || store.retire(now, force)).await.map_err(runtime)? {
            Ok(retired) => retired,
            Err(error) => {
                removal.set(Phase::Serving);
                return Err(error);
            }
        };
    let (name, store_id) = (name.to_owned(), preview.store_id.clone());
    tokio::spawn(async move {
        let progress = |record: &StoreRetirement, at| {
            removal.set(Phase::Removing { objects: record.objects, bytes: record.bytes });
            log(&name, record, at);
        };
        let purged = retirement::drive(&retired, progress).await;
        drop(retired);
        let root = removal.root.clone();
        let done = match purged {
            Ok(record) => tokio::task::spawn_blocking(move || remove::discard(&root, &store_id))
                .await
                .map_err(runtime)
                .and_then(|r| r)
                .map(|()| record),
            Err(error) => Err(error),
        };
        removal.set(match done {
            Ok(record) => Phase::Removed { objects: record.objects, bytes: record.bytes },
            Err(error) => {
                eprintln!("{name}: removal stopped, a restart resumes it: {error}");
                Phase::Failed { error: error.to_string() }
            }
        });
    });
    Ok(preview)
}
