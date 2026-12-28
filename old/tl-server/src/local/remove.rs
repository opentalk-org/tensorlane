//! Remove everything Tensorlane stores for one local project: the catalog
//! (refs, runs, commits, logs, value indexes) and the payloads under its
//! store directory. Git, sources and the user's secrets are never touched.
//!
//! Crash safety: under `host.lock`, a durable `retired` marker is written
//! first, then the catalog is renamed aside, so no reader or older build can
//! open half a store. Everything but `host.lock`, `.gitignore` and the marker
//! is deleted, and the marker goes last. Whoever takes `host.lock` next
//! (`acquire`) finishes an interrupted removal before opening anything, and
//! the directory then reads as a store that does not exist yet.
//!
//! Payloads in R2 go first: the store is retired in its catalog, which then
//! holds the purge cursor, and is purged before the local catalog goes. An
//! interrupted purge resumes on the next `tl store rm`. A catalog the purge
//! emptied (`Standing::Purged`) is discarded by the next `acquire`.
use super::acquire;
use rustix::process::geteuid;
use std::{
    fs::{self, File},
    io::{self, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::Duration,
};
use tl_api::{Consumer, RemovalPreview};
use tl_core::{Result, invalid, runtime};
use tl_storage::{Provider, R2};
use tl_store::{Retired, Standing, Store};

/// Present while a removal is under way or was interrupted.
const MARKER: &str = "retired";
/// The catalog's name once a removal has started.
const ASIDE: &str = "catalog.retired";
/// Entries a removed store keeps: they are what a fresh store starts with.
const KEPT: [&str; 3] = ["host.lock", ".gitignore", MARKER];
/// How long removal waits for an owner that agreed to step down.
const STEP_DOWN: Duration = Duration::from_secs(30);

pub(crate) fn retired(root: &Path) -> bool {
    root.join(MARKER).exists()
}

/// What removal would delete, read without taking ownership. None when the
/// directory holds no store, including one whose removal already started.
pub fn preview(root: &Path, project: &str, consumers: Vec<Consumer>) -> Result<Option<RemovalPreview>> {
    if retired(root) {
        return Ok(None);
    }
    let Some(census) = tl_store::store_census(root)? else { return Ok(None) };
    let (bytes, files) = footprint(root)?;
    let live = owner_live(root)?;
    let (active_runs, active_count) =
        if live { (census.active, census.active_count) } else { (Vec::new(), 0) };
    Ok(Some(RemovalPreview {
        project: project.into(),
        store: root.display().to_string(),
        store_id: census.store.0,
        bytes,
        files,
        runs: census.runs,
        branches: census.branches,
        commits: census.commits,
        live,
        active_runs,
        active_count,
        consumers,
        bucket: census.bucket,
        token: census.token,
    }))
}

/// Consumers of `project` in a dependency map of local projects.
pub fn consumers(map: &tl_coord::DependencyMap, project: &str) -> Vec<Consumer> {
    let pins = map.edges.iter().filter(|e| e.to.as_deref() == Some(project) && e.from != project);
    pins.map(|e| Consumer { project: e.from.clone(), alias: e.alias.clone(), kind: e.kind.into() }).collect()
}

/// The preview `tl store rm` shows: consumers come from the dependency map
/// of `scan`, the projects found next to this checkout (name, root).
pub fn preview_checkout(
    root: &Path,
    checkout: &Path,
    project: &str,
    scan: Vec<(String, PathBuf)>,
) -> Result<Option<RemovalPreview>> {
    let checkout = checkout.canonicalize().map_err(runtime)?;
    let scan: Vec<_> = scan.into_iter().map(|(name, root)| tl_coord::ScannedProject { name, root }).collect();
    let found = scan.iter().find(|p| p.root.canonicalize().is_ok_and(|r| r == checkout));
    let consumers = match found {
        Some(me) => consumers(&tl_coord::dependency_map(&scan), &me.name),
        None => Vec::new(),
    };
    preview(root, project, consumers)
}

/// Take ownership of an idle store and remove it, provided it is still the
/// store `expected` previewed. A live owner must already have agreed to step
/// down; its lock is waited for while it drains.
pub fn remove(root: &Path, expected: &RemovalPreview) -> Result<()> {
    let deadline = std::time::Instant::now() + STEP_DOWN;
    let lock = loop {
        match acquire(root)? {
            Some(lock) => break lock,
            None if std::time::Instant::now() < deadline => std::thread::sleep(Duration::from_millis(50)),
            None => return Err(invalid("another tl process owns this store; stop it or retry")),
        }
    };
    remove_locked(root, &lock, expected)
}

/// With `host.lock` held: recheck the preview, purge payloads in R2, then
/// delete the local store.
pub(crate) fn remove_locked(root: &Path, _lock: &File, expected: &RemovalPreview) -> Result<()> {
    let census =
        tl_store::store_census(root)?.ok_or_else(|| invalid("this project has no local store yet"))?;
    if census.token != expected.token || census.store.0 != expected.store_id {
        return Err(invalid(
            "the store changed since the preview (a run, commit or branch move); preview again",
        ));
    }
    if census.bucket.is_some() {
        purge_bucket(root, census.retired)?;
    }
    discard(root, &census.store.0)
}

/// Retire the catalog (unless an interrupted removal already did) and purge
/// its prefix in R2, waiting out the grant quiet period. The bucket and
/// credentials are the payload profile's, as the local host opens them;
/// `attach` refuses a catalog whose payload location differs.
fn purge_bucket(root: &Path, already_retired: bool) -> Result<()> {
    let objects = Provider::R2(Box::new(R2::open(tl_storage::OWNER_REQUESTS, 64 << 20)?));
    let catalog = root.join("catalog");
    let retired = if already_retired {
        Retired::open(&catalog, objects)?
    } else {
        Store::open(&catalog, objects)?.retire(crate::retirement::now_s()?, false)?
    };
    let waiting = |record: &tl_store::StoreRetirement, at| match crate::retirement::waiting_line(record, at) {
        Ok(line) => eprintln!("{line} Interrupted, `tl store rm` resumes it."),
        Err(error) => eprintln!("{error}"),
    };
    crate::retirement::drive_blocking(retired, waiting).map(drop)
}

/// Delete the local store, crash-safely: the durable marker, then the
/// catalog renamed aside, then everything else.
pub(crate) fn discard(root: &Path, store_id: &str) -> Result<()> {
    let mut marker = File::create_new(root.join(MARKER)).map_err(runtime)?;
    marker.write_all(store_id.as_bytes()).map_err(runtime)?;
    marker.sync_all().map_err(runtime)?;
    sync_dir(root)?;
    match fs::rename(root.join("catalog"), root.join(ASIDE)) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(runtime(e)),
    }
    sync_dir(root)?;
    finish(root)
}

/// Finish an interrupted removal. The caller holds `host.lock`. A SQLite
/// catalog without an owner fence holds nothing durable: its purge erased
/// the rows, or its creation never committed.
pub(crate) fn resume(root: &Path) -> Result<()> {
    if retired(root) {
        return finish(root);
    }
    let catalog = root.join("catalog");
    if !catalog.join("postgres").exists() && tl_store::store_standing(&catalog, None)? == Standing::Purged {
        return discard(root, "purged");
    }
    Ok(())
}

fn finish(root: &Path) -> Result<()> {
    // Payloads first, so the catalog, still aside, names what was there.
    let mut entries: Vec<PathBuf> = Vec::new();
    for entry in fs::read_dir(root).map_err(runtime)? {
        let entry = entry.map_err(runtime)?;
        if !KEPT.iter().any(|kept| entry.file_name() == *kept) {
            entries.push(entry.path());
        }
    }
    entries.sort_by_key(|path| path.ends_with(ASIDE));
    for path in entries {
        let meta = fs::symlink_metadata(&path).map_err(runtime)?;
        let removed = if meta.is_dir() { fs::remove_dir_all(&path) } else { fs::remove_file(&path) };
        match removed {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(runtime(format!("removing {}: {e}", path.display()))),
        }
    }
    sync_dir(root)?;
    fs::remove_file(root.join(MARKER)).map_err(runtime)?;
    sync_dir(root)
}

/// Whether a process (possibly this one) holds `host.lock`.
fn owner_live(root: &Path) -> Result<bool> {
    use std::os::unix::fs::OpenOptionsExt;
    let flags = rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK;
    let file = match File::options().read(true).custom_flags(flags.bits() as i32).open(root.join("host.lock"))
    {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(runtime(e)),
    };
    match file.try_lock_shared() {
        Ok(()) => Ok(false),
        Err(fs::TryLockError::WouldBlock) => Ok(true),
        Err(fs::TryLockError::Error(e)) => Err(runtime(e)),
    }
}

fn sync_dir(root: &Path) -> Result<()> {
    File::open(root).and_then(|dir| dir.sync_all()).map_err(runtime)
}

/// Bytes and files below the store directory, never following links.
fn footprint(root: &Path) -> Result<(u64, u64)> {
    let uid = geteuid().as_raw();
    let (mut bytes, mut files) = (0u64, 0u64);
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(&dir).map_err(runtime)? {
            let entry = entry.map_err(runtime)?;
            let meta = match entry.metadata() {
                Ok(meta) => meta,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(runtime(e)),
            };
            if meta.uid() != uid {
                return Err(invalid(format!("{} is not owned by this user", entry.path().display())));
            }
            if meta.is_dir() {
                pending.push(entry.path());
            } else {
                bytes = bytes.saturating_add(meta.len());
                files += 1;
            }
        }
    }
    Ok((bytes, files))
}
