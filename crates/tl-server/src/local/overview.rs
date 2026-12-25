//! The projects overview of a multi-project Workbench: one row per scanned
//! project, read from its catalog by a peek (`tl_store::peek_branch`), never
//! by opening an owner. Listing so stays free of locks and writes, and owners
//! still start only when a project is opened.
//!
//! Each project caches its last row under a stamp of its catalog files. An
//! unchanged stamp answers without opening SQLite; an unchanged head reuses
//! the head commit's facts and the measured storage size.
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::UNIX_EPOCH,
};
use tl_core::{Map, Result};
use tl_run::CommitId;
use tl_store::{BranchPeek, HeadPeek, RunPhase, peek_branch};

/// Payload files counted per store before the size is reported as a bound.
const SIZE_FILES: usize = 1 << 20;

/// What a listing passes for one project with a local store.
pub(crate) struct Probe {
    pub name: String,
    pub store: PathBuf,
    pub branch: String,
    /// This process or another `tl` process owns the store right now.
    pub live: bool,
}

/// Size and modification time of `catalog.sqlite` and its WAL. Every
/// committed catalog change moves one of them.
type Stamp = [(u64, u128); 2];

struct Cached {
    stamp: Stamp,
    peek: BranchPeek,
    /// Facts of `peek.head`, kept across peeks while the head stays.
    facts: Option<HeadPeek>,
    storage: (u64, bool),
}

#[derive(Default)]
pub(crate) struct Overview {
    rows: Mutex<Map<String, Cached>>,
    /// Catalog peeks issued, for tests and measurements.
    pub(crate) peeks: AtomicU64,
}

fn stamp(store: &Path) -> Stamp {
    let catalog = store.join("catalog");
    ["catalog.sqlite", "catalog.sqlite-wal"].map(|name| match std::fs::metadata(catalog.join(name)) {
        Ok(meta) => {
            let modified = meta.modified().ok().and_then(|t| t.duration_since(UNIX_EPOCH).ok());
            (meta.len(), modified.map_or(0, |d| d.as_nanos()))
        }
        Err(_) => (0, 0),
    })
}

/// Bytes of the store's payload files, and whether the count stopped early.
fn storage(store: &Path) -> (u64, bool) {
    let (mut bytes, mut seen) = (0u64, 0usize);
    let mut pending = vec![store.join("objects")];
    while let Some(dir) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else { continue };
        for entry in entries.flatten() {
            seen += 1;
            if seen > SIZE_FILES {
                return (bytes, true);
            }
            match entry.metadata() {
                Ok(meta) if meta.is_dir() => pending.push(entry.path()),
                Ok(meta) => bytes += meta.len(),
                Err(_) => {}
            }
        }
    }
    (bytes, false)
}

impl Overview {
    /// One row per probe, in order. A failed peek reports its error in the
    /// row instead of failing the listing.
    pub(crate) fn rows(&self, probes: &[Probe]) -> Vec<Value> {
        probes.iter().map(|p| self.row(p).unwrap_or_else(|e| json!({"error": e.to_string()}))).collect()
    }

    fn row(&self, probe: &Probe) -> Result<Value> {
        let stamp = stamp(&probe.store);
        let mut rows = self.rows.lock().unwrap_or_else(|e| e.into_inner());
        if !rows.get(&probe.name).is_some_and(|c| c.stamp == stamp) {
            let prior = rows.remove(&probe.name);
            let known = prior.as_ref().and_then(|c| c.facts.as_ref().and(c.peek.head.as_ref()));
            self.peeks.fetch_add(1, Ordering::Relaxed);
            let Some(peek) = peek_branch(&probe.store, &probe.branch, known)? else {
                return Ok(json!({}));
            };
            // Storage is measured once per head: payloads are immutable, and
            // only a run (which moves the head) or GC changes the total.
            let (facts, storage) = match prior {
                Some(c) if c.peek.head == peek.head => (c.facts, c.storage),
                _ => (peek.commit.clone(), storage(&probe.store)),
            };
            rows.insert(probe.name.clone(), Cached { stamp, peek, facts, storage });
        }
        Ok(render(&rows[&probe.name], probe.live))
    }
}

fn render(cached: &Cached, live: bool) -> Value {
    let peek = &cached.peek;
    let run = peek.run.as_ref().map(|run| {
        let state = match run.phase {
            RunPhase::Succeeded => "ok",
            RunPhase::Failed => "failed",
            RunPhase::Admitted if live => "running",
            RunPhase::Admitted | RunPhase::Interrupted => "interrupted",
        };
        json!({"id": run.id, "state": state, "message": run.message, "submitted_at": run.submitted_at,
            "finished_at": run.finished_at, "completed_rows": run.completed_rows,
            "failed_rows": run.failed_rows, "error": run.error})
    });
    let facts = cached.facts.as_ref();
    json!({
        "head": peek.head,
        "updated_at": (peek.head.is_some()).then_some(peek.updated_at),
        "created_at": facts.map(|f| f.created_at),
        "git_sha": facts.map(|f| &f.git_sha),
        "run": run,
        "storage_bytes": cached.storage.0,
        "storage_partial": cached.storage.1,
    })
}

/// The head commit's Git revision for indexing, when the checkout's Git can
/// compile it (see `tl_coord::archived_declarations`).
pub(crate) fn indexable(overview: &Overview, name: &str) -> Option<(CommitId, String)> {
    let rows = overview.rows.lock().unwrap_or_else(|e| e.into_inner());
    let cached = rows.get(name)?;
    let facts = cached.facts.as_ref().filter(|f| !f.archived_elsewhere)?;
    Some((cached.peek.head.clone()?, facts.git_sha.clone()))
}
