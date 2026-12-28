//! Reuse each project's edges while the files they were read from keep their
//! stats. A map of an unchanged scan stats a handful of files per project,
//! reads none of them and starts no Git process.
//!
//! An entry depends on the consumer's `tl.toml`, `tl.lock`, `tl.local.toml`
//! and `.git/config` (`insteadOf`, remotes), and on each upstream it compared
//! a pin with: that checkout's `HEAD`, the branch ref `HEAD` names, its
//! `packed-refs` and its `refs/tl/runs` directory. Every scanned
//! `.git/config` keys the upstream index, so a changed remote rebuilds it.
//! User-level Git configuration is not watched.
use super::{DependencyMap, Edge, Index, Scanned, edges, summarize};
use std::{
    path::{Path, PathBuf},
    sync::{Mutex, PoisonError},
    time::SystemTime,
};
use tl_core::Map;

/// Size, modification time and, on Unix, inode and change time: rewriting
/// or replacing a file changes at least one. A missing file is a stamp too.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Stamp(Option<(u64, SystemTime, u64, i64, i64)>);

fn stamp(path: &Path) -> Stamp {
    Stamp(std::fs::metadata(path).ok().map(|meta| {
        let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
        #[cfg(unix)]
        let (inode, changed, changed_ns) = {
            use std::os::unix::fs::MetadataExt;
            (meta.ino(), meta.ctime(), meta.ctime_nsec())
        };
        #[cfg(not(unix))]
        let (inode, changed, changed_ns) = (0, 0, 0);
        (meta.len(), modified, inode, changed, changed_ns)
    }))
}

/// The checkout's Git directory: `Some(None)` without `.git`, and None
/// for a `.git` file (linked worktree, submodule), which points elsewhere;
/// such projects are never cached.
fn git_dir(root: &Path) -> Option<Option<PathBuf>> {
    let dir = root.join(".git");
    match std::fs::symlink_metadata(&dir).map(|m| m.is_dir()) {
        Ok(true) => Some(Some(dir)),
        Ok(false) => None,
        Err(_) => Some(None),
    }
}

/// The stamp of a file in the Git directory, or of nothing without one.
fn in_git(dir: &Option<PathBuf>, file: &str) -> Stamp {
    dir.as_ref().map_or(Stamp(None), |dir| stamp(&dir.join(file)))
}

/// What a scanned project contributes to the upstream index.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ScanPart {
    name: String,
    root: PathBuf,
    config: Stamp,
}

struct Entry {
    own: Vec<Stamp>,
    upstreams: Vec<(String, Vec<Stamp>)>,
    edges: Result<Vec<Edge>, String>,
}

#[derive(Default)]
struct State {
    /// The index and the scan it was built from; None for an uncacheable scan.
    scan: Option<(Option<Vec<ScanPart>>, Index)>,
    /// `HEAD`'s stamp and the branch ref it named, per Git directory.
    heads: Map<PathBuf, (Stamp, Option<String>)>,
    entries: Map<String, Entry>,
}

/// One per Workbench. Maps serialize on it, so concurrent listings share
/// one computation instead of repeating it.
#[derive(Default)]
pub struct Cache {
    state: Mutex<State>,
}

impl State {
    /// Stamps of everything an upstream's lag and runs depend on. Reads
    /// `HEAD` only when its own stamp changed.
    fn upstream(&mut self, root: &Path) -> Option<Vec<Stamp>> {
        let Some(dir) = git_dir(root)? else { return Some(Vec::new()) };
        let head = stamp(&dir.join("HEAD"));
        let known = self.heads.get(&dir).filter(|(seen, _)| *seen == head);
        let branch = match known {
            Some((_, branch)) => branch.clone(),
            None => {
                let text = std::fs::read_to_string(dir.join("HEAD")).ok()?;
                let branch = text.strip_prefix("ref: ").map(|r| r.trim_end().to_owned());
                // A ref name that leaves the Git directory is not a file to watch.
                if branch.as_deref().is_some_and(|r| r.split('/').any(|p| p == ".." || p.is_empty())) {
                    return None;
                }
                self.heads.insert(dir.clone(), (head.clone(), branch.clone()));
                branch
            }
        };
        let branch = branch.map_or(Stamp(None), |r| stamp(&dir.join(r)));
        Some(vec![head, branch, stamp(&dir.join("packed-refs")), stamp(&dir.join("refs/tl/runs"))])
    }
}

/// The consumer's own inputs, or None when it cannot be cached.
fn own(root: &Path) -> Option<Vec<Stamp>> {
    let dir = git_dir(root)?;
    let files = ["tl.toml", "tl.lock", "tl.local.toml"].map(|f| stamp(&root.join(f)));
    Some(files.into_iter().chain([in_git(&dir, "config")]).collect())
}

fn scan_key(scan: &[Scanned]) -> Option<Vec<ScanPart>> {
    scan.iter()
        .map(|p| {
            let config = in_git(&git_dir(&p.root)?, "config");
            Some(ScanPart { name: p.name.clone(), root: p.root.clone(), config })
        })
        .collect()
}

impl Cache {
    /// The dependency map, recomputing only projects whose inputs changed.
    pub fn map(&self, scan: &[Scanned]) -> DependencyMap {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let key = scan_key(scan);
        let fresh = matches!((&state.scan, &key), (Some((Some(old), _)), Some(new)) if old == new);
        if !fresh {
            state.entries.clear();
            state.scan = Some((key, Index::new(scan)));
        }
        // Stamped before any edge is computed: a change during this map
        // leaves a stale stamp, so the next map recomputes.
        let mut now = Map::new();
        for project in scan {
            let stamps = state.upstream(&project.root);
            now.insert(project.name.clone(), stamps);
        }
        let mut found = Vec::new();
        for project in scan {
            let mine = own(&project.root);
            let hit = state.entries.get(&project.name).filter(|entry| {
                mine.as_ref() == Some(&entry.own)
                    && entry
                        .upstreams
                        .iter()
                        .all(|(name, seen)| now.get(name).and_then(Option::as_ref) == Some(seen))
            });
            if let Some(entry) = hit {
                found.push(entry.edges.clone());
                continue;
            }
            let index = &state.scan.as_ref().expect("index built above").1;
            let computed = edges(index, project).map_err(|e| e.to_string());
            let compared = computed.iter().flatten().filter(|e| e.kind == "pin" && e.sha.is_some());
            let upstreams: Option<Vec<_>> = compared
                .filter_map(|e| e.to.clone())
                .collect::<tl_core::Set<_>>()
                .into_iter()
                .map(|name| Some((name.clone(), now.get(&name)?.clone()?)))
                .collect();
            match (mine, upstreams) {
                (Some(own), Some(upstreams)) => {
                    let entry = Entry { own, upstreams, edges: computed.clone() };
                    state.entries.insert(project.name.clone(), entry);
                }
                _ => {
                    state.entries.remove(&project.name);
                }
            }
            found.push(computed);
        }
        summarize(scan, found)
    }
}
