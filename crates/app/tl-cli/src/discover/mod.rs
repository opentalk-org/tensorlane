//! Find the Tensorlane projects below a directory for `tl ui --scan`. A
//! project is a folder with `tl.toml`; each resolves its store and branch
//! exactly as a command run in that folder would. Scanning only reads
//! directory entries and settings files.
use std::{
    collections::{HashSet, VecDeque},
    fs, io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

use tl_core::{Result, invalid, runtime};

use crate::settings::{Location, selected_in};

/// Bounds keep a scan of a home directory or a large monorepo cheap.
const MAX_DEPTH: usize = 6;
const MAX_DIRECTORIES: usize = 20_000;
const MAX_PROJECTS: usize = 256;

/// Build output, dependencies and every hidden directory (`.git`,
/// `.tensorlane`, virtual environments) never contain a project.
fn skipped(name: &str) -> bool {
    name.starts_with('.') || matches!(name, "target" | "node_modules" | "__pycache__")
}

#[derive(Debug, PartialEq, Eq)]
pub struct Discovered {
    /// The folder relative to the scanned directory (its own name for the
    /// directory itself).
    pub name: String,
    pub root: PathBuf,
    /// A local store directory, or None for another store.
    pub store: Option<PathBuf>,
    /// The `[bucket.<name>]` with its store, which comes before the directory.
    pub bucket: Option<String>,
    pub branch: String,
}

/// Folders containing `tl.toml`, breadth first so shallower projects come
/// first. Symlinked directories are followed once; a loop ends at a
/// directory already visited. `truncated` reports a reached bound.
pub fn folders(dir: &Path) -> Result<(Vec<PathBuf>, bool)> {
    let start = dir.canonicalize().map_err(runtime)?;
    let mut visited = HashSet::new();
    let mut queue = VecDeque::from([(start, 0)]);
    let (mut found, mut truncated) = (Vec::new(), false);
    while let Some((path, depth)) = queue.pop_front() {
        let meta = match fs::metadata(&path) {
            Ok(meta) if meta.is_dir() => meta,
            Ok(_) => continue,
            Err(e) if matches!(e.kind(), io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied) => {
                continue;
            }
            Err(e) => return Err(runtime(e)),
        };
        if !visited.insert((meta.dev(), meta.ino())) {
            continue;
        }
        if visited.len() > MAX_DIRECTORIES {
            truncated = true;
            break;
        }
        if path.join("tl.toml").is_file() {
            if found.len() == MAX_PROJECTS {
                truncated = true;
                break;
            }
            found.push(path.clone());
        }
        let entries = match fs::read_dir(&path) {
            Ok(entries) => entries,
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => continue,
            Err(e) => return Err(runtime(e)),
        };
        let mut children = Vec::new();
        for entry in entries {
            let entry = entry.map_err(runtime)?;
            let kind = entry.file_type().map_err(runtime)?;
            let name = entry.file_name();
            if (kind.is_dir() || kind.is_symlink()) && !name.to_str().is_none_or(skipped) {
                children.push(entry.path());
            }
        }
        if depth == MAX_DEPTH {
            truncated |= !children.is_empty();
            continue;
        }
        // Stable order independent of the directory's on-disk order.
        children.sort();
        queue.extend(children.into_iter().map(|child| (child, depth + 1)));
    }
    Ok((found, truncated))
}

/// Projects below `dir` with the store and branch each resolves to. A folder resolving to an already listed store
/// (for example via a shared user-config path) is left out, and so is one with broken settings, with a warning.
pub fn discover(
    dir: &Path,
    store: Option<String>,
    branch: Option<String>,
) -> Result<(Vec<Discovered>, bool)> {
    if store.is_some() || std::env::var_os("TL_STORE").is_some() {
        return Err(invalid("--scan resolves each project's own store; omit --store and TL_STORE"));
    }
    if let Some(branch) = &branch {
        tl_core::repo_path(branch)?;
    }
    let (found, truncated) = folders(dir)?;
    let base = dir.canonicalize().map_err(runtime)?;
    let mut stores = HashSet::new();
    let mut projects = Vec::new();
    for folder in found {
        let selected = match selected_in(&folder, None, branch.clone()) {
            Ok(selected) => selected,
            Err(error) => {
                eprintln!("warning: left out {}: {error}", folder.display());
                continue;
            }
        };
        if !stores.insert(selected.location.clone()) {
            continue;
        }
        let relative = folder.strip_prefix(&base).unwrap_or(&folder);
        let name = match relative.to_str() {
            Some("") => base.file_name().and_then(|n| n.to_str()).unwrap_or("project").to_owned(),
            Some(name) => name.to_owned(),
            None => continue, // A name the browser cannot address.
        };
        let branch = selected.branch();
        let (store, bucket) = match selected.location {
            Location::Local(store) => (Some(store), None),
            Location::Bucket(name) => (None, Some(name)),
            Location::Remote { .. } => (None, None),
        };
        projects.push(Discovered { name, root: selected.root, store, bucket, branch });
    }
    Ok((projects, truncated))
}

/// Projects below `dir` as (scan name, folder), without resolving
/// stores or branches: enough for the dependency map (`tl store rm`).
pub fn neighbours(dir: &Path) -> Result<Vec<(String, PathBuf)>> {
    let base = dir.canonicalize().map_err(runtime)?;
    let mut projects = Vec::new();
    for folder in folders(dir)?.0 {
        let relative = folder.strip_prefix(&base).unwrap_or(&folder);
        if let Some(name) = relative.to_str().filter(|name| !name.is_empty()) {
            projects.push((name.to_owned(), folder.clone()));
        }
    }
    Ok(projects)
}

#[cfg(test)]
mod tests;
