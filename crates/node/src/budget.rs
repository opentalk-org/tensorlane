//! The node's one disk budget (`FG_DISK_CACHE`) over its caches: every project's blob and
//! block cache, worker envs, unpacked images, code bundles and model weights (`HF_HOME`,
//! `TORCH_HOME`). Past the budget the least recently used units go, kept
//! ones (`disk_cache=True` tables, call values) last; pinned units stay. Sizes count a
//! hard-linked file once.

use std::collections::HashSet;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// A unit used this recently is not evicted: a file being handed to a reader, a blob path
/// a worker holds, an env just resolved for a process about to start.
pub(crate) const RECENT: Duration = Duration::from_secs(600);

/// One evictable thing: a file, or a directory that goes whole.
#[derive(Debug)]
pub(crate) struct Unit {
    pub path: PathBuf,
    pub used: SystemTime,
    pub hold: Hold,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Hold {
    /// Goes first, least recently used first.
    Cache,
    /// Goes after every `Cache` unit.
    Kept,
    /// Never goes: in use, being built, or waiting for its commit.
    Pinned,
}

/// Bytes on disk under `path`, counting each inode once over every call with one `seen`.
fn size(path: &Path, seen: &mut HashSet<(u64, u64)>) -> u64 {
    let Ok(m) = std::fs::symlink_metadata(path) else {
        return 0;
    };
    let mut n = 0;
    if !m.is_symlink() && seen.insert((m.dev(), m.ino())) {
        n += m.blocks() * 512;
    }
    if m.is_dir()
        && let Ok(d) = std::fs::read_dir(path)
    {
        for e in d.flatten() {
            n += size(&e.path(), seen);
        }
    }
    n
}

/// Remove units until what all of them hold fits `budget`. The paths removed.
pub(crate) fn sweep(mut units: Vec<Unit>, budget: u64, now: SystemTime) -> Vec<PathBuf> {
    for u in &mut units {
        if now.duration_since(u.used).unwrap_or_default() < RECENT {
            u.hold = Hold::Pinned;
        }
    }
    // Pinned units count first, so a file they share with a cache unit frees nothing.
    units.sort_by_key(|u| std::cmp::Reverse((u.hold, u.used)));
    let mut seen = HashSet::new();
    let mut sized: Vec<(Unit, u64)> = units
        .into_iter()
        .map(|u| {
            let n = size(&u.path, &mut seen);
            (u, n)
        })
        .collect();
    let mut held: u64 = sized.iter().map(|(_, n)| n).sum();
    let mut gone = Vec::new();
    while held > budget
        && let Some((u, n)) = sized.pop().filter(|(u, _)| u.hold != Hold::Pinned)
    {
        if remove(&u.path) {
            held -= n;
            gone.push(u.path);
        }
    }
    if held > budget {
        tracing::warn!(
            "node caches hold {} MB, over FG_DISK_CACHE ({} MB): the rest is in use or kept recently",
            held >> 20,
            budget >> 20
        );
    }
    gone
}

fn remove(path: &Path) -> bool {
    let r = match std::fs::symlink_metadata(path) {
        Ok(m) if m.is_dir() => std::fs::remove_dir_all(path),
        Ok(_) => std::fs::remove_file(path),
        Err(_) => return false,
    };
    // The directory a reader unpacked from a blob (`fieldgraph.tables.codec`).
    let mut d = path.as_os_str().to_owned();
    d.push(".d");
    let _ = std::fs::remove_dir_all(PathBuf::from(d));
    match r {
        Ok(()) => true,
        Err(e) => {
            tracing::warn!("evicting {}: {e}", path.display());
            false
        }
    }
}

/// When a unit was last used: its modification time (`touch` marks a use).
pub(crate) fn used(path: &Path) -> SystemTime {
    std::fs::metadata(path)
        .and_then(|m| m.modified())
        .unwrap_or(SystemTime::UNIX_EPOCH)
}

/// The newest modification time of anything under `path` (a download writes inside it).
pub(crate) fn newest(path: &Path) -> SystemTime {
    let mut t = used(path);
    if path.is_dir()
        && let Ok(d) = std::fs::read_dir(path)
    {
        for e in d.flatten() {
            if !e.file_type().is_ok_and(|f| f.is_symlink()) {
                t = t.max(newest(&e.path()));
            }
        }
    }
    t
}

/// Mark `path` used now.
pub(crate) fn touch(path: &Path) {
    if let Ok(f) = std::fs::File::open(path) {
        let _ = f.set_modified(SystemTime::now());
    }
}

/// The entries of `dir` (none when it does not exist), less hidden ones and lock files.
pub(crate) fn entries(dir: &Path) -> Vec<PathBuf> {
    let Ok(d) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    d.flatten()
        .map(|e| e.path())
        .filter(|p| {
            let name = p.file_name().unwrap_or_default().to_string_lossy();
            !name.starts_with('.') && !name.ends_with(".lock") && !name.ends_with(".d")
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_oldest_cache_goes_first_and_kept_and_pinned_stay_longest() {
        let dir = tempfile::tempdir().unwrap();
        let file = |name: &str, kb: usize| {
            let p = dir.path().join(name);
            std::fs::write(&p, vec![7u8; kb << 10]).unwrap();
            p
        };
        let old = SystemTime::now() - 3 * RECENT;
        let unit = |path: &PathBuf, age: u64, hold| Unit {
            path: path.clone(),
            used: old + Duration::from_secs(age),
            hold,
        };
        let (a, b, kept, pinned) = (file("a", 64), file("b", 64), file("k", 64), file("p", 64));
        // An env hard-linked to `pinned`'s file: it holds no bytes of its own.
        let env = dir.path().join("env");
        std::fs::create_dir(&env).unwrap();
        std::fs::hard_link(&pinned, env.join("lib.so")).unwrap();
        let fresh = file("fresh", 64);
        let units = vec![
            unit(&a, 1, Hold::Cache),
            unit(&b, 2, Hold::Cache),
            unit(&kept, 0, Hold::Kept),
            unit(&pinned, 0, Hold::Pinned),
            unit(&env, 0, Hold::Cache),
            Unit {
                path: fresh.clone(),
                used: SystemTime::now(),
                hold: Hold::Cache,
            },
        ];
        // 5 files of 64 KB (the hard link counted once) and the env's directory.
        let gone = sweep(units, 4 * (64 << 10), SystemTime::now());
        assert_eq!(gone[..2], [env.clone(), a.clone()], "{gone:?}");
        assert!(!a.exists() && b.exists() && kept.exists() && pinned.exists() && fresh.exists());
        let units = vec![unit(&b, 2, Hold::Cache), unit(&kept, 0, Hold::Kept)];
        assert_eq!(sweep(units, 0, SystemTime::now()), vec![b, kept]);
    }
}
