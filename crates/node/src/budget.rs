//! The node's disk budget over its caches. Data caches (every project's blob and block
//! cache, code bundles) stay within `FG_DISK_CACHE`: past it the least recently used units
//! go, kept ones (`disk_cache=True` tables, call values) last. Worker envs and unpacked
//! images, which cost minutes to rebuild, go only when the disk itself has less than
//! `LOW_DISK` free, least recently used first. Pinned units always stay. Sizes count a
//! hard-linked file once. Model weights (`HF_HOME`, `TORCH_HOME`) are the user's.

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

/// The share of the disk that must stay free before envs and images are evicted.
pub(crate) const LOW_DISK: f64 = 0.10;

/// Remove units until what all of them hold fits `budget`. The paths removed.
pub(crate) fn sweep(units: Vec<Unit>, budget: u64, now: SystemTime) -> Vec<PathBuf> {
    sweep_with(units, now, |_| budget)
}

/// Remove units until `need` bytes are freed. The paths removed.
pub(crate) fn free_up(units: Vec<Unit>, need: u64, now: SystemTime) -> Vec<PathBuf> {
    if need == 0 {
        return Vec::new();
    }
    sweep_with(units, now, |held| held.saturating_sub(need))
}

/// Bytes the disk holding `path` lacks to have `LOW_DISK` of it free (`df`, POSIX output;
/// 0 when it cannot tell).
pub(crate) fn disk_shortfall(path: &Path) -> u64 {
    let Ok(out) = std::process::Command::new("df")
        .arg("-Pk")
        .arg(path)
        .output()
    else {
        return 0;
    };
    let text = String::from_utf8_lossy(&out.stdout);
    let f: Vec<f64> = text
        .lines()
        .nth(1)
        .unwrap_or_default()
        .split_whitespace()
        .skip(1)
        .take(3)
        .filter_map(|x| x.parse().ok())
        .collect();
    let [total, _used, free] = f[..] else {
        return 0;
    };
    ((total * LOW_DISK - free) * 1024.0).max(0.0) as u64
}

fn sweep_with(
    mut units: Vec<Unit>,
    now: SystemTime,
    budget_of: impl FnOnce(u64) -> u64,
) -> Vec<PathBuf> {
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
    let budget = budget_of(held);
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
            "node caches hold {} MB, over their budget ({} MB): the rest is in use or used recently",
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

    #[test]
    fn free_up_frees_what_the_disk_lacks_oldest_first() {
        let dir = tempfile::tempdir().unwrap();
        let old = SystemTime::now() - 3 * RECENT;
        let units: Vec<Unit> = (0..3)
            .map(|i| {
                let p = dir.path().join(format!("env{i}"));
                std::fs::write(&p, vec![1u8; 64 << 10]).unwrap();
                Unit {
                    path: p,
                    used: old + Duration::from_secs(i),
                    hold: Hold::Cache,
                }
            })
            .collect();
        assert!(free_up(Vec::new(), 1, SystemTime::now()).is_empty());
        let gone = free_up(units, 100 << 10, SystemTime::now());
        assert_eq!(gone, vec![dir.path().join("env0"), dir.path().join("env1")]);
        assert!(dir.path().join("env2").exists());
    }
}
