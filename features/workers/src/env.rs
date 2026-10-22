//! Worker environments (design §3.8, §7). A uv env holds third-party packages only; it
//! is built once per machine per lockfile and Python version, into
//! `<root>/envs/<hash>` from the machine's uv cache `<root>/uv`, and shared by every job
//! and worker on the machine. uv hard-links from the cache, so envs sharing a package
//! store it once. `root` is `/var/cache/fg`, or `FG_CACHE_ROOT`.

use std::path::{Path, PathBuf};
use std::process::Command;

use fg_core::{Error, Result};

/// The machine's cache root.
pub fn cache_root() -> PathBuf {
    std::env::var_os("FG_CACHE_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/var/cache/fg"))
}

/// A built environment: the Python to run workers with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Env {
    pub python: PathBuf,
    /// `None` for the node's own Python (no lockfile).
    pub dir: Option<PathBuf>,
    /// A `docker://` image unpacked in `process` mode: `python` is a path inside it.
    pub rootfs: Option<PathBuf>,
}

/// Lockfiles with path, directory, editable or git sources hold private packages: they
/// build in a cache of their own project, never in the machine-wide one.
fn has_private_sources(lock: &str) -> bool {
    lock.lines().any(|l| {
        let l = l.trim_start();
        l.starts_with("source = { path")
            || l.starts_with("source = { directory")
            || l.starts_with("source = { editable")
            || l.starts_with("source = { git")
    })
}

/// The Python version string of an interpreter (part of an env's identity).
pub fn python_version(python: &Path) -> Result<String> {
    let out = Command::new(python)
        .args(["-c", "import sys; print(sys.version)"])
        .output()
        .map_err(|e| Error::Worker(format!("running {}: {e}", python.display())))?;
    if !out.status.success() {
        return Err(Error::Worker(format!(
            "{} failed: {}",
            python.display(),
            String::from_utf8_lossy(&out.stderr)
        )));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// The directory an env with this lockfile builds into, and the uv cache it uses.
pub fn env_paths(root: &Path, project: &str, lock: &str, py_version: &str) -> (PathBuf, PathBuf) {
    let hash = blake3::hash(format!("{lock}\0{py_version}").as_bytes()).to_hex();
    let base = if has_private_sources(lock) {
        root.join("projects").join(project)
    } else {
        root.to_path_buf()
    };
    (base.join("envs").join(&hash[..32]), base.join("uv"))
}

/// Build (or reuse) the uv env of `project_dir` (a directory with `pyproject.toml` and
/// `uv.lock`) for `python`. Concurrent builds of the same env wait for the first.
pub fn build(root: &Path, project: &str, project_dir: &Path, python: &Path) -> Result<Env> {
    let lock_path = project_dir.join("uv.lock");
    let lock = std::fs::read_to_string(&lock_path).map_err(|e| {
        Error::Definition(format!(
            "env {}: no uv.lock ({e}); run `uv lock` there",
            project_dir.display()
        ))
    })?;
    if !project_dir.join("pyproject.toml").exists() {
        return Err(Error::Definition(format!(
            "env {}: no pyproject.toml",
            project_dir.display()
        )));
    }
    let version = python_version(python)?;
    let (dir, uv_cache) = env_paths(root, project, &lock, &version);
    std::fs::create_dir_all(dir.parent().unwrap())?;
    std::fs::create_dir_all(&uv_cache)?;
    let ready = dir.join(".fg-ready");
    let _lock = FileLock::acquire(&dir.with_extension("lock"))?;
    if !ready.exists() {
        tracing::info!(env = %dir.display(), "building worker env");
        let out = Command::new(crate::launch::which("uv").unwrap_or_else(|| "uv".into()))
            .args([
                "sync",
                "--frozen",
                "--no-install-project",
                "--no-dev",
                "--project",
            ])
            .arg(project_dir)
            .arg("--python")
            .arg(python)
            .env("UV_PROJECT_ENVIRONMENT", &dir)
            .env("UV_CACHE_DIR", &uv_cache)
            .env("UV_LINK_MODE", "hardlink")
            .env_remove("VIRTUAL_ENV")
            .output()
            .map_err(|e| Error::Worker(format!("running uv: {e}")))?;
        if !out.status.success() {
            return Err(Error::Worker(format!(
                "uv sync for {} failed: {}",
                project_dir.display(),
                String::from_utf8_lossy(&out.stderr)
            )));
        }
        std::fs::write(&ready, format!("{version}\n"))?;
    }
    Ok(Env {
        python: dir.join("bin").join("python"),
        dir: Some(dir),
        rootfs: None,
    })
}

/// An exclusive advisory lock on a file, released when the file closes.
pub(crate) struct FileLock(#[allow(dead_code)] std::fs::File);

impl FileLock {
    pub(crate) fn acquire(path: &Path) -> Result<FileLock> {
        let f = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path)?;
        f.lock()?;
        Ok(FileLock(f))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_identity_follows_lock_and_python_only() {
        let root = Path::new("/r");
        let (a, cache) = env_paths(root, "p", "lock-a", "3.13.1");
        assert_eq!(cache, root.join("uv"));
        assert_eq!(
            a,
            env_paths(root, "other", "lock-a", "3.13.1").0,
            "shared across projects"
        );
        assert_ne!(a, env_paths(root, "p", "lock-b", "3.13.1").0);
        assert_ne!(a, env_paths(root, "p", "lock-a", "3.12.0").0);
        assert!(a.starts_with("/r/envs"));
    }

    #[test]
    fn private_packages_get_a_project_cache() {
        let lock = "[[package]]\nname = \"mine\"\nsource = { path = \"../mine\" }\n";
        let (env, cache) = env_paths(Path::new("/r"), "p", lock, "3.13");
        assert!(env.starts_with("/r/projects/p/envs"));
        assert_eq!(cache, Path::new("/r/projects/p/uv"));
        let (other, _) = env_paths(Path::new("/r"), "q", lock, "3.13");
        assert_ne!(env, other);
    }
}
