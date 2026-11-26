//! Worker environments (design §3.8, §7). A uv env holds third-party packages only; it
//! is built once per machine per lockfile and Python version, into
//! `<root>/envs/<hash>` from the machine's uv cache `<root>/uv`, and shared by every job
//! and worker on the machine. uv hard-links from the cache, so envs sharing a package
//! store it once. `root` is `/var/cache/fg`, or `FG_CACHE_ROOT`.
//!
//! The env check is remembered per lock digest: a built env has `.fg-ready`, which is read
//! before any Python or uv is spawned and before any lock is taken (spec 7.4, UC050).

use std::path::{Path, PathBuf};
use std::process::Command;

use fg_core::{Error, Result};

/// The machine's cache root: `FG_CACHE_ROOT`, else `/var/cache/fg` when writable, else
/// `$XDG_CACHE_HOME/fg` or `$HOME/.cache/fg` for non-root nodes.
pub fn cache_root() -> PathBuf {
    cache_root_from(
        std::env::var_os("FG_CACHE_ROOT"),
        Path::new("/var/cache/fg"),
        std::env::var_os("XDG_CACHE_HOME"),
        std::env::var_os("HOME"),
    )
}

fn cache_root_from(
    explicit: Option<std::ffi::OsString>,
    system: &Path,
    xdg: Option<std::ffi::OsString>,
    home: Option<std::ffi::OsString>,
) -> PathBuf {
    if let Some(root) = explicit.filter(|v| !v.is_empty()) {
        return PathBuf::from(root);
    }
    if writable_dir(system) {
        return system.to_path_buf();
    }
    if let Some(xdg) = xdg.filter(|v| !v.is_empty()) {
        return PathBuf::from(xdg).join("fg");
    }
    if let Some(home) = home.filter(|v| !v.is_empty()) {
        return PathBuf::from(home).join(".cache/fg");
    }
    system.to_path_buf()
}

fn writable_dir(dir: &Path) -> bool {
    if std::fs::create_dir_all(dir).is_err() {
        return false;
    }
    let probe = dir.join(format!(".fg-write-probe-{}", std::process::id()));
    match std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&probe)
    {
        Ok(_) => {
            let _ = std::fs::remove_file(&probe);
            true
        }
        Err(_) => false,
    }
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

/// What a worker needs besides its op's packages, for a Python that is not the node's own.
pub(crate) const WORKER_PACKAGES: [&str; 3] = ["pyarrow>=15", "pandas>=2", "cloudpickle>=3"];

/// The Python an env is built for: the node's own (with the version the node read once at
/// start, `python_version`), or the client's version when the node runs another: a
/// uv-managed build, which the manylinux wheels of PyPI load on any distro (a system Python
/// of NixOS does not).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Python {
    Own { path: PathBuf, version: String },
    Version(String),
}

impl Python {
    /// What `uv --python` takes, and the version that is part of an env's identity. No
    /// subprocess: `Own` carries its version.
    fn request_and_version(&self) -> (std::ffi::OsString, String) {
        match self {
            Python::Own { path, version } => (path.clone().into(), version.clone()),
            Python::Version(v) => (v.into(), v.clone()),
        }
    }

    fn managed(&self) -> bool {
        matches!(self, Python::Version(_))
    }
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

/// The Python version string of an interpreter (part of an env's identity). Run once per
/// node process (`overlay_paths`) and by nothing on the per-lease path.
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
/// `uv.lock`) for `python`. A built env (`.fg-ready`) returns at once, with no lock and no
/// subprocess; concurrent builds of the same env wait for the first.
pub fn build(root: &Path, project: &str, project_dir: &Path, python: &Python) -> Result<Env> {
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
    let (request, version) = python.request_and_version();
    let (dir, uv_cache) = env_paths(root, project, &lock, &version);
    let built = Env {
        python: dir.join("bin").join("python"),
        dir: Some(dir.clone()),
        rootfs: None,
    };
    let ready = dir.join(".fg-ready");
    if ready.exists() {
        return Ok(built);
    }
    std::fs::create_dir_all(dir.parent().unwrap())?;
    std::fs::create_dir_all(&uv_cache)?;
    let _lock = FileLock::acquire(&dir.with_extension("lock"))?;
    if !ready.exists() {
        tracing::info!(env = %dir.display(), "building worker env");
        let mut uv = Command::new(crate::launch::which("uv").unwrap_or_else(|| "uv".into()));
        crate::processes::strip_sensitive_env(&mut uv);
        if python.managed() {
            uv.arg("--managed-python");
        }
        let out = uv
            .args([
                "sync",
                "--frozen",
                "--no-install-project",
                "--no-dev",
                "--project",
            ])
            .arg(project_dir)
            .arg("--python")
            .arg(&request)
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
    Ok(built)
}

/// The env of a job without a lockfile whose client runs Python `version` where the node
/// runs another: that Python with the worker's packages, shared by every job on the machine.
/// A built env (`.fg-ready`) returns at once, with no lock and no subprocess.
pub fn bare(root: &Path, version: &str) -> Result<Env> {
    let dir = root.join("envs").join(format!("python-{version}"));
    let uv_cache = root.join("uv");
    let built = Env {
        python: dir.join("bin").join("python"),
        dir: Some(dir.clone()),
        rootfs: None,
    };
    let ready = dir.join(".fg-ready");
    if ready.exists() {
        return Ok(built);
    }
    std::fs::create_dir_all(dir.parent().unwrap())?;
    std::fs::create_dir_all(&uv_cache)?;
    let _lock = FileLock::acquire(&root.join("envs").join(format!("python-{version}.lock")))?;
    if !ready.exists() {
        tracing::info!(env = %dir.display(), "building worker env");
        let uv = crate::launch::which("uv").ok_or_else(|| {
            Error::Worker(format!(
                "the client runs Python {version}, which is not this node's: building it needs uv on PATH"
            ))
        })?;
        let python = dir.join("bin").join("python");
        let venv = vec![
            "venv".into(),
            "--managed-python".into(),
            "--python".into(),
            version.into(),
            dir.clone().into_os_string(),
        ];
        let mut install: Vec<std::ffi::OsString> = vec![
            "pip".into(),
            "install".into(),
            "--python".into(),
            python.clone().into(),
        ];
        install.extend(WORKER_PACKAGES.iter().map(Into::into));
        for args in [venv, install] {
            let mut cmd = Command::new(&uv);
            crate::processes::strip_sensitive_env(&mut cmd);
            let out = cmd
                .args(&args)
                .env("UV_CACHE_DIR", &uv_cache)
                .env("UV_LINK_MODE", "hardlink")
                .env_remove("VIRTUAL_ENV")
                .output()
                .map_err(|e| Error::Worker(format!("running uv: {e}")))?;
            if !out.status.success() {
                return Err(Error::Worker(format!(
                    "building the Python {version} worker env: {}",
                    String::from_utf8_lossy(&out.stderr)
                )));
            }
        }
        std::fs::write(&ready, format!("{version}\n"))?;
    }
    Ok(built)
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

    /// UC050: a built env is found by `.fg-ready` alone: no Python is spawned (the path
    /// below does not exist) and no lock file is taken.
    #[test]
    fn a_ready_env_returns_without_spawning_or_locking() {
        let dir = tempfile::tempdir().unwrap();
        let (root, project) = (dir.path().join("cache"), dir.path().join("proj"));
        std::fs::create_dir_all(&project).unwrap();
        std::fs::write(project.join("uv.lock"), "lock").unwrap();
        std::fs::write(project.join("pyproject.toml"), "[project]").unwrap();
        let (env_dir, _) = env_paths(&root, "p", "lock", "3.13.0");
        std::fs::create_dir_all(&env_dir).unwrap();
        std::fs::write(env_dir.join(".fg-ready"), "3.13.0\n").unwrap();
        let own = Python::Own {
            path: "/nonexistent/python".into(),
            version: "3.13.0".into(),
        };
        let env = build(&root, "p", &project, &own).unwrap();
        assert_eq!(env.dir.as_deref(), Some(env_dir.as_path()));
        assert_eq!(env.python, env_dir.join("bin").join("python"));
        assert!(!env_dir.with_extension("lock").exists());

        let bare_dir = root.join("envs").join("python-3.12.1");
        std::fs::create_dir_all(&bare_dir).unwrap();
        std::fs::write(bare_dir.join(".fg-ready"), "3.12.1\n").unwrap();
        let env = bare(&root, "3.12.1").unwrap();
        assert_eq!(env.dir.as_deref(), Some(bare_dir.as_path()));
        assert!(!root.join("envs").join("python-3.12.1.lock").exists());
    }

    #[test]
    fn cache_root_falls_back_to_user_cache_when_system_dir_is_unwritable() {
        let dir = tempfile::tempdir().unwrap();
        let writable = dir.path().join("sys-ok");
        assert_eq!(
            cache_root_from(None, &writable, None, Some("/tmp/h".into())),
            writable
        );
        assert_eq!(
            cache_root_from(Some("/custom/fg".into()), &writable, None, None),
            PathBuf::from("/custom/fg")
        );
        // A path whose parent is an ordinary file cannot be created as a directory.
        let blocker = dir.path().join("file");
        std::fs::write(&blocker, b"x").unwrap();
        let unwritable = blocker.join("fg");
        assert_eq!(
            cache_root_from(None, &unwritable, Some("/tmp/xdg".into()), Some("/tmp/h".into())),
            PathBuf::from("/tmp/xdg/fg")
        );
        assert_eq!(
            cache_root_from(None, &unwritable, None, Some("/tmp/h".into())),
            PathBuf::from("/tmp/h/.cache/fg")
        );
    }
}
