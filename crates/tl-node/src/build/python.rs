//! Provision the Python packages a repository locks in `uv.lock`.
//!
//! An environment is keyed by the pinned lock and project bytes, the uv
//! version and the base interpreter identity. It is built once per node in a
//! private temporary directory and published with one atomic rename, so an
//! existing directory is always complete. A per-key file lock serializes
//! concurrent builders. The new environment layers on the dedicated worker
//! environment through a `.pth` entry, so the Tensorlane SDK and native
//! extension stay importable while locked packages take precedence.
use std::collections::BTreeMap;
use std::fs::{File, create_dir_all, rename, write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;
use tempfile::TempDir;
use tl_core::{Result, digest, invalid, runtime};

const LOCK: &str = "uv.lock";
const PROJECT: &str = "pyproject.toml";
const MANIFEST_LIMIT: u64 = 16 << 20;
/// Only variables uv needs to resolve its cache, interpreter and TLS roots.
/// Store, coordinator and index credentials never reach a provisioned
/// environment or the worker that uses it.
const UV_ENV: [&str; 7] =
    ["PATH", "HOME", "UV_CACHE_DIR", "UV_OFFLINE", "UV_PYTHON_INSTALL_DIR", "SSL_CERT_FILE", "SSL_CERT_DIR"];

/// The interpreter facts an environment depends on. Querying them costs a
/// process start, so each worker interpreter is inspected once per node.
#[derive(Clone)]
struct Interpreter {
    identity: String,
    site: PathBuf,
}
static INTERPRETERS: Mutex<BTreeMap<PathBuf, Interpreter>> = Mutex::new(BTreeMap::new());

/// Return the interpreter for a staged repository: the worker interpreter
/// itself without a root `uv.lock`, otherwise the provisioned environment.
pub(crate) fn interpreter(source: &tl_repo::GitVfs, paths: &[String], python: &Path) -> Result<PathBuf> {
    if !paths.iter().any(|path| path == LOCK) {
        return Ok(python.to_owned());
    }
    if !paths.iter().any(|path| path == PROJECT) {
        return Err(invalid(format!("{LOCK} requires {PROJECT} at the repository root")));
    }
    let read = |path: &str| -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        source.copy_file(path, MANIFEST_LIMIT, &mut bytes)?;
        Ok(bytes)
    };
    provision(&read(LOCK)?, &read(PROJECT)?, python, &super::cache::home()?.join("python"))
}

/// Build or reuse the environment for one lock below `cache`.
pub(super) fn provision(lock: &[u8], project: &[u8], python: &Path, cache: &Path) -> Result<PathBuf> {
    let base = inspect(python)?;
    let version = tool_version()?;
    let layer = base.site.as_os_str().as_encoded_bytes();
    let key = digest("python-env-v1", [lock, project, version.as_bytes(), base.identity.as_bytes(), layer]);
    let target = cache.join(&key);
    let executable = target.join("bin/python");
    // A published directory is complete because publication is one rename.
    if target.is_dir() {
        return Ok(executable);
    }
    create_dir_all(cache).map_err(runtime)?;
    let guard = File::options()
        .write(true)
        .create(true)
        .truncate(false)
        .open(cache.join(format!("{key}.lock")))
        .map_err(runtime)?;
    guard.lock().map_err(runtime)?;
    if target.is_dir() {
        return Ok(executable);
    }
    let scratch = TempDir::new_in(cache).map_err(runtime)?;
    let (project_dir, env) = (scratch.path().join("project"), scratch.path().join("env"));
    create_dir_all(&project_dir).map_err(runtime)?;
    write(project_dir.join(LOCK), lock).map_err(runtime)?;
    write(project_dir.join(PROJECT), project).map_err(runtime)?;
    // Relocatable scripts keep console entry points valid after the rename.
    uv(&project_dir, &env, &["venv", "--quiet", "--relocatable", "--python"], python)?;
    uv(
        &project_dir,
        &env,
        &["sync", "--quiet", "--frozen", "--no-install-project", "--python"],
        &env.join("bin/python"),
    )?;
    let site = query(&env.join("bin/python"))?.site;
    write(site.join("_tensorlane_worker.pth"), format!("{}\n", base.site.display())).map_err(runtime)?;
    rename(&env, &target).map_err(runtime)?;
    Ok(executable)
}

fn command() -> Command {
    let mut command = Command::new("uv");
    command.env_clear();
    for name in UV_ENV {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    command
}

fn run(command: &mut Command) -> Result<Vec<u8>> {
    let output = command.output().map_err(|error| {
        runtime(format!("{LOCK} requires uv on the node PATH to provision Python packages: {error}"))
    })?;
    if !output.status.success() {
        let tail = &output.stderr[output.stderr.len().saturating_sub(2000)..];
        let message = String::from_utf8_lossy(tail);
        return Err(runtime(format!("uv failed to provision the pinned {LOCK}: {}", message.trim())));
    }
    Ok(output.stdout)
}

fn uv(project: &Path, env: &Path, args: &[&str], python: &Path) -> Result<()> {
    let mut command = command();
    command.current_dir(project).args(args).arg(python).env("UV_PROJECT_ENVIRONMENT", env);
    if args[0] == "venv" {
        command.arg(env);
    }
    run(&mut command).map(drop)
}

fn tool_version() -> Result<String> {
    static VERSION: Mutex<Option<String>> = Mutex::new(None);
    let mut cached = VERSION.lock().map_err(runtime)?;
    if let Some(version) = &*cached {
        return Ok(version.clone());
    }
    let output = run(command().arg("--version"))?;
    let version = String::from_utf8(output).map_err(runtime)?.trim().to_owned();
    *cached = Some(version.clone());
    Ok(version)
}

fn inspect(python: &Path) -> Result<Interpreter> {
    let mut known = INTERPRETERS.lock().map_err(runtime)?;
    if let Some(found) = known.get(python) {
        return Ok(found.clone());
    }
    let found = query(python)?;
    known.insert(python.to_owned(), found.clone());
    Ok(found)
}

fn query(python: &Path) -> Result<Interpreter> {
    // Isolated mode ignores the caller's PYTHON* variables and user site.
    let script = "import sys, sysconfig\nprint(sysconfig.get_path('purelib'))\nprint(sys.base_prefix, sys.version, sys.implementation.cache_tag, sysconfig.get_platform())";
    let output =
        Command::new(python).args(["-IB", "-c", script]).env_clear().output().map_err(|error| {
            runtime(format!("failed to start worker Python {}: {error}", python.display()))
        })?;
    let text = String::from_utf8(output.stdout).map_err(runtime)?;
    let (site, identity) = text
        .trim()
        .split_once('\n')
        .filter(|_| output.status.success())
        .ok_or_else(|| runtime(format!("failed to inspect worker Python {}", python.display())))?;
    Ok(Interpreter { identity: identity.to_owned(), site: PathBuf::from(site) })
}
