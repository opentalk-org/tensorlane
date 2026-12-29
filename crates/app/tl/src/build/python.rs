//! Python environments of projects. One with a `uv.lock` gets the packages that it pins, on top of the
//! environment that has the SDK. It is built once, and complete as soon as it has its name.
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use tl_core::{Map, Result, digest, invalid, runtime};

use crate::paths::{hit, lock_file, private_dir, sweep};

const LOCK: &str = "uv.lock";
const PROJECT: &str = "pyproject.toml";
/// Unused environments stay this long.
const KEEP: Duration = Duration::from_secs(60 * 24 * 3600);
/// All that uv needs. Credentials never reach an environment.
const UV_ENV: [&str; 7] =
    ["PATH", "HOME", "UV_CACHE_DIR", "UV_OFFLINE", "UV_PYTHON_INSTALL_DIR", "SSL_CERT_FILE", "SSL_CERT_DIR"];
const QUERY: &str = "import sys, sysconfig
print(sysconfig.get_path('purelib'))
print(sys.base_prefix, sys.version, sys.implementation.cache_tag, sysconfig.get_platform())";

/// What an environment depends on in its interpreter.
#[derive(Clone)]
struct Interpreter {
    site: PathBuf,
    identity: String,
}

static KNOWN: Mutex<Map<PathBuf, Interpreter>> = Mutex::new(Map::new());

/// The interpreter that has the SDK: `TL_WORKER_PYTHON`, or that of the source tree this binary was built in.
pub fn base() -> Result<PathBuf> {
    if let Some(python) = std::env::var_os("TL_WORKER_PYTHON") {
        return Ok(python.into());
    }
    let exe = std::env::current_exe().map_err(runtime)?;
    let built = exe.ancestors().map(|dir| dir.join("py/.venv/bin/python")).find(|python| python.exists());
    built.ok_or_else(|| {
        invalid("Python operations need TL_WORKER_PYTHON, an interpreter with the tensorlane package")
    })
}

/// The interpreter for the project whose files are in `dir`.
pub fn interpreter(dir: &Path) -> Result<PathBuf> {
    let python = base()?;
    if !dir.join(LOCK).exists() {
        return Ok(python);
    }
    let read = |name: &str| {
        fs::read(dir.join(name)).map_err(|error| invalid(format!("{LOCK} needs {PROJECT}: {name}: {error}")))
    };
    let (lock, project) = (read(LOCK)?, read(PROJECT)?);
    let under = inspect(&python)?;
    let version = run(uv().arg("--version"))?;
    let site = under.site.as_os_str().as_encoded_bytes();
    let key = digest("python-env-v1", [&*lock, &*project, &*version, under.identity.as_bytes(), site]);
    let cache = crate::paths::cache()?.join("python");
    let target = cache.join(&key);
    let executable = target.join("bin/python");
    if hit(&target)? {
        return Ok(executable);
    }
    private_dir(&cache)?;
    let guard = lock_file(&cache.join(format!("{key}.lock")))?;
    guard.lock().map_err(runtime)?;
    if hit(&target)? {
        return Ok(executable);
    }
    sweep(&cache, KEEP)?;
    let scratch = tempfile::tempdir_in(&cache).map_err(runtime)?;
    let (source, env) = (scratch.path().join("project"), scratch.path().join("env"));
    fs::create_dir(&source).map_err(runtime)?;
    fs::write(source.join(LOCK), lock).map_err(runtime)?;
    fs::write(source.join(PROJECT), project).map_err(runtime)?;
    // Scripts have to work after the rename.
    run(uv()
        .current_dir(&source)
        .args(["venv", "--quiet", "--relocatable", "--python"])
        .arg(&python)
        .arg(&env))?;
    let inner = env.join("bin/python");
    let sync = ["sync", "--quiet", "--frozen", "--no-install-project", "--python"];
    run(uv().current_dir(&source).args(sync).arg(&inner).env("UV_PROJECT_ENVIRONMENT", &env))?;
    let layer = format!("{}\n", under.site.display());
    fs::write(query(&inner)?.site.join("_tensorlane_worker.pth"), layer).map_err(runtime)?;
    fs::rename(&env, &target).map_err(runtime)?;
    Ok(executable)
}

fn uv() -> Command {
    let mut command = Command::new("uv");
    command.env_clear();
    command.envs(UV_ENV.iter().filter_map(|name| Some((name, std::env::var_os(name)?))));
    command
}

fn run(command: &mut Command) -> Result<Vec<u8>> {
    let output = command
        .output()
        .map_err(|error| runtime(format!("{LOCK} needs uv to install its packages: {error}")))?;
    if !output.status.success() {
        let error = String::from_utf8_lossy(&output.stderr);
        return Err(runtime(format!("uv cannot install the packages of {LOCK}: {}", error.trim())));
    }
    Ok(output.stdout)
}

fn inspect(python: &Path) -> Result<Interpreter> {
    let mut known = KNOWN.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(found) = known.get(python) {
        return Ok(found.clone());
    }
    let found = query(python)?;
    known.insert(python.to_owned(), found.clone());
    Ok(found)
}

fn query(python: &Path) -> Result<Interpreter> {
    let failed = |error: &dyn std::fmt::Display| runtime(format!("{error}: {}", python.display()));
    let output = Command::new(python).args(["-IB", "-c", QUERY]).env_clear().output();
    let output = output.map_err(|error| failed(&error))?;
    let text = String::from_utf8_lossy(&output.stdout);
    let (site, identity) = text
        .trim()
        .split_once('\n')
        .filter(|_| output.status.success())
        .ok_or_else(|| failed(&String::from_utf8_lossy(&output.stderr)))?;
    Ok(Interpreter { site: site.into(), identity: identity.to_owned() })
}
