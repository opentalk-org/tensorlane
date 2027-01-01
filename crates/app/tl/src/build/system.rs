//! System environments of projects. One with a `pixi.lock` gets the libraries and tools that it pins. Each is installed
//! once, where it stays, and is complete as soon as it has its marker.
use std::ffi::{OsStr, OsString};
use std::fs::{self, File};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use serde::Deserialize;
use tl_core::{Result, digest, invalid, repo_path, runtime};
use tl_leaf::decode_toml;

use crate::paths::{hit, lock_file, private_dir, sweep};

const SETTINGS: &str = "tl.toml";
const MANIFEST: &str = "pixi.toml";
/// The name that pixi reads, whatever the project calls its lock file.
const LOCK: &str = "pixi.lock";
/// Written last into the directory of an environment.
const READY: &str = "ready";
/// Unused environments stay this long.
const KEEP: Duration = Duration::from_secs(60 * 24 * 3600);
/// All that pixi needs. Credentials in the variables of this process never reach an environment.
const PIXI_ENV: [&str; 7] =
    ["PATH", "HOME", "PIXI_CACHE_DIR", "RATTLER_CACHE_DIR", "TMPDIR", "SSL_CERT_FILE", "SSL_CERT_DIR"];

/// A materialized pixi system environment prefix for a project tree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SystemEnv {
    /// Stable content digest of the locked system environment (safe to mix into Rust build keys).
    pub key: String,
    /// Root directory of the materialized conda/pixi prefix (contains `bin/`, `lib/`, etc.).
    pub prefix: PathBuf,
}

impl SystemEnv {
    pub fn bin_dir(&self) -> PathBuf {
        self.prefix.join("bin")
    }

    pub fn pkg_config_dir(&self) -> PathBuf {
        self.prefix.join("lib/pkgconfig")
    }
}

#[derive(Deserialize)]
struct Settings {
    system: Option<System>,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct System {
    lockfile: String,
    environment: String,
}

impl Default for System {
    fn default() -> Self {
        Self { lockfile: LOCK.into(), environment: "default".into() }
    }
}

/// What decides the contents of an environment, together with the platform.
struct Inputs {
    lock: String,
    manifest: String,
    environment: String,
}

/// The text of a file of the project, or `None` if there is no such file.
fn read(dir: &Path, name: &str) -> Result<Option<String>> {
    match fs::read_to_string(dir.join(name)) {
        Ok(text) => Ok(Some(text)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(runtime(format!("cannot read {name}: {error}"))),
    }
}

fn slug(name: &str) -> bool {
    !name.is_empty()
        && !matches!(name, "." | "..")
        && !name.starts_with('-')
        && name.bytes().all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
}

impl Inputs {
    fn read(dir: &Path) -> Result<Option<Self>> {
        let settings =
            read(dir, SETTINGS)?.map(|text| decode_toml::<Settings>(&text, SETTINGS)).transpose()?;
        let declared = settings.and_then(|settings| settings.system);
        let explicit = declared.is_some();
        let System { lockfile, environment } = declared.unwrap_or_default();
        if !slug(&lockfile)
            || repo_path(&lockfile).is_err()
            || !lockfile.ends_with(".lock")
            || lockfile == "tl.lock"
        {
            return Err(invalid(format!(
                "system.lockfile in {SETTINGS} must be a .lock file in the project root"
            )));
        }
        if !slug(&environment) {
            return Err(invalid(format!("system.environment in {SETTINGS} must be a plain name")));
        }
        let Some(lock) = read(dir, &lockfile)? else {
            let missing = format!("[system] in {SETTINGS} needs {lockfile}, which `pixi lock` creates");
            return if explicit { Err(invalid(missing)) } else { Ok(None) };
        };
        let manifest = read(dir, MANIFEST)?.ok_or_else(|| {
            invalid(format!("{lockfile} needs the {MANIFEST} that it was made from beside it"))
        })?;
        Ok(Some(Self { lock, manifest, environment }))
    }

    /// The version of pixi is no part of this: the lock file pins every package, and a hit must not start pixi.
    fn key(&self) -> String {
        let platform = [std::env::consts::ARCH, std::env::consts::OS].join("-");
        digest("system-env-v1", [&self.lock, &self.manifest, &self.environment, &platform])
    }

    /// Packages keep the path of their prefix in `.pc` files, scripts and binaries, so an environment cannot be moved
    /// after it was installed. It is installed in its final place, and counts only with its marker.
    fn materialize(&self, cache: &Path, pixi: &OsStr) -> Result<SystemEnv> {
        let key = self.key();
        let target = cache.join(&key);
        let env = SystemEnv { key, prefix: target.join(".pixi/envs").join(&self.environment) };
        if usable(&target, &env.prefix, &self.environment)? {
            return Ok(env);
        }
        private_dir(cache)?;
        let guard = lock_file(&target.with_extension("lock"))?;
        guard.lock().map_err(runtime)?;
        if usable(&target, &env.prefix, &self.environment)? {
            return Ok(env);
        }
        sweep(cache, KEEP)?;
        // What an interrupted installation left.
        remove(&target)?;
        if let Err(error) = self.install(&target, &env.prefix, pixi, &guard) {
            // The next attempt removes what cannot be deleted now.
            let _ = remove(&target);
            return Err(error);
        }
        Ok(env)
    }

    fn install(&self, target: &Path, prefix: &Path, pixi: &OsStr, guard: &File) -> Result<()> {
        private_dir(target)?;
        let manifest = target.join(MANIFEST);
        fs::write(&manifest, &self.manifest).map_err(runtime)?;
        fs::write(target.join(LOCK), &self.lock).map_err(runtime)?;
        fs::create_dir(target.join(".pixi")).map_err(runtime)?;
        // Settings of this user could put the environment elsewhere. Those of the project come first.
        fs::write(target.join(".pixi/config.toml"), "detached-environments = false\n").map_err(runtime)?;
        // Resolve relative executable paths before changing working directory to `target`.
        let program = Path::new(pixi);
        let resolved = (program.components().count() > 1 && program.is_relative())
            .then(|| std::path::absolute(program))
            .transpose()
            .map_err(runtime)?;
        let mut command = Command::new(resolved.as_deref().unwrap_or(program));
        command.env_clear();
        command.envs(PIXI_ENV.iter().filter_map(|name| Some((name, std::env::var_os(name)?))));
        command.args(["install", "--locked", "--manifest-path"]).arg(&manifest);
        command.args(["--environment", &self.environment]).current_dir(target);
        // The empty lock file is the input. If this process dies, pixi still holds the lock for as long as it writes.
        command.stdin(guard.try_clone().map_err(runtime)?);
        let output = command.output().map_err(|error| {
            runtime(format!("{LOCK} needs pixi, from pixi.sh or named by TL_PIXI: {error}"))
        })?;
        if !output.status.success() {
            let error = String::from_utf8_lossy(&output.stderr);
            return Err(runtime(format!("pixi cannot install the packages of {LOCK}: {}", error.trim())));
        }
        check_contained(target, prefix, &self.environment)?;
        let marker = tempfile::NamedTempFile::new_in(target).map_err(runtime)?;
        marker.as_file().sync_all().map_err(runtime)?;
        marker.persist(target.join(READY)).map(drop).map_err(runtime)
    }
}

fn check_contained(target: &Path, prefix: &Path, environment: &str) -> Result<()> {
    let missing = |error| runtime(format!("pixi installed no environment {environment}: {error}"));
    let root = target.canonicalize().map_err(runtime)?;
    let installed = prefix.canonicalize().map_err(missing)?;
    if !installed.starts_with(&root) {
        return Err(invalid(format!("the packages of {LOCK} are outside of their environment")));
    }
    for sub in ["bin", "lib/pkgconfig"] {
        let path = prefix.join(sub);
        if path.symlink_metadata().is_ok() && !path.canonicalize().map_err(runtime)?.starts_with(&installed) {
            return Err(invalid(format!("the packages of {LOCK} escape their environment")));
        }
    }
    Ok(())
}

fn usable(target: &Path, prefix: &Path, environment: &str) -> Result<bool> {
    if !(hit(target)? && target.join(READY).is_file() && prefix.is_dir()) {
        return Ok(false);
    }
    check_contained(target, prefix, environment)?;
    Ok(true)
}

fn remove(dir: &Path) -> Result<()> {
    match fs::remove_dir_all(dir) {
        Err(error) if error.kind() != ErrorKind::NotFound => Err(runtime(error)),
        _ => Ok(()),
    }
}

/// Identifies the system environment that the project in `dir` declares, if it has one. Only reads its files.
pub fn env_key(dir: &Path) -> Result<Option<String>> {
    let inputs = Inputs::read(dir)?;
    Ok(inputs.map(|of| digest("system-env-key-v1", [of.lock, of.manifest, of.environment])))
}

fn pixi() -> OsString {
    std::env::var_os("TL_PIXI").filter(|value| !value.is_empty()).unwrap_or_else(|| "pixi".into())
}

/// Whether this machine has pixi. Only looks for the program.
pub fn available() -> bool {
    let pixi = PathBuf::from(pixi());
    if pixi.components().count() > 1 {
        return pixi.is_file();
    }
    std::env::var_os("PATH")
        .is_some_and(|all| std::env::split_paths(&all).any(|dir| dir.join(&pixi).is_file()))
}

/// The system environment of the project in `dir`, if it has one. Installs it unless the cache has it.
pub fn environment(dir: &Path) -> Result<Option<SystemEnv>> {
    environment_with(dir, &pixi(), crate::paths::cache().map(|cache| cache.join("sys")))
}

/// A project without an environment needs no cache, so only others fail if there is none.
fn environment_with(dir: &Path, pixi: &OsStr, cache: Result<PathBuf>) -> Result<Option<SystemEnv>> {
    Inputs::read(dir)?.map(|inputs| inputs.materialize(&cache?, pixi)).transpose()
}

#[cfg(test)]
#[path = "../../tests/unit/system_env.rs"]
mod tests;
