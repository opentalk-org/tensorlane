//! Executables for Rust operations: the crate of the operation, linked with a generated `main` and the SDK.
//! What one machine has built, others with the same target get from the store, and need no compiler.
mod cache;

use std::env::{self, consts};
use std::ffi::{OsStr, OsString};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tl_core::{Digest, Hash, Map, Result, digest, invalid, runtime};

use super::system::SystemEnv;
use crate::paths::{hit, lock_file, private_dir, sweep};
use crate::source::Tree;

pub use cache::{operations, precompile, resolve};

/// Unused executables stay this long.
const KEEP: Duration = Duration::from_secs(60 * 24 * 3600);
/// All that a build sees of this environment. Its scripts and macros are code of the project, and the rest could
/// have credentials.
const PASSED: [&str; 7] =
    ["PATH", "HOME", "CARGO_HOME", "RUSTUP_HOME", "TMPDIR", "SSL_CERT_FILE", "SSL_CERT_DIR"];

const LIBRARY: &str = "librs_worker.rlib";

/// The compiler of this machine and the SDK that belongs to this binary.
struct Toolchain {
    sysroot: PathBuf,
    sdk: PathBuf,
    /// Where the dependencies of the SDK are.
    deps: PathBuf,
    identity: String,
    /// Its tools and libraries come before those of this machine.
    system: Option<SystemEnv>,
}

/// What machines have to share to run the same executable. Needs no compiler.
fn host_target() -> String {
    let (arch, os) = (consts::ARCH, consts::OS);
    let libc = if cfg!(target_env = "musl") { "-musl" } else { "-gnu" };
    format!("{arch}-{os}{}", if os == "linux" { libc } else { "" })
}

/// Answer of a tool. It runs outside the project, whose configuration must not choose another toolchain.
fn ask(program: &str, args: &[&str]) -> Result<String> {
    let output = tl_repo::tool_command(program).args(args).current_dir("/").output();
    let output = output.map_err(|error| runtime(format!("Rust operations need {program}: {error}")))?;
    if !output.status.success() {
        return Err(runtime(format!("{program} does not work: {}", String::from_utf8_lossy(&output.stderr))));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

/// Where the SDK should be: what the environment names, or what belongs to the executable `exe`. Cargo puts it beside
/// that, a release has it in `lib/tensorlane` beside `bin`.
fn library(named: Option<OsString>, exe: &Path) -> PathBuf {
    if let Some(named) = named.filter(|named| !named.is_empty()) {
        return named.into();
    }
    let beside = exe.with_file_name(LIBRARY);
    let released = exe.parent().map(|bin| bin.join("../lib/tensorlane").join(LIBRARY));
    released.filter(|released| !beside.is_file() && released.is_file()).unwrap_or(beside)
}

/// Cargo leaves a copy beside the directory of the dependencies, and the original in it.
fn dependencies(sdk: &Path) -> PathBuf {
    let own = sdk.parent().filter(|dir| dir.ends_with("deps")).map(Path::to_owned);
    own.unwrap_or_else(|| sdk.with_file_name("deps"))
}

impl Toolchain {
    fn find(package: bool, system: Option<&SystemEnv>) -> Result<Self> {
        let sdk = library(env::var_os("TL_RS_WORKER_RLIB"), &env::current_exe().map_err(runtime)?);
        let sdk = sdk.canonicalize().map_err(|error| {
            invalid(format!(
                "Rust operations need {LIBRARY} beside tl, in ../lib/tensorlane or in TL_RS_WORKER_RLIB: {}: {error}",
                sdk.display()
            ))
        })?;
        let deps = dependencies(&sdk);
        let mut library = Digest::new("rust-sdk");
        library.add(&fs::read(&sdk).map_err(runtime)?);
        let cargo = if package { ask("cargo", &["--version"])? } else { String::new() };
        let locked = system.map(|system| system.key.clone()).unwrap_or_default();
        let identity = [ask("rustc", &["-vV"])?, cargo, library.finish(), locked].join("\n");
        let sysroot = ask("rustc", &["--print", "sysroot"])?.into();
        Ok(Self { sysroot, sdk, deps, identity, system: system.cloned() })
    }

    fn tool(&self, name: &str) -> Command {
        let mut command = Command::new(self.sysroot.join("bin").join(name));
        command.env_clear();
        command.envs(PASSED.iter().filter_map(|name| Some((name, env::var_os(name)?))));
        if let Some(system) = &self.system {
            for (name, own) in [("PATH", system.bin_dir()), ("PKG_CONFIG_PATH", system.pkg_config_dir())] {
                let here = env::var_os(name).filter(|here| !here.is_empty());
                let dirs: Vec<_> = [own.into_os_string()].into_iter().chain(here).collect();
                command.env(name, dirs.join(OsStr::new(":")));
            }
        }
        // Cargo reads its configuration from the parents of the working directory.
        command.env("CARGO_TERM_COLOR", "never").current_dir("/").stdin(Stdio::null());
        command
    }

    fn link(&self, command: &mut Command) {
        command.arg("--extern").arg(format!("rs_worker={}", self.sdk.display()));
        command.arg("-L").arg(format!("dependency={}", self.deps.display()));
        // A library names what it links with, but not where a build script found that.
        if let Some(system) = &self.system {
            command.arg("-L").arg(format!("native={}", system.prefix.join("lib").display()));
        }
    }

    fn rustc(&self) -> Command {
        let mut command = self.tool("rustc");
        command.args(["--edition=2024", "-Copt-level=2", "-Cstrip=debuginfo", "--error-format=json"]);
        command
    }

    /// Compile a single file.
    fn file(&self, entry: &Path, out: &Path) -> Result<PathBuf> {
        let library = out.join("liboperator.rlib");
        let mut command = self.rustc();
        command.args(["--crate-type=rlib", "--crate-name", "operator", "-o"]).arg(&library).arg(entry);
        self.link(&mut command);
        let output = command.output().map_err(runtime)?;
        if output.status.success() { Ok(library) } else { Err(failure(&output.stderr)) }
    }

    /// Compile a package. Its lock file pins every version, and Cargo downloads what is missing.
    fn package(&self, root: &Path, entry: &Path, profile: &str, target: &Path) -> Result<PathBuf> {
        let manifest = entry.ancestors().skip(1).take_while(|dir| dir.starts_with(root));
        let manifest = manifest.map(|dir| dir.join("Cargo.toml")).find(|path| path.is_file());
        let manifest = manifest.ok_or_else(|| invalid("a Rust package needs its Cargo.toml"))?;
        let mut command = self.tool("cargo");
        command.env("RUSTC", self.sysroot.join("bin/rustc"));
        command.args(["rustc", "--locked", "--lib", "--message-format=json", "--profile", profile]);
        command.arg("--manifest-path").arg(manifest).arg("--target-dir").arg(target).arg("--");
        self.link(&mut command);
        let output = command.output().map_err(runtime)?;
        if !output.status.success() {
            let mut reported = output.stdout.split(|byte| *byte == b'\n').filter_map(|line| {
                let message = serde_json::from_slice::<Value>(line).ok()?;
                compiler_error(&message["message"])
            });
            let detail = reported.next_back();
            let detail = detail.unwrap_or_else(|| String::from_utf8_lossy(&output.stderr).trim().to_owned());
            return Err(runtime(format!("the Rust package does not compile: {detail}")));
        }
        artifact(&output.stdout, entry).ok_or_else(|| runtime("Cargo named no library"))
    }

    fn executable(&self, main: &Path, library: &Path, out: &Path) -> Result<PathBuf> {
        let worker = out.join("worker");
        let mut command = self.rustc();
        command.arg("--extern").arg(format!("operator={}", library.display()));
        if let Some(dir) = library.parent().filter(|dir| *dir != out) {
            command.arg("-L").arg(format!("dependency={}", dir.join("deps").display()));
        }
        command.arg("-o").arg(&worker).arg(main);
        self.link(&mut command);
        let output = command.output().map_err(runtime)?;
        if output.status.success() { Ok(worker) } else { Err(failure(&output.stderr)) }
    }
}

/// The library that Cargo built from `entry`.
fn artifact(messages: &[u8], entry: &Path) -> Option<PathBuf> {
    messages.split(|byte| *byte == b'\n').find_map(|line| {
        let message = serde_json::from_slice::<Value>(line).ok()?;
        let ours = message["reason"] == "compiler-artifact"
            && message["target"]["src_path"].as_str().map(Path::new) == Some(entry);
        let files = message["filenames"].as_array().filter(|_| ours)?;
        files.iter().filter_map(Value::as_str).find(|name| name.ends_with(".rlib")).map(PathBuf::from)
    })
}

/// One error with its place.
fn compiler_error(message: &Value) -> Option<String> {
    if message["level"] != "error" {
        return None;
    }
    let span = message["spans"].as_array()?.iter().find(|span| span["is_primary"] == true)?;
    let code = message["code"]["code"].as_str().map(|code| format!("{code} ")).unwrap_or_default();
    let (line, column) = (span["line_start"].as_u64()?, span["column_start"].as_u64()?);
    Some(format!("{code}{} at {line}:{column}", message["message"].as_str()?))
}

fn failure(stderr: &[u8]) -> tl_core::Error {
    let lines = stderr.split(|byte| *byte == b'\n');
    let error = lines.filter_map(|line| compiler_error(&serde_json::from_slice(line).ok()?)).next();
    let detail = error.unwrap_or_else(|| String::from_utf8_lossy(stderr).trim().to_owned());
    runtime(format!("the Rust operation does not compile: {detail}"))
}

/// One executable: what it is made from, and what it is called everywhere.
struct Build {
    tree: Arc<Tree>,
    entry: String,
    symbol: String,
    /// The files that go into it, with their hashes.
    inputs: Map<String, Hash>,
    /// Its generated `main`.
    wrapper: String,
    /// The Cargo profile of a package, and its lock file if it has its own.
    profile: Option<String>,
    lock: Option<String>,
    /// Its name in the store. Any machine can tell it, so no compiler is part of it.
    key: Hash,
}

impl Build {
    fn compile(&self, tools: &Toolchain) -> Result<PathBuf> {
        let cache = cache()?;
        let target = cache.join(digest("rust-build-v3", [&tools.identity, &self.key]));
        if hit(&target)? {
            return Ok(target);
        }
        private_dir(&cache)?;
        let guard = lock_file(&target.with_extension("lock"))?;
        guard.lock().map_err(runtime)?;
        if hit(&target)? {
            return Ok(target);
        }
        sweep(&cache, KEEP)?;
        // Only the declared files, so that a build cannot depend on one that its key does not cover.
        let staged = tempfile::tempdir_in(&cache).map_err(runtime)?;
        let (source, out) = (staged.path().join("source"), staged.path().join("out"));
        fs::create_dir(&out).map_err(runtime)?;
        for (path, hash) in &self.inputs {
            let (bytes, to) = (fs::read(self.tree.dir.join(path)).map_err(runtime)?, source.join(path));
            if digest("rust-input", bytes.chunks(64 << 10)) != *hash {
                return Err(invalid(format!("{path} changed after it was captured")));
            }
            fs::create_dir_all(to.parent().unwrap_or(&source)).map_err(runtime)?;
            fs::write(to, bytes).map_err(runtime)?;
        }
        if let Some(lock) = &self.lock {
            let lock = source.join(lock);
            fs::copy(&lock, lock.with_file_name("Cargo.lock")).map_err(runtime)?;
        }
        let main = out.join("main.rs");
        fs::write(&main, &self.wrapper).map_err(runtime)?;
        let entry = source.join(&self.entry);
        let library = match &self.profile {
            None => tools.file(&entry, &out)?,
            // Of this build alone: another revision or project could leave something in a shared one.
            Some(profile) => tools.package(&source, &entry, profile, &staged.path().join("target"))?,
        };
        let worker = tools.executable(&main, &library, &out)?;
        File::open(&worker).and_then(|file| file.sync_all()).map_err(runtime)?;
        fs::rename(&worker, &target).map_err(runtime)?;
        Ok(target)
    }
}

fn cache() -> Result<PathBuf> {
    Ok(crate::paths::cache()?.join("builds/rust"))
}

#[cfg(test)]
#[path = "../../tests/unit/rust_builds.rs"]
mod tests;
