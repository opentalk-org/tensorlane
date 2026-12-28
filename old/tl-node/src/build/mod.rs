//! A Rust build has a lease but no payload or publication grant.
mod cache;
mod diagnostic;
mod input;
pub(crate) mod python;
mod shared;
#[cfg(test)]
mod tests;
pub(crate) use cache::{audit, executable};

use crate::process::stage::Process;
use cache::Cache;
use std::fs::{create_dir_all, write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::Arc;
use tempfile::TempDir;
use tl_core::{Result, digest, invalid, runtime};
use tl_job::{JobAssignment, JobEvent, JobTask, JobUpdate, RustSource};
use tl_repo::GitVfs;
use tl_run::{ArtifactId, Preview};
use tokio::process::Command;
use tokio::sync::watch;
use tokio::task::spawn_blocking;

struct Toolchain {
    sysroot: PathBuf,
    sdk: PathBuf,
    deps: PathBuf,
    key: tl_core::Hash,
}

fn version(program: &str, args: &[&str]) -> Result<String> {
    // Query a trusted installation outside the checkout. Never discover a
    // toolchain from the project's rust-toolchain.toml or Cargo configuration.
    let output = tl_repo::tool_command(program).args(args).current_dir("/").output().map_err(runtime)?;
    if !output.status.success() {
        return Err(runtime(format!("failed to query {program}")));
    }
    Ok(String::from_utf8(output.stdout).map_err(runtime)?.trim().to_owned())
}

/// A compiler process with the node user's own access, unlike a worker: Cargo
/// needs the network, the user's registry settings and the system libraries
/// that build scripts look for. Project tool configuration stays out, because
/// Cargo reads .cargo/config.toml from the ancestors of its cwd.
fn tool(program: PathBuf, temp: &Path) -> Command {
    let mut command = Command::new(program);
    // The build key does not cover flags from the environment. Tensorlane
    // settings can hold credentials that no build script needs.
    for (name, _) in std::env::vars_os() {
        let text = name.to_string_lossy();
        if ["TL_", "CARGO_BUILD_", "CARGO_PROFILE_"].iter().any(|prefix| text.starts_with(prefix))
            || ["RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS"].contains(&&*text)
        {
            command.env_remove(&name);
        }
    }
    command
        .env("TMPDIR", temp)
        .env("CARGO_TERM_COLOR", "never")
        .current_dir("/")
        .process_group(0)
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::null());
    command
}

pub(super) fn sdk_path() -> Result<PathBuf> {
    let sdk = match std::env::var_os("TL_RS_WORKER_RLIB") {
        Some(path) => PathBuf::from(path),
        None => std::env::current_exe().map_err(runtime)?.with_file_name("librs_worker.rlib"),
    };
    if !sdk.is_absolute() {
        return Err(invalid("expected absolute TL_RS_WORKER_RLIB"));
    }
    Ok(sdk)
}

impl Toolchain {
    fn select(key: &str, package: bool) -> Result<Self> {
        let sysroot = PathBuf::from(version("rustc", &["--print", "sysroot"])?);
        let compiler = version("rustc", &["-vV"])?;
        let libc = version("getconf", &["GNU_LIBC_VERSION"])?;
        let sdk = sdk_path()?;
        let sdk = sdk.canonicalize().map_err(|_| invalid("missing Rust worker SDK"))?;
        let deps = sdk.with_file_name("deps");
        let library = cache::checksum(&sdk, 512 << 20, std::io::sink())?;
        // rustc -vV includes the host triple. Cargo also participates in the
        // local artifact identity whenever it resolves a package target.
        let cargo = if package { version("cargo", &["--version"])? } else { String::new() };
        let key =
            digest("rust-build-v1", [key, &compiler, &libc, "cpu=baseline", "cuda=none", &library, &cargo]);
        Ok(Self { sysroot, sdk, deps, key })
    }

    async fn compile(
        &self,
        root: &Path,
        out: &Path,
        entry: &Path,
        library: Option<&Path>,
        profile: Option<&str>,
    ) -> Result<PathBuf> {
        let temp = TempDir::new_in(out).map_err(runtime)?;
        let rustc = self.sysroot.join("bin/rustc");
        let output = out.join(if library.is_some() { "worker" } else { "liboperator.rlib" });
        let mut command = if let Some(profile) = profile {
            let manifest = entry
                .ancestors()
                .skip(1)
                .take_while(|p| p.starts_with(root))
                .map(|p| p.join("Cargo.toml"))
                .find(|p| p.is_file())
                .ok_or_else(|| invalid("missing Rust library manifest"))?;
            let mut command = tool(self.sysroot.join("bin/cargo"), temp.path());
            // Cargo downloads missing crates into the user's own cache. The
            // lockfile still pins every version and checksum.
            command
                .env("RUSTC", rustc)
                .args([
                    "rustc",
                    "--locked",
                    "--lib",
                    "--jobs=1",
                    "--message-format=json",
                    "--profile",
                    profile,
                ])
                .arg("--manifest-path")
                .arg(manifest)
                .arg("--target-dir")
                .arg(out)
                .arg("--")
                .stdout(Stdio::piped());
            command
        } else {
            let mut command = tool(rustc, temp.path());
            command.args(["--edition=2024", "-Copt-level=2", "-Cstrip=debuginfo", "--error-format=json"]);
            if let Some(library) = library {
                command.arg("--extern").arg(format!("operator={}", library.display()));
                if let Some(parent) = library.parent().filter(|p| *p != out) {
                    command.arg("-L").arg(format!("dependency={}", parent.join("deps").display()));
                }
            } else {
                command.args(["--crate-type=rlib", "--crate-name", "operator"]);
            }
            command.arg("-o").arg(&output).arg(entry);
            command
        };
        command
            .arg("--extern")
            .arg(format!("rs_worker={}", self.sdk.display()))
            .arg("-L")
            .arg(format!("dependency={}", self.deps.display()))
            .stderr(Stdio::piped());
        let mut process = Process::start(command, temp)?;
        let stderr = process.stderr()?;
        let stdout = process.stdout();
        let (status, diagnostic, artifact) = tokio::join!(
            process.finish(),
            diagnostic::drain(stderr),
            diagnostic::artifact(stdout, entry, out)
        );
        let phase = if library.is_some() { "Rust worker link" } else { "Rust operator compilation" };
        let (artifact, reported) = artifact?;
        match (status, diagnostic?.or(reported)) {
            (Err(_), Some(detail)) => Err(runtime(format!("{phase} {detail}"))),
            // Cargo's own text can hold paths and project source.
            (Err(_), None) if profile.is_some() => Err(runtime(format!(
                "{phase} failed without a compiler error: a crate could not be downloaded, \
                 Cargo.lock is out of date or a build script failed"
            ))),
            (status, _) => {
                status.map_err(|e| e.context(phase))?;
                if profile.is_some() {
                    artifact.ok_or_else(|| invalid("missing Cargo library output"))
                } else {
                    Ok(output)
                }
            }
        }
    }
}

struct Workspace {
    cache: Cache,
    tools: Toolchain,
    source: TempDir,
    output: TempDir,
    entry: PathBuf,
    profile: Option<String>,
    available: u64,
}

impl Workspace {
    fn prepare(
        tools: Toolchain,
        cache: Cache,
        source: &GitVfs,
        request: RustSource,
        mut bytes: u64,
    ) -> Result<Self> {
        let root = TempDir::new().map_err(runtime)?;
        let output = TempDir::new_in(&cache.root).map_err(runtime)?;
        for (path, expected) in &request.inputs {
            let target = root.path().join(path);
            create_dir_all(target.parent().unwrap()).map_err(runtime)?;
            let mut file = input::Input::new(std::fs::File::create_new(&target).map_err(runtime)?);
            bytes -= source.copy_file(path, bytes, &mut file)?;
            if file.finish() != *expected {
                return Err(invalid("Rust build input differs from captured revision"));
            }
        }
        if let Some(name) = request.custom_lock {
            let lock = root.path().join(name);
            std::fs::hard_link(&lock, lock.with_file_name("Cargo.lock"))
                .map_err(|e| runtime(format!("staging custom Cargo lockfile: {e}")))?;
        }
        bytes = bytes
            .checked_sub(request.wrapper.len() as u64)
            .ok_or_else(|| invalid("Rust wrapper exceeds grant"))?;
        write(output.path().join("main.rs"), request.wrapper).map_err(runtime)?;
        let entry = root.path().join(request.entry);
        Ok(Self {
            tools,
            cache,
            source: root,
            output,
            entry,
            profile: request.cargo_profile,
            available: bytes,
        })
    }
    async fn compile(self) -> Result<ArtifactId> {
        let out = self.output.path();
        let library =
            self.tools.compile(self.source.path(), out, &self.entry, None, self.profile.as_deref()).await?;
        self.tools.compile(self.source.path(), out, &out.join("main.rs"), Some(&library), None).await?;
        spawn_blocking(move || self.cache.install(&self.output.path().join("worker"), self.available))
            .await
            .map_err(runtime)?
    }
}

pub fn build(
    job: Arc<JobAssignment>,
    source: Arc<GitVfs>,
    request: RustSource,
    mut cancelled: watch::Receiver<bool>,
) -> Pin<Box<dyn Future<Output = Result<[JobEvent; 2]>> + Send>> {
    Box::pin(async move {
        job.validate()?;
        let JobTask::Build { build_key, abi } = &job.task else {
            return Err(invalid("expected Rust build lease"));
        };
        if *abi != RustSource::ABI
            || request.key()? != *build_key
            || source.preview() != Preview::Commit(job.git_sha.clone())
            || job.resources.cpu_millis == 0
            || job.resources.ram_bytes == 0
            || job.resources.disk_bytes == 0
        {
            return Err(invalid("Rust build differs from its grant"));
        }
        let bytes = job.resources.disk_bytes.min(job.resources.ram_bytes);
        let key = build_key.clone();
        let entry = request.entry.clone();
        let package = request.cargo_profile.is_some();
        let compile = async {
            let tools = spawn_blocking(move || Toolchain::select(&key, package)).await.map_err(runtime)??;
            let artifact = tools.key.clone();
            let work = async move {
                let result = spawn_blocking(move || {
                    let cache = Cache::lock(tools.key.clone())?;
                    if let Some(id) = cache.lookup(bytes)? {
                        return Ok::<_, tl_core::Error>(Ok(id));
                    }
                    Ok(Err(Workspace::prepare(tools, cache, &source, request, bytes)?))
                })
                .await
                .map_err(runtime)??;
                match result {
                    Ok(id) => Ok(id),
                    Err(workspace) => workspace.compile().await,
                }
            };
            shared::join(&job, artifact, crate::process::limits::enforce(job.resources.clone(), work)).await
        };
        let binary = tokio::select! {
            biased;
            _=cancelled.wait_for(|v|*v)=>return Err(runtime("Rust build lease revoked")),
            result=compile=>result.map_err(|e|e.context(&entry))?,
        };
        let event = |sequence, update| JobEvent { sequence, update, lease: job.lease.clone() };
        Ok([
            event(0, JobUpdate::Built { build_key: build_key.clone(), binary }),
            event(
                1,
                JobUpdate::Finished { metrics: Default::default(), failed_rows: 0, segments_root: None },
            ),
        ])
    })
}
