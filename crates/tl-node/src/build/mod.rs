//! A standalone Rust build has a lease but no payload or publication grant.
mod cache;
mod diagnostic;
mod input;
#[cfg(test)]
mod tests;
pub(crate) use cache::executable;

use crate::process::stage::{EXEC, Process, READ, allow, sandbox};
use cache::Cache;
use std::fs::{create_dir_all, write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use tempfile::TempDir;
use tl_core::{Result, digest, invalid, runtime};
use tl_job::{JobAssignment, JobEvent, JobTask, JobUpdate, RustSource};
use tl_repo::GitVfs;
use tl_run::{ArtifactId, Preview};
use tokio::sync::watch;
use tokio::task::spawn_blocking;

struct Toolchain {
    sysroot: PathBuf,
    sdk: PathBuf,
    deps: PathBuf,
    cache: Cache,
}

fn version(program: &str, args: &[&str]) -> Result<String> {
    // Query a trusted installation outside the checkout. Never discover a
    // toolchain from the project's rust-toolchain.toml or Cargo configuration.
    let output = std::process::Command::new(program).args(args).current_dir("/").output().map_err(runtime)?;
    if !output.status.success() {
        return Err(runtime(format!("failed to query {program}")));
    }
    Ok(String::from_utf8(output.stdout).map_err(runtime)?.trim().to_owned())
}

impl Toolchain {
    fn select(key: &str) -> Result<Self> {
        let sysroot = PathBuf::from(version("rustc", &["--print", "sysroot"])?);
        let compiler = version("rustc", &["-vV"])?;
        let libc = version("getconf", &["GNU_LIBC_VERSION"])?;
        let sdk = match std::env::var_os("TL_RS_WORKER_RLIB") {
            Some(path) => PathBuf::from(path),
            None => std::env::current_exe().map_err(runtime)?.with_file_name("librs_worker.rlib"),
        };
        if !sdk.is_absolute() {
            return Err(invalid("expected absolute TL_RS_WORKER_RLIB"));
        }
        let sdk = sdk.canonicalize().map_err(|_| invalid("missing Rust worker SDK"))?;
        let deps = sdk.with_file_name("deps");
        let library = cache::checksum(&sdk, 512 << 20, std::io::sink())?;
        // rustc -vV includes the host triple. This builder uses the default
        // architecture baseline and no CUDA or external Cargo packages.
        let key = digest("rust-build-v1", [key, &compiler, &libc, "cpu=baseline", "cuda=none", &library]);
        Ok(Self { sysroot, sdk, deps, cache: Cache::lock(key)? })
    }

    async fn compile(&self, root: &Path, out: &Path, entry: &Path, lib: bool) -> Result<()> {
        let temp = TempDir::new_in(out).map_err(runtime)?;
        let mut command = sandbox(root, temp.path())?;
        allow(&mut command, &self.sysroot, EXEC)?;
        allow(&mut command, &self.deps, READ)?;
        allow(&mut command, &self.sdk, "read-file")?;
        allow(
            &mut command,
            out,
            "refer,read-file,read-dir,write-file,make-dir,make-reg,remove-dir,remove-file,truncate",
        )?;
        if Path::new("/usr/bin").is_dir() {
            allow(&mut command, Path::new("/usr/bin"), EXEC)?;
        }
        command
            .env("PATH", "/run/current-system/sw/bin:/usr/bin:/bin")
            .arg(self.sysroot.join("bin/rustc"))
            .args(["--edition=2024", "-Copt-level=2", "-Cstrip=debuginfo"])
            .arg("--extern")
            .arg(format!("rs_worker={}", self.sdk.display()))
            .arg("-L")
            .arg(format!("dependency={}", self.deps.display()));
        let library = out.join("liboperator.rlib");
        if lib {
            command.args(["--crate-type=rlib", "--crate-name", "operator"]).arg("-o").arg(library);
        } else {
            command
                .arg("--extern")
                .arg(format!("operator={}", library.display()))
                .arg("-o")
                .arg(out.join("worker"));
        }
        command.arg("--error-format=json").arg(entry).stderr(std::process::Stdio::piped());
        let mut process = Process::start(command, temp)?;
        let stderr = process.stderr()?;
        let (status, diagnostic) = tokio::join!(process.finish(), diagnostic::drain(stderr));
        let phase = if lib { "Rust operator compilation" } else { "Rust worker link" };
        match (status, diagnostic?) {
            (Err(_), Some(detail)) => Err(runtime(format!("{phase} {detail}"))),
            (status, _) => status.map_err(|e| e.context(phase)),
        }
    }
}

struct Workspace {
    tools: Toolchain,
    source: TempDir,
    output: TempDir,
    entry: PathBuf,
    available: u64,
}

impl Workspace {
    fn prepare(tools: Toolchain, source: &GitVfs, request: RustSource, mut bytes: u64) -> Result<Self> {
        let root = TempDir::new().map_err(runtime)?;
        let output = TempDir::new_in(&tools.cache.root).map_err(runtime)?;
        for (path, expected) in &request.inputs {
            let target = root.path().join(path);
            create_dir_all(target.parent().unwrap()).map_err(runtime)?;
            let mut file = input::Input::new(std::fs::File::create_new(&target).map_err(runtime)?);
            bytes -= source.copy_file(path, bytes, &mut file)?;
            if file.finish() != *expected {
                return Err(invalid("Rust build input differs from captured revision"));
            }
        }
        bytes = bytes
            .checked_sub(request.wrapper.len() as u64)
            .ok_or_else(|| invalid("Rust wrapper exceeds grant"))?;
        write(output.path().join("main.rs"), request.wrapper).map_err(runtime)?;
        let entry = root.path().join(request.entry);
        Ok(Self { tools, source: root, output, entry, available: bytes })
    }
    async fn compile(self) -> Result<ArtifactId> {
        let out = self.output.path();
        self.tools.compile(self.source.path(), out, &self.entry, true).await?;
        self.tools.compile(self.source.path(), out, &out.join("main.rs"), false).await?;
        spawn_blocking(move || self.tools.cache.install(&self.output.path().join("worker"), self.available))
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
        let compile = async move {
            let result = spawn_blocking(move || {
                let tools = Toolchain::select(&key)?;
                if let Some(id) = tools.cache.lookup(bytes)? {
                    return Ok::<_, tl_core::Error>(Ok(id));
                }
                Ok(Err(Workspace::prepare(tools, &source, request, bytes)?))
            })
            .await
            .map_err(runtime)??;
            match result {
                Ok(id) => Ok(id),
                Err(workspace) => workspace.compile().await,
            }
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
