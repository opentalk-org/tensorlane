//! Materialize immutable sources and constrain each invocation.
use rustix::process::{Pid, Signal, kill_process_group};
use std::fs::{File, create_dir_all};
use std::os::{fd::OwnedFd, unix::net::UnixStream as Socket};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use tempfile::TempDir;
use tl_core::{Result, invalid, repo_path, runtime};
use tl_repo::GitVfs;
use tl_run::ArtifactId;
use tl_source::Vfs;
use tokio::net::UnixStream;
use tokio::process::{Child, Command};
use tokio::sync::watch;

pub(crate) struct Stage {
    pub(super) root: TempDir,
    pub(super) scratch_bytes: u64,
    executable: PathBuf,
    python: Option<Runtime>,
}

/// Paths a Python worker may read: its environment, the interpreter
/// installation it runs, and the worker environment it is layered on.
struct Runtime {
    environment: PathBuf,
    base: PathBuf,
    layer: Option<PathBuf>,
}

fn prefix(executable: &Path) -> Result<PathBuf> {
    let dir =
        executable.parent().and_then(Path::parent).ok_or_else(|| invalid("invalid worker interpreter"))?;
    if !dir.is_absolute() || dir.parent().is_none() {
        return Err(invalid("expected a dedicated Python installation"));
    }
    dir.canonicalize().map_err(runtime)
}

pub(super) fn pair() -> Result<(UnixStream, Socket)> {
    let (endpoint, child) = Socket::pair().map_err(runtime)?;
    endpoint.set_nonblocking(true).map_err(runtime)?;
    Ok((UnixStream::from_std(endpoint).map_err(runtime)?, child))
}

impl Stage {
    pub fn prepare(
        source: std::sync::Arc<GitVfs>,
        python: Option<PathBuf>,
        binary: Option<ArtifactId>,
        scratch: PathBuf,
        mut bytes: u64,
        cancelled: watch::Receiver<bool>,
    ) -> Result<Self> {
        let root = TempDir::new_in(scratch.canonicalize().map_err(runtime)?).map_err(runtime)?;
        if let Some(binary) = binary {
            let executable = crate::build::executable(&binary, root.path(), bytes)?;
            let size = executable.metadata().map_err(runtime)?.len();
            return Ok(Self { root, executable, python: None, scratch_bytes: bytes.saturating_sub(size) });
        }
        let worker = python.ok_or_else(|| invalid("missing Python worker environment"))?;
        let layer = prefix(&worker)?;
        if !layer.join("pyvenv.cfg").is_file() {
            return Err(invalid("worker requires a dedicated Python environment"));
        }
        let paths = source.paths();
        // A repository with a root uv.lock runs in its provisioned packages,
        // layered on the worker environment that provides the SDK.
        if super::revoked(&cancelled) {
            return Err(runtime("worker lease revoked during staging"));
        }
        let python = crate::build::python::interpreter(&source, &paths, &worker)?;
        let environment = prefix(&python)?;
        let layer = (environment != layer).then_some(layer);
        let base = prefix(&python.canonicalize().map_err(runtime)?)?;
        let runtime_paths = [Some(&environment), Some(&base), layer.as_ref()];
        if runtime_paths.into_iter().flatten().any(|path| root.path().starts_with(path)) {
            return Err(invalid("worker scratch must be separate from the runtime"));
        }
        for path in paths {
            if super::revoked(&cancelled) {
                return Err(runtime("worker lease revoked during staging"));
            }
            let target = root.path().join(repo_path(&path)?);
            create_dir_all(target.parent().unwrap()).map_err(runtime)?;
            let mut file = File::create_new(target).map_err(runtime)?;
            bytes -= source.copy_file(&path, bytes, &mut file)?;
        }
        let installed = Some(Runtime { environment, base, layer });
        Ok(Self { root, executable: python, python: installed, scratch_bytes: bytes })
    }

    pub async fn start(&self, args: &[&str]) -> Result<(Process, UnixStream)> {
        let temp = TempDir::new_in(self.root.path().parent().unwrap()).map_err(runtime)?;
        let mount = if args.contains(&"--service") {
            None
        } else {
            super::mount::Mount::open(self.root.path().parent().unwrap()).await?
        };
        let (socket, child) = pair()?;
        let mut command = sandbox(self.root.path(), temp.path())?;
        super::gpu::configure(&mut command)?;
        if let Some(view) = &mount {
            allow(&mut command, view.path(), READ)?;
            command.env("TL_FUSE", "1");
        }
        command.stdin(Stdio::from(OwnedFd::from(child)));
        if let Some(Runtime { environment, base, layer }) = &self.python {
            allow(&mut command, base, EXEC)?;
            allow(&mut command, environment, READ)?;
            // Expose operator-installed tool names without inheriting the
            // host PATH. Landlock still checks the final executable.
            let mut bins = vec![environment.join("bin")];
            if let Some(layer) = layer {
                allow(&mut command, layer, READ)?;
                bins.push(layer.join("bin"));
            }
            command.env("PATH", std::env::join_paths(bins).map_err(runtime)?);
            command.arg(&self.executable).args(["-IBu", "-m", "tensorlane.worker"]);
        } else {
            allow(&mut command, &self.executable, "read-file,execute")?;
            command.arg(&self.executable);
        }
        command.args(args);
        let mut process = Process::start(command, temp)?;
        process.mount = mount;
        Ok((process, socket))
    }
}

pub(crate) const EXEC: &str = "read-file,read-dir,execute";
pub(crate) const READ: &str = "read-file,read-dir";

pub(crate) fn allow(command: &mut Command, path: &Path, rights: &str) -> Result<()> {
    let name = path.to_str().ok_or_else(|| invalid("worker path must be UTF-8"))?;
    command.arg("--landlock-rule").arg(format!("path-beneath:{rights}:{name}"));
    Ok(())
}

fn sandbox(root: &Path, temp: &Path) -> Result<Command> {
    let launcher = ["/run/current-system/sw/bin/setpriv", "/usr/bin/setpriv"]
        .into_iter()
        .find(|p| Path::new(p).is_file())
        .ok_or_else(|| runtime("worker requires setpriv with Landlock support"))?;
    let mut command = Command::new(launcher);
    command
        .env_clear()
        .env("HOME", temp)
        .env("TMPDIR", temp)
        .env("LC_ALL", "C.UTF-8")
        .current_dir(root)
        .process_group(0)
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        // Launch on the runtime worker, never in the transient staging task.
        .args(["--pdeathsig", "KILL", "--no-new-privs", "--landlock-access", "fs"]);
    for runtime in ["/nix/store", "/usr/lib", "/lib", "/lib64"].map(Path::new) {
        if runtime.is_dir() {
            allow(&mut command, runtime, EXEC)?;
        }
    }
    allow(&mut command, root, READ)?;
    allow(
        &mut command,
        temp,
        "read-file,read-dir,write-file,make-dir,make-reg,remove-dir,remove-file,truncate",
    )?;
    Ok(command)
}

pub(crate) struct Process {
    _charge: Option<super::limits::Charge>,
    pub(super) mount: Option<super::mount::Mount>,
    child: Child,
    logs: super::logs::Pipes,
    pub(super) temp: TempDir,
}
impl Process {
    pub fn start(command: Command, temp: TempDir) -> Result<Self> {
        let (child, logs) = super::logs::Pipes::spawn(command)?;
        let pid = child.id().ok_or_else(|| runtime("missing worker PID"))?;
        let mut process = Self { child, logs, temp, mount: None, _charge: None };
        process._charge = super::limits::Charge::start(pid, process.temp.path())?;
        Ok(process)
    }
    pub fn stdout(&mut self) -> Option<tokio::process::ChildStdout> {
        self.child.stdout.take()
    }
    pub fn stderr(&mut self) -> Result<tokio::process::ChildStderr> {
        self.child.stderr.take().ok_or_else(|| runtime("missing compiler diagnostics"))
    }
    pub(super) async fn failed(&mut self) -> Result<()> {
        if self.logs.pending()
            && let Some(process) = self.child.id()
            && let Some(pid) = Pid::from_raw(process as i32)
        {
            let _ = kill_process_group(pid, Signal::KILL);
            tokio::time::timeout(std::time::Duration::from_secs(2), self.logs.finish(process))
                .await
                .map_err(|_| runtime("worker descendants retained log pipes"))??;
        }
        Ok(())
    }
    pub async fn finish(&mut self) -> Result<()> {
        let process = self.child.id().ok_or_else(|| runtime("worker already exited"))?;
        let status = self.child.wait().await.map_err(runtime)?;
        tokio::time::timeout(std::time::Duration::from_secs(2), self.logs.finish(process))
            .await
            .map_err(|_| runtime("worker descendants retained log pipes"))??;
        if !status.success() {
            return Err(runtime(format!("worker process failed ({status})")));
        }
        Ok(())
    }
}
impl Drop for Process {
    fn drop(&mut self) {
        if let Some(pid) = self.child.id().and_then(|n| Pid::from_raw(n as i32)) {
            let _ = kill_process_group(pid, Signal::KILL);
        }
    }
}
