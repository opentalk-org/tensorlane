//! Materialize immutable sources and constrain each build and invocation.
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
    root: TempDir,
    executable: PathBuf,
    python: Option<(PathBuf, PathBuf)>,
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
            return Ok(Self { root, executable, python: None });
        }
        let python = python.ok_or_else(|| invalid("missing Python worker environment"))?;
        let environment = prefix(&python)?;
        if !environment.join("pyvenv.cfg").is_file() {
            return Err(invalid("worker requires a dedicated Python environment"));
        }
        let base = prefix(&python.canonicalize().map_err(runtime)?)?;
        if root.path().starts_with(&environment) || root.path().starts_with(&base) {
            return Err(invalid("worker scratch must be separate from the runtime"));
        }
        for path in source.paths() {
            if super::revoked(&cancelled) {
                return Err(runtime("worker lease revoked during staging"));
            }
            let target = root.path().join(repo_path(&path)?);
            create_dir_all(target.parent().unwrap()).map_err(runtime)?;
            let mut file = File::create_new(target).map_err(runtime)?;
            bytes -= source.copy_file(&path, bytes, &mut file)?;
        }
        Ok(Self { root, executable: python, python: Some((environment, base)) })
    }

    pub fn start(&self, args: &[&str]) -> Result<(Process, UnixStream)> {
        let temp = TempDir::new_in(self.root.path().parent().unwrap()).map_err(runtime)?;
        let (socket, child) = pair()?;
        let mut command = sandbox(self.root.path(), temp.path())?;
        command.stdin(Stdio::from(OwnedFd::from(child)));
        if let Some((environment, base)) = &self.python {
            allow(&mut command, base, EXEC)?;
            allow(&mut command, environment, READ)?;
            command.arg(&self.executable).args(["-IBu", "-m", "tensorlane.worker"]);
            command.args(args);
        } else {
            allow(&mut command, &self.executable, "read-file,execute")?;
            command.arg(&self.executable);
        }
        Ok((Process::start(command, temp)?, socket))
    }
}

pub(crate) const EXEC: &str = "read-file,read-dir,execute";
pub(crate) const READ: &str = "read-file,read-dir";

pub(crate) fn allow(command: &mut Command, path: &Path, rights: &str) -> Result<()> {
    let name = path.to_str().ok_or_else(|| invalid("worker path must be UTF-8"))?;
    command.arg("--landlock-rule").arg(format!("path-beneath:{rights}:{name}"));
    Ok(())
}

pub(crate) fn sandbox(root: &Path, temp: &Path) -> Result<Command> {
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
    child: Child,
    _temp: TempDir,
}
impl Process {
    pub fn start(mut command: Command, temp: TempDir) -> Result<Self> {
        Ok(Self { child: command.spawn().map_err(runtime)?, _temp: temp })
    }
    pub fn stderr(&mut self) -> Result<tokio::process::ChildStderr> {
        self.child.stderr.take().ok_or_else(|| runtime("missing compiler diagnostics"))
    }
    pub async fn finish(&mut self) -> Result<()> {
        let status = self.child.wait().await.map_err(runtime)?;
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
