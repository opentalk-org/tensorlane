//! One worker process in its own process group. However its owner ends, the whole group is killed and the
//! process is reaped.
use std::io::ErrorKind;
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::net::UnixStream as StdStream;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;
#[cfg(target_os = "linux")]
use std::{fs::File, io::Read};

use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use rustix::process::{Pid, Signal, WaitId, WaitIdOptions, kill_process_group, waitid};
use tempfile::TempDir;
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tokio::net::UnixStream;
use tokio::process::{Child as Process, Command};
use tokio::runtime::Handle;

use super::blob::{self, Mounts};
use super::frame::send_fd;
use super::printer::Printer;
use super::secret::Redactor;
#[cfg(target_os = "linux")]
use crate::capacity::kilobytes;
use crate::lease::Lease;

/// How long a worker that closed its socket may take to exit by itself.
const EXIT: Duration = Duration::from_secs(1);
const MEMORY_INTERVAL: Duration = Duration::from_millis(200);
/// Processes that one worker may have.
const MAX_PROCESSES: usize = 4096;
/// Directories inside each other in the scratch space of a worker.
const MAX_DEPTH: u32 = 128;

/// How to start a worker. None of this may hold a secret: use `ProcessConfig::secrets`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Launch {
    pub program: PathBuf,
    pub args: Vec<String>,
    /// Directory with the source of the operation.
    pub dir: PathBuf,
    /// The complete environment, apart from `HOME`, `TMPDIR` and `LC_ALL`. Nothing is inherited.
    pub env: Map<String, String>,
}

impl Launch {
    /// The Python worker of the SDK, in an environment that has it installed.
    pub fn python(interpreter: impl Into<PathBuf>, dir: impl Into<PathBuf>) -> Self {
        let args = ["-IBu", "-m", "tensorlane.worker"].map(str::to_owned).to_vec();
        Self { program: interpreter.into(), args, dir: dir.into(), env: Map::new() }
    }

    /// An operator binary that `rs-worker` built.
    pub fn rust(binary: impl Into<PathBuf>, dir: impl Into<PathBuf>) -> Self {
        Self { program: binary.into(), args: Vec::new(), dir: dir.into(), env: Map::new() }
    }
}

pub(super) struct Child {
    /// Taken only by `reap`.
    process: Option<Process>,
    pid: Pid,
    pub socket: UnixStream,
    /// Resolves once the process tree outgrows its memory or its scratch space. It runs on from turn to turn, so that many short
    /// ones are watched as well.
    pub outgrown: BoxFuture<'static, Error>,
    /// The most memory that the process tree held when somebody looked.
    peak: Arc<AtomicU64>,
    /// Blobs that the process sees as files in its scratch space.
    pub mounts: Option<Mounts>,
    /// Present if somebody wants to know what the process writes.
    pub printer: Option<Printer>,
    /// Private scratch space. Deleted after the process is gone.
    scratch: Option<TempDir>,
    /// Released after everything else, when the memory of the process is free.
    lease: Option<Lease>,
}

/// What a new process may use.
pub(super) struct Room {
    pub memory_bytes: u64,
    /// Files in the scratch space count with their full length, even if they are sparse.
    pub scratch_bytes: u64,
    /// The process holds this until it has been reaped. Without one, nobody accounts for it.
    pub lease: Option<Lease>,
    /// Whether the host puts blobs into the scratch space.
    pub mounts: bool,
    /// Keep what the process writes to stdout and stderr, but for the secrets that this finds.
    pub logs: Option<Arc<Redactor>>,
}

/// A connected pair: this end for the host, the other for a worker, which expects it to block.
fn pair() -> Result<(UnixStream, StdStream)> {
    let (host, worker) = StdStream::pair().map_err(runtime)?;
    host.set_nonblocking(true).map_err(runtime)?;
    Ok((UnixStream::from_std(host).map_err(runtime)?, worker))
}

impl Child {
    pub fn start(launch: &Launch, mode: &str, room: Room) -> Result<Self> {
        let scratch = tempfile::Builder::new().prefix("tl-worker-").tempdir().map_err(runtime)?;
        // Before the process runs, which could put something else there.
        let mounts = room.mounts.then(|| Mounts::new(scratch.path())).transpose()?;
        let (socket, worker) = pair()?;
        let output = || if room.logs.is_some() { Stdio::piped() } else { Stdio::null() };
        let mut command = Command::new(&launch.program);
        command
            .args(&launch.args)
            .arg(mode)
            .current_dir(&launch.dir)
            .env_clear()
            .envs(&launch.env)
            .env("HOME", scratch.path())
            .env("TMPDIR", scratch.path())
            .env("LC_ALL", "C.UTF-8")
            .process_group(0)
            .stdin(Stdio::from(OwnedFd::from(worker)))
            .stdout(output())
            .stderr(output());
        if room.mounts {
            command.env("TL_FUSE", "1");
        }
        let mut process =
            command.spawn().map_err(|error| runtime(error).context("cannot start the worker"))?;
        let id = process.id().and_then(|id| i32::try_from(id).ok());
        let pid = id.and_then(Pid::from_raw).ok_or_else(|| runtime("the worker has no process ID"))?;
        let (peak, limits) = (Arc::<AtomicU64>::default(), (room.memory_bytes, room.scratch_bytes));
        let outgrown = exceeds(pid, scratch.path().to_owned(), limits, peak.clone()).boxed();
        let pipes = process.stdout.take().zip(process.stderr.take()).zip(room.logs);
        let (process, scratch, lease) = (Some(process), Some(scratch), room.lease);
        let mut child = Self { process, pid, socket, outgrown, peak, mounts, printer: None, scratch, lease };
        if let Some(((stdout, stderr), redactor)) = pipes {
            let [stdout, stderr] = [stdout.into_owned_fd(), stderr.into_owned_fd()];
            let id = pid.as_raw_nonzero().to_string();
            child.printer =
                Some(Printer::new(id, stdout.map_err(runtime)?, stderr.map_err(runtime)?, redactor)?);
        }
        Ok(child)
    }

    /// The private directory of the process.
    pub fn scratch(&self) -> Result<&Path> {
        self.scratch.as_ref().map(TempDir::path).ok_or(Error::PlanStale)
    }

    pub fn lease(&self) -> Option<&Lease> {
        self.lease.as_ref()
    }

    /// Hand the process on to another holder.
    pub fn hold(&mut self, lease: Option<Lease>) -> Option<Lease> {
        std::mem::replace(&mut self.lease, lease)
    }

    /// Open the socket of one call through the `socket` of a session.
    /// Returns the passed worker endpoint too so the caller can keep it open until adopted, avoiding
    /// macOS XNU's `unp_gc` discarding in-flight socketpair descriptors with no user-space reference.
    pub async fn turn(control: &UnixStream) -> Result<(UnixStream, StdStream)> {
        let (host, worker) = pair()?;
        send_fd(control, b'T', worker.as_fd()).await?;
        Ok((host, worker))
    }

    /// Whether the kernel killed the process, as it does when memory runs out. Only meaningful before `stop`.
    pub fn was_killed(&self) -> impl Future<Output = bool> + Send + use<> {
        was_killed(self.pid)
    }

    /// Kill the process with its descendants and wait until it is gone.
    pub async fn stop(mut self) {
        if let Some(remains) = self.kill() {
            // In a task of its own, which goes on when nobody waits any more.
            let _ = tokio::spawn(reap(remains)).await;
        }
    }

    fn kill(&mut self) -> Option<Remains> {
        let process = self.process.take()?;
        // Not reaped yet, so the ID cannot belong to anybody else. An error means that all are gone.
        let _ = kill_process_group(self.pid, Signal::KILL);
        Some(Remains { process, scratch: self.scratch.take(), lease: self.lease.take() })
    }

    /// Whether the process still runs, without waiting for it.
    pub fn is_running(&self) -> bool {
        let options = WaitIdOptions::EXITED | WaitIdOptions::NOWAIT | WaitIdOptions::NOHANG;
        matches!(waitid(WaitId::Pid(self.pid), options), Ok(None))
    }

    /// Forget what the process tree took before.
    pub fn reset_peak(&self) {
        self.peak.store(0, Relaxed);
    }

    /// The most memory of the process tree since the last reset, and what it has now, if it still runs. Looks once more,
    /// since the memory of a short call would be unknown otherwise.
    pub fn measure(&self) -> impl Future<Output = (u64, Option<u64>)> + Send + use<> {
        let (peak, pid) = (self.peak.clone(), self.pid.as_raw_nonzero().get().unsigned_abs());
        async move {
            let now = tokio::task::spawn_blocking(move || family(pid)).await;
            let now = now.ok().and_then(Result::ok).map(|(bytes, _)| bytes);
            (peak.swap(0, Relaxed).max(now.unwrap_or_default()), now)
        }
    }

    pub fn pid(&self) -> Pid {
        self.pid
    }
}

async fn was_killed(pid: Pid) -> bool {
    // Keep the exit status, so that the ID stays taken until the group is dead.
    let exited = tokio::task::spawn_blocking(move || {
        // On some systems the status itself may not leave this thread.
        let status = waitid(WaitId::Pid(pid), WaitIdOptions::EXITED | WaitIdOptions::NOWAIT);
        status.map(|status| status.and_then(|status| status.terminating_signal()))
    });
    match tokio::time::timeout(EXIT, exited).await {
        Ok(Ok(Ok(signal))) => signal == Some(Signal::KILL.as_raw()),
        // Still running, and `stop` ends the wait. Or nobody knows, and then it is no memory error.
        _ => false,
    }
}

/// Wait until the process tree holds more than `memory` bytes, or its files more than `disk`. Never returns
/// otherwise.
async fn exceeds(pid: Pid, scratch: PathBuf, (memory, disk): (u64, u64), peak: Arc<AtomicU64>) -> Error {
    let pid = pid.as_raw_nonzero().get().unsigned_abs();
    loop {
        let scratch = scratch.clone();
        let peak = peak.clone();
        let used = move || {
            let (bytes, _) = family(pid)?;
            peak.fetch_max(bytes, Relaxed);
            Ok::<_, Error>((bytes, stored(&scratch, 0)?))
        };
        match tokio::task::spawn_blocking(used).await {
            Ok(Ok((bytes, _))) if bytes > memory => {
                return Error::Call("out of memory: the worker exceeded its reservation".into());
            }
            Ok(Ok((_, bytes))) if bytes > disk => {
                return runtime("the worker exceeded assigned scratch space");
            }
            Ok(Ok(_)) => tokio::time::sleep(MEMORY_INTERVAL).await,
            Ok(Err(error)) => return error,
            Err(error) => return runtime(error),
        }
    }
}

/// A killed process and what it held.
struct Remains {
    process: Process,
    scratch: Option<TempDir>,
    lease: Option<Lease>,
}

async fn reap(mut remains: Remains) {
    // The process has been killed. A failed wait means that it was reaped before.
    let _ = remains.process.wait().await;
    drop(remains.scratch);
    drop(remains.lease);
}

impl Drop for Child {
    fn drop(&mut self) {
        let Some(remains) = self.kill() else { return };
        // Outside a runtime, tokio reaps orphans with its next process.
        if let Ok(runtime) = Handle::try_current() {
            runtime.spawn(reap(remains));
        }
    }
}

/// A process can end, and a file can go, between two reads.
fn existing<T>(read: std::io::Result<T>) -> Result<Option<T>> {
    match read {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) if error.raw_os_error() == Some(rustix::io::Errno::SRCH.raw_os_error()) => Ok(None),
        Err(error) => Err(runtime(error)),
    }
}

/// Length of all files that a worker made in its scratch space. The blobs that the host put there have a budget
/// of their own.
fn stored(dir: &Path, depth: u32) -> Result<u64> {
    if depth > MAX_DEPTH {
        return Err(invalid("the worker nests its scratch directories too deeply"));
    }
    let mut bytes = 0_u64;
    for entry in existing(std::fs::read_dir(dir))?.into_iter().flatten() {
        let Some(entry) = existing(entry)? else { continue };
        if depth == 0 && entry.file_name() == blob::DIR {
            continue;
        }
        // Of a link, this is the link itself.
        let Some(meta) = existing(entry.metadata())? else { continue };
        bytes = bytes.saturating_add(meta.len());
        if meta.is_dir() {
            bytes = bytes.saturating_add(stored(&entry.path(), depth + 1)?);
        }
    }
    Ok(bytes)
}

/// Memory of a process and all its descendants, and which ones these are.
#[cfg(target_os = "linux")]
pub(super) fn family(pid: u32) -> Result<(u64, Set<u32>)> {
    let (mut pending, mut seen, mut bytes) = (vec![pid], Set::new(), 0);
    while let Some(pid) = pending.pop() {
        if !seen.insert(pid) {
            continue;
        }
        let status = existing(std::fs::read_to_string(format!("/proc/{pid}/status")))?.unwrap_or_default();
        if let Some(size) = status.lines().find_map(|line| line.strip_prefix("VmRSS:")) {
            bytes += kilobytes(size)?;
        }
        let Ok(threads) = std::fs::read_dir(format!("/proc/{pid}/task")) else { continue };
        for thread in threads.flatten() {
            let mut children = String::new();
            let read = File::open(thread.path().join("children"))
                .and_then(|file| file.take(1 << 16).read_to_string(&mut children))
                .map(|_| children);
            for child in existing(read)?.unwrap_or_default().split_whitespace() {
                pending.push(child.parse().map_err(runtime)?);
            }
        }
        if pending.len() + seen.len() > MAX_PROCESSES {
            return Err(invalid("the worker started too many processes"));
        }
    }
    Ok((bytes, seen))
}

/// Without `/proc`, `sysinfo` walks the live process table to measure RSS for the worker and its descendants.
#[cfg(not(target_os = "linux"))]
pub(super) fn family(pid: u32) -> Result<(u64, Set<u32>)> {
    crate::capacity::family(pid, MAX_PROCESSES)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shell(script: &str, memory_bytes: u64) -> Child {
        let launch = Launch {
            program: "/bin/sh".into(),
            args: vec!["-c".into(), script.into()],
            dir: "/".into(),
            env: Map::new(),
        };
        let room = Room { memory_bytes, scratch_bytes: 1 << 30, lease: None, mounts: false, logs: None };
        Child::start(&launch, "sh", room).unwrap()
    }

    #[tokio::test]
    async fn a_kill_from_outside_differs_from_an_exit() {
        let killed = shell("kill -KILL $$", u64::MAX);
        assert!(killed.was_killed().await);
        let exited = shell("exit 3", u64::MAX);
        assert!(!exited.was_killed().await);
        killed.stop().await;
        exited.stop().await;
    }

    #[tokio::test]
    async fn a_sparse_file_counts_with_its_length() {
        let mut child = shell("read x", u64::MAX);
        let inner = child.scratch().unwrap().join("a");
        std::fs::create_dir(&inner).unwrap();
        std::fs::File::create(inner.join("b")).unwrap().set_len(2 << 30).unwrap();
        let error = (&mut child.outgrown).await;
        assert!(error.to_string().contains("exceeded assigned scratch space"), "{error}");
        child.stop().await;
    }

    #[tokio::test]
    async fn memory_counts_the_whole_tree() {
        let mut child = shell("read x", 0);
        let error = (&mut child.outgrown).await;
        assert!(error.to_string().contains("out of memory"));
        assert!(child.is_running() && child.measure().await.1.unwrap() > 0);
        child.stop().await;
    }
}
