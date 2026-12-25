use super::Session;
use std::{
    fs::{self, File},
    io::{self, Read, Seek},
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::Path,
    process::{Command, Stdio},
    time::Duration,
};
use tl_api::{Build, Operation, SESSION_STREAMS, WINDOW_FRAMES};
use tl_core::{Result, invalid, runtime};
use tl_net::Credit;
use tokio::{
    net::UnixStream,
    sync::oneshot,
    time::{Instant, sleep, timeout},
};

impl Session {
    pub(crate) async fn connect_in(
        root: &Path,
        binary: Option<&Path>,
        project: Option<&Path>,
    ) -> Result<Self> {
        // A launcher expects an owner of the binary it would launch.
        let build = binary.map(tl_net::executable_id).transpose()?.map(tl_api::Build::new);
        Self::connect_as(root, binary, project, build.as_ref()).await
    }

    /// Connect to a local owner of `build` when given: an owner of another
    /// build is asked to step down, and a launcher then starts its own.
    pub(crate) async fn connect_as(
        root: &Path,
        binary: Option<&Path>,
        project: Option<&Path>,
        build: Option<&tl_api::Build>,
    ) -> Result<Self> {
        let windows = |local: bool| {
            std::array::from_fn::<_, SESSION_STREAMS, _>(|i| Credit {
                frames: WINDOW_FRAMES,
                bytes: tl_api::session_window_bytes(local, i),
            })
        };
        if let Some((alias, name)) = root.to_str().and_then(|s| s.split_once(':')) {
            let socket = crate::auth::connect(alias, name).await?;
            let session = Self::attach(tl_net::session(socket, &windows(false))?, true, None, None).await?;
            return session.ok_or_else(|| invalid("unexpected hosted handshake"));
        }
        // The previous owner can die between connect and Ready. Retry that
        // handshake once. Never replay a submitted operation or retry a
        // rejected credential or decoded protocol mismatch.
        let mut retry = binary.is_some();
        let mut stepped = false;
        let local_windows = windows(true);
        loop {
            let socket = connect(root, binary, project).await?;
            #[cfg(target_os = "linux")]
            if project.is_some() {
                let peer = socket.peer_cred().map_err(runtime)?;
                if peer.uid() != rustix::process::geteuid().as_raw() {
                    return Err(invalid("wrong local host owner"));
                }
            }
            let pid = socket.peer_cred().ok().and_then(|peer| peer.pid());
            let lanes = tl_net::unix(socket, rustix::process::geteuid().as_raw(), &local_windows)?;
            match Self::attach(lanes, false, project, build.map(|build| (build, pid))).await {
                Ok(Some(session)) => return Ok(session),
                // The owner of another build is releasing the store. Only
                // once: a second mismatch is an owner another client started.
                Ok(None) if binary.is_some() && !stepped => stepped = true,
                Ok(None) => return Err(runtime("the store owner of another tl build stepped down; retry")),
                Err(tl_core::Error::Runtime(_)) if retry => retry = false,
                Err(error) => return Err(error),
            }
        }
    }

    /// Ask an owner of another build to step down. Ok means it is
    /// releasing the store; it refuses while it has work or other clients.
    pub(super) async fn step_down(self, owner: Option<Build>, mine: &Build, pid: Option<i32>) -> Result<()> {
        let process = pid.map(|pid| format!(" (pid {pid})")).unwrap_or_default();
        let Some(owner) = owner else {
            return Err(invalid(format!(
                "the store owner{process} runs a tl build from before build identities and this is {mine}; \
                 stop that process once its runs finish, then retry"
            )));
        };
        let replies = self.request(Operation::StepDown).await?;
        match replies.end("unexpected step-down response").await {
            // A link lost while it answers: the owner is stopping, and the
            // next handshake shows who owns the store.
            Ok(()) | Err(tl_core::Error::Runtime(_)) => Ok(()),
            Err(reason) => Err(invalid(format!(
                "the store owner{process} runs {owner} and this is {mine}; it hands the store over only \
                 when idle and is {reason}: wait for its runs to finish (or stop them with `tl cancel`) \
                 and close other clients of this project, such as `tl wait` or a Workbench, then retry"
            ))),
        }
    }
}

// The reaper owns the child from launch, even if the opening future is
// cancelled. The host outlives this launcher, so its stderr must never be a
// pipe whose reader can exit: a write to a closed pipe makes `eprintln!`
// panic, possibly while a catalog lock is held. Give it an unlinked file in
// the store instead. It is invisible to users, a write to it cannot fail on
// a dead reader, and the launcher reads back only the first 4 KiB as the
// startup failure reason. The host writes stderr only for startup failures
// and panics; workers and nodes capture their own output.
fn launch(binary: &Path, root: &Path, project: Option<&Path>) -> Result<oneshot::Receiver<Result<()>>> {
    let mut command = Command::new(binary);
    let root = root.canonicalize().map_err(runtime)?;
    let diagnostics = tempfile::tempfile_in(&root).map_err(runtime)?;
    let mut reason = diagnostics.try_clone().map_err(runtime)?;
    command
        .current_dir(project.unwrap_or_else(|| root.parent().unwrap_or(&root)))
        .arg("__host")
        .arg(root)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(diagnostics));
    let (done, status) = oneshot::channel();
    std::thread::Builder::new()
        .name("tl-host-reaper".into())
        .spawn(move || {
            let run = move || -> Result<()> {
                let mut child = command.spawn().map_err(runtime)?;
                // Close the parent's copy so only the host holds the file open.
                drop(command);
                let status = child.wait().map_err(runtime)?;
                if !status.success() {
                    let mut detail = Vec::new();
                    reason.seek(io::SeekFrom::Start(0)).map_err(runtime)?;
                    let _ = reason.by_ref().take(4096).read_to_end(&mut detail);
                    let detail = String::from_utf8_lossy(&detail);
                    return Err(runtime(format!("local host startup failed ({status}) {}", detail.trim())));
                }
                Ok(())
            };
            let _ = done.send(run());
        })
        .map_err(runtime)?;
    Ok(status)
}

// Resolve each component from the open parent. Creating directories with
// create_dir_all would follow a symlink before validating the destination.
fn create_store(root: &Path) -> Result<()> {
    use rustix::fs::{Mode, OFlags, mkdirat, openat};
    use std::path::Component;
    let absolute = std::env::current_dir().map_err(runtime)?.join(root);
    if root.as_os_str().is_empty() || absolute.components().any(|c| c.as_os_str() == ".git") {
        return Err(invalid("invalid store directory"));
    }
    let mut parent = File::open("/").map_err(runtime)?;
    let flags = OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    for component in absolute.components() {
        if matches!(component, Component::RootDir | Component::CurDir) {
            continue;
        }
        let name = component.as_os_str();
        let opened = match openat(&parent, name, flags, Mode::empty()) {
            Err(rustix::io::Errno::NOENT) => {
                match mkdirat(&parent, name, Mode::RWXU) {
                    Ok(()) | Err(rustix::io::Errno::EXIST) => (),
                    Err(e) => return Err(runtime(e)),
                }
                openat(&parent, name, flags, Mode::empty())
            }
            result => result,
        };
        parent = opened.map_err(|_| invalid("linked or invalid store directory"))?.into();
    }
    Ok(())
}

// A detached owner can outlive its first client while it reconciles
// uploads. It holds host.lock before it can expose a usable socket.
// Probe only on the startup path, never during an ordinary connection.
pub(super) fn owner_active(root: &Path) -> Result<bool> {
    use std::os::unix::fs::OpenOptionsExt;
    let flags = rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK;
    let file = match File::options().read(true).custom_flags(flags.bits() as i32).open(root.join("host.lock"))
    {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(runtime(e)),
    };
    match file.try_lock_shared() {
        Ok(()) => Ok(false),
        Err(fs::TryLockError::WouldBlock) => Ok(true),
        Err(fs::TryLockError::Error(e)) => Err(runtime(e)),
    }
}

pub(super) async fn connect(
    root: &Path,
    binary: Option<&Path>,
    project: Option<&Path>,
) -> Result<UnixStream> {
    if binary.is_some() {
        create_store(root)?;
    }
    let dir = fs::symlink_metadata(root).map_err(runtime)?;
    let uid = rustix::process::geteuid().as_raw();
    if !dir.is_dir() || dir.uid() != uid || dir.mode() & 0o022 != 0 {
        return Err(invalid("store must be an owner-controlled directory"));
    }
    let socket = tl_net::HostSocket::new(root)?;
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut launched = None;
    let mut child: Option<oneshot::Receiver<Result<()>>> = None;
    let mut backoff = Duration::from_millis(1);
    loop {
        if let Ok(meta) = fs::symlink_metadata(&socket)
            && (!meta.file_type().is_socket() || meta.uid() != uid)
        {
            return Err(invalid("invalid host socket"));
        }
        match timeout(deadline.saturating_duration_since(Instant::now()), UnixStream::connect(&socket)).await
        {
            Ok(Ok(stream)) => return Ok(stream),
            Ok(Err(e))
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound
                        | io::ErrorKind::ConnectionRefused
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::ConnectionAborted
                ) => {}
            Ok(Err(e)) => return Err(runtime(e)),
            Err(_) => return Err(runtime("timed out connecting to host")),
        }
        let binary = binary.ok_or_else(|| runtime("local host is unavailable"))?;
        if let Some(status) = &mut child {
            match status.try_recv() {
                Ok(result) => {
                    result?;
                    child = None;
                }
                Err(oneshot::error::TryRecvError::Empty) => (),
                Err(oneshot::error::TryRecvError::Closed) => return Err(runtime("lost host startup status")),
            }
        }
        if Instant::now() >= deadline {
            if owner_active(root)? {
                return Err(runtime("store owner is still starting or recovering, retry shortly"));
            }
            return Err(runtime("local host startup timed out"));
        }
        // Serialize only concurrent launches. The host itself owns host.lock
        // throughout recovery, service and socket cleanup.
        if launched.is_none() {
            let file = File::open(root).map_err(runtime)?;
            match file.try_lock() {
                Ok(()) => {
                    launched = Some(file);
                    continue;
                }
                Err(fs::TryLockError::WouldBlock) => {}
                Err(fs::TryLockError::Error(e)) => return Err(runtime(e)),
            }
        } else if child.is_none() && !owner_active(root)? {
            child = Some(launch(binary, root, project)?);
        }
        sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_millis(50));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_recovering_owner_does_not_trigger_competing_launches() {
        let root = tempfile::tempdir().unwrap();
        let lock = File::create(root.path().join("host.lock")).unwrap();
        lock.lock().unwrap();
        // Trying the absent binary would return an immediate launch error.
        let missing = root.path().join("absent");
        let start = Instant::now();
        let error = connect(root.path(), Some(&missing), None).await.unwrap_err();
        assert!(error.to_string().contains("owner is still starting or recovering"), "{error}");
        assert!(start.elapsed() >= Duration::from_secs(30));
        drop(lock);
        assert!(!owner_active(root.path()).unwrap());
    }
}
