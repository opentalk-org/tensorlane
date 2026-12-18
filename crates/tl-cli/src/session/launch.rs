use std::{
    fs::{self, File},
    io::{self, Read},
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::Path,
    process::{Command, Stdio},
    time::Duration,
};
use tl_core::{Result, invalid, runtime};
use tokio::{
    net::UnixStream,
    sync::oneshot,
    time::{Instant, sleep, timeout},
};

// The reaper owns the child from launch, even if the opening future is
// cancelled. Drain diagnostics without retaining an unbounded error log.
fn launch(binary: &Path, root: &Path, project: Option<&Path>) -> Result<oneshot::Receiver<Result<()>>> {
    let mut command = Command::new(binary);
    let root = root.canonicalize().map_err(runtime)?;
    command
        .current_dir(project.unwrap_or_else(|| root.parent().unwrap_or(&root)))
        .arg("__host")
        .arg(root)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let (done, status) = oneshot::channel();
    std::thread::Builder::new()
        .name("tl-host-reaper".into())
        .spawn(move || {
            let mut run = || -> Result<()> {
                let mut child = command.spawn().map_err(runtime)?;
                let mut reason = Vec::new();
                if let Some(mut pipe) = child.stderr.take() {
                    let _ = pipe.by_ref().take(4096).read_to_end(&mut reason);
                    let _ = io::copy(&mut pipe, &mut io::sink());
                }
                let status = child.wait().map_err(runtime)?;
                if !status.success() {
                    let detail = String::from_utf8_lossy(&reason);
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
        } else if child.is_none() {
            child = Some(launch(binary, root, project)?);
        }
        sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_millis(50));
    }
}
