//! Socket path fitting and verified shutdown for background owners.
#[cfg(any(test, not(target_os = "linux")))]
use std::io::{ErrorKind, Read, Write};
#[cfg(any(test, not(target_os = "linux")))]
use std::net::Shutdown;
#[cfg(any(test, not(target_os = "linux")))]
use std::os::unix::net::UnixStream as StdStream;
use std::path::{Path, PathBuf};
#[cfg(any(test, not(target_os = "linux")))]
use std::time::Duration;

#[cfg(target_os = "linux")]
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use tl_core::Result;
#[cfg(any(test, not(target_os = "linux")))]
use tl_core::digest;
use tl_core::runtime;
#[cfg(any(test, not(target_os = "linux")))]
use tokio::io::AsyncReadExt;
#[cfg(any(test, not(target_os = "linux")))]
use tokio::net::UnixListener;
#[cfg(any(test, not(target_os = "linux")))]
use tokio::time::{sleep, timeout};

#[cfg(target_os = "linux")]
use tl_cli::LocalProject;

#[cfg(target_os = "linux")]
use super::ASKED;
use super::{Files, Record};
#[cfg(any(test, not(target_os = "linux")))]
use crate::paths::private_dir;

#[cfg(any(test, not(target_os = "linux")))]
const IO_LIMIT: Duration = Duration::from_secs(2);

/// Where an owner socket lives. Linux reaches arbitrary lengths via `/proc/self/fd`; elsewhere a path
/// exceeding the 103-byte Unix socket limit falls back to a private per-user directory under `/tmp`.
pub(super) fn socket_path(place: &Path, ext: &str) -> Result<PathBuf> {
    #[cfg(target_os = "linux")]
    {
        Ok(place.with_extension(ext))
    }
    #[cfg(not(target_os = "linux"))]
    {
        short_socket_path(place, ext)
    }
}

/// Ask the owner described by `record` to stop. Says whether it was still there.
#[cfg(target_os = "linux")]
pub(super) fn terminate(record: &Record, _files: &Files) -> Result<bool> {
    let pid = Pid::from_raw(record.pid).ok_or_else(|| runtime("invalid owner record"))?;
    // What this refers to stays the same process, also when that ends between the check and the signal.
    let Ok(process) = pidfd_open(pid, PidfdFlags::empty()) else { return Ok(false) };
    Ok(runs(record) && pidfd_send_signal(process, Signal::TERM).is_ok())
}

#[cfg(target_os = "linux")]
fn runs(record: &Record) -> bool {
    // Each background owner was started with a description of its project.
    let Ok(variables) = std::fs::read(format!("/proc/{}/environ", record.pid)) else { return false };
    let asked = variables.split(|byte| *byte == 0).find_map(|variable| {
        serde_json::from_slice::<LocalProject>(variable.strip_prefix(ASKED.as_bytes())?.strip_prefix(b"=")?)
            .ok()
    });
    asked.is_some_and(|asked| asked.root == record.root && asked.name == record.project)
}

/// Off Linux, ask the live owner to exit over its private token-authenticated control socket.
#[cfg(not(target_os = "linux"))]
pub(super) fn terminate(record: &Record, files: &Files) -> Result<bool> {
    request_stop(&files.control()?, &record.token)
}

#[cfg(any(test, not(target_os = "linux")))]
pub(super) fn short_socket_path(place: &Path, ext: &str) -> Result<PathBuf> {
    let candidate = place.with_extension(ext);
    if candidate.as_os_str().len() < 104 {
        return Ok(candidate);
    }
    let dir = PathBuf::from(format!("/tmp/tl-{}", rustix::process::geteuid().as_raw()));
    private_dir(&dir)?;
    let hash = digest("owner-sock-v1", [place.as_os_str().as_encoded_bytes()]);
    Ok(dir.join(format!("{}.{ext}", &hash[..16])))
}

#[cfg(any(test, not(target_os = "linux")))]
fn same_token(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Wait until a same-user peer connects and presents `token`.
#[cfg(any(test, not(target_os = "linux")))]
pub(super) async fn wait_stop(listener: UnixListener, token: String) {
    let expected = token.as_bytes();
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            sleep(Duration::from_millis(50)).await;
            continue;
        };
        if tl_server::check_peer(&stream).is_err() {
            continue;
        }
        let mut received = Vec::with_capacity(expected.len() + 1);
        let mut limited = stream.take((expected.len() + 1) as u64);
        if timeout(IO_LIMIT, limited.read_to_end(&mut received)).await.is_ok_and(|res| res.is_ok())
            && same_token(&received, expected)
        {
            return;
        }
    }
}

/// Ask a background owner to shut down over its authenticated control socket. Returns `false` if gone.
#[cfg(any(test, not(target_os = "linux")))]
pub(super) fn request_stop(path: &Path, token: &str) -> Result<bool> {
    let mut stream = match tl_server::with_address(path, |addr| StdStream::connect(addr)) {
        Ok(stream) => stream,
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::ConnectionRefused) => {
            return Ok(false);
        }
        Err(error) => return Err(runtime(error)),
    };
    stream.set_write_timeout(Some(IO_LIMIT)).map_err(runtime)?;
    stream.set_read_timeout(Some(IO_LIMIT)).map_err(runtime)?;
    stream.write_all(token.as_bytes()).map_err(runtime)?;
    stream.flush().map_err(runtime)?;
    let _ = stream.shutdown(Shutdown::Write);
    // Keep the peer socket open until `wait_stop` validates `check_peer` and closes its end;
    // macOS rejects `LOCAL_PEEREPID`/`getpeereid` once the client closes the socket.
    let _ = stream.read(&mut [0]);
    Ok(true)
}
