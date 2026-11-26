//! `fg node --check`: missing system dependencies, and network notes (spec 3.14).

use std::path::Path;
use std::process::Command;

/// Open files a node and its workers may need at once (Lance files, sockets, arenas).
const OPEN_FILES: u64 = 65536;

/// What this machine lacks, one line each with the fix.
pub fn missing(python: &Path, gpus: usize) -> Vec<String> {
    let mut out = Vec::new();
    if !["cc", "gcc", "clang"].iter().any(|c| on_path(c)) {
        out.push("a C compiler (cc, gcc or clang): install gcc".into());
    }
    let headers = "import os, sysconfig; \
                   print(os.path.exists(os.path.join(sysconfig.get_paths()['include'], 'Python.h')))";
    match python_says(python, headers).as_deref() {
        Some("True") => {}
        Some(_) => out.push(format!(
            "the Python headers (Python.h) of {}: install python3-dev for its version",
            python.display()
        )),
        None => out.push(format!(
            "a Python at {} (FG_PYTHON) that runs",
            python.display()
        )),
    }
    match open_files() {
        Some((soft, _)) if soft >= OPEN_FILES => {}
        n => out.push(format!(
            "an open-file limit of at least {OPEN_FILES} (now {}): LimitNOFILE= in the unit, or ulimit -n",
            n.map_or("unknown".into(), |(soft, _)| soft.to_string())
        )),
    }
    let nvrtc = "import ctypes.util, glob, sys; \
                 print(bool(ctypes.util.find_library('nvrtc') or any(glob.glob(p + '/nvidia/cuda_nvrtc/lib/libnvrtc.so*') for p in sys.path)))";
    if gpus > 0 && python_says(python, nvrtc).as_deref() != Some("True") {
        out.push("nvrtc (libnvrtc.so), for this machine's GPUs: install the CUDA runtime or nvidia-cuda-nvrtc".into());
    }
    out
}

/// `note:` lines: socket sysctls, open-file limits, link speed and stripe count at 150 ms.
pub fn network() -> Vec<String> {
    let mut out = Vec::new();
    for (name, path) in [
        ("tcp_wmem", "/proc/sys/net/ipv4/tcp_wmem"),
        ("wmem_max", "/proc/sys/net/core/wmem_max"),
        ("rmem_max", "/proc/sys/net/core/rmem_max"),
        (
            "tcp_slow_start_after_idle",
            "/proc/sys/net/ipv4/tcp_slow_start_after_idle",
        ),
    ] {
        match sysctl(path) {
            Some(v) => out.push(format!("{name} = {v}")),
            None => out.push(format!("{name}: unreadable ({path})")),
        }
    }
    if sysctl("/proc/sys/net/ipv4/tcp_slow_start_after_idle").as_deref() == Some("1") {
        out.push(
            "tcp_slow_start_after_idle = 1: idle connections restart slowly; the node opens more connections instead (spec 3.11)"
                .into(),
        );
    }
    match open_files() {
        Some((soft, hard)) => out.push(format!(
            "open files: soft {soft}, hard {hard} (the node raises soft to hard)"
        )),
        None => out.push("open files: unknown".into()),
    }
    // plan gap: no `PipeBudget::link_speed(iface)`: the default route's own, else fg-core's.
    let iface = default_iface();
    let speed = iface
        .as_deref()
        .and_then(|i| sysctl(&format!("/sys/class/net/{i}/speed")))
        .and_then(|s| s.parse::<i64>().ok())
        .filter(|m| *m > 0)
        .map(|mbit| mbit as u64 * 1_000_000 / 8)
        .unwrap_or_else(fg_core::link_speed);
    out.push(format!(
        "link speed {} Mbit/s on {}",
        speed * 8 / 1_000_000,
        iface.as_deref().unwrap_or("no default route")
    ));
    // k = ⌈BW × rtt / 3 MiB⌉ ≥ 1 (spec 3.10), at the 150 ms the plan sizes for.
    let k = ((speed as f64 * 0.150 / (3u64 << 20) as f64).ceil() as u64).max(1);
    out.push(format!("bulk connections per peer at 150 ms: k = {k}"));
    out
}

/// `TCP_INFO.tcpi_snd_mss` of one connection to the coordinator (spec 3.9).
#[allow(unsafe_code)]
pub async fn coordinator_mss(addr: &fg_protocol::transport::Address) -> Option<u32> {
    use std::os::fd::AsRawFd;
    let fg_protocol::transport::Address::Tcp { host, port } = addr else {
        return None;
    };
    let s = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        tokio::net::TcpStream::connect((host.as_str(), *port)),
    )
    .await
    .ok()?
    .ok()?;
    let mut info: libc::tcp_info = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::tcp_info>() as libc::socklen_t;
    // SAFETY: getsockopt writes at most `len` bytes into the live `info`; the fd is open.
    let rc = unsafe {
        libc::getsockopt(
            s.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_INFO,
            &mut info as *mut libc::tcp_info as *mut libc::c_void,
            &mut len,
        )
    };
    (rc == 0).then_some(info.tcpi_snd_mss)
}

fn sysctl(path: &str) -> Option<String> {
    let s = std::fs::read_to_string(path).ok()?;
    Some(s.split_whitespace().collect::<Vec<_>>().join(" "))
}

fn default_iface() -> Option<String> {
    let routes = std::fs::read_to_string("/proc/net/route").ok()?;
    routes.lines().skip(1).find_map(|l| {
        let mut cols = l.split_whitespace();
        let iface = cols.next()?;
        (cols.next()? == "00000000").then(|| iface.to_string())
    })
}

fn on_path(cmd: &str) -> bool {
    std::env::var_os("PATH")
        .is_some_and(|p| std::env::split_paths(&p).any(|d| d.join(cmd).is_file()))
}

fn python_says(python: &Path, code: &str) -> Option<String> {
    let out = Command::new(python).args(["-c", code]).output().ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn open_files() -> Option<(u64, u64)> {
    let limits = std::fs::read_to_string("/proc/self/limits").ok()?;
    let line = limits.lines().find(|l| l.starts_with("Max open files"))?;
    let mut cols = line.split_whitespace().skip(3);
    let parse = |s: &str| match s {
        "unlimited" => Some(u64::MAX),
        n => n.parse().ok(),
    };
    let soft = parse(cols.next()?)?;
    let hard = parse(cols.next()?)?;
    Some((soft, hard))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_python_is_named() {
        let gone = missing(Path::new("/nonexistent/python3"), 0);
        assert!(
            gone.iter().any(|m| m.contains("/nonexistent/python3")),
            "{gone:?}"
        );
        let (soft, hard) = open_files().unwrap();
        assert!(soft <= hard);
    }

    #[test]
    fn network_notes_never_fail_and_name_the_stripe_count() {
        let notes = network();
        assert!(
            notes
                .iter()
                .any(|n| n.starts_with("bulk connections per peer")),
            "{notes:?}"
        );
        assert!(
            notes.iter().any(|n| n.starts_with("open files")),
            "{notes:?}"
        );
    }
}
