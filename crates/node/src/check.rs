//! `fg node --check`: the system dependencies a machine lacks before it joins a cluster.

use std::path::Path;
use std::process::Command;

/// Open files a node and its workers may need at once (Lance files, sockets, arenas).
const OPEN_FILES: u64 = 65536;

/// What this machine lacks, one line each with the fix: a C compiler, the Python headers of
/// `python` (packages built from source need both), an open-file limit of at least
/// `OPEN_FILES`, and, with `gpus`, the CUDA runtime compiler nvrtc.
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
        Some(n) if n >= OPEN_FILES => {}
        n => out.push(format!(
            "an open-file limit of at least {OPEN_FILES} (now {}): LimitNOFILE= in the unit, or ulimit -n",
            n.map_or("unknown".into(), |n| n.to_string())
        )),
    }
    let nvrtc = "import ctypes.util, glob, sys; \
                 print(bool(ctypes.util.find_library('nvrtc') or any(glob.glob(p + '/nvidia/cuda_nvrtc/lib/libnvrtc.so*') for p in sys.path)))";
    if gpus > 0 && python_says(python, nvrtc).as_deref() != Some("True") {
        out.push("nvrtc (libnvrtc.so), for this machine's GPUs: install the CUDA runtime or nvidia-cuda-nvrtc".into());
    }
    out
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

/// The soft limit of open files of this process (`/proc/self/limits`).
fn open_files() -> Option<u64> {
    let limits = std::fs::read_to_string("/proc/self/limits").ok()?;
    let line = limits.lines().find(|l| l.starts_with("Max open files"))?;
    let soft = line.split_whitespace().nth(3)?;
    match soft {
        "unlimited" => Some(u64::MAX),
        n => n.parse().ok(),
    }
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
        assert!(open_files().is_some());
    }
}
