//! GPU memory of worker processes, as the driver tells it. All sessions of a worker ask together.
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use rustix::process::Pid;
use tl_core::{Map, Set};
use tokio::process::Command;
use tokio::time::Instant;

use super::child::family;
use crate::background::Background;
use crate::metrics::MetricCollector;

/// Each question starts a process, so a short call may end without an answer.
const INTERVAL: Duration = Duration::from_secs(1);
/// A driver in trouble can hang.
const ANSWER: Duration = Duration::from_secs(2);
/// The longest pause between questions that get no answer.
const MAX_PAUSE: Duration = Duration::from_secs(300);

/// Asks for the memory of all processes that anybody watches, and for nothing while nobody does.
#[derive(Clone)]
pub(crate) struct Sampler(Arc<Shared>);

struct Shared {
    program: PathBuf,
    watched: Mutex<Watched>,
}

#[derive(Default)]
struct Watched {
    last: u64,
    processes: Map<u64, (u32, MetricCollector)>,
    task: Option<Background<()>>,
    /// Questions in a row without an answer, and when to ask again.
    failures: u32,
    again: Option<Instant>,
}

/// Notes the most that a process and its descendants hold, until it is dropped.
pub(super) struct Watch {
    shared: Arc<Shared>,
    id: u64,
}

impl Default for Sampler {
    fn default() -> Self {
        Self::of("nvidia-smi")
    }
}

impl Sampler {
    fn of(program: impl Into<PathBuf>) -> Self {
        Self(Arc::new(Shared { program: program.into(), watched: Mutex::default() }))
    }

    pub(super) fn watch(&self, pid: Pid, metrics: MetricCollector) -> Watch {
        let pid = pid.as_raw_nonzero().get().unsigned_abs();
        let mut watched = self.0.watched();
        watched.last += 1;
        let id = watched.last;
        watched.processes.insert(id, (pid, metrics));
        if watched.task.is_none() {
            watched.task = Some(Background::spawn(sample(Arc::downgrade(&self.0))));
        }
        Watch { shared: self.0.clone(), id }
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        let mut watched = self.shared.watched();
        watched.processes.remove(&self.id);
        if watched.processes.is_empty() {
            watched.task = None;
        }
    }
}

impl Shared {
    fn watched(&self) -> MutexGuard<'_, Watched> {
        self.watched.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Ask once, and return when to do so again.
    async fn round(&self) -> Instant {
        let answer = ask(&self.program).await;
        let now = Instant::now();
        let processes: Vec<_> = {
            let mut watched = self.watched();
            if answer.is_none() {
                // Hosts without a driver, or with one that names no processes, are not asked every second.
                watched.failures = watched.failures.saturating_add(1);
                let again = now + INTERVAL.saturating_mul(1 << watched.failures.min(16)).min(MAX_PAUSE);
                watched.again = Some(again);
                return again;
            }
            (watched.failures, watched.again) = (0, None);
            watched.processes.values().cloned().collect()
        };
        let known = tokio::task::spawn_blocking(move || {
            let text = answer.unwrap_or_default();
            for (pid, metrics) in processes {
                // One that is gone holds nothing.
                let own = family(pid).map_or_else(|_| Set::new(), |(_, own)| own);
                if let Some(bytes) = held(&text, |pid| own.contains(&pid)) {
                    metrics.record_peak_vram(bytes);
                }
            }
        });
        // The next round makes up for one that failed.
        let _ = known.await;
        now + INTERVAL
    }
}

async fn sample(shared: Weak<Shared>) {
    let mut next = shared.upgrade().and_then(|shared| shared.watched().again);
    loop {
        if let Some(next) = next {
            tokio::time::sleep_until(next).await;
        }
        let Some(shared) = shared.upgrade() else { return };
        next = Some(shared.round().await);
    }
}

/// What the driver says about all processes, or `None` if it fails or does not answer.
async fn ask(program: &Path) -> Option<String> {
    let query = ["--query-compute-apps=pid,used_memory", "--format=csv,noheader,nounits"];
    let mut command = Command::new(program);
    command.args(query).stdin(Stdio::null()).stderr(Stdio::null()).kill_on_drop(true);
    let output = tokio::time::timeout(ANSWER, command.output()).await.ok()?.ok()?;
    output.status.success().then(|| String::from_utf8_lossy(&output.stdout).into_owned())
}

/// The sum over all GPUs, or `None` if no line is about these processes.
fn held(text: &str, own: impl Fn(u32) -> bool) -> Option<u64> {
    let lines = text.lines().filter_map(|line| {
        let (pid, mebibytes) = line.split_once(',')?;
        let mebibytes = mebibytes.trim().parse::<u64>().ok()?;
        pid.trim().parse().is_ok_and(&own).then_some(mebibytes.saturating_mul(1 << 20))
    });
    lines.reduce(u64::saturating_add)
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn only_own_processes_count() {
        let text = "12, 100\n13, 50\n12, 7\n14, [N/A]\n";
        assert_eq!(held(text, |pid| pid == 12), Some(107 << 20));
        assert_eq!(held(text, |pid| pid == 14), None);
        assert_eq!(held("", |_| true), None);
        let absurd = format!("12, {}\n12, 1\n", u64::MAX);
        assert_eq!(held(&absurd, |pid| pid == 12), Some(u64::MAX));
    }

    /// A driver that runs `script`, and notes each question in `asked`.
    fn driver(dir: &Path, script: &str) -> PathBuf {
        let (path, asked) = (dir.join("driver"), dir.join("asked"));
        std::fs::write(&path, format!("#!/bin/sh\necho x >> {}\n{script}\n", asked.display())).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    #[tokio::test]
    async fn sessions_share_one_question_which_ends_with_the_last() {
        let dir = tempfile::tempdir().unwrap();
        let own = std::process::id();
        let sampler = Sampler::of(driver(dir.path(), &format!("echo '{own}, 3'")));
        let pid = Pid::from_raw(own.try_into().unwrap()).unwrap();
        let metrics = [(); 2].map(|()| MetricCollector::default().of_unit());
        let watches = metrics.clone().map(|metrics| sampler.watch(pid, metrics));
        sampler.0.round().await;
        for metrics in &metrics {
            assert_eq!(metrics.usage().peak_vram_bytes, Some(3 << 20));
        }
        let [first, second] = watches;
        drop(first);
        assert!(sampler.0.watched().task.is_some());
        drop(second);
        assert!(sampler.0.watched().task.is_none());
    }

    #[tokio::test]
    async fn a_failing_driver_is_asked_less_and_less() {
        let dir = tempfile::tempdir().unwrap();
        let sampler = Sampler::of(driver(dir.path(), "echo '1, 3'\nexit 9"));
        let pauses = [sampler.0.round().await, sampler.0.round().await, sampler.0.round().await];
        let now = Instant::now();
        assert!(pauses[2] > pauses[1] && pauses[1] > pauses[0] && pauses[2] > now + 5 * INTERVAL);
        // The next session does not start over.
        let own = Pid::from_raw(std::process::id().try_into().unwrap()).unwrap();
        let _watch = sampler.watch(own, MetricCollector::default());
        assert_eq!(sampler.0.watched().again, Some(pauses[2]));
        assert_eq!(std::fs::read_to_string(dir.path().join("asked")).unwrap(), "x\nx\nx\n");
        assert_eq!(ask(Path::new("/no/such/driver")).await, None);
    }

    #[tokio::test]
    async fn a_driver_that_hangs_is_given_up() {
        let dir = tempfile::tempdir().unwrap();
        let driver = driver(dir.path(), "exec sleep 600");
        let answer = tokio::time::timeout(ANSWER * 10, ask(&driver)).await;
        assert_eq!(answer, Ok(None));
    }
}
