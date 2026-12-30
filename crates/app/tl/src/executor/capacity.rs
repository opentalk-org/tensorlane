//! What this machine has, and what an operation asks of it.
use std::fs::File;
use std::io::Read;
use std::os::fd::OwnedFd;
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::sync::{Condvar, LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::io::Errno;
use rustix::process::{Pid, Signal, kill_process_group};
use tl_core::{Result, invalid, runtime};
use tl_graph::{OpKind, TuneHints};
use tl_worker::{AdmissionBudget, GpuCapacity};

/// Free memory changes with what others run, and asking takes a while.
const FRESH: Duration = Duration::from_secs(10);
/// A driver that lost its GPU may never answer.
const ANSWER: Duration = Duration::from_secs(10);
/// Of what it prints, which is little.
const TEXT: usize = 64 << 10;

/// RAM of a worker process that names none.
const PROCESS: u64 = 1 << 30;
/// Scratch space of a worker process that names none.
const SCRATCH: u64 = 4 << 30;

fn hint<T: std::str::FromStr>(hints: &TuneHints, name: &str) -> Result<Option<T>> {
    let value = hints
        .get(name)
        .map(|value| value.parse().map_err(|_| invalid(format!("invalid tune {name} = {value}"))));
    value.transpose()
}

fn millis(share: f64) -> u32 {
    // The compiler checked the range.
    (share * 1000.0).round() as u32
}

/// Memory that a process of the operation may use.
pub fn memory(hints: &TuneHints) -> Result<u64> {
    Ok(hint(hints, "ram")?.unwrap_or(PROCESS))
}

/// Scratch space that a process of the operation may use: what it names, or a fair share of what is free.
pub fn scratch(hints: &TuneHints, total: &AdmissionBudget) -> Result<u64> {
    let named = hint(hints, "disk")?.unwrap_or(SCRATCH);
    let share = total.disk_bytes / u64::from((total.cpu_millis / 1000).max(1));
    Ok(named.max(share.saturating_mul(named.div_ceil(SCRATCH))))
}

pub fn timeout(hints: &TuneHints) -> Result<Option<Duration>> {
    let seconds = hint::<f64>(hints, "timeout")?;
    seconds.map(Duration::try_from_secs_f64).transpose().map_err(runtime)
}

/// What a unit reserves for each of its processes. The worker adds the RAM of processes and queries that name none.
pub fn needs(kind: &OpKind, hints: &TuneHints, total: &AdmissionBudget) -> Result<AdmissionBudget> {
    let usual = if matches!(kind, OpKind::Input(_)) { 100 } else { 1000 };
    let process = matches!(kind, OpKind::Compute { .. });
    let cpu = hint(hints, "cpu")?.map(millis);
    Ok(AdmissionBudget {
        // A small machine still runs what asks for nothing special.
        cpu_millis: cpu.unwrap_or(usual.min(total.cpu_millis)),
        ram_bytes: if process { 0 } else { hint(hints, "ram")?.unwrap_or_default() },
        gpu_millis: hint(hints, "gpus")?.map(millis).unwrap_or_default(),
        vram_bytes: hint(hints, "vram")?.unwrap_or_default(),
        disk_bytes: hint(hints, "disk")?.unwrap_or_default(),
    })
}

type Found = Result<GpuCapacity>;

/// The last answer about the GPUs. Whoever has one never waits for the next.
#[derive(Default)]
struct Probe {
    state: Mutex<Known>,
    answered: Condvar,
}

#[derive(Default)]
struct Known {
    last: Option<(Instant, Found)>,
    /// Somebody asks now.
    asking: bool,
}

impl Probe {
    /// The last answer, or that of `ask` if it is too old. Only one asks at a time, and nobody has the lock meanwhile.
    fn get(&self, ask: impl FnOnce() -> Found) -> Found {
        let mut known = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            match &known.last {
                Some((asked, found)) if known.asking || asked.elapsed() < FRESH => return found.clone(),
                None if known.asking => {}
                _ => break,
            }
            known = self.answered.wait(known).unwrap_or_else(PoisonError::into_inner);
        }
        known.asking = true;
        drop(known);
        let asking = Asking(self);
        let found = ask();
        let mut known = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Err(error) = &found
            && !matches!(&known.last, Some((_, Err(before))) if before == error)
        {
            eprintln!("{error}");
        }
        known.last = Some((Instant::now(), found.clone()));
        drop(known);
        drop(asking);
        found
    }
}

/// Lets the next one ask, also after a panic.
struct Asking<'a>(&'a Probe);

impl Drop for Asking<'_> {
    fn drop(&mut self) {
        self.0.state.lock().unwrap_or_else(PoisonError::into_inner).asking = false;
        self.0.answered.notify_all();
    }
}

/// The GPUs of this machine and their free memory now, or none where no driver is loaded. Fails if there is a driver
/// that does not say what it has. This blocks.
pub fn gpus() -> Result<GpuCapacity> {
    static PROBE: LazyLock<Probe> = LazyLock::new(Probe::default);
    if !std::path::Path::new("/proc/driver/nvidia/gpus").exists() {
        return Ok(GpuCapacity::default());
    }
    let query = ["--query-gpu=memory.free", "--format=csv,noheader,nounits"];
    PROBE.get(|| {
        let found = ask(Command::new("nvidia-smi").args(query), ANSWER).and_then(|text| listed(&text));
        found.map_err(|error| error.context("cannot ask for the GPUs"))
    })
}

/// The GPUs that work can use. Those that do not answer are none, which `gpus` reports once, and other work goes on.
pub fn usable_gpus() -> GpuCapacity {
    gpus().unwrap_or_default()
}

/// Read all that comes from both pipes, so that whoever writes to one never waits, and keep the start of each. `None`
/// if they are still open at the deadline.
fn drain(pipes: [OwnedFd; 2], deadline: Instant) -> Result<Option<[Vec<u8>; 2]>> {
    let mut open: Vec<_> = pipes.into_iter().map(File::from).enumerate().collect();
    let (mut texts, mut part) = ([Vec::new(), Vec::new()], vec![0; TEXT]);
    while !open.is_empty() {
        let Some(left) = deadline.checked_duration_since(Instant::now()) else { return Ok(None) };
        let left = Timespec::try_from(left).map_err(runtime)?;
        let mut waits: Vec<_> = open.iter().map(|(_, pipe)| PollFd::new(pipe, PollFlags::IN)).collect();
        match poll(&mut waits, Some(&left)) {
            Ok(0) => return Ok(None),
            Err(Errno::INTR) => continue,
            done => done.map_err(runtime)?,
        };
        let ready: Vec<_> = waits.iter().map(|wait| !wait.revents().is_empty()).collect();
        let mut ready = ready.into_iter();
        let mut failed = None;
        open.retain_mut(|(of, pipe)| {
            if ready.next() != Some(true) {
                return true;
            }
            match pipe.read(&mut part) {
                Ok(0) => false,
                Ok(read) => {
                    let room = TEXT - texts[*of].len();
                    texts[*of].extend_from_slice(&part[..read.min(room)]);
                    true
                }
                Err(error) => {
                    failed = Some(error);
                    false
                }
            }
        });
        if let Some(error) = failed {
            return Err(runtime(error));
        }
    }
    Ok(Some(texts))
}

/// What a program prints within the time that it has. Nothing that it started outlives that.
fn ask(command: &mut Command, limit: Duration) -> Result<String> {
    let deadline = Instant::now() + limit;
    let command = command.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
    let child = command.process_group(0).spawn();
    let mut child = child.map_err(|error| runtime(format!("nvidia-smi does not start: {error}")))?;
    let (out, err) = (child.stdout.take(), child.stderr.take());
    let answer = || -> Result<_> {
        let (Some(out), Some(err)) = (out, err) else { return Err(runtime("nvidia-smi has no output")) };
        let Some(texts) = drain([out.into(), err.into()], deadline)? else { return Ok(None) };
        loop {
            match child.try_wait().map_err(runtime)? {
                Some(status) => return Ok(Some((status, texts))),
                None if Instant::now() >= deadline => return Ok(None),
                None => std::thread::sleep(Duration::from_millis(10)),
            }
        }
    };
    let answered = answer();
    if !matches!(answered, Ok(Some(_))) {
        // It fails if nobody is left.
        let _ended = kill_process_group(Pid::from_child(&child), Signal::KILL);
        child.wait().map_err(runtime)?;
    }
    let (status, texts) = answered?.ok_or_else(|| runtime("nvidia-smi does not answer"))?;
    let [text, problem] = texts.map(|text| String::from_utf8_lossy(&text).into_owned());
    if !status.success() {
        // It says some of its problems on the usual output.
        return Err(runtime(format!("nvidia-smi failed ({status}): {} {}", text.trim(), problem.trim())));
    }
    Ok(text)
}

/// Free memory of each GPU in MiB, one per line. Some devices do not know theirs, which then counts as none.
fn listed(text: &str) -> Result<GpuCapacity> {
    let mut found = GpuCapacity::default();
    for line in
        text.lines().map(str::trim).filter(|line| !line.is_empty() && *line != "No devices were found")
    {
        let free = match line {
            "[N/A]" | "[Not Supported]" => 0,
            line => line.parse::<u64>().map_err(|_| runtime(format!("nvidia-smi says {line:?}")))?,
        };
        found.gpu_millis = found.gpu_millis.saturating_add(1000);
        found.vram_bytes = found.vram_bytes.saturating_add(free.saturating_mul(1 << 20));
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use rustix::process::{PidfdFlags, pidfd_open};

    use super::*;

    #[test]
    fn hints_become_reservations() {
        let total = AdmissionBudget { cpu_millis: 500, ..AdmissionBudget::default() };
        let hints = TuneHints::from([("gpus".into(), "0.25".into()), ("timeout".into(), "1.5".into())]);
        let needed = needs(&OpKind::Union, &hints, &total).unwrap();
        assert_eq!((needed.cpu_millis, needed.gpu_millis), (500, 250));
        assert_eq!(timeout(&hints).unwrap(), Some(Duration::from_millis(1500)));
        assert_eq!(memory(&TuneHints::new()).unwrap(), PROCESS);
        assert!(memory(&TuneHints::from([("ram".into(), "much".into())])).is_err());
    }

    #[test]
    fn scratch_space_is_a_share_of_the_free_disk() {
        let total =
            |disk_bytes| AdmissionBudget { cpu_millis: 4000, disk_bytes, ..AdmissionBudget::default() };
        let (none, named) = (TuneHints::new(), TuneHints::from([("disk".into(), (8u64 << 30).to_string())]));
        assert_eq!(scratch(&none, &total(1 << 30)).unwrap(), SCRATCH);
        assert_eq!(scratch(&none, &total(40 << 30)).unwrap(), 10 << 30);
        assert_eq!(scratch(&named, &total(40 << 30)).unwrap(), 20 << 30);
    }

    #[test]
    fn every_gpu_counts() {
        let found = listed("1024\n2048\n").unwrap();
        assert_eq!((found.gpu_millis, found.vram_bytes), (2000, 3 << 30));
        assert_eq!(listed("No devices were found\n").unwrap(), GpuCapacity::default());
        assert_eq!(listed("[N/A]\n").unwrap(), GpuCapacity { gpu_millis: 1000, vram_bytes: 0 });
        let huge = format!("{}\n1\n", u64::MAX);
        assert_eq!(listed(&huge).unwrap().vram_bytes, u64::MAX);
    }

    #[test]
    fn a_failed_probe_is_not_the_same_as_no_gpu() {
        assert!(listed("Failed to initialize NVML\n").is_err());
        let ask = |command: &mut Command| ask(command, ANSWER);
        assert!(ask(&mut Command::new("/no/such/program")).is_err());
        let failed = ask(Command::new("sh").args(["-c", "echo broken; exit 9"])).unwrap_err().to_string();
        assert!(failed.contains("broken"), "{failed}");
        assert_eq!(ask(Command::new("echo").arg("7")).unwrap(), "7\n");
    }

    #[test]
    fn a_program_that_prints_much_ends_and_one_that_hangs_is_stopped() {
        // More than both pipes hold.
        let much = "head -c 1000000 /dev/zero >&2; head -c 1000000 /dev/zero; echo 7";
        assert_eq!(ask(Command::new("sh").args(["-c", much]), ANSWER).unwrap().len(), TEXT);
        let limit = Duration::from_millis(100);
        for hangs in ["exec sleep 60", "exec >&- 2>&-; exec sleep 60", "exec yes"] {
            let begun = Instant::now();
            let failed = ask(Command::new("sh").args(["-c", hangs]), limit).unwrap_err().to_string();
            assert!(failed.contains("does not answer") && begun.elapsed() < ANSWER, "{failed}");
        }
    }

    #[test]
    fn nobody_with_an_answer_waits_for_the_next_one() {
        let probe = Probe::default();
        let old = GpuCapacity { gpu_millis: 1000, vram_bytes: 1 };
        let before = Instant::now().checked_sub(FRESH).unwrap();
        probe.state.lock().unwrap().last = Some((before, Ok(old)));
        let new = probe.get(|| {
            // Others come while this one asks.
            assert_eq!(probe.get(|| panic!("somebody asks already")), Ok(old));
            Ok(GpuCapacity::default())
        });
        assert_eq!(new, Ok(GpuCapacity::default()));
        assert_eq!(probe.get(|| panic!("it is fresh")), new);
    }

    #[test]
    fn a_question_that_panics_keeps_nobody_from_asking() {
        let probe = Probe::default();
        let asked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| probe.get(|| panic!("broken"))));
        assert!(asked.is_err());
        assert_eq!(probe.get(|| Ok(GpuCapacity::default())), Ok(GpuCapacity::default()));
    }

    #[test]
    fn what_a_program_started_ends_with_it() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("child");
        // It ends at once, and leaves somebody behind who has its pipes.
        let script = format!("sleep 60 & echo $! > {}", file.display());
        let failed = ask(Command::new("sh").args(["-c", &script]), Duration::from_millis(500));
        assert!(failed.unwrap_err().to_string().contains("does not answer"));
        let pid = std::fs::read_to_string(&file).unwrap().trim().parse().unwrap();
        // It becomes readable once the process is gone, which takes a moment.
        if let Ok(child) = pidfd_open(Pid::from_raw(pid).unwrap(), PidfdFlags::empty()) {
            let mut ends = [PollFd::new(&child, PollFlags::IN)];
            assert_eq!(poll(&mut ends, Some(&Timespec { tv_sec: 10, tv_nsec: 0 })), Ok(1));
        }
    }
}
