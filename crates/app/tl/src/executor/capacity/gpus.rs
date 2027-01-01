//! The GPUs of this machine, as `nvidia-smi` tells them.
use std::fs::File;
use std::io::{ErrorKind, Read};
use std::os::fd::OwnedFd;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::io::Errno;
use rustix::process::{Pid, Signal, kill_process_group};
use tl_core::{Result, runtime};
use tl_worker::GpuCapacity;

/// Free memory changes with what others run, and asking takes a while.
const FRESH: Duration = Duration::from_secs(10);
/// A driver that lost its GPU may never answer.
const ANSWER: Duration = Duration::from_secs(10);
/// Of what it prints, which is little.
const TEXT: usize = 64 << 10;

type Found = Result<GpuCapacity>;

/// The last answer about the GPUs. Whoever has one never waits for the next.
#[derive(Default)]
struct Probe {
    state: Mutex<Known>,
    answered: Condvar,
    /// There is no GPU, and nothing that could show one. No program has to say so again.
    absent: AtomicBool,
}

#[derive(Default)]
struct Known {
    last: Option<(Instant, Found)>,
    /// Somebody asks now.
    asking: bool,
}

impl Probe {
    /// `get`, but only once for a machine without a `driver` and without GPUs, until it has a driver.
    fn look(&self, driver: bool, ask: impl FnOnce() -> Found) -> Found {
        if !driver && self.absent.load(Ordering::Relaxed) {
            return Ok(GpuCapacity::default());
        }
        let found = self.get(ask);
        self.absent.store(!driver && found == Ok(GpuCapacity::default()), Ordering::Relaxed);
        found
    }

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

/// Where the driver and the container toolkit put it. Nothing that `PATH` names runs, since others may write there.
const PROGRAMS: [&str; 5] = [
    "/usr/bin/nvidia-smi",
    "/usr/local/nvidia/bin/nvidia-smi",
    "/usr/local/bin/nvidia-smi",
    "/usr/lib/wsl/lib/nvidia-smi",
    "/run/current-system/sw/bin/nvidia-smi",
];
/// Any of these shows a driver. Containers often have only the devices, and WSL has one of its own.
const DRIVER: [&str; 3] = ["/proc/driver/nvidia/gpus", "/dev/nvidiactl", "/dev/dxg"];

/// Whether this is the device of one GPU.
fn is_device(name: &str) -> bool {
    let number = name.strip_prefix("nvidia");
    number.is_some_and(|number| !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit()))
}

/// Whether `NVIDIA_VISIBLE_DEVICES` gives a container any GPU.
fn gives_devices(value: &str) -> bool {
    !matches!(value.trim(), "" | "none" | "void")
}

/// Whether anything says that this machine has a GPU.
fn has_driver() -> bool {
    let device = || {
        let devices = std::fs::read_dir("/dev").into_iter().flatten().flatten();
        devices.into_iter().any(|device| device.file_name().to_str().is_some_and(is_device))
    };
    DRIVER.iter().any(|path| Path::new(path).exists())
        || device()
        || std::env::var("NVIDIA_VISIBLE_DEVICES").is_ok_and(|value| gives_devices(&value))
}

/// The GPUs of this machine and their free memory now, or none where nothing shows a driver and `nvidia-smi` names
/// none. Fails if there is a driver that does not say what it has. This blocks.
pub fn gpus() -> Result<GpuCapacity> {
    static PROBE: LazyLock<Probe> = LazyLock::new(Probe::default);
    let driver = has_driver();
    PROBE.look(driver, || probe(PROGRAMS.into_iter().find(|path| Path::new(path).exists()), driver, ANSWER))
}

/// What `program` says about the GPUs. Without a `driver` it may be missing or fail, as on any machine without GPUs,
/// but what it finds still counts.
fn probe(program: Option<&str>, driver: bool, limit: Duration) -> Found {
    let query = ["--query-gpu=memory.free", "--format=csv,noheader,nounits"];
    let answer = match program {
        Some(program) => ask(Command::new(program).args(query), limit),
        None => Err(runtime(format!("there is no nvidia-smi at any of {}", PROGRAMS.join(", ")))),
    };
    match answer.and_then(|text| listed(&text)) {
        Err(_) if !driver => Ok(GpuCapacity::default()),
        found => found.map_err(|error| error.context("cannot ask for the GPUs")),
    }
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
                Err(error) if error.kind() == ErrorKind::Interrupted => true,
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

/// Free memory of each GPU in MiB, one per line. Saying nothing is no answer. Some devices do not know theirs, which then counts as none.
fn listed(text: &str) -> Result<GpuCapacity> {
    if text.trim().is_empty() {
        return Err(runtime("nvidia-smi says nothing"));
    }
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
    use super::*;

    /// `probe` of a program that is this shell script.
    fn probed(script: &str, driver: bool, limit: Duration) -> Found {
        let dir = tempfile::tempdir().unwrap();
        let program = dir.path().join("nvidia-smi");
        let script = format!("#!/bin/sh\n{script}\n");
        // A file that this process wrote may still be open in the child of another test, and then it does not start.
        let write = r#"printf '%s' "$1" > "$2" && chmod +x "$2""#;
        let mut command = Command::new("sh");
        let written = command.args(["-c", write, "sh", &script]).arg(&program).status().unwrap();
        assert!(written.success());
        probe(program.to_str(), driver, limit)
    }

    #[test]
    fn a_missing_program_is_an_error_only_where_there_is_a_driver() {
        for (program, problem) in [(None, "no nvidia-smi"), (Some("/no/such/nvidia-smi"), "does not start")] {
            assert_eq!(probe(program, false, ANSWER), Ok(GpuCapacity::default()));
            let failed = probe(program, true, ANSWER).unwrap_err().to_string();
            assert!(failed.contains("cannot ask for the GPUs") && failed.contains(problem), "{failed}");
        }
    }

    #[test]
    fn devices_and_the_setting_of_a_container_show_a_driver() {
        assert!(is_device("nvidia0") && is_device("nvidia12"));
        assert!(!["nvidia", "nvidiactl", "nvidia-uvm", "nvidia0p1", "sda1"].into_iter().any(is_device));
        assert!(gives_devices("all") && gives_devices("0,1") && gives_devices("GPU-5f"));
        assert!(!["", " ", "none", "void"].into_iter().any(gives_devices));
    }

    #[test]
    fn a_machine_without_gpus_is_asked_once_until_it_has_a_driver() {
        let (probe, some) = (Probe::default(), GpuCapacity { gpu_millis: 1000, vram_bytes: 1 });
        let expire = || {
            let before = Instant::now().checked_sub(FRESH).unwrap();
            probe.state.lock().unwrap().last.as_mut().unwrap().0 = before;
        };
        assert_eq!(probe.look(false, || Ok(GpuCapacity::default())), Ok(GpuCapacity::default()));
        expire();
        assert_eq!(probe.look(false, || panic!("it is known")), Ok(GpuCapacity::default()));
        assert_eq!(probe.look(true, || Ok(some)), Ok(some));
        expire();
        // Those that are there without a driver in sight are asked for again.
        assert_eq!(probe.look(false, || Ok(some)), Ok(some));
        expire();
        assert_eq!(probe.look(false, || Ok(GpuCapacity::default())), Ok(GpuCapacity::default()));
    }

    #[test]
    fn a_program_that_finds_gpus_needs_no_visible_driver_and_one_that_fails_is_told_by_it() {
        for driver in [false, true] {
            let found = probed("echo 24000; echo 16000", driver, ANSWER);
            assert_eq!(found, Ok(GpuCapacity { gpu_millis: 2000, vram_bytes: 40_000 << 20 }));
        }
        let broken = [
            ("echo 'no NVML'; exit 9", "no NVML"),
            ("echo much", "much"),
            ("true", "says nothing"),
            ("exec sleep 60", "not answer"),
        ];
        for (script, problem) in broken {
            let limit = if script.contains("sleep") { Duration::from_millis(100) } else { ANSWER };
            assert_eq!(probed(script, false, limit), Ok(GpuCapacity::default()));
            let failed = probed(script, true, limit).unwrap_err().to_string();
            assert!(failed.contains(problem), "{failed}");
        }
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

    #[cfg(target_os = "linux")]
    #[test]
    fn what_a_program_started_ends_with_it() {
        use rustix::process::{PidfdFlags, pidfd_open};

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("child");
        // It ends at once, and leaves somebody behind who has its pipes.
        let script = r#"sleep 60 & echo $! > "$1""#;
        let failed = ask(Command::new("sh").args(["-c", script, "_"]).arg(&file), Duration::from_millis(500));
        assert!(failed.unwrap_err().to_string().contains("does not answer"));
        let pid = std::fs::read_to_string(&file).unwrap().trim().parse().unwrap();
        // It becomes readable once the process is gone, which takes a moment.
        if let Ok(child) = pidfd_open(Pid::from_raw(pid).unwrap(), PidfdFlags::empty()) {
            let mut ends = [PollFd::new(&child, PollFlags::IN)];
            assert_eq!(poll(&mut ends, Some(&Timespec { tv_sec: 10, tv_nsec: 0 })), Ok(1));
        }
    }
}
