//! Running an interpreter to see whether it works, and whether it may run at all.
use std::env::var_os;
use std::io::{Read, copy, sink};
use std::os::unix::fs::MetadataExt;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::channel;
use std::thread;
use std::time::{Duration, Instant};

use rustix::process::{Pid, Signal, geteuid, kill_process_group};

/// All that a worker imports before the code of an operation.
const PROBE: &str = "import tensorlane.worker, tensorlane_native, pyarrow";
const ANSWER: Duration = Duration::from_secs(10);
/// Most bytes of an error that are kept.
const SAID: u64 = 64 << 10;
const POLL: Duration = Duration::from_millis(2);

/// Whether this interpreter can run a worker, and if not, why.
pub fn probe(python: &Path) -> Result<(), String> {
    let mut command = Command::new(python);
    // What a worker gets as well, see `executor::operators`.
    command
        .env_clear()
        .envs(["PATH", "LD_LIBRARY_PATH"].iter().filter_map(|name| Some((name, var_os(name)?))));
    complete(command.args(["-IBc", PROBE]), ANSWER)
}

/// Run a command to its end, which has to come within `limit`. The error is the last thing that it said.
pub fn complete(command: &mut Command, limit: Duration) -> Result<(), String> {
    // A group of its own, so that what it starts ends with it.
    let command = command.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::piped()).process_group(0);
    let mut child = command.spawn().map_err(|error| error.to_string())?;
    let (send, heard) = channel();
    if let Some(mut stderr) = child.stderr.take() {
        thread::spawn(move || {
            let mut text = Vec::new();
            let _ = stderr.by_ref().take(SAID).read_to_end(&mut text);
            let _ = send.send(text);
            // It would wait for ever on a full pipe.
            let _ = copy(&mut stderr, &mut sink());
        });
    }
    let Some(status) = wait(&mut child, limit).map_err(|error| error.to_string())? else {
        return Err(format!("no answer within {} s", limit.as_secs_f32()));
    };
    if status.success() {
        return Ok(());
    }
    // A process that it left behind may still hold the pipe.
    let said = heard.recv_timeout(Duration::from_secs(1)).unwrap_or_default();
    let said = String::from_utf8_lossy(&said);
    Err(said.trim().lines().next_back().map_or_else(|| status.to_string(), str::to_owned))
}

/// How it ended, or `None` if it had to be killed.
fn wait(child: &mut Child, limit: Duration) -> std::io::Result<Option<ExitStatus>> {
    let deadline = Instant::now() + limit;
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok(Some(status));
        }
        if Instant::now() >= deadline {
            // Nobody has waited for it yet, so the ID is still its own.
            let _ = kill_process_group(Pid::from_child(child), Signal::KILL);
            child.wait()?;
            return Ok(None);
        }
        thread::sleep(POLL);
    }
}

/// A directory, and no link to one, that only this account can change.
pub fn trusted_dir(dir: &Path) -> bool {
    dir.symlink_metadata()
        .is_ok_and(|meta| meta.is_dir() && meta.uid() == geteuid().as_raw() && meta.mode() & 0o022 == 0)
}

/// A virtual environment that only this account can change. Its interpreter usually is a link to an installed one,
/// which may belong to the system instead.
pub fn trusted_environment(env: &Path) -> bool {
    let (bin, own) = (env.join("bin"), geteuid().as_raw());
    let python = bin.join("python");
    trusted_dir(env)
        && trusted_dir(&bin)
        && python.symlink_metadata().is_ok_and(|link| link.uid() == own)
        && python
            .metadata()
            .is_ok_and(|meta| meta.is_file() && [0, own].contains(&meta.uid()) && meta.mode() & 0o022 == 0)
}

#[cfg(test)]
mod tests {
    use std::fs::{self, Permissions, set_permissions};
    use std::os::unix::fs::{PermissionsExt, symlink};

    use super::*;

    fn shell(script: &str, limit: Duration) -> Result<(), String> {
        complete(Command::new("sh").args(["-c", script]), limit)
    }

    #[test]
    fn a_command_has_a_limited_time_and_output() {
        let long = Duration::from_secs(60);
        assert_eq!(shell("exit 0", long), Ok(()));
        assert_eq!(shell("echo one >&2; echo two >&2; exit 1", long), Err("two".into()));
        // More than is kept, and than fits into a pipe.
        let loud = shell("head -c 3000000 /dev/zero | tr '\\0' x >&2; exit 1", long).unwrap_err();
        assert_eq!(loud.len() as u64, SAID);

        let dir = tempfile::tempdir().unwrap();
        let pipe = dir.path().join("pipe");
        assert!(Command::new("mkfifo").arg(&pipe).status().unwrap().success());
        // The child of the command has the pipe open for writing until it is killed as well.
        let script = format!("sleep 600 > '{}' & wait", pipe.display());
        let reader = thread::spawn(move || fs::read(pipe).unwrap());
        assert!(shell(&script, Duration::from_millis(300)).unwrap_err().contains("no answer"));
        assert!(reader.join().unwrap().is_empty());
    }

    #[test]
    fn an_environment_that_others_can_change_is_not_trusted() {
        let dir = tempfile::tempdir().unwrap();
        let (env, installed) = (dir.path().join("env"), dir.path().join("python3"));
        let bin = env.join("bin");
        fs::create_dir_all(&bin).unwrap();
        fs::write(&installed, "").unwrap();
        symlink(&installed, bin.join("python")).unwrap();
        for (path, usual) in [(&env, 0o755), (&bin, 0o755), (&installed, 0o755)] {
            set_permissions(path, Permissions::from_mode(usual)).unwrap();
        }
        assert!(trusted_environment(&env));
        for path in [&env, &bin, &installed] {
            for mode in [0o775, 0o757] {
                set_permissions(path, Permissions::from_mode(mode)).unwrap();
                assert!(!trusted_environment(&env), "{} {mode:o}", path.display());
            }
            set_permissions(path, Permissions::from_mode(0o755)).unwrap();
        }
        let link = dir.path().join("link");
        symlink(&env, &link).unwrap();
        assert!(trusted_environment(&env) && !trusted_environment(&link));
        fs::remove_file(installed).unwrap();
        assert!(!trusted_environment(&env));
    }
}
