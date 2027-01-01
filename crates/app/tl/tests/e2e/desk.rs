//! A home and a project of their own for each test, and what `tl` said there.
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use rustix::process::{Pid, Signal, kill_process};
use serde_json::Value;

pub const SQL: &str = "let raw = [{ id: 1, n: 2 }, { id: 2, n: 5 }]\n\
     let big = sql`SELECT id, n * 10 AS m FROM ${raw} WHERE n > 3`\n";
pub const LEAF: &str = "def double(x: int) -> int:\n    return x * 2\n";
pub const PYTHON: &str = "from \"leaf.py\" import double\nlet n = [1, 2, 3]\n\
     let first = double(n.value)\nlet answer = double(first.value)\n";

fn repository() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().nth(3).unwrap().to_owned()
}

/// Permissions of a file, without its type.
pub fn mode(path: &Path) -> u32 {
    std::fs::symlink_metadata(path).unwrap().permissions().mode() & 0o777
}

/// The Python of the checkout, once `uv sync --project sdks/python --extra worker` has made it.
pub fn python() -> Option<PathBuf> {
    let found = Some(repository().join("sdks/python/.venv/bin/python")).filter(|python| python.exists());
    if found.is_none() {
        eprintln!("SKIPPED: there is no sdks/python/.venv");
    }
    found
}

/// The Rust SDK that Cargo built for these tests.
fn rust_sdk() -> PathBuf {
    let tests = std::env::current_exe().unwrap();
    let built = std::fs::read_dir(tests.parent().unwrap()).unwrap().map(|entry| entry.unwrap().path());
    let ours = built.filter(|path| {
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        name.starts_with("librs_worker-") && name.ends_with(".rlib")
    });
    ours.max_by_key(|path| path.metadata().unwrap().modified().unwrap()).unwrap()
}

pub struct Said {
    pub code: i32,
    pub out: String,
    pub err: String,
}

impl Said {
    #[track_caller]
    pub fn ok(self) -> String {
        assert_eq!(self.code, 0, "{}{}", self.out, self.err);
        self.out
    }

    #[track_caller]
    pub fn json(self) -> Value {
        serde_json::from_str(&self.ok()).unwrap()
    }

    #[track_caller]
    pub fn failed(self) -> String {
        assert_ne!(self.code, 0, "{}", self.out);
        self.err + &self.out
    }
}

pub struct Desk {
    dir: tempfile::TempDir,
    root: PathBuf,
}

/// A process that serves until this is dropped.
pub struct Service {
    child: Child,
    /// The line that says where it is.
    pub said: Value,
}

impl Service {
    /// Ask it to stop, and return its exit code.
    pub fn stop(mut self) -> Option<i32> {
        self.terminate();
        self.child.wait().unwrap().code()
    }

    /// Ask it to stop, and return its exit code unless that takes longer than `limit`.
    pub fn stop_within(mut self, limit: Duration) -> Option<i32> {
        self.terminate();
        let deadline = Instant::now() + limit;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status.code();
            }
            if Instant::now() > deadline {
                self.child.kill().unwrap();
                panic!("the service still runs {limit:?} after SIGTERM");
            }
            std::thread::yield_now();
        }
    }

    pub fn wait(mut self) -> Option<i32> {
        self.child.wait().unwrap().code()
    }

    fn terminate(&self) {
        // It may have ended by itself.
        let _gone = kill_process(Pid::from_child(&self.child), Signal::TERM);
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        if self.child.try_wait().unwrap().is_none() {
            self.terminate();
            self.child.wait().unwrap();
        }
    }
}

impl Drop for Desk {
    /// Background servers outlive the commands that start them, but not their home.
    fn drop(&mut self) {
        let Ok(owners) = std::fs::read_dir(self.home().join(".cache/tensorlane/owners")) else { return };
        for path in owners.map(|entry| entry.unwrap().path()) {
            if path.extension().is_none_or(|kind| kind != "json") {
                continue;
            }
            let record: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            let pid = Pid::from_raw(record["pid"].as_i64().unwrap() as i32).unwrap();
            let _gone = kill_process(pid, Signal::TERM);
        }
    }
}

impl Desk {
    /// With the project `work`, which has no files yet.
    pub fn new() -> Self {
        let dir = tempfile::Builder::new().prefix("tl-").tempdir().unwrap();
        std::fs::create_dir(dir.path().join("home")).unwrap();
        let mut desk = Self { root: dir.path().to_owned(), dir };
        desk.tl("init work").ok();
        desk.root = desk.dir.path().join("work");
        desk
    }

    /// Another project of the same person.
    pub fn beside(&self, name: &str) -> Beside<'_> {
        let mut command = self.command(&format!("init {name}"));
        command.current_dir(self.dir.path());
        finish(command, "").ok();
        Beside { desk: self, root: self.dir.path().join(name) }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The directory that holds the projects.
    pub fn folder(&self) -> &Path {
        self.dir.path()
    }

    pub fn home(&self) -> PathBuf {
        self.dir.path().join("home")
    }

    pub fn write(&self, name: &str, text: &str) {
        let path = self.root.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    /// Commit everything, as a server wants it.
    #[track_caller]
    pub fn commit(&self) {
        self.git(&["add", "-A"]);
        self.git(&["-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "next"]);
    }

    /// Run Git in the project and return what it printed.
    #[track_caller]
    pub fn git(&self, args: &[&str]) -> String {
        let done = Command::new("git").args(args).current_dir(&self.root).output().unwrap();
        assert!(done.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&done.stderr));
        String::from_utf8(done.stdout).unwrap()
    }

    pub fn command(&self, line: &str) -> Command {
        self.args(&line.split(' ').collect::<Vec<_>>())
    }

    fn args(&self, args: &[&str]) -> Command {
        let own = PathBuf::from(std::env::var_os("HOME").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_tl"));
        command.args(args).current_dir(&self.root).env_clear().env("HOME", self.home());
        let path = match std::env::var_os("CARGO").as_deref().and_then(|cargo| Path::new(cargo).parent()) {
            Some(bin) => {
                let mut paths = vec![bin.to_owned()];
                paths.extend(std::env::split_paths(&std::env::var_os("PATH").unwrap()));
                std::env::join_paths(paths).unwrap()
            }
            None => std::env::var_os("PATH").unwrap(),
        };
        command.env("PATH", path).env("GIT_CONFIG_NOSYSTEM", "1");
        if let Some(toolchain) = std::env::var_os("RUSTUP_TOOLCHAIN") {
            command.env("RUSTUP_TOOLCHAIN", toolchain);
        }
        // Compilers stay where they are installed.
        for (name, usual) in [("CARGO_HOME", ".cargo"), ("RUSTUP_HOME", ".rustup")] {
            command.env(name, std::env::var_os(name).unwrap_or_else(|| own.join(usual).into()));
        }
        command.env("TL_RS_WORKER_RLIB", rust_sdk());
        command.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
        command
    }

    pub fn tl(&self, line: &str) -> Said {
        finish(self.command(line), "")
    }

    pub fn feed(&self, line: &str, input: &str) -> Said {
        finish(self.command(line), input)
    }

    /// Rows of a query, with more arguments after it.
    #[track_caller]
    pub fn sql(&self, query: &str, more: &[&str]) -> Value {
        finish(self.args(&[&["--json", "sql", query], more].concat()), "").json()
    }

    /// Run a target and return its report.
    #[track_caller]
    pub fn run(&self, line: &str) -> Value {
        self.tl(&format!("--json run {line}")).json()
    }

    /// Start a service, and wait for the line that says where it is.
    pub fn serve(&self, mut command: Command) -> Service {
        // Its complaints belong to the output of the test.
        let mut child = command.stderr(Stdio::inherit()).spawn().unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap()).read_line(&mut line).unwrap();
        let said = serde_json::from_str(&line).unwrap_or_else(|_| panic!("the service said {line:?}"));
        Service { child, said }
    }
}

pub struct Beside<'a> {
    desk: &'a Desk,
    pub root: PathBuf,
}

impl Beside<'_> {
    pub fn tl(&self, line: &str) -> Said {
        let mut command = self.desk.command(line);
        command.current_dir(&self.root);
        finish(command, "")
    }
}

pub fn finish(mut command: Command, input: &str) -> Said {
    let mut child = command.stdin(Stdio::piped()).spawn().unwrap();
    // One that refuses its arguments reads nothing.
    let _refused = child.stdin.take().unwrap().write_all(input.as_bytes());
    let done = child.wait_with_output().unwrap();
    let text = |bytes| String::from_utf8(bytes).unwrap();
    Said { code: done.status.code().unwrap_or(-1), out: text(done.stdout), err: text(done.stderr) }
}
