//! Projects on disk, and the `tl` of `examples/tl-rig` in them.
use std::{
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, SystemTime},
};

use serde_json::Value;

const OPS: &str = "def double(x: int) -> int: return x * 2
def inc(x: int) -> int: return x + 1
def picky(x: int) -> int: return x
def slow(x: int) -> int: return x
def never(x: int) -> int: return x
";
const PIPELINE: &str = "from \"ops.py\" import double, inc, never, picky, slow
external numbers: { key id: str, x: int }
let a = double(numbers.x)
let b = inc(a.value)
let odd = picky(numbers.x)
let late = slow(numbers.x)
let stuck = never(numbers.x)
";
const SETTINGS: &str = "[run.quick]
targets = [\"a.tlane:b\"]
branch = \"experiment\"

[app.rater]
entry = \"rater.sh\"
read = [\"a.tlane:b\"]
write = [\"a.tlane:numbers\"]
";

const RATER: &str = "#!/bin/sh
echo \"$TL_PROJECT $TL_BRANCH $TL_TOKEN $PORT\"
exit 7
";

pub struct Said {
    pub code: i32,
    pub out: String,
    pub err: String,
}

impl Said {
    /// Standard output of a command that worked.
    pub fn ok(self) -> String {
        assert_eq!(self.code, 0, "{}{}", self.out, self.err);
        self.out
    }

    pub fn json(self) -> Value {
        let out = self.ok();
        serde_json::from_str(&out).unwrap_or_else(|error| panic!("{error}: {out}"))
    }

    /// The error of a command that did not.
    pub fn failed(self) -> String {
        assert_ne!(self.code, 0, "{}", self.out);
        self.err + &self.out
    }
}

/// A folder to work in, for somebody with a home of their own.
pub struct Desk {
    dir: tempfile::TempDir,
}

/// Beside this test binary, in `examples/`.
fn binary() -> PathBuf {
    let tests = std::env::current_exe().unwrap();
    let path = tests.parent().unwrap().parent().unwrap().join("examples/tl-rig");
    assert!(path.is_file(), "build it with cargo build --example tl-rig");
    path
}

impl Desk {
    pub fn empty() -> Self {
        let dir = tempfile::tempdir().unwrap();
        for name in ["home", "work"] {
            std::fs::create_dir(dir.path().join(name)).unwrap();
        }
        Self { dir }
    }

    /// With a project that has passed `tl check`.
    pub fn new() -> Self {
        let desk = Self::empty();
        desk.tl("init").ok();
        desk.write("ops.py", OPS);
        desk.write("a.tlane", PIPELINE);
        desk.write("rater.sh", RATER);
        desk.write("tl.toml", SETTINGS);
        desk.tl("fmt").ok();
        desk.tl("check --codegen --update-lock").ok();
        desk
    }

    /// With a branch that has the table `numbers`, still empty.
    pub fn started() -> Self {
        let desk = Self::new();
        desk.tl("run a.tlane:numbers").ok();
        desk
    }

    pub fn root(&self) -> PathBuf {
        self.dir.path().join("work").canonicalize().unwrap()
    }

    pub fn home(&self) -> PathBuf {
        self.dir.path().join("home")
    }

    pub fn write(&self, name: &str, text: &str) {
        let path = self.root().join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    pub fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(binary());
        command.args(args).current_dir(self.root()).env_clear().env("HOME", self.home());
        command.env("PATH", std::env::var_os("PATH").unwrap());
        command.env("GIT_CONFIG_NOSYSTEM", "1");
        command.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
        command
    }

    pub fn finish(mut command: Command, input: &str) -> Said {
        let mut child = command.stdin(Stdio::piped()).spawn().unwrap();
        // One that refuses its arguments reads nothing.
        let _refused = child.stdin.take().unwrap().write_all(input.as_bytes());
        let done = child.wait_with_output().unwrap();
        let text = |bytes| String::from_utf8(bytes).unwrap();
        Said { code: done.status.code().unwrap_or(-1), out: text(done.stdout), err: text(done.stderr) }
    }

    pub fn tl(&self, line: &str) -> Said {
        self.args(&line.split(' ').collect::<Vec<_>>())
    }

    pub fn args(&self, args: &[&str]) -> Said {
        Self::finish(self.command(args), "")
    }

    pub fn feed(&self, line: &str, input: &str) -> Said {
        Self::finish(self.command(&line.split(' ').collect::<Vec<_>>()), input)
    }

    /// Make everything in the store two days old.
    pub fn age(&self) {
        let old = SystemTime::now() - Duration::from_secs(2 * 86_400);
        let mut dirs = vec![self.root().join(".tensorlane")];
        while let Some(dir) = dirs.pop() {
            for path in std::fs::read_dir(dir).unwrap().map(|entry| entry.unwrap().path()) {
                if path.is_dir() {
                    dirs.push(path);
                } else {
                    let file = std::fs::File::options().write(true).open(path).unwrap();
                    file.set_modified(old).unwrap();
                }
            }
        }
    }

    pub fn sql(&self, statement: &str) -> Value {
        self.args(&["--json", "sql", statement]).json()
    }

    /// Rows `(id, x)` of the external table.
    pub fn append(&self, rows: &[(&str, i64)]) -> String {
        let rows: String = rows.iter().map(|(id, x)| format!("{{\"id\":\"{id}\",\"x\":{x}}}\n")).collect();
        let commit = self.feed("--json edit a.tlane:numbers append", &rows).json()["commit"].take();
        commit.as_str().unwrap().to_owned()
    }
}

pub fn exists(path: &Path) -> bool {
    path.symlink_metadata().is_ok()
}
