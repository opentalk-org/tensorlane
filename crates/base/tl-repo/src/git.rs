//! All local Git reads are offline, literal, and independent of the caller's index.
use std::{
    io::{BufRead, BufReader, Read, Write},
    path::Path,
    process::{Child, ChildStdout, Command, Output, Stdio},
};
use tl_core::{Result, invalid, runtime};
use tl_run::GitRevision;

thread_local! {
    static STARTED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Git commands this thread has prepared; each is started at most once.
/// Lets callers measure that a cached path stays free of Git processes.
pub fn started_on_this_thread() -> u64 {
    STARTED.get()
}

pub fn command(root: &Path) -> Command {
    STARTED.set(STARTED.get() + 1);
    let mut cmd = crate::tool_command("git");
    for name in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_COMMON_DIR",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_NAMESPACE",
        "GIT_PREFIX",
        "GIT_SHALLOW_FILE",
    ] {
        cmd.env_remove(name);
    }
    cmd.current_dir(root)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .env("GIT_TERMINAL_PROMPT", "0")
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.fsync=committed,reference",
        ])
        .stderr(Stdio::null());
    cmd
}

pub fn output(cmd: &mut Command) -> Result<Output> {
    cmd.output().map_err(|_| invalid("cannot start Git"))
}

pub fn git(root: &Path, args: &[&str]) -> Result<Vec<u8>> {
    let out = output(command(root).args(args))?;
    if !out.status.success() {
        return Err(invalid(format!("git {} failed", args[0])));
    }
    Ok(out.stdout)
}

/// What a command prints, of up to `limit` bytes. No more than that is read of a longer output, which is None.
pub fn bounded(cmd: &mut Command, limit: u64) -> Result<Option<Vec<u8>>> {
    let child = cmd.stdin(Stdio::null()).stdout(Stdio::piped()).spawn();
    let mut child = child.map_err(|_| invalid("cannot start Git"))?;
    let mut bytes = Vec::new();
    // Dropping the pipe ends a Git that has more to say.
    let read = child.stdout.take().unwrap().take(limit + 1).read_to_end(&mut bytes);
    let status = child.wait().map_err(runtime)?;
    read.map_err(runtime)?;
    if bytes.len() as u64 > limit {
        return Ok(None);
    }
    if status.success() { Ok(Some(bytes)) } else { Err(invalid("cannot read a Git object")) }
}

pub fn small_blob(root: &Path, id: &GitRevision, limit: u64) -> Result<Option<Vec<u8>>> {
    bounded(command(root).args(["cat-file", "blob", id.as_str()]), limit)
}

/// Drain stdout while writing. Both pipes can fill on large path lists.
pub fn input(cmd: &mut Command, bytes: &[u8]) -> Result<Output> {
    let mut child = cmd.stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().map_err(runtime)?;
    let mut stdin = child.stdin.take().unwrap();
    std::thread::scope(|scope| {
        let writer = scope.spawn(move || stdin.write_all(bytes));
        let out = child.wait_with_output().map_err(runtime)?;
        if out.status.success() {
            writer.join().unwrap().map_err(runtime)?;
        }
        Ok(out)
    })
}

pub fn utf8(data: &[u8]) -> Result<&str> {
    std::str::from_utf8(data).map_err(|_| invalid("expected UTF-8 Git metadata"))
}

pub fn revision(bytes: &[u8]) -> Result<GitRevision> {
    GitRevision::parse(utf8(bytes)?.trim_end())
}

pub fn tree_id(root: &Path, commit: &GitRevision) -> Result<GitRevision> {
    revision(&git(root, &["rev-parse", "--verify", &format!("{}^{{tree}}", commit.as_str())])?)
}

/// The tree a project occupies inside `commit`: the root tree, or the
/// directory `prefix` names. None when the commit has no such directory.
pub fn project_tree(root: &Path, commit: &GitRevision, prefix: &str) -> Result<Option<GitRevision>> {
    if prefix.is_empty() {
        return tree_id(root, commit).map(Some);
    }
    let Some(tree) = resolve(root, &format!("{}:{prefix}", commit.as_str()))? else { return Ok(None) };
    Ok(verify_type(root, &tree, "tree").is_ok().then_some(tree))
}

pub fn verify_type(root: &Path, oid: &GitRevision, kind: &str) -> Result<()> {
    let out = git(root, &["cat-file", "-t", oid.as_str()])?;
    if utf8(&out)?.trim_end() != kind {
        return Err(invalid(format!("expected a Git {kind}")));
    }
    Ok(())
}

pub fn resolve(root: &Path, reference: &str) -> Result<Option<GitRevision>> {
    let out = output(command(root).args(["rev-parse", "--verify", "--quiet", reference]))?;
    match out.status.code() {
        Some(0) => Ok(Some(revision(&out.stdout)?)),
        Some(1) => Ok(None),
        _ => Err(invalid("cannot resolve Git reference")),
    }
}

pub fn check_ref(root: &Path, reference: &str) -> Result<()> {
    if reference.starts_with(['-', '+', '^']) || reference.is_empty() {
        return Err(invalid("invalid Git reference"));
    }
    git(root, &["check-ref-format", "--allow-onelevel", reference])?;
    Ok(())
}

pub const ABSENT: &str = "0000000000000000000000000000000000000000";

/// Compare-and-swap a direct ref, never a branch behind a symbolic ref.
pub fn update(root: &Path, name: &str, old: Option<&GitRevision>, new: Option<&GitRevision>) -> Result<()> {
    git(
        root,
        &[
            "update-ref",
            "--no-deref",
            name,
            new.map_or(ABSENT, GitRevision::as_str),
            old.map_or(ABSENT, GitRevision::as_str),
        ],
    )
    .map_err(|_| invalid("Git reference changed or could not be updated"))?;
    Ok(())
}

// Keep one reader per snapshot, started on the first source read.
pub(super) struct Blobs {
    child: Child,
    output: BufReader<ChildStdout>,
}

impl Blobs {
    pub fn start(root: &Path) -> Result<Self> {
        let mut child = command(root)
            .args(["cat-file", "--batch"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .map_err(runtime)?;
        let output = BufReader::new(child.stdout.take().unwrap());
        Ok(Self { child, output })
    }

    pub fn copy(&mut self, oid: &str, limit: u64, out: &mut impl Write) -> Result<u64> {
        self.consume(oid, limit, |reader| std::io::copy(reader, out).map_err(runtime))
    }

    pub fn consume<T>(
        &mut self,
        oid: &str,
        limit: u64,
        read: impl FnOnce(&mut dyn BufRead) -> Result<T>,
    ) -> Result<T> {
        writeln!(self.child.stdin.as_mut().unwrap(), "{oid}").map_err(runtime)?;
        let mut header = String::new();
        self.output.read_line(&mut header).map_err(runtime)?;
        let mut words = header.split_whitespace();
        if words.next() != Some(oid) || words.next() != Some("blob") {
            return Err(invalid("missing Git blob"));
        }
        let size =
            words.next().and_then(|n| n.parse::<u64>().ok()).ok_or_else(|| invalid("invalid blob size"))?;
        if size > limit {
            return Err(invalid("Git blob exceeds staging capacity"));
        }
        let mut reader = self.output.by_ref().take(size);
        let value = read(&mut reader)?;
        if reader.limit() != 0 {
            return Err(invalid("incomplete Git blob"));
        }
        let mut delimiter = [0];
        self.output.read_exact(&mut delimiter).map_err(runtime)?;
        if delimiter[0] != b'\n' {
            return Err(invalid("incomplete Git blob"));
        }
        Ok(value)
    }
}

impl Drop for Blobs {
    fn drop(&mut self) {
        self.child.stdin.take();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Resolve a literal ref, without revision DWIM, peeling, or following symrefs.
pub fn direct(root: &Path, name: &str) -> Result<Option<GitRevision>> {
    let bytes =
        git(root, &["for-each-ref", "--count=1", "--format=%(refname)%00%(objectname)%00%(symref)", name])?;
    if bytes.is_empty() {
        // Older Git (e.g. Apple Git 2.39) omits unborn symbolic refs from `for-each-ref` and allows
        // `update-ref --no-deref ... 0000...` to overwrite them; reject any symref explicitly.
        if output(command(root).args(["symbolic-ref", "--quiet", name]))?.status.success() {
            return Err(invalid("expected a direct Git reference"));
        }
        return Ok(None);
    }
    let mut fields = utf8(&bytes)?.trim_end().split('\0');
    let reference = fields.next();
    let sha = fields.next();
    if reference != Some(name) || fields.next() != Some("") {
        return Err(invalid("expected a direct Git reference"));
    }
    Ok(Some(GitRevision::parse(sha.unwrap_or_default())?))
}

/// Check reachability without loading file contents or collecting a list of IDs.
/// Ordinary reads need just this tree. A backup also needs its entire ancestry.
pub fn verify_objects(root: &Path, revision: &GitRevision, history: bool) -> Result<()> {
    let mut cmd = command(root);
    cmd.args(["rev-list", "--objects", "--quiet", "--missing=error"]);
    if !history {
        cmd.arg("--no-walk");
    }
    if !cmd.args([revision.as_str(), "--"]).stdout(Stdio::null()).status().map_err(runtime)?.success() {
        return Err(invalid("incomplete Git object graph"));
    }
    Ok(())
}

#[test]
fn tools_remove_store_credentials_before_spawn() {
    for command in [command(Path::new(".")), crate::tool_command("cargo"), crate::tool_command("rustc")] {
        for key in ["TL_R2_ACCESS_KEY_ID", "TL_R2_SECRET_ACCESS_KEY", "TL_R2_SESSION_TOKEN"] {
            assert!(command.get_envs().any(|(name, value)| name == key && value.is_none()));
        }
    }
}
