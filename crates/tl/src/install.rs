//! `tl install`: pins new or changed dependencies in `tl.lock`, then loads the project, fetching
//! every dependency the local cache lacks.

use crate::style::Style;
use manifest::{DepName, GitRef, GitSha, GitUrl, LocalPath, Lock, Manifest};
use project::{DirSource, FileKind, GitCache, GitError, LineIndex, Loader, Machine, Project, Source};
use std::cell::Cell;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use std::time::{Duration, Instant};
use toml_edit::{DocumentMut, Item, Table, value};

#[derive(clap::Args)]
pub(crate) struct Args {
    /// Project directory [default: the nearest directory with a tl.toml]
    #[arg(short = 'C', long = "dir", value_name = "DIR")]
    dir: Option<PathBuf>,

    /// Where fetched dependencies are cached [default: ~/.cache/tensorlane/git]
    #[arg(long, env = "TL_CACHE_DIR", value_name = "DIR")]
    cache_dir: Option<PathBuf>,

    /// Fail instead of changing tl.lock, as in CI
    #[arg(long)]
    frozen: bool,
}

pub(crate) fn run(args: &Args) -> ExitCode {
    let style = Style::stdout();
    match install(args, &style) {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            for line in message.lines() {
                eprintln!("{} {line}", style.red("error:"));
            }
            ExitCode::FAILURE
        }
    }
}

fn install(args: &Args, s: &Style) -> Result<(), String> {
    let started = Instant::now();
    let root = find_root(args.dir.as_deref())?;
    println!(
        "{} {}\n",
        s.bold(&format!("tl install v{}", env!("CARGO_PKG_VERSION"))),
        s.dim(&format!("({})", root.display()))
    );

    let manifest_text = read(&root.join("tl.toml"))?.unwrap_or_default();
    let manifest = Manifest::parse(&manifest_text).map_err(|e| located("tl.toml", &manifest_text, &e))?;
    let lock_path = root.join("tl.lock");
    let lock_text = read(&lock_path)?;
    let lock = Lock::parse(lock_text.as_deref().unwrap_or_default())
        .map_err(|e| located("tl.lock", lock_text.as_deref().unwrap_or_default(), &e))?;

    let (pins, removed) = pin(&manifest, &lock, s)?;
    if pins.iter().any(|p| p.previous != Previous::Same) || !removed.is_empty() {
        if args.frozen {
            return Err("tl.lock is out of date with tl.toml; run `tl install` without --frozen".to_owned());
        }
        write_lock(&lock_path, lock_text.as_deref(), &pins)?;
        println!("{}\n", s.dim("Saved tl.lock"));
    }

    let cache = match &args.cache_dir {
        Some(dir) => dir.clone(),
        None => default_cache_dir()?,
    };
    let machine = Machine { root: root.clone(), cache: GitCache::new(cache) };
    let reporter = Reporter { machine: &machine, style: s, fetched: Cell::new(0) };
    if !manifest.deps.is_empty() {
        println!("{}", s.bold("Fetching"));
    }
    let project = Project::load(Box::new(DirSource::new(&root)), &reporter)
        .map_err(|e| e.to_string().trim_end().to_owned())?;

    let files =
        |kind| project.packages().flat_map(|p| &p.files).filter(|&&f| project.file(f).kind == kind).count();
    println!(
        "\n{} {} · {} · {} {}",
        s.green("✓"),
        count(project.packages().count() - 1, "dependency", "dependencies"),
        count(files(FileKind::Module), "module", "modules"),
        count(files(FileKind::Python), "Python file", "Python files"),
        s.dim(&format!("[{}]", duration(started.elapsed()))),
    );
    Ok(())
}

/// `dir` itself when given, otherwise the nearest directory from the current one upwards that
/// holds a `tl.toml`.
fn find_root(dir: Option<&Path>) -> Result<PathBuf, String> {
    if let Some(dir) = dir {
        if !dir.join("tl.toml").is_file() {
            return Err(format!("no tl.toml in {}", dir.display()));
        }
        return dir.canonicalize().map_err(|e| format!("cannot open {}: {e}", dir.display()));
    }
    let cwd = std::env::current_dir().map_err(|e| format!("cannot read the current directory: {e}"))?;
    cwd.ancestors()
        .find(|dir| dir.join("tl.toml").is_file())
        .map(Path::to_path_buf)
        .ok_or_else(|| "no tl.toml in this directory or any parent".to_owned())
}

/// `$XDG_CACHE_HOME/tensorlane/git`, else `~/.cache/tensorlane/git`.
fn default_cache_dir() -> Result<PathBuf, String> {
    let env = |key| std::env::var_os(key).filter(|v| !v.is_empty()).map(PathBuf::from);
    env("XDG_CACHE_HOME")
        .map(|dir| dir.join("tensorlane/git"))
        .or_else(|| env("HOME").map(|dir| dir.join(".cache/tensorlane/git")))
        .ok_or_else(|| "cannot find a cache directory; pass --cache-dir or set TL_CACHE_DIR".to_owned())
}

fn read(path: &Path) -> Result<Option<String>, String> {
    match fs::read_to_string(path) {
        Ok(text) => Ok(Some(text)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("cannot read {}: {e}", path.display())),
    }
}

fn located(file: &str, text: &str, error: &manifest::Error) -> String {
    match &error.span {
        Some(span) => {
            let (line, column) = LineIndex::new(text).position(text, span.start);
            format!("{file}:{line}:{column}: {}", error.message)
        }
        None => format!("{file}: {}", error.message),
    }
}

// ---- pinning ----

#[derive(Debug, PartialEq)]
enum Previous {
    Same,
    New,
    Changed(GitSha),
}

struct Pin {
    name: DepName,
    git: GitUrl,
    rev: GitRef,
    sha: GitSha,
    previous: Previous,
}

/// A pin for every dependency in `tl.toml`: kept when `tl.lock` already pins the same URL and
/// revision, otherwise resolved on the remote. Also returns the pins no longer declared.
fn pin(manifest: &Manifest, lock: &Lock, s: &Style) -> Result<(Vec<Pin>, Vec<DepName>), String> {
    let mut pins = Vec::new();
    let mut lines = Vec::new();
    for (name, dep) in &manifest.deps {
        let name = name.get_ref();
        let locked = lock.deps.iter().find(|(key, _)| key.get_ref() == name).map(|(_, pin)| pin);
        let (sha, previous) = match locked {
            Some(pin) if pin.git == dep.git && pin.rev == dep.rev => (pin.sha.clone(), Previous::Same),
            Some(pin) => (resolve(&dep.git, &dep.rev)?, Previous::Changed(pin.sha.clone())),
            None => (resolve(&dep.git, &dep.rev)?, Previous::New),
        };
        match &previous {
            Previous::Same => {}
            Previous::New => {
                lines.push(format!("  {} {name} {} {}", s.green("+"), dep.rev, s.dim(&short(&sha))))
            }
            Previous::Changed(old) => lines.push(format!(
                "  {} {name} {} {} {}",
                s.yellow("~"),
                dep.rev,
                s.dim(&short(&sha)),
                s.dim(&format!("(was {})", short(old)))
            )),
        }
        pins.push(Pin { name: name.clone(), git: dep.git.clone(), rev: dep.rev.clone(), sha, previous });
    }
    let removed: Vec<DepName> = lock
        .deps
        .keys()
        .map(|key| key.get_ref())
        .filter(|name| !manifest.deps.keys().any(|key| key.get_ref() == *name))
        .cloned()
        .collect();
    lines.extend(removed.iter().map(|name| format!("  {} {name}", s.red("-"))));
    if !lines.is_empty() {
        println!("{}\n{}\n", s.bold("Pinning"), lines.join("\n"));
    }
    Ok((pins, removed))
}

/// The commit `rev` names on `url`: a peeled tag, a branch, a tag, or `rev` itself when it is
/// already a commit hash.
fn resolve(url: &GitUrl, rev: &GitRef) -> Result<GitSha, String> {
    if let Ok(sha) = GitSha::try_from(rev.as_str().to_owned()) {
        return Ok(sha);
    }
    let output = Command::new("git")
        .env("GIT_TERMINAL_PROMPT", "0")
        .args(["ls-remote", "--", url.as_str(), rev.as_str(), &format!("{rev}^{{}}")])
        .output()
        .map_err(|e| format!("cannot run git: {e}"))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!("cannot list {url}: {}", stderr.trim()));
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let refs: Vec<(&str, &str)> = stdout.lines().filter_map(|line| line.split_once('\t')).collect();
    let rev = rev.as_str();
    [format!("refs/tags/{rev}^{{}}"), format!("refs/heads/{rev}"), format!("refs/tags/{rev}"), rev.to_owned()]
        .iter()
        .find_map(|wanted| refs.iter().find(|(_, name)| name == wanted))
        .and_then(|(sha, _)| GitSha::try_from((*sha).to_owned()).ok())
        .ok_or_else(|| format!("{url} has no branch or tag `{rev}`"))
}

/// Rewrites the `[deps]` of `tl.lock`, keeping every other section as it was.
fn write_lock(path: &Path, existing: Option<&str>, pins: &[Pin]) -> Result<(), String> {
    let mut doc: DocumentMut =
        existing.unwrap_or_default().parse().map_err(|e| format!("cannot update tl.lock: {e}"))?;
    let mut deps = Table::new();
    deps.set_implicit(true);
    for pin in pins {
        let mut entry = Table::new();
        entry["git"] = value(pin.git.as_str());
        entry["rev"] = value(pin.rev.as_str());
        entry["sha"] = value(pin.sha.as_str());
        deps.insert(pin.name.as_str(), Item::Table(entry));
    }
    doc.insert("deps", Item::Table(deps));
    fs::write(path, doc.to_string()).map_err(|e| format!("cannot write {}: {e}", path.display()))
}

// ---- fetching ----

/// Loads sources like `Machine`, printing a line per dependency.
struct Reporter<'a> {
    machine: &'a Machine,
    style: &'a Style,
    fetched: Cell<usize>,
}

impl Loader for Reporter<'_> {
    fn local(&self, path: &LocalPath) -> io::Result<Box<dyn Source>> {
        let source = self.machine.local(path);
        let mark = if source.is_ok() { self.style.green("✓") } else { self.style.red("✗") };
        println!("  {mark} {path} {}", self.style.dim("local override"));
        source
    }

    fn remote(&self, url: &GitUrl, sha: &GitSha) -> Result<Box<dyn Source>, GitError> {
        let s = self.style;
        let cached = self.machine.cache.cached(sha);
        let started = Instant::now();
        let source = self.machine.remote(url, sha);
        let (owner, name) = url.repository();
        let status = match (&source, cached) {
            (Err(_), _) => s.red("failed"),
            (Ok(_), true) => s.dim("cached"),
            (Ok(_), false) => {
                self.fetched.set(self.fetched.get() + 1);
                s.dim(&format!("fetched in {}", duration(started.elapsed())))
            }
        };
        let mark = if source.is_ok() { s.green("✓") } else { s.red("✗") };
        println!("  {mark} {owner}/{name} {} {status}", s.dim(&short(sha)));
        source
    }
}

fn count(n: usize, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

fn short(sha: &GitSha) -> String {
    sha.as_str().chars().take(7).collect()
}

fn duration(d: Duration) -> String {
    if d.as_millis() < 1000 { format!("{}ms", d.as_millis()) } else { format!("{:.2}s", d.as_secs_f64()) }
}
