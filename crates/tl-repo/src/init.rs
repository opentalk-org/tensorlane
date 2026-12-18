//! Create only missing starter files. A retry can safely finish any subset
//! left after Git initialization or an interrupted series of atomic renames.
use crate::{
    WorkingTree,
    git::{command, git, output, resolve, utf8},
    output::{anchored, parent},
    tree::{Entry, Stamp, checkout_root},
};
use std::{
    fs::{self, File},
    io::ErrorKind,
    path::{Component, Path, PathBuf},
};
use tl_core::{Map, Result, invalid, runtime};
use tl_source::Vfs;

const IGNORE: [&str; 5] = [".tensorlane/", "tl.local.toml", ".venv/", "/target/", "__pycache__/"];
const STARTER: [(&str, &str); 2] =
    [("tl.toml", "[project]\nbranch = \"main\"\n"), ("pipeline.tlane", "let samples = [1, 2, 3]\n")];

fn destination(dir: &Path) -> Result<PathBuf> {
    if dir.as_os_str().is_empty() {
        return Err(invalid("expected a project directory"));
    }
    let path = std::env::current_dir().map_err(runtime)?.join(dir);
    let mut relative = PathBuf::new();
    for component in path.components() {
        match component {
            Component::RootDir | Component::CurDir => continue,
            Component::Normal(name) if name != ".git" && name != ".tensorlane" => relative.push(name),
            _ => return Err(invalid("unsafe project directory")),
        }
    }
    if relative.as_os_str().is_empty() {
        return Err(invalid("cannot initialize the filesystem root"));
    }
    // Check each component before descent, including the parents of a new directory.
    let root = Path::new("/");
    let handle = parent(root, &relative)?;
    let dir = root.join(relative);
    handle.lock().map_err(runtime)?;
    let fixed = anchored(&handle);
    if fixed.canonicalize().map_err(runtime)? != dir {
        return Err(invalid("project directory changed"));
    }
    if let Ok(checkout) = checkout_root(&fixed) {
        if !dir.starts_with(&checkout) {
            return Err(invalid("redirected Git working tree"));
        }
        return Ok(checkout);
    }
    if fs::read_dir(&fixed).map_err(runtime)?.next().is_some()
        || dir.ancestors().any(|p| p.join(".git").symlink_metadata().is_ok())
        || git(&fixed, &["rev-parse", "--git-dir"]).is_ok()
    {
        return Err(invalid("expected a Git checkout or an empty directory"));
    }
    git(&fixed, &["init", "--quiet", "--template="])?;
    if checkout_root(&fixed)? != dir {
        return Err(invalid("project directory changed during Git initialization"));
    }
    Ok(dir)
}

pub fn init(directory: &Path) -> Result<PathBuf> {
    let root = destination(directory)?;
    let handle = File::open(&root).map_err(runtime)?;
    handle.lock().map_err(runtime)?;
    if anchored(&handle).canonicalize().map_err(runtime)? != root {
        return Err(invalid("project directory changed"));
    }
    if root.join(".git").symlink_metadata().map_err(runtime)?.is_symlink() {
        return Err(invalid("linked Git directory"));
    }
    let fixed = anchored(&handle);
    if checkout_root(&fixed)? != root {
        return Err(invalid("Git checkout changed during initialization"));
    }

    // Only inspect our destinations. The checkout can contain a large unignored
    // virtual environment with symlinks before the first initialization.
    let mut files = Map::new();
    let mut changes = Map::new();
    for (name, value) in STARTER.into_iter().chain([(".gitignore", "")]) {
        match fixed.join(name).symlink_metadata() {
            Ok(m) if m.is_file() => {
                files.insert(name.into(), Entry::Local { stamp: Stamp::from(&m), untracked: false });
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                changes.insert(name.into(), value.into());
            }
            _ => return Err(invalid(format!("invalid project file {name}"))),
        }
    }
    let tree = WorkingTree::from_files(root.clone(), files);
    let names = STARTER.map(|(name, _)| name).into_iter().chain([".gitignore"]);
    if !changes.is_empty() {
        let mut tracked = command(&fixed);
        tracked.arg("ls-files");
        if resolve(&fixed, "HEAD")?.is_some() {
            tracked.arg("--with-tree=HEAD");
        }
        let files = output(tracked.arg("--").args(changes.keys()))?;
        if !files.status.success() || !files.stdout.is_empty() {
            return Err(invalid("refusing to recreate a deleted project file"));
        }
    }
    let ignored = output(
        command(&fixed)
            .args(["check-ignore", "--no-index"])
            .args(names)
            .args(IGNORE.map(|pattern| pattern.trim_start_matches('/'))),
    )?;
    if !matches!(ignored.status.code(), Some(0 | 1)) {
        return Err(invalid("cannot check project ignore rules"));
    }
    let ignored = utf8(&ignored.stdout)?;
    if ignored.lines().any(|name| tree.contains(name) || changes.contains_key(name)) {
        return Err(invalid("project files must be visible to Git"));
    }
    let mut rules = if tree.contains(".gitignore") { tree.text(".gitignore")? } else { String::new() };
    let original = rules.len();
    for pattern in IGNORE {
        if rules.lines().any(|line| line == pattern)
            && ignored.lines().any(|line| line == pattern.trim_start_matches('/'))
        {
            continue;
        }
        if !rules.is_empty() && !rules.ends_with('\n') {
            rules.push('\n');
        }
        rules.push_str(pattern);
        rules.push('\n');
    }
    if original != rules.len() {
        changes.insert(".gitignore".into(), rules);
    }
    tree.write(&changes)?;
    Ok(root)
}
