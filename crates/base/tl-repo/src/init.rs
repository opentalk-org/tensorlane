//! Create only missing starter files. A retry can safely finish any subset
//! left after Git initialization or an interrupted series of atomic renames.
use crate::{
    WorkingTree,
    git::{command, git, output, resolve, utf8},
    output::{anchored, create_repository, is_at, parent},
    project::{checkout_root, nearest_root, top_level},
    tree::{Entry, Stamp},
};
use std::{
    fs::{self, File},
    io::ErrorKind,
    path::{Component, Path, PathBuf},
};
use tl_core::{Map, Result, invalid, runtime};
use tl_source::Vfs;

const IGNORE: [&str; 5] = [".tensorlane/", "tl.local.toml", ".venv/", "/target/", "__pycache__/"];
const SETTINGS: (&str, &str) = ("tl.toml", "[project]\nbranch = \"main\"\n");
const MINIMAL: (&str, &str) = ("pipeline.tlane", "let samples = [1, 2, 3]\n");
const OPS: (&str, &str) = ("ops.py", "def double(x: int) -> int:\n    return x * 2\n");
const PIPELINE: (&str, &str) = (
    "pipeline.tlane",
    "from \"ops.py\" import double\nlet samples = [1, 2, 3]\nlet doubled = double(samples.value)\n",
);

/// Whether `file` is missing or has exactly its starter text.
fn is_starter(fixed: &Path, (name, text): (&str, &str)) -> Result<bool> {
    let path = fixed.join(name);
    match path.symlink_metadata() {
        Ok(meta) if meta.is_file() && meta.len() == text.len() as u64 => {
            Ok(fs::read(path).map_err(runtime)? == text.as_bytes())
        }
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(true),
        _ => Ok(false),
    }
}

/// The starter pipeline and the function it calls only work together, so one that the user wrote, whichever of
/// the two it is, leaves the other out.
fn starter(fixed: &Path, with_ops: bool) -> Result<Vec<(&'static str, &'static str)>> {
    Ok(match with_ops && is_starter(fixed, OPS)? && is_starter(fixed, PIPELINE)? {
        true => vec![SETTINGS, OPS, PIPELINE],
        false => vec![SETTINGS, MINIMAL],
    })
}

/// Inside a checkout, the project a directory belongs to: the one around
/// it, or the directory itself when no `tl.toml` lies at or above it.
fn project(fixed: &Path, dir: &Path) -> Result<PathBuf> {
    let root = checkout_root(fixed)?;
    Ok(if root.join("tl.toml").symlink_metadata().is_ok() { root } else { dir.to_owned() })
}

/// Where the absolute `path` lies below the root of the filesystem.
fn below_root(path: &Path) -> Result<PathBuf> {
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
    Ok(relative)
}

/// Follow the links above the directory `relative`, such as `/tmp` and `/var` on macOS. One inside a checkout
/// stays, and so does the directory itself if it is one, for `parent` to refuse.
fn follow(relative: &Path) -> Result<PathBuf> {
    let mut path = PathBuf::from("/");
    for name in relative.parent().into_iter().flatten() {
        let linked = path.join(name);
        let outside = linked.is_symlink() && nearest_root(&path).is_err();
        path = if outside { linked.canonicalize().map_err(runtime)? } else { linked };
    }
    Ok(path.join(relative.file_name().unwrap_or_default()))
}

fn destination(dir: &Path) -> Result<PathBuf> {
    if dir.as_os_str().is_empty() {
        return Err(invalid("expected a project directory"));
    }
    let path = std::env::current_dir().map_err(runtime)?.join(dir);
    let relative = below_root(&follow(&below_root(&path)?)?)?;
    // Check each component before descent, including the parents of a new directory.
    let root = Path::new("/");
    let handle = parent(root, &relative)?;
    let dir = root.join(&relative);
    handle.lock().map_err(runtime)?;
    let fixed = anchored(&handle, &dir);
    if !is_at(&handle, root, &relative)? {
        return Err(invalid("project directory changed"));
    }
    if let Ok(checkout) = top_level(&fixed) {
        if !dir.starts_with(&checkout) {
            return Err(invalid("redirected Git working tree"));
        }
        return project(&fixed, &dir);
    }
    if fs::read_dir(&fixed).map_err(runtime)?.next().is_some()
        || dir.ancestors().any(|p| p.join(".git").symlink_metadata().is_ok())
        || git(&fixed, &["rev-parse", "--git-dir"]).is_ok()
    {
        return Err(invalid("expected a Git checkout or an empty directory"));
    }
    create_repository(&handle, &dir, &["init", "--quiet", "--template="])?;
    if checkout_root(&fixed)? != dir || !is_at(&handle, root, &relative)? {
        return Err(invalid("project directory changed during Git initialization"));
    }
    Ok(dir)
}

/// A project never contains another: a `tl.toml` here would claim the files
/// of every project already below this directory.
fn nested(fixed: &Path, root: &Path, top: &Path) -> Result<()> {
    let found = git(fixed, &["ls-files", "-coz", "--exclude-standard", "--", ":(glob)**/tl.toml"])?;
    let Some(inner) = utf8(&found)?.split_terminator('\0').find(|path| *path != "tl.toml") else {
        return Ok(());
    };
    let outer = root.strip_prefix(top).map_err(runtime)?.join("tl.toml");
    let inner = outer.with_file_name(inner);
    Err(invalid(format!(
        "nested project: {} would contain the project at {}",
        outer.display(),
        inner.display()
    )))
}

/// Create or finish the project at `directory`, `with_ops` with a Python function that its pipeline calls.
pub fn init(directory: &Path, with_ops: bool) -> Result<PathBuf> {
    let root = destination(directory)?;
    let handle = File::open(&root).map_err(runtime)?;
    handle.lock().map_err(runtime)?;
    let (base, below) = (Path::new("/"), root.strip_prefix("/").map_err(runtime)?);
    if !is_at(&handle, base, below)? {
        return Err(invalid("project directory changed"));
    }
    let fixed = anchored(&handle, &root);
    let top = top_level(&fixed)?;
    if top.join(".git").symlink_metadata().map_err(runtime)?.is_symlink() {
        return Err(invalid("linked Git directory"));
    }
    if project(&fixed, &root)? != root {
        return Err(invalid("Git checkout changed during initialization"));
    }

    // Only inspect our destinations. The checkout can contain a large unignored
    // virtual environment with symlinks before the first initialization.
    let mut files = Map::new();
    let mut changes = Map::new();
    let starter = starter(&fixed, with_ops)?;
    for (name, value) in starter.iter().copied().chain([(".gitignore", "")]) {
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
    if changes.contains_key("tl.toml") {
        nested(&fixed, &root, &top)?;
    }
    let tree = WorkingTree::from_files(root.clone(), files);
    let names = starter.iter().map(|(name, _)| *name).chain([".gitignore"]);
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
    if !is_at(&handle, base, below)? {
        return Err(invalid("project directory changed"));
    }
    tree.write(&changes)?;
    Ok(root)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn links_lead_to_a_project_but_not_out_of_a_checkout() {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        let (real, link) = (base.join("real"), base.join("link"));
        fs::create_dir(&real).unwrap();
        symlink(&real, &link).unwrap();
        // As below `/tmp` on macOS, for a new directory, one in a new directory, and a finished project.
        for name in ["new", "deep/new", "new"] {
            assert_eq!(init(&link.join(name), false).unwrap(), real.join(name));
            assert!(real.join(name).join(".git/HEAD").is_file() && real.join(name).join("tl.toml").is_file());
        }

        assert!(init(&link, false).is_err(), "the directory itself is a link");
        fs::create_dir(base.join("outside")).unwrap();
        symlink(base.join("outside"), real.join("new/escape")).unwrap();
        assert!(init(&link.join("new/escape/project"), false).is_err());
        assert_eq!(fs::read_dir(base.join("outside")).unwrap().count(), 0);
        symlink(real.join("new/.git"), base.join("git")).unwrap();
        assert!(init(&base.join("git/project"), false).is_err());
    }
}
