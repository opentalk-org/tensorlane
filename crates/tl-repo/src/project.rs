//! Where a project lies in its checkout. One Git repository may hold
//! several projects, each the directory of a `tl.toml`.
use crate::git::{git, utf8};
use std::path::{Path, PathBuf};
use tl_core::{Result, invalid, repo_path, runtime};

/// The directory Git checked the working tree out into.
pub fn top_level(dir: &Path) -> Result<PathBuf> {
    let base =
        git(dir, &["rev-parse", "--show-toplevel"]).map_err(|_| invalid("expected a Git working tree"))?;
    let path = utf8(&base)?.strip_suffix('\n').ok_or_else(|| invalid("invalid Git root"))?;
    PathBuf::from(path).canonicalize().map_err(runtime)
}

/// The project that owns `dir`: the nearest directory at or above it that
/// holds `tl.toml`, never above the Git top level. A checkout without one
/// is a single project at its top level.
pub fn checkout_root(dir: &Path) -> Result<PathBuf> {
    let top = top_level(dir)?;
    let dir = dir.canonicalize().map_err(runtime)?;
    let project = dir
        .ancestors()
        .take_while(|p| p.starts_with(&top))
        .find(|p| p.join("tl.toml").symlink_metadata().is_ok_and(|m| m.is_file()));
    Ok(project.map_or(top, Path::to_path_buf))
}

/// The same project as `checkout_root`, found without a Git process: the
/// editor asks on the thread that also reads cancellations. Git still
/// decides what the checkout holds when its working tree is opened.
pub fn nearest_root(dir: &Path) -> Result<PathBuf> {
    let dir = dir.canonicalize().map_err(runtime)?;
    let mut project = None;
    for path in dir.ancestors() {
        if project.is_none() && path.join("tl.toml").symlink_metadata().is_ok_and(|m| m.is_file()) {
            project = Some(path);
        }
        // Linked worktrees and submodules have a file. Git skips a
        // directory of this name that is no repository.
        let git = path.join(".git");
        if git.is_file() || git.join("HEAD").symlink_metadata().is_ok() {
            return Ok(project.unwrap_or(path).to_owned());
        }
    }
    Err(invalid("expected a Git working tree"))
}

/// Where the project sits below the Git top level, as Git spells it. Empty
/// for a project at the top level.
pub(super) fn prefix(root: &Path) -> Result<String> {
    let top = top_level(root)?;
    let path = root.strip_prefix(&top).map_err(|_| invalid("project outside its Git working tree"))?;
    let text = path.to_str().ok_or_else(|| invalid("project path is not UTF-8"))?;
    if !text.is_empty() {
        repo_path(text)?;
    }
    Ok(text.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_editor_finds_the_same_project_as_git() {
        let temp = tempfile::tempdir().unwrap();
        let top = temp.path().join("repo");
        let nested = top.join("apps/one/ops");
        std::fs::create_dir_all(&nested).unwrap();
        git(&top, &["init", "-q"]).unwrap();
        // An empty `.git` directory is no repository.
        std::fs::create_dir(nested.join(".git")).unwrap();
        for marker in [None, Some("tl.toml"), Some("apps/one/tl.toml")] {
            if let Some(name) = marker {
                std::fs::write(top.join(name), "").unwrap();
            }
            for dir in [&top, &top.join("apps"), &nested] {
                assert_eq!(nearest_root(dir).unwrap(), checkout_root(dir).unwrap());
            }
        }
        assert_eq!(nearest_root(&nested).unwrap(), top.join("apps/one").canonicalize().unwrap());
    }
}
