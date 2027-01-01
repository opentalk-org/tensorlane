//! Same-repository mounts: `[deps] audio = { path = "../../libs/audio" }`
//! makes another directory of the checkout importable as `@audio/...`.
//! A snapshot carries the directory's files under `@audio/`, so no lock
//! entry pins them and an edit there changes the snapshot like any other.
use crate::{
    GitRepository, WorkingTree,
    git::{command, git, input, project_tree, resolve, revision, small_blob, utf8},
    project::top_level,
    tree::visible,
};
use std::io::Read;
use std::path::{Path, PathBuf};
use tl_core::{Map, Result, invalid, runtime};
use tl_run::GitRevision;

/// Manifests are read whole, before anything else is known of a project.
const MANIFEST_LIMIT: u64 = 8 << 20;

/// Each alias a manifest mounts from its own repository, with the path as
/// written. Dependencies fetched from another repository carry `git`.
fn declared(manifest: &str) -> Result<Map<String, String>> {
    let table: toml::Table = toml::from_str(manifest).map_err(|_| invalid("invalid tl.toml"))?;
    let Some(deps) = table.get("deps").and_then(toml::Value::as_table) else { return Ok(Map::new()) };
    let mut mounts = Map::new();
    for (alias, dep) in deps {
        let Some(dep) = dep.as_table().filter(|dep| !dep.contains_key("git")) else { continue };
        let path = dep
            .get("path")
            .and_then(toml::Value::as_str)
            .ok_or_else(|| invalid(format!("deps.{alias} requires a path or a Git repository")))?;
        mounts.insert(alias.clone(), path.to_owned());
    }
    Ok(mounts)
}

/// The manifest on disk in `dir`, if there is one that is small enough to read.
fn manifest(dir: &Path) -> Result<Option<String>> {
    let file = match std::fs::File::open(dir.join("tl.toml")) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(runtime(e)),
    };
    let mut text = Vec::new();
    file.take(MANIFEST_LIMIT + 1).read_to_end(&mut text).map_err(runtime)?;
    if text.len() as u64 > MANIFEST_LIMIT {
        return Err(invalid("tl.toml is larger than 8 MiB"));
    }
    String::from_utf8(text).map(Some).map_err(runtime)
}

/// Where `path`, written relative to the project at `prefix`, lies below
/// the Git top level. Nothing outside the repository can be mounted, and
/// neither can the project's own files, which already have a path.
pub(super) fn target(prefix: &str, alias: &str, path: &str) -> Result<String> {
    let mut parts: Vec<&str> = prefix.split('/').filter(|part| !part.is_empty()).collect();
    if path.is_empty() || path.starts_with('/') {
        return Err(invalid(format!("deps.{alias}: expected a path relative to the project")));
    }
    for part in path.split('/') {
        match part {
            "" | "." => (),
            ".." if parts.pop().is_none() => {
                return Err(invalid(format!("deps.{alias}: {path} leaves the Git repository")));
            }
            ".." => (),
            part => parts.push(part),
        }
    }
    let target = parts.join("/");
    let inside = |outer: &str, inner: &str| {
        outer.is_empty() || inner == outer || inner.strip_prefix(outer).is_some_and(|r| r.starts_with('/'))
    };
    if inside(prefix, &target) || inside(&target, prefix) {
        return Err(invalid(format!("deps.{alias}: {path} must lie outside the project directory")));
    }
    tl_core::repo_path(&target)?;
    Ok(target)
}

/// The mounted directories of the project at `root`, as (alias, path below
/// the top level, directory). A symbolic link on the way could lead out of
/// the repository, so the directory must be exactly where its path says.
pub(super) fn on_disk(root: &Path, prefix: &str) -> Result<Vec<(String, String, PathBuf)>> {
    let Some(manifest) = manifest(root)? else { return Ok(Vec::new()) };
    let mounts = declared(&manifest)?;
    if mounts.is_empty() {
        return Ok(Vec::new());
    }
    let top = top_level(root)?;
    let mut found = Vec::new();
    for (alias, path) in mounts {
        let target = target(prefix, &alias, &path)?;
        let dir = top.join(&target);
        if !dir.canonicalize().is_ok_and(|real| real == dir && real.is_dir()) {
            return Err(invalid(format!(
                "deps.{alias}: {path} is not a directory of this repository, or crosses a symbolic link"
            )));
        }
        if let Some(inner) = self::manifest(&dir)? {
            let table: toml::Table =
                toml::from_str(&inner).map_err(|_| invalid(format!("deps.{alias}: invalid tl.toml")))?;
            if table.get("deps").and_then(toml::Value::as_table).is_some_and(|deps| !deps.is_empty()) {
                return Err(invalid(format!(
                    "deps.{alias}: a mounted directory cannot declare dependencies of its own; \
                     declare them in the project that mounts it"
                )));
            }
        }
        found.push((alias, target, dir));
    }
    Ok(found)
}

impl WorkingTree {
    /// Attach the project's same-repository mounts as they are on disk.
    pub(super) fn attach_local(&mut self, prefix: &str) -> Result<()> {
        for (alias, _, dir) in on_disk(&self.root, prefix)? {
            self.check_alias(&alias)?;
            let files = visible(&dir, None)?;
            self.mounts.insert(alias, Self::from_files(dir, files));
        }
        Ok(())
    }
}

impl GitRepository {
    /// The tree a clean snapshot of this project has at `head`: its
    /// directory, with each directory its committed manifest mounts under
    /// `@alias`. None when `head` has no such project.
    pub(super) fn base_tree(&self, head: &GitRevision) -> Result<Option<GitRevision>> {
        let root = &self.root;
        let Some(tree) = project_tree(root, head, &self.prefix)? else { return Ok(None) };
        let Some(blob) = resolve(root, &format!("{}:tl.toml", tree.as_str()))? else { return Ok(Some(tree)) };
        let manifest = small_blob(root, &blob, MANIFEST_LIMIT)?
            .ok_or_else(|| invalid("the committed tl.toml is larger than 8 MiB"))?;
        // An invalid committed manifest never equals a snapshot that parsed.
        let mounts = declared(utf8(&manifest)?).unwrap_or_default();
        if mounts.is_empty() {
            return Ok(Some(tree));
        }
        let mut entries = git(root, &["ls-tree", "-z", "--full-tree", tree.as_str()])?;
        for (alias, path) in mounts {
            let Ok(target) = target(&self.prefix, &alias, &path) else { continue };
            if let Some(mounted) = project_tree(root, head, &target)? {
                entries.extend(format!("040000 tree {}\t@{alias}\0", mounted.as_str()).bytes());
            }
        }
        let out = input(command(root).args(["mktree", "-z"]), &entries)?;
        if !out.status.success() {
            return Err(invalid("cannot write the project base tree"));
        }
        revision(&out.stdout).map(Some)
    }
}
