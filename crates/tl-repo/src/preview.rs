//! Only Git identities cross the session. Dependency checkout paths come from
//! the project owner's private configuration, never the incoming request.
use crate::{Dependency, GitRepository, GitVfs, Preview, Repository, WorkingTree};
use std::path::{Path, PathBuf};
use tl_core::{Map, Result, Set, invalid, runtime};
use tl_source::Vfs;

pub(super) fn overrides(text: Option<String>) -> Result<Map<String, PathBuf>> {
    let Some(text) = text else { return Ok(Map::new()) };
    let local: toml::Table = toml::from_str(&text).map_err(|_| invalid("invalid tl.local.toml"))?;
    let Some(deps) = local.get("deps") else { return Ok(Map::new()) };
    let deps = deps.as_table().ok_or_else(|| invalid("invalid local deps table"))?;
    let Some(values) = deps.get("override") else { return Ok(Map::new()) };
    let overrides = values.as_table().ok_or_else(|| invalid("invalid deps.override"))?;
    overrides
        .iter()
        .map(|(alias, config)| {
            let path = config
                .as_table()
                .filter(|t| t.len() == 1)
                .and_then(|t| t.get("path"))
                .and_then(|p| p.as_str())
                .filter(|p| !p.is_empty())
                .ok_or_else(|| invalid("dependency override requires a checkout path"))?;
            Ok((alias.clone(), PathBuf::from(path)))
        })
        .collect()
}

impl GitRepository {
    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn local_config(&self) -> Result<Option<String>> {
        WorkingTree::from_files(self.root.clone(), Map::new()).local_config()
    }

    pub(super) fn checkout(&self, path: &Path) -> Result<Self> {
        let root = self.root.join(path).canonicalize().map_err(runtime)?;
        let repo = Self::open(&root)?;
        if repo.root != root || repo.root == self.root || repo.index.is_none() {
            return Err(invalid("dependency override must be a Git checkout root"));
        }
        Ok(repo)
    }

    /// Exclude a custom local store from the proposed Git tree. An ordinary
    /// directory with tracked files may never be hidden by choosing --store.
    pub(super) fn proposed_tree(&self, store: &Path) -> Result<GitVfs> {
        let location = match store.canonicalize() {
            Ok(dir) if dir.join("catalog/catalog.sqlite").is_file() => Some(dir),
            Ok(_) => None,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(runtime(e)),
        };
        let exclude = location.as_ref().and_then(|p| p.strip_prefix(&self.root).ok());
        self.freeze(exclude)
    }

    /// Recreate the submitted working tree at the trusted checkout. A
    /// historical preview cannot be promoted into an assigned run.
    pub fn assign_run(&self, store: &Path, proposed: &Preview) -> Result<GitVfs> {
        let source = self.proposed_tree(store)?;
        if &source.preview() != proposed {
            return Err(tl_core::Error::PlanStale);
        }
        Ok(source)
    }

    pub fn proposal(
        &self,
        store: &Path,
        locked: bool,
        declared: impl FnOnce(&dyn Vfs) -> Result<Set<String>>,
    ) -> Result<(Preview, Map<String, Preview>)> {
        let source = self.proposed_tree(store)?;
        let local = overrides(self.local_config()?)?;
        if local.is_empty() {
            return Ok((source.preview(), Map::new()));
        }
        if locked {
            return Err(invalid("dependency override is incompatible with --locked"));
        }
        let aliases = declared(&source)?;
        if local.keys().any(|alias| !aliases.contains(alias)) {
            return Err(invalid("undeclared dependency override"));
        }
        let mut proposed = Map::new();
        for (alias, path) in local {
            proposed.insert(alias, self.checkout(&path)?.freeze(None)?.preview());
        }
        Ok((source.preview(), proposed))
    }

    pub fn at_preview(&self, source: &Preview) -> Result<GitVfs> {
        match source {
            Preview::Commit(rev) => self.at_commit(rev, &Map::new()),
            Preview::Tree(tree) => self.at_tree(tree, &Map::new()),
        }
    }

    pub fn mount_preview(
        &self,
        mut source: GitVfs,
        pins: &Map<String, Dependency>,
        proposed: &Map<String, Preview>,
        resolve: impl FnMut(&str, &dyn Vfs) -> Result<Map<String, Dependency>>,
    ) -> Result<GitVfs> {
        if source.view.root != self.root || !source.view.mounts.is_empty() {
            return Err(invalid("expected unmounted project source"));
        }
        let local = if proposed.is_empty() {
            Map::new()
        } else {
            let local = overrides(self.local_config()?)?;
            if proposed.keys().any(|alias| !pins.contains_key(alias) || !local.contains_key(alias)) {
                return Err(invalid("unavailable dependency override"));
            }
            local
        };
        source.view.expand_children(
            pins,
            false,
            |view, alias, revision| {
                if let Some(id) = proposed.get(alias) {
                    view.check_alias(alias)?;
                    let mounted = self.checkout(&local[alias])?.at_preview(id)?;
                    view.mounts.insert(alias.to_owned(), mounted.view);
                    Ok(())
                } else {
                    view.mount(alias, revision)
                }
            },
            resolve,
        )?;
        source.overridden = !proposed.is_empty();
        Ok(source)
    }
}

impl GitVfs {
    /// Content identity in the verified tree, without loading the file.
    pub fn blob_id(&self, path: &str) -> Option<&str> {
        match self.view.entry(path).ok()?.2 {
            crate::tree::Entry::Pinned(oid) => Some(oid),
            _ => None,
        }
    }
}
