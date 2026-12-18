//! Only Git identities cross the session. Dependency checkout paths come from
//! the project owner's private configuration, never the incoming request.
use crate::{Dependency, GitRepository, GitVfs, Preview, Repository, WorkingTree};
use std::path::{Path, PathBuf};
use tl_core::{Map, Result, invalid, runtime};

impl GitRepository {
    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn local_config(&self) -> Result<Option<String>> {
        WorkingTree::from_files(self.root.clone(), Map::new()).local_config()
    }

    fn overrides(&self) -> Result<Map<String, PathBuf>> {
        let Some(text) = self.local_config()? else { return Ok(Map::new()) };
        let local: toml::Table = toml::from_str(&text).map_err(|_| invalid("invalid tl.local.toml"))?;
        let Some(values) = local.get("deps").and_then(|d| d.get("override")) else {
            return Ok(Map::new());
        };
        let overrides = values.as_table().ok_or_else(|| invalid("invalid deps.override"))?;
        overrides
            .iter()
            .map(|(alias, config)| {
                let path = config
                    .get("path")
                    .and_then(|p| p.as_str())
                    .filter(|p| !p.is_empty())
                    .ok_or_else(|| invalid("dependency override requires a checkout path"))?;
                Ok((alias.clone(), PathBuf::from(path)))
            })
            .collect()
    }

    pub(super) fn checkout(&self, path: &Path) -> Result<Self> {
        let root = self.root.join(path).canonicalize().map_err(runtime)?;
        let repo = Self::open(&root)?;
        if repo.root != root || repo.index.is_none() {
            return Err(invalid("dependency override must be a Git checkout root"));
        }
        Ok(repo)
    }

    /// Exclude a custom local store from the proposed Git tree. An ordinary
    /// directory with tracked files may never be hidden by choosing --store.
    pub fn proposal(&self, store: &Path) -> Result<(Preview, Map<String, Preview>)> {
        let location = match store.canonicalize() {
            Ok(dir) if dir.join("catalog/catalog.sqlite").is_file() => Some(dir),
            Ok(_) => None,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(runtime(e)),
        };
        let exclude = location.as_ref().and_then(|p| p.strip_prefix(&self.root).ok());
        let source = self.freeze(exclude)?.preview();
        let mut overrides = Map::new();
        for (alias, path) in self.overrides()? {
            overrides.insert(alias, self.checkout(&path)?.freeze(None)?.preview());
        }
        Ok((source, overrides))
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
        overrides: &Map<String, Preview>,
    ) -> Result<GitVfs> {
        if !overrides.is_empty() {
            let local = self.overrides()?;
            for (alias, id) in overrides {
                source.view.check_alias(alias)?;
                let path = local
                    .get(alias)
                    .filter(|_| pins.contains_key(alias))
                    .ok_or_else(|| invalid("unavailable dependency override"))?;
                let mounted = self.checkout(path)?.at_preview(id)?;
                source.view.mounts.insert(alias.clone(), mounted.view);
                source.overridden = true;
            }
        }
        source.mount(pins)
    }
}

impl GitVfs {
    /// Content identity in the verified tree, without loading the file.
    pub fn blob_id(&self, path: &str) -> Option<&str> {
        let mut path = tl_core::repo_path(path).ok()?;
        let mut view = &self.view;
        while let Some((alias, name)) = path.strip_prefix('@').and_then(|s| s.split_once('/')) {
            view = view.mounts.get(alias)?;
            path = name;
        }
        match view.files.get(path)? {
            crate::tree::Entry::Pinned(oid) => Some(oid),
            _ => None,
        }
    }
}
