//! Only Git identities cross the session. Dependency checkout paths come from
//! the project owner's private configuration, never the incoming request.
use crate::{Dependency, GitRepository, GitVfs, Preview, Repository, WorkingTree};
use std::path::{Path, PathBuf};
use tl_core::{Map, Result, Set, invalid, runtime};
use tl_source::Vfs;

pub(super) struct Override {
    pub(super) path: PathBuf,
    pub(super) store: Option<PathBuf>,
}

pub(super) fn configured(text: Option<String>) -> Result<Map<String, Override>> {
    let Some(text) = text else { return Ok(Map::new()) };
    let local: toml::Table = toml::from_str(&text).map_err(|_| invalid("invalid tl.local.toml"))?;
    let Some(deps) = local.get("deps") else { return Ok(Map::new()) };
    let deps = deps.as_table().ok_or_else(|| invalid("invalid local deps table"))?;
    let Some(values) = deps.get("override") else { return Ok(Map::new()) };
    let overrides = values.as_table().ok_or_else(|| invalid("invalid deps.override"))?;
    overrides
        .iter()
        .map(|(alias, config)| {
            let config = config
                .as_table()
                .filter(|t| t.keys().all(|k| matches!(k.as_str(), "path" | "store")))
                .ok_or_else(|| invalid("dependency override requires a checkout path"))?;
            let path = |v: &toml::Value| v.as_str().filter(|s| !s.is_empty()).map(PathBuf::from);
            let root = config
                .get("path")
                .and_then(path)
                .ok_or_else(|| invalid("dependency override requires a checkout path"))?;
            let store = config
                .get("store")
                .map(|v| path(v).ok_or_else(|| invalid("dependency store override requires a local path")))
                .transpose()?;
            Ok((alias.clone(), Override { path: root, store }))
        })
        .collect()
}

pub(super) fn overrides(text: Option<String>) -> Result<Map<String, PathBuf>> {
    Ok(configured(text)?.into_iter().map(|(alias, c)| (alias, c.path)).collect())
}

/// This binding never crosses an RPC boundary. A private tracking name keeps
/// two checkouts of the same upstream project from sharing an authority.
pub struct OverrideStore {
    pub checkout: PathBuf,
    directory: PathBuf,
    pub name: String,
}

impl OverrideStore {
    /// Validate only selected stores. An unavailable data owner must not
    /// prevent a plan for unrelated source occurrences.
    pub fn directory(&self) -> Result<PathBuf> {
        let directory = self.directory.canonicalize().map_err(runtime)?;
        if !self.directory.symlink_metadata().map_err(runtime)?.is_dir()
            || directory.to_str().is_none_or(|s| s.contains(':'))
            || !directory.join("catalog/catalog.sqlite").is_file()
            || !directory.join("objects").symlink_metadata().map_err(runtime)?.is_dir()
        {
            return Err(invalid("expected an initialized local dependency store"));
        }
        Ok(directory)
    }
}

impl GitRepository {
    pub fn override_stores(&self) -> Result<Map<String, OverrideStore>> {
        let mut stores = Map::new();
        for (alias, entry) in configured(self.local_config()?)? {
            let Some(store) = entry.store else { continue };
            let checkout = self.checkout(&entry.path)?.root;
            let directory = self.root.join(store);
            let id = tl_core::digest(
                "override-store",
                [&checkout, &directory].map(|p| p.as_os_str().as_encoded_bytes()),
            );
            let name = format!("-override:{id}");
            stores.insert(alias, OverrideStore { checkout, directory, name });
        }
        Ok(stores)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn local_config(&self) -> Result<Option<String>> {
        if let Some(text) = &self.local {
            return Ok(Some(text.clone()));
        }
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
        self.freeze(self.store_exclusion(store)?.as_deref())
    }

    /// The checkout-relative store directory a proposal leaves out, if any.
    pub(super) fn store_exclusion(&self, store: &Path) -> Result<Option<PathBuf>> {
        let location = match store.canonicalize() {
            Ok(dir) if dir.join("catalog/catalog.sqlite").is_file() => Some(dir),
            Ok(_) => None,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(runtime(e)),
        };
        Ok(location.and_then(|p| p.strip_prefix(&self.root).ok().map(Path::to_path_buf)))
    }

    /// What `tl run` would propose now for `store`.
    pub fn proposed(&self, store: &Path) -> Result<Preview> {
        Ok(self.proposed_tree(store)?.preview())
    }

    /// Recreate the submitted working tree at the trusted checkout. A
    /// historical preview cannot be promoted into an assigned run.
    pub fn assign_run(&self, store: &Path, proposed: &Preview) -> Result<GitVfs> {
        if self.bare() {
            if self.stage_source(proposed, None)?.is_some() {
                return Err(tl_core::Error::PlanStale);
            }
            let mut view = self.at_preview(proposed)?;
            view.assignment = crate::snapshot::Assignment::Run;
            return Ok(view);
        }
        // An older commit that the project ran is no state of the checkout, so
        // it cannot be stale. HEAD is, and may have changed since the plan.
        if let Preview::Commit(id) = proposed
            && self.head()?.as_ref() != Some(id)
            && self.ran(id)?
        {
            let mut view = self.at_preview(proposed)?;
            view.assignment = crate::snapshot::Assignment::Run;
            return Ok(view);
        }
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
        let local = configured(self.local_config()?)?;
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
        for (alias, entry) in local {
            let checkout = self.checkout(&entry.path)?;
            let source = match entry.store {
                Some(dir) => checkout.proposed_tree(&self.root.join(dir))?,
                None => checkout.freeze(None)?,
            };
            proposed.insert(alias, source.preview());
        }
        Ok((source.preview(), proposed))
    }

    /// The tree a source names. A clean `Commit` and a `Tree` of the same
    /// files name one tree, so equal trees are equal project sources.
    pub fn source_tree(&self, source: &Preview) -> Result<tl_run::GitRevision> {
        match source {
            Preview::Commit(rev) => crate::git::tree_id(&self.root, rev),
            Preview::Tree(tree) => Ok(tree.clone()),
        }
    }

    pub fn at_preview(&self, source: &Preview) -> Result<GitVfs> {
        match source {
            Preview::Commit(rev) => self.at_commit(rev, &Map::new()),
            Preview::Tree(tree) => self.at_tree(tree, &Map::new()),
        }
    }

    pub fn mount_preview(
        &self,
        source: GitVfs,
        pins: &Map<String, Dependency>,
        proposed: &Map<String, Preview>,
        resolve: impl FnMut(&str, &dyn Vfs) -> Result<Map<String, Dependency>>,
    ) -> Result<GitVfs> {
        self.mount_sources(source, pins, proposed, None, resolve)
    }

    pub fn mount_sources(
        &self,
        mut source: GitVfs,
        pins: &Map<String, Dependency>,
        proposed: &Map<String, Preview>,
        archive: Option<&Path>,
        resolve: impl FnMut(&str, &dyn Vfs) -> Result<Map<String, Dependency>>,
    ) -> Result<GitVfs> {
        // Same-repository mounts arrive with the files and stay as they are.
        if source.view.root != self.root {
            return Err(invalid("expected unmounted project source"));
        }
        if proposed.keys().any(|alias| !pins.contains_key(alias)) {
            return Err(invalid("unavailable dependency override"));
        }
        let archived = if !proposed.is_empty()
            && let Some(root) = archive
        {
            Some(Self::open(&root.join("overrides"))?)
        } else {
            None
        };
        let local = if proposed.is_empty() || archived.is_some() {
            Map::new()
        } else {
            let local = overrides(self.local_config()?)?;
            if proposed.keys().any(|alias| !local.contains_key(alias)) {
                return Err(invalid("unavailable dependency override"));
            }
            local
        };
        source.view.expand_children(
            pins,
            false,
            |view, alias, pin| {
                if let Some(id) = proposed.get(alias) {
                    view.check_alias(alias)?;
                    let mounted = if let Some(repo) = &archived {
                        if repo.stage_source(id, None)?.is_some() {
                            return Err(tl_core::Error::VersionGone("missing archived override".into()));
                        }
                        repo.at_preview(id)?
                    } else {
                        self.checkout(&local[alias])?.at_preview(id)?
                    };
                    view.mounts.insert(alias.to_owned(), mounted.view);
                    Ok(())
                } else {
                    view.attach_commit(alias, &pin.revision, pin.path.as_deref())
                }
            },
            resolve,
        )?;
        source.overridden = !proposed.is_empty();
        Ok(source)
    }
}

impl GitVfs {
    /// Retain the checked Git identities before admission. Only a local
    /// store may hold these private refs, never the caller's portable refs.
    pub fn retain_overrides(&self, store: &Path, proposed: &Map<String, Preview>) -> Result<()> {
        let root = store.join("overrides");
        GitRepository::init_sources(&root)?;
        let archive = GitRepository::open(&root)?;
        for (alias, source) in proposed {
            let mounted = self.view.mounts.get(alias).ok_or(tl_core::Error::PlanStale)?;
            if archive.stage_source(source, None)?.is_some() {
                let pack = GitRepository::open(&mounted.root)?.pack_source(source)?;
                archive.stage_source(source, Some(pack))?;
            }
        }
        Ok(())
    }

    /// Content identity in the verified tree, without loading the file.
    pub fn blob_id(&self, path: &str) -> Option<&str> {
        match self.view.entry(path).ok()?.2 {
            crate::tree::Entry::Pinned(oid) => Some(oid),
            _ => None,
        }
    }
}
