//! Only a dependency named by a tracked lock and previously acquired under
//! that project's own pin ref can leave the sender's object database.
use crate::{
    Dependency, GitRepository, GitVfs, Preview,
    git::{direct, update, verify_objects},
    transfer::dependency_ref,
};
use tl_core::{Map, Result, invalid};
use tl_run::GitRevision;
use tl_source::{Lock, Vfs};

type Refs = Map<String, GitRevision>;

fn pins(view: &dyn Vfs, refs: &mut Refs) -> Result<Map<String, Dependency>> {
    if !view.paths().iter().any(|p| p == "tl.lock") {
        return Ok(Map::new());
    }
    let lock: Lock = toml::from_str(&view.text("tl.lock")?).map_err(|_| invalid("invalid source lock"))?;
    lock.deps
        .into_iter()
        .map(|(alias, pin)| {
            let revision = GitRevision::parse(&pin.sha)?;
            refs.insert(dependency_ref(&pin.git, &revision), revision.clone());
            if refs.len() > 256 {
                return Err(invalid("Git transfer exceeds 256 dependency refs"));
            }
            Ok((alias, Dependency { git: pin.git, revision, path: pin.path }))
        })
        .collect()
}

impl GitRepository {
    pub(super) fn closure(&self, source: &Preview) -> Result<(GitVfs, Refs)> {
        let scr = self.at_preview(source)?;
        let mut refs = Refs::new();
        let direct = pins(&scr, &mut refs)?;
        let view = self.mount_preview(scr, &direct, &Map::new(), |_, v| pins(v, &mut refs))?;
        Ok((view, refs))
    }

    pub(super) fn checked_pins(&self, source: &Preview) -> Result<(GitVfs, Refs)> {
        let (view, refs) = self.closure(source)?;
        for (reference, id) in &refs {
            if direct(&self.root, reference)?.as_ref() != Some(id) {
                return Err(invalid("missing dependency transfer ref, use tl check --update-lock"));
            }
        }
        Ok((view, refs))
    }

    /// The host and the node see the same recursive dependency mounts.
    pub fn pinned_source(&self, source: &Preview) -> Result<GitVfs> {
        Ok(self.checked_pins(source)?.0)
    }

    pub(super) fn recover_pins(&self, sha: &GitRevision) -> Result<()> {
        let (_, refs) = self.closure(&Preview::Commit(sha.clone()))?;
        for (reference, id) in refs {
            verify_objects(&self.root, &id, true)?;
            match direct(&self.root, &reference)? {
                None => update(&self.root, &reference, None, Some(&id))?,
                Some(old) if old == id => (),
                _ => return Err(invalid("conflicting archived dependency revision")),
            }
        }
        Ok(())
    }
}
