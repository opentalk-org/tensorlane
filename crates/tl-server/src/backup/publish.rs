//! Durable publication of an already authenticated archive. A collision or
//! owner loss leaves the private file and its exact protections resumable.
use super::{Path, Provider, Result, Store, digest, invalid, proof, restore, runtime, sync};
use rustix::fs::{CWD, RenameFlags, renameat_with};
use tl_storage::ObjectStore;

pub(super) struct Destination<'a> {
    path: &'a Path,
    parent: &'a Path,
    slot: String,
    store: &'a Store<Provider>,
}

impl<'a> Destination<'a> {
    pub fn new(path: &'a Path, root: &Path, store: &'a Store<Provider>, target: &Provider) -> Result<Self> {
        let parent = path.parent().ok_or_else(|| invalid("missing export parent directory"))?;
        let dir = parent.canonicalize().map_err(runtime)?;
        if dir.starts_with(root.canonicalize().map_err(runtime)?) {
            return Err(invalid("provide a backup outside the state directory"));
        }
        let dest = dir.join(path.file_name().ok_or_else(|| invalid("missing export name"))?);
        let location = target.namespace().ok_or_else(|| invalid("missing backup payload location"))?;
        let slot = digest("catalog-export", [dest.as_os_str().as_encoded_bytes(), location.as_bytes()]);
        Ok(Self { path, parent, slot, store })
    }

    pub fn temp(&self) -> Result<tempfile::NamedTempFile> {
        tempfile::NamedTempFile::new_in(self.parent).map_err(runtime)
    }

    pub async fn resume(
        &self,
        root: &Path,
        scope: &str,
        name: &str,
        target: &Provider,
    ) -> Result<Option<String>> {
        let Some((mark, temp, signature)) = self.store.admin().pending_backup(&self.slot)? else {
            if self.path.try_exists().map_err(runtime)? {
                return Err(invalid("expected a new backup file"));
            }
            return Ok(None);
        };
        if Path::new(&temp).file_name() != Some(temp.as_ref()) {
            return Err(invalid("invalid staged backup location"));
        }
        let staged = self.parent.join(temp);
        let pending = staged.try_exists().map_err(runtime)?;
        let candidate = if pending { staged.as_path() } else { self.path };
        let file = tl_net::private_file(candidate)?;
        if proof(candidate, scope)? != signature {
            return Err(invalid("interrupted backup changed"));
        }
        let verify = tempfile::tempdir_in(root).map_err(runtime)?;
        if restore(file, verify.path(), scope, name, target.clone(), true).await? != mark {
            return Err(invalid("interrupted backup failed verification"));
        }
        self.finish(pending.then_some(staged.as_path()), &mark, &signature)?;
        Ok(Some(mark))
    }

    pub fn publish(&self, file: tempfile::NamedTempFile, mark: &str, scope: &str) -> Result<()> {
        let signature = proof(file.path(), scope)?;
        let (_, staged) = file.keep().map_err(runtime)?;
        let temp =
            staged.file_name().and_then(|n| n.to_str()).ok_or_else(|| invalid("invalid archive name"))?;
        sync(self.parent)?;
        self.store.admin().protect_backup(mark, &signature, &self.slot, temp)?;
        self.finish(Some(&staged), mark, &signature)
    }

    fn finish(&self, pending: Option<&Path>, mark: &str, signature: &str) -> Result<()> {
        if let Some(staged) = pending {
            renameat_with(CWD, staged, CWD, self.path, RenameFlags::NOREPLACE).map_err(runtime)?;
        }
        sync(self.parent)?;
        self.store.admin().register_backup(mark, signature)
    }
}
