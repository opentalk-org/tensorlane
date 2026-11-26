//! Secrets (spec 6.47): sealed at rest in the catalog under the coordinator's key, sealed
//! again per node under its join `seal_key` into `LeaseSpec.secrets` (scheme: `fg_core::seal`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;

use fg_core::seal::{default_key_path, load_or_create_key, seal, unseal};
use fg_core::{Error, Result};
use fg_protocol::{BodyBuilder, Sealed};
use fg_store::Catalog;
use tokio::sync::broadcast;

use crate::server::{ControlPush, Server};

// plan gap: Catalog is not Clone; Arc.
pub struct SecretStore {
    catalog: Arc<Catalog>,
    project: String,
    key: [u8; 32],
}

impl SecretStore {
    pub fn open(catalog: Arc<Catalog>, project: &str) -> Result<SecretStore> {
        Ok(SecretStore {
            catalog,
            project: project.to_string(),
            key: load_or_create_key(&key_path())?,
        })
    }

    pub async fn set(&self, name: &str, value: &str) -> Result<()> {
        if name.is_empty() {
            return Err(Error::Definition("a secret needs a name".into()));
        }
        let mut tx = self.catalog.begin().await?;
        tx.set_secret(&self.project, name, &seal(&self.key, name, value))
            .await?;
        tx.commit().await
    }

    pub async fn remove(&self, name: &str) -> Result<()> {
        let mut tx = self.catalog.begin().await?;
        let removed = tx.remove_secret(&self.project, name).await?;
        tx.commit().await?;
        if removed {
            Ok(())
        } else {
            Err(Error::NotFound(format!("secret {name:?}")))
        }
    }

    pub async fn get(&self, name: &str) -> Result<Option<String>> {
        match self.catalog.secret(&self.project, name).await? {
            Some(sealed) => unseal(&self.key, name, &sealed).map(Some),
            None => Ok(None),
        }
    }

    /// An unset secret is left out (the worker's request then fails NotFound).
    // plan gap: the catalog has no read of several secrets at once: one read per name.
    pub async fn seal_for(
        &self,
        names: &BTreeSet<String>,
        seal_key: &[u8; 32],
        body: &mut BodyBuilder,
    ) -> Result<BTreeMap<String, Sealed>> {
        let mut out = BTreeMap::new();
        for name in names {
            if let Some(value) = self.get(name).await? {
                out.insert(
                    name.clone(),
                    Sealed(body.push(seal(seal_key, name, &value).into_bytes())),
                );
            }
        }
        Ok(out)
    }
}

pub(crate) fn key_path() -> PathBuf {
    default_key_path()
}

impl Server {
    /// Each revoked name → `SecretRevoked` to every node holding a lease of the project (7.7).
    pub(crate) async fn route_revoked(
        self: Arc<Self>,
        project: String,
        mut rx: broadcast::Receiver<String>,
    ) {
        loop {
            let name = match rx.recv().await {
                Ok(name) => name,
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => return,
            };
            let ids: Vec<String> = self.nodes.lock().unwrap().keys().cloned().collect();
            for id in ids {
                let of_project = |job: &String| {
                    self.jobs
                        .with(job, |s| s.project == project)
                        .unwrap_or(false)
                };
                if self
                    .jobs
                    .leases_of(&id)
                    .iter()
                    .any(|(job, _)| of_project(job))
                {
                    self.push(
                        &id,
                        ControlPush::SecretRevoked {
                            project: project.clone(),
                            name: name.clone(),
                        },
                    )
                    .await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_is_created_once_and_read_back() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sub").join("secret.key");
        let a = load_or_create_key(&path).unwrap();
        let b = load_or_create_key(&path).unwrap();
        assert_eq!(a, b);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        std::fs::write(&path, b"short").unwrap();
        assert!(load_or_create_key(&path).is_err());
    }
}
