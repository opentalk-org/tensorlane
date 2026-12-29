//! The secrets of one project. Names and values are sealed together, and every value once more by itself, so
//! that listing the names decrypts no value.
use std::sync::Arc;

use tl_core::{Error, Map, Result, Set, digest, invalid};
use tl_engine::{CheckpointKey, SecretGrant, SecretGrants};
use tl_run::{Scope, StoreId};

use crate::control::{ControlStore, Document};
use crate::sealing::{Kek, hex, unhex};

const MAX_SECRETS: usize = 1024;
const MAX_VALUE: usize = 16 << 10;

/// The secrets of a project, encrypted at rest.
pub struct Vault {
    kek: Kek,
    store: String,
    /// Sealed values by name.
    values: Document<Map<String, String>>,
}

fn missing(name: &str) -> Error {
    Error::NotFound(format!("no secret {name}"))
}

impl Vault {
    /// Every project needs a `control` of its own.
    pub fn new(control: Arc<dyn ControlStore>, kek: Kek, store: &StoreId) -> Self {
        let values = Document::new(control, kek.clone(), "secrets", store.0.clone());
        Self { kek, store: store.0.clone(), values }
    }

    pub async fn list(&self) -> Result<Vec<String>> {
        Ok(self.values.read().await?.keys().cloned().collect())
    }

    pub async fn get(&self, name: &str) -> Result<String> {
        let values = self.values.read().await?;
        self.open(name, values.get(name).ok_or_else(|| missing(name))?)
    }

    pub async fn set(&self, name: &str, value: &str) -> Result<()> {
        if name.is_empty() || name.len() > 256 || name.chars().any(char::is_control) {
            return Err(invalid("a secret needs a name of up to 256 printable bytes"));
        }
        if value.len() > MAX_VALUE {
            return Err(invalid("a secret may have up to 16 KiB"));
        }
        let sealed = hex(&self.kek.seal("secret", &self.owner(name), value.as_bytes())?);
        let store = |values: &mut Map<String, String>| {
            if values.len() >= MAX_SECRETS && !values.contains_key(name) {
                return Err(invalid(format!("a project may have up to {MAX_SECRETS} secrets")));
            }
            values.insert(name.to_owned(), sealed.clone());
            Ok(())
        };
        self.values.update(store).await
    }

    pub async fn remove(&self, name: &str) -> Result<()> {
        self.values.update(|values| values.remove(name).map(drop).ok_or_else(|| missing(name))).await
    }

    /// Fail if one of these secrets is not there. This decrypts no value.
    pub(crate) async fn require(&self, names: &Set<String>) -> Result<()> {
        if names.is_empty() {
            return Ok(());
        }
        let values = self.values.read().await?;
        names.iter().try_for_each(|name| values.get(name).map(drop).ok_or_else(|| missing(name)))
    }

    /// What an actor gets that declares these secrets.
    pub async fn grants(&self, names: &Set<String>) -> Result<SecretGrants> {
        if names.is_empty() {
            return Ok(SecretGrants::new());
        }
        let values = self.values.read().await?;
        let grant = |name: &String| self.grant(name, values.get(name).ok_or_else(|| missing(name))?);
        names.iter().map(grant).collect()
    }

    /// Those of the declared secrets that are there and that a run of this caller may use. The engine knows
    /// which of them it needs, and says what is missing before anything starts.
    pub(crate) async fn available(&self, names: &Set<String>, scope: &Scope) -> Result<SecretGrants> {
        if names.is_empty() {
            return Ok(SecretGrants::new());
        }
        let values = self.values.read().await?;
        let usable = values.iter().filter(|(name, _)| names.contains(*name) && scope.secret(name).is_ok());
        usable.map(|(name, sealed)| self.grant(name, sealed)).collect()
    }

    fn grant(&self, name: &str, sealed: &str) -> Result<(String, SecretGrant)> {
        let version = digest("secret-version-v1", [name, sealed]);
        let context = digest("secret-checkpoint-v1", [self.store.as_str(), name, &version]);
        let key = CheckpointKey::new(*self.kek.derive("actor-checkpoint", context.as_bytes())?);
        let grant = SecretGrant::new(self.open(name, sealed)?, version).with_checkpoint_key(key);
        Ok((name.to_owned(), grant))
    }

    /// The key for the checkpoints of an actor that reads these secrets. Setting one of them again changes it,
    /// so that no old state brings back a replaced value.
    pub fn checkpoint_key(&self, actor: &str, grants: &SecretGrants) -> Result<CheckpointKey> {
        let versions = grants.iter().flat_map(|(name, grant)| [name.as_str(), &grant.version]);
        let context = digest("actor-checkpoint-v1", [self.store.as_str(), actor].into_iter().chain(versions));
        Ok(CheckpointKey::new(*self.kek.derive("actor-checkpoint", context.as_bytes())?))
    }

    fn owner(&self, name: &str) -> String {
        digest("secret-owner-v1", [self.store.as_str(), name])
    }

    fn open(&self, name: &str, sealed: &str) -> Result<String> {
        let damaged = || Error::PermissionDenied(format!("the secret {name} does not open"));
        let sealed = unhex(sealed).ok_or_else(damaged)?;
        let value = self.kek.open("secret", &self.owner(name), &sealed)?;
        std::str::from_utf8(&value).map(str::to_owned).map_err(|_| damaged())
    }
}
