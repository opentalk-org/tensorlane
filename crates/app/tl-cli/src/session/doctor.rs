use super::{Session, launch};
use std::path::Path;
use tl_core::{Result, invalid};

impl Session {
    pub(crate) async fn doctor(&self, store: &Path, branch: String) -> Result<tl_api::Resources> {
        if !store.to_str().is_some_and(|s| s.contains(':')) && !launch::owner_active(store)? {
            return Err(invalid("active host does not hold host.lock"));
        }
        self.read_capacity(tl_api::Operation::Doctor { branch }).await
    }
}
