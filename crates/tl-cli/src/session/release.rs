use super::Session;
use std::path::Path;
use tl_api::Operation;
use tl_core::{Result, invalid};

impl Session {
    /// Ask the live local owner of `store` to give it up, as an owner of
    /// another build is asked to (`step_down`), never launching a host. Ok
    /// means it is releasing the store; it refuses while it has runs,
    /// queries, other clients or Workbench requests.
    pub async fn release_owner(store: &Path, checkout: &Path) -> Result<()> {
        let session = Self::connect_as(store, None, Some(checkout), None).await?;
        let replies = session.request(Operation::StepDown).await?;
        match replies.end("unexpected step-down response").await {
            // A link lost while it answers: the owner is stopping.
            Ok(()) | Err(tl_core::Error::Runtime(_)) => Ok(()),
            Err(reason) => Err(invalid(format!("the store owner keeps the store: it is {reason}"))),
        }
    }
}
