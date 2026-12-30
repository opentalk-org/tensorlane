//! Whether the secrets of this store open with the key of this machine.
use tl_api::Secrets;
use tl_core::{Result, Set};

use super::Local;

impl Local {
    /// How many secrets there are, and how many of them do not open. Their values go nowhere.
    pub(super) async fn sealed(&self) -> Result<(usize, usize)> {
        let names: Set<String> = self.host.secrets(&self.project, Secrets::List).await?.into_iter().collect();
        if names.is_empty() {
            return Ok((0, 0));
        }
        let opens = async |asked: Set<String>| {
            let count = asked.len();
            self.host.grants(&self.project, asked).await.is_ok_and(|grants| grants.len() == count)
        };
        if opens(names.clone()).await {
            return Ok((names.len(), 0));
        }
        let mut sealed = 0;
        for name in &names {
            sealed += usize::from(!opens(Set::from([name.clone()])).await);
        }
        Ok((names.len(), sealed))
    }
}
