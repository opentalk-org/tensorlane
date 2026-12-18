//! Branch and history response streams.
use super::{Item, Session};
use tl_api::Operation;
use tl_core::{Result, invalid};

impl Session {
    pub async fn refs(&self, mut emit: impl FnMut(&tl_api::BranchHead) -> Result<()>) -> Result<()> {
        let mut responses = self.request(Operation::Branches).await?;
        while let Some(item) = responses.next().await? {
            let Item::Branch(branch) = item else { return Err(invalid("unexpected branch response")) };
            emit(&branch)?;
        }
        Ok(())
    }

    pub async fn change_branch(
        &self,
        branch: String,
        change: tl_api::BranchChange,
    ) -> Result<Option<tl_run::CommitId>> {
        let delete = matches!(change, tl_api::BranchChange::Delete);
        let mut responses = self.request(Operation::ChangeBranch { branch, change }).await?;
        let Some(Item::Moved(commit)) = responses.next().await? else {
            return Err(invalid("missing branch response"));
        };
        if delete != commit.is_none() || responses.next().await?.is_some() {
            return Err(invalid("unexpected branch response"));
        }
        Ok(commit)
    }

    pub async fn log(
        &self,
        branch: String,
        limit: u32,
        mut emit: impl FnMut(&tl_api::HistoryEntry) -> Result<()>,
    ) -> Result<()> {
        let mut responses = self.request(Operation::Log { branch, limit }).await?;
        while let Some(item) = responses.next().await? {
            let Item::History(entry) = item else { return Err(invalid("unexpected history response")) };
            emit(&entry)?;
        }
        Ok(())
    }
}
