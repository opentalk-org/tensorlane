//! Branch and history response streams.
use super::{Item, Session};
use tl_api::{Operation, Reply};
use tl_core::{Result, invalid};

impl Session {
    pub async fn maintenance(
        &self,
        request: tl_api::Maintenance,
        mut emit: impl FnMut(&tl_api::Change) -> Result<()>,
    ) -> Result<()> {
        let mut responses = self.request(Operation::Maintenance(request)).await?;
        while let Some(item) = responses.next().await? {
            let Item::Control(Reply::Change(change)) = item else {
                return Err(invalid("unexpected maintenance response"));
            };
            emit(&change)?;
        }
        Ok(())
    }

    pub async fn failures(
        &self,
        branch: String,
        prefix: String,
        after: Option<(tl_run::RunId, String)>,
    ) -> Result<tl_api::FailurePage> {
        let mut responses = self.request(Operation::Failures { branch, prefix, after }).await?;
        let Some(Item::Control(Reply::Failures(page))) = responses.next().await? else {
            return Err(invalid("missing failed run history"));
        };
        responses.end("unexpected failed run response").await?;
        Ok(*page)
    }

    pub async fn snapshot_tables(
        &self,
        branch: String,
        commit: tl_run::CommitId,
        after: Option<String>,
    ) -> Result<tl_api::SnapshotTables> {
        let mut responses = self.request(Operation::SnapshotTables { branch, commit, after }).await?;
        let Some(Item::Control(Reply::SnapshotTables(page))) = responses.next().await? else {
            return Err(invalid("missing snapshot table names"));
        };
        responses.end("unexpected snapshot table response").await?;
        Ok(*page)
    }

    pub async fn tags(&self, after: Option<(String, String)>) -> Result<tl_api::TagPage> {
        let mut responses = self.request(Operation::Tags { after }).await?;
        let Some(Item::Control(Reply::Tags(page))) = responses.next().await? else {
            return Err(invalid("missing tag page"));
        };
        responses.end("unexpected tag response").await?;
        Ok(*page)
    }

    pub async fn change_tag(
        &self,
        name: String,
        commit: tl_run::CommitId,
        change: tl_api::TagChange,
    ) -> Result<()> {
        self.request(Operation::ChangeTag { name, commit, change })
            .await?
            .end("unexpected tag response")
            .await
    }

    pub async fn refs(&self, mut emit: impl FnMut(&tl_api::BranchHead) -> Result<()>) -> Result<()> {
        let mut responses = self.request(Operation::Branches).await?;
        while let Some(item) = responses.next().await? {
            let Item::Control(Reply::Branch(branch)) = item else {
                return Err(invalid("unexpected branch response"));
            };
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
        let Some(Item::Control(Reply::Moved(commit))) = responses.next().await? else {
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
        emit: impl FnMut(&tl_api::HistoryEntry) -> Result<()>,
    ) -> Result<()> {
        self.log_from(branch, None, limit, emit).await
    }

    pub async fn log_from(
        &self,
        branch: String,
        start: Option<tl_run::CommitId>,
        limit: u32,
        mut emit: impl FnMut(&tl_api::HistoryEntry) -> Result<()>,
    ) -> Result<()> {
        let mut responses = self.request(Operation::Log { branch, start, limit }).await?;
        while let Some(item) = responses.next().await? {
            let Item::Control(Reply::History(entry)) = item else {
                return Err(invalid("unexpected history response"));
            };
            emit(&entry)?;
        }
        Ok(())
    }
}
