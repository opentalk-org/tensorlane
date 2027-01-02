//! Shares, transfers between stores and the move of refs. They have routes of their own instead of an operation.
use crate::{Project, error::Result, wire::missing, wire::once};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tl_run::CommitId;

/// A copy of one table that others may read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shared {
    pub share_id: String,
    pub source_commit: CommitId,
    pub share_commit: CommitId,
    /// All, if empty.
    #[serde(default)]
    pub columns: Vec<String>,
    #[serde(default)]
    pub filter_sql: Option<String>,
    pub created_ms: u64,
}

/// What `fetch`, `pull` or `push` did.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transferred {
    /// The other store.
    pub origin: u64,
    pub commit: CommitId,
    /// Git commit behind a version that was fetched. Empty if there is none, and for a copy.
    pub git: String,
    pub objects_copied: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Transfer {
    /// Read a branch of another store without copying it.
    Fetch,
    Pull,
    Push,
}

/// What a change of the backend of refs did. The backends are `object` and `postgres`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Migrated {
    pub from: String,
    pub to: String,
    pub refs_copied: u64,
    pub commits_mirrored: u64,
}

impl Project {
    async fn command<T: DeserializeOwned>(&self, route: &str, body: Value, record: &str) -> Result<T> {
        let answer = self.wire.send(route, body.to_string(), once()).await?;
        answer.collect(record).await?.pop().ok_or_else(|| missing(record))
    }
    /// Copy a table of a branch, tag or commit for others to read. `filter` is a condition in SQL.
    pub async fn share(
        &self,
        table: &str,
        at: Option<&str>,
        columns: &[String],
        filter: Option<&str>,
    ) -> Result<Shared> {
        let at = match at {
            Some(at) => at.to_owned(),
            None => self.at().await?,
        };
        let ask = json!({ "at": at, "table": table, "columns": columns, "filter": filter });
        self.command("share", ask, "Share").await
    }
    /// False when there was no such share.
    pub async fn revoke_share(&self, share_id: &str) -> Result<bool> {
        self.command("revoke_share", json!({ "share_id": share_id }), "Revoked").await
    }
    /// `url` is where the server reaches the other store, and `remote` is what this project calls it. `slice` is
    /// a query over one table that selects rows. `tables` are the only ones to copy, as `file.tlane:table` or a
    /// whole `file.tlane`, and all if there are none.
    pub async fn transfer(
        &self,
        transfer: Transfer,
        remote: &str,
        url: &str,
        branch: &str,
        slice: Option<&str>,
        tables: &[String],
    ) -> Result<Transferred> {
        let route = match transfer {
            Transfer::Fetch => "fetch",
            Transfer::Pull => "pull",
            Transfer::Push => "push",
        };
        let ask = json!({ "remote": remote, "url": url, "branch": branch, "slice": slice, "tables": tables });
        self.command(route, ask, "Transferred").await
    }
    /// `to` is `object` or `postgres`.
    pub async fn migrate_refs(&self, to: &str) -> Result<Migrated> {
        self.command("migrate_refs", json!({ "to": to }), "Migrated").await
    }
}
