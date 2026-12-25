//! Row edits of an external table.
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum EditBody {
    File { row: usize, field: String, len: u64 },
    Rows(u64),
    Arrow(u64),
    End(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EditAction {
    UpsertId,
    DeleteId,
    Append,
    Upsert,
    Delete,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EditRequest<S = tl_run::Preview> {
    #[serde(default)]
    pub source: S,
    pub path: String,
    pub name: String,
    pub branch: Option<String>,
    pub local_branch: Option<String>,
    pub user_branch: Option<String>,
    #[serde(default)]
    pub locked: bool,
    pub action: EditAction,
    #[serde(default)]
    pub data_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coalesce_ms: Option<u64>,
}

impl<S> EditRequest<S> {
    pub fn with<T>(self, change: impl FnOnce(S) -> T) -> EditRequest<T> {
        EditRequest {
            source: change(self.source),
            path: self.path,
            name: self.name,
            branch: self.branch,
            local_branch: self.local_branch,
            user_branch: self.user_branch,
            locked: self.locked,
            action: self.action,
            data_only: self.data_only,
            coalesce_ms: self.coalesce_ms,
        }
    }
}
