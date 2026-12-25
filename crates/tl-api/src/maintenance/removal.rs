//! What removing a project's Tensorlane data deletes, as `tl store rm` and
//! the Workbench show it before asking for the project name.
use serde::{Deserialize, Serialize};

/// Delete all data of a project. Without `confirm` and `token` it only
/// answers what would go.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Removal {
    /// The project's name.
    pub confirm: Option<String>,
    /// The preview this is based on, so that no more goes than it showed.
    pub token: Option<String>,
    /// Even when other projects or a backup use its data.
    pub force: bool,
}

impl Removal {
    /// The name and the preview of a confirmed removal, None for a preview.
    pub fn confirmed(&self) -> tl_core::Result<Option<(&str, &str)>> {
        match (&self.confirm, &self.token) {
            (None, None) => Ok(None),
            (Some(confirm), Some(token)) => Ok(Some((confirm, token))),
            _ => Err(tl_core::invalid("a removal needs both the name to confirm and the preview's token")),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemovalPreview {
    /// The name to type to confirm: the project folder (or its scan name).
    pub project: String,
    /// The store directory.
    pub store: String,
    pub store_id: String,
    /// Bytes and files under the store directory, as removal frees them.
    pub bytes: u64,
    pub files: u64,
    pub runs: u64,
    /// Data branches, excluding failed-run refs.
    pub branches: u64,
    pub commits: u64,
    /// Another process (or this Workbench) owns the store right now.
    pub live: bool,
    /// Runs the live owner is still executing (empty without one), at most
    /// 16 named; `active_count` counts them all.
    pub active_runs: Vec<String>,
    pub active_count: u64,
    /// Local projects whose `[deps]` pin this one.
    pub consumers: Vec<Consumer>,
    /// The bucket holding its payloads, which removal also deletes.
    #[serde(default)]
    pub bucket: Option<String>,
    /// Binds a confirmation to this preview; any run, commit or branch move
    /// in between changes it and the removal refuses.
    pub token: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Consumer {
    pub project: String,
    pub alias: String,
    /// `pin` for a locked dependency, `dev` for a `[deps.override]`.
    pub kind: String,
}

impl RemovalPreview {
    /// Refuse while other local projects pin this one, unless forced.
    pub fn check_consumers(&self, force: bool) -> tl_core::Result<()> {
        if force || self.consumers.is_empty() {
            return Ok(());
        }
        let names: Vec<String> =
            self.consumers.iter().map(|c| format!("{} (@{}, {})", c.project, c.alias, c.kind)).collect();
        Err(tl_core::invalid(format!(
            "{} is used by other local projects: {}; remove those dependencies first or force the removal",
            self.project,
            names.join(", "),
        )))
    }

    /// Refuse while the live owner still executes runs, naming them.
    pub fn check_idle(&self) -> tl_core::Result<()> {
        if self.active_count == 0 {
            return Ok(());
        }
        let more = self.active_count.saturating_sub(self.active_runs.len() as u64);
        let tail = if more > 0 { format!(" and {more} more") } else { String::new() };
        Err(tl_core::invalid(format!(
            "{} has {} active run{}: {}{tail}; wait for them or stop them with `tl cancel <run_id>`",
            self.project,
            self.active_count,
            if self.active_count == 1 { "" } else { "s" },
            self.active_runs.join(", "),
        )))
    }
}
