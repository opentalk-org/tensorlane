//! Giving up one computed table of a branch.
use tl_api::Permission;
use tl_core::{Error, Map, Result, invalid};
use tl_run::{Caller, GcCandidate, GcPolicy};
use tl_tables::table_version;
use tl_types::{AutoDropRecord, Commit, ReadSet};

use crate::engine::{LocalEngine, now_ms};
use crate::plan::{port, writable};
use crate::publish::Candidate;
use crate::run::unkept;
use crate::sql::VIEWS;
use crate::{Withdrawn, access};

/// Why the commit lacks the table.
pub(crate) const WITHDRAWN: &str = "withdrawn";

impl LocalEngine {
    /// Publish a version without the data of a computed table or column. What was computed from it stays, and its own
    /// operation runs again once somebody needs the rows. Older versions still have them, until their time in the
    /// history of the branch is over and collection deletes what nothing else holds.
    pub(crate) async fn withdraw(
        &self,
        caller: &Caller,
        branch: &str,
        table: &str,
        dry_run: bool,
        policy: &GcPolicy,
    ) -> Result<Withdrawn> {
        let access = access::enter(&self.config().store_id, caller, Permission::Storage)?;
        access.whole()?.writes(branch)?.stores(table)?;
        let head = self.head(branch).await?;
        writable(branch, &head.commit)?;
        let absent = || Error::NotFound(format!("{table} has no rows of its own on {branch}"));
        let target = head.commit.names.get(table).ok_or_else(absent)?;
        let root = head.commit.tables.get(target).ok_or_else(absent)?;
        if !head.meta.computed.contains(&target.node) {
            return Err(invalid(format!("{table} is a source, whose rows nothing can compute again")));
        }
        let Some(node) = head.meta.nodes.get(&target.node) else {
            return Err(invalid(format!("{table} is a table of an older version, not a result of this one")));
        };
        let candidate = GcCandidate {
            execution: node.result.proof.execution.clone(),
            port: port(target),
            bytes: self.tables_of(&head.commit).stored_bytes(root).await?,
            replaced_ms: now_ms(),
            protected: head.rules()?.protected || policy.protect_branches.contains(branch),
        };
        if dry_run {
            return Ok(Withdrawn { candidate, commit: None });
        }
        if candidate.protected {
            return Err(Error::PermissionDenied(format!("branch {branch} is protected")));
        }
        let read_set = ReadSet {
            branch: branch.to_owned(),
            expected_head: head.id.clone(),
            inputs: Map::from([(target.clone(), table_version(root)?)]),
            ..ReadSet::default()
        };
        let mut meta = head.meta.clone();
        let mut left = node.clone();
        for result in std::iter::once(&mut left.result).chain(left.original.as_deref_mut()) {
            result.tables.remove(&candidate.port);
            result.counts.remove(&candidate.port);
            result.proof.available.remove(&candidate.port);
        }
        if left.result.tables.is_empty() {
            left = unkept(&left);
            // No rows of a REFRESH are left that an UNREFRESH could take back.
            left.result.proof.overrides = false;
        }
        meta.nodes.insert(target.node.clone(), left);
        let mut commit = Commit {
            parent: head.id.clone(),
            compacted_from: None,
            created_ms: now_ms(),
            ..head.commit.clone()
        };
        commit.sys_tables.retain(|name, _| name == VIEWS);
        commit.tables.remove(target);
        commit.schemas.remove(target);
        commit.auto_drops.push(AutoDropRecord {
            node: target.node.clone(),
            op_hash: node.op_hash.clone(),
            port: candidate.port.clone(),
            reason: WITHDRAWN.to_owned(),
            estimated_bytes: candidate.bytes,
        });
        self.describe(&mut commit, meta, None, Vec::new()).await?;
        let publication = Candidate { branch: branch.to_owned(), commit, read_set, pulse: None };
        // The checks above hold for this one state of the branch. Whatever moves it since, even a protection, is
        // a conflict and never something to publish on top of.
        let commit = self.publish_seeded(publication, head.state.token.clone()).await?;
        Ok(Withdrawn { candidate, commit: Some(commit) })
    }
}
