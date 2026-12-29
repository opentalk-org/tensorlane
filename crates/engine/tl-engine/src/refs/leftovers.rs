//! Results in the history of a branch that its code no longer has.
use futures_util::TryStreamExt;
use tl_api::Permission;
use tl_core::{Hash, Map, Result, Set};
use tl_graph::NodeId;
use tl_run::{Caller, GcCandidate, GcPolicy};
use tl_types::Commit;

use super::{MAX_HISTORY, rules};
use crate::access;
use crate::engine::LocalEngine;

/// An operation of the code, by its name and the executable whose results it has.
type Code = (NodeId, Hash);

impl LocalEngine {
    /// Stored results of tables that earlier code had, each once. Results that a KEEP carried on and tables that
    /// the last run did not select are still current, and an edit of a source changes no code. Results inside
    /// of others, such as the rounds of a loop, go with those and are not listed.
    pub(crate) async fn leftovers(
        &self,
        caller: &Caller,
        branch: &str,
        policy: &GcPolicy,
    ) -> Result<Vec<GcCandidate>> {
        access::enter(&self.config().store_id, caller, Permission::Storage)?.whole()?;
        let head = self.head(branch).await?;
        let protected = rules(&head.state)?.protected || policy.protect_branches.contains(branch);
        let Some(tip) = head.id else { return Ok(Vec::new()) };
        let current: Set<Code> =
            head.meta.nodes.iter().map(|(id, node)| (id.clone(), node.canonical.clone())).collect();
        let mut found = Map::<(Hash, String), GcCandidate>::new();
        let mut history = std::pin::pin!(self.history(Some((tip, head.commit))));
        let (mut walked, mut replaced_ms) = (0, None);
        while walked < MAX_HISTORY
            && let Some((_, commit)) = history.try_next().await?
        {
            if let Some(replaced_ms) = replaced_ms {
                self.left_in(&commit, &current, (replaced_ms, protected), &mut found).await?;
            }
            (walked, replaced_ms) = (walked + 1, Some(commit.created_ms));
        }
        Ok(found.into_values().collect())
    }

    async fn left_in(
        &self,
        commit: &Commit,
        current: &Set<Code>,
        (replaced_ms, protected): (u64, bool),
        found: &mut Map<(Hash, String), GcCandidate>,
    ) -> Result<()> {
        let Some(meta) = self.stores().tables().commit_meta(commit).await? else { return Ok(()) };
        let named: Set<&NodeId> = commit.names.values().map(|target| &target.node).collect();
        for (id, node) in &meta.nodes {
            let left = node.is_stored() && meta.computed.contains(id) && named.contains(id);
            if !left || current.contains(&(id.clone(), node.canonical.clone())) {
                continue;
            }
            for (port, root) in &node.result.tables {
                let execution = &node.result.proof.execution;
                let entry = (execution.clone(), port.clone());
                if found.contains_key(&entry) {
                    continue;
                }
                let bytes = self.tables_of(commit).stored_bytes(root).await?;
                let (execution, port) = entry.clone();
                found.insert(entry, GcCandidate { execution, port, bytes, replaced_ms, protected });
            }
        }
        Ok(())
    }
}
