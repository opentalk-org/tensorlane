//! Add tables of another store to a branch, next to those that it has.
use tl_core::{Error, Map, Result, Set, invalid};
use tl_graph::{NodeId, Schema};
use tl_refs::RefState;
use tl_run::{Caller, CommitId, GitRun};
use tl_tables::{CommitOutcome, Tables};
use tl_types::{Commit, CommitMeta, ReadSet, TableRoot, TargetKey};

use crate::access::Demand;
use crate::engine::{LocalEngine, now_ms};
use crate::plan::{SCOPE, attach, key, writable};
use crate::refs::{Side, rules};
use crate::sql::{VIEWS, View, described, views_table, with_plain};

/// Part of a version, whose data is in the destination already.
pub(super) struct Selection {
    pub names: Map<String, View>,
    /// Everything that the named tables read.
    pub tables: Map<TargetKey, (Schema, TableRoot)>,
    /// Which of them are results. All others can be edited.
    pub computed: Set<NodeId>,
}

/// A branch that gets a part of a version, as it was before any of that was copied.
pub(super) struct Destination {
    head: Option<CommitId>,
    state: RefState,
    pub base: Commit,
    /// The views that `base` describes.
    views: Map<String, View>,
}

/// Whether `known` is the table `name` or one of its columns.
fn belongs(known: &str, name: &str) -> bool {
    known.strip_prefix(name).is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
}

/// Drop what a commit knows about the run of a node whose tables it no longer has.
fn forget(commit: &mut Commit, meta: &mut CommitMeta, node: &NodeId) {
    meta.nodes.remove(node);
    commit.answers.remove(node);
    commit.loop_checkpoints.remove(node);
}

impl Destination {
    /// Refuse a part that gives other data or columns to a table besides `names`, which would then mix the rows of two
    /// versions. `changed` has the new columns of all stored tables that will not stay as they are.
    pub fn check(&self, names: &Map<String, View>, changed: &Map<TargetKey, &Schema>) -> Result<()> {
        for (other, view) in with_plain(&self.base, self.views.clone()) {
            if names.keys().any(|name| belongs(&other, name)) {
                continue;
            }
            let several = view.sources().any(|target| *target != view.row);
            let moved = |(_, target, i): &(_, TargetKey, usize)| {
                let old = self.base.schemas.get(target).and_then(|schema| schema.get(*i));
                changed.get(target).is_some_and(|schema| old.is_none() || schema.get(*i) != old)
            };
            if several && view.sources().any(|target| changed.contains_key(target))
                || view.columns.iter().any(moved)
            {
                return Err(invalid(format!(
                    "{other} of the destination shares data with the selected tables, which would change under it: \
                     select {other} too"
                )));
            }
        }
        Ok(())
    }
}

impl LocalEngine {
    /// Publish the selected tables on a branch of `sink`. `git` is the run behind them.
    pub(super) async fn place(
        &self,
        sink: &Side<'_>,
        branch: &str,
        to: Destination,
        selection: Selection,
        git: &GitRun,
    ) -> Result<CommitId> {
        let Destination { head, state, base, views: had } = to;
        let known = sink.tables.commit_meta(&base).await?;
        let (mut meta, mut views) = (known.as_deref().cloned().unwrap_or_default(), had.clone());
        // The code of the run is there to be read, but it made more than this. So the version never counts as what
        // committed code makes, wherever it goes from here.
        let git = GitRun { dirty_worktree: true, ..git.clone() };
        let mut commit =
            Commit { parent: head.clone(), compacted_from: None, git, created_ms: now_ms(), ..base };
        commit.sys_tables.retain(|table, _| table == VIEWS);
        for (target, (schema, root)) in selection.tables {
            forget(&mut commit, &mut meta, &target.node);
            // What an operation computed stays so, and what nobody computed can be edited.
            if selection.computed.contains(&target.node) {
                meta.computed.insert(target.node.clone());
            } else {
                meta.computed.remove(&target.node);
            }
            commit.schemas.insert(target.clone(), schema);
            commit.tables.insert(target, root);
        }
        let mut replaced = Set::new();
        for (name, view) in selection.names {
            // The table that had this name before can have had other columns.
            let old = commit.names.iter().filter(|(known, _)| belongs(known, &name));
            replaced.extend(old.map(|(_, target)| target.clone()));
            let old = views.iter().filter(|(known, _)| belongs(known, &name));
            replaced.extend(old.flat_map(|(_, view)| view.sources().cloned()));
            commit.names.retain(|known, _| !belongs(known, &name));
            views.retain(|known, _| !belongs(known, &name));
            view.bind(&name, &mut commit, &mut views);
        }
        let used: Set<_> = commit.names.values().chain(views.values().flat_map(View::sources)).collect();
        replaced.retain(|target| !used.contains(target));
        for target in replaced {
            commit.tables.remove(&target);
            commit.schemas.remove(&target);
            if !commit.tables.keys().any(|kept| kept.node == target.node) {
                forget(&mut commit, &mut meta, &target.node);
                meta.computed.remove(&target.node);
            }
        }
        attach(&commit, &mut meta.nodes);
        commit.auto_drops.retain(|drop| !commit.tables.contains_key(&key(&drop.node, &drop.port)));
        if views.is_empty() {
            commit.sys_tables.remove(VIEWS);
        }
        let changed = (views != had && !views.is_empty()).then(|| views_table(SCOPE, &views)).transpose()?;
        if changed.is_some() || known.as_deref() != Some(&meta) {
            let (roots, extent) = sink.tables.write_meta(SCOPE, meta, changed.into_iter().collect()).await?;
            commit.sys_tables.extend(roots.into_iter().map(|root| (VIEWS.to_owned(), root)));
            commit.meta_extent = Some(extent);
        }
        let read_set = ReadSet { branch: branch.to_owned(), expected_head: head, ..ReadSet::default() };
        match sink.tables.commit_cas(branch, state.token.as_ref(), &read_set, &commit).await? {
            CommitOutcome::Published(id) => Ok(id),
            CommitOutcome::Conflict { .. } => Err(Error::PlanStale),
        }
    }

    /// A branch of `sink`, if it takes a part of a version.
    pub(super) async fn destination(
        &self,
        caller: &Caller,
        sink: &Side<'_>,
        branch: &str,
    ) -> Result<Destination> {
        let (head, state) = sink.tables.resolve_head(branch).await?;
        let base = match &head {
            Some(id) => {
                let known = sink.tables.read_commit(0, id).await?;
                known.ok_or_else(|| Error::VersionGone(format!("commit {id}")))?
            }
            None => Commit::default(),
        };
        writable(branch, &base)?;
        // Nobody can tell from a part of a version whether its code makes that.
        if self.demands(caller, sink, branch, &rules(&state)?) != Demand::Nothing {
            let refused = format!("branch {branch} is protected and takes no selected rows or tables");
            return Err(Error::PermissionDenied(refused));
        }
        let views = described(&sink.tables, &base).await?;
        Ok(Destination { head, state, base, views })
    }
}
