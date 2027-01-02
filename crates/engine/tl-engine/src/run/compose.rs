//! The next commit of a branch: what it had, and what a run adds to it.
use tl_core::{Map, Result, Set};
use tl_graph::NodeId;
use tl_tables::WriteRequest;
use tl_types::{Commit, CommitMeta, NodeResult, NodeState, TargetKey};

use super::Run;
use crate::engine::{LocalEngine, now_ms};
use crate::plan::{SCOPE, attach, key};
use crate::publish::same_stores;
use crate::sql::{VIEWS, View, views_table};

/// A commit in memory, with the parts of it that are not stored yet.
pub(crate) struct Composed {
    pub commit: Commit,
    pub meta: CommitMeta,
    /// The views of the commit, if they are others than those of the head.
    pub views: Option<Map<String, View>>,
}

/// Whether two commits show the same data and know the same about it. They always differ in who made them, and
/// in what that run logged.
pub(crate) fn same_data(a: &Commit, b: &Commit) -> bool {
    let content = |commit: &Commit| {
        let views = commit.sys_tables.get(VIEWS).map(|root| (VIEWS.to_owned(), root.clone()));
        Commit {
            parent: None,
            compacted_from: None,
            git: Default::default(),
            created_ms: 0,
            sys_tables: views.into_iter().collect(),
            ..commit.clone()
        }
    };
    content(a) == content(b)
}

/// What a commit says about a result that it does not keep: what was computed, but not where it is.
pub(crate) fn unkept(node: &NodeState) -> NodeState {
    let result = NodeResult { proof: node.result.proof.clone(), ..NodeResult::default() };
    NodeState { result, original: None, reads: Map::new(), ..node.clone() }
}

impl LocalEngine {
    /// Store what a commit refers to besides its tables, with one upload.
    pub(crate) async fn describe(
        &self,
        commit: &mut Commit,
        meta: CommitMeta,
        views: Option<&Map<String, View>>,
        logs: Vec<(&'static str, WriteRequest)>,
    ) -> Result<()> {
        let (mut names, mut tables): (Vec<_>, Vec<_>) = logs.into_iter().unzip();
        if let Some(views) = views {
            names.push(VIEWS);
            tables.push(views_table(SCOPE, views)?);
        }
        let (roots, extent) = self.tables_of(commit).write_meta(SCOPE, meta, tables).await?;
        commit.sys_tables.extend(names.into_iter().map(str::to_owned).zip(roots));
        commit.meta_extent = Some(extent);
        Ok(())
    }
}

impl Run {
    pub(super) async fn compose(&self) -> Result<Composed> {
        let (head, plan) = (&self.prepared.head, &self.prepared.plan);
        let (start, mut meta) = self.prepared.start();
        let known = self.engine.stored_views(&start).await?;
        let had = start.sys_tables.get(VIEWS).cloned();
        // Its parent does not tell where the tables of a seed are from.
        let mut git = self.request.git.clone();
        git.dirty_worktree |= head.dirty;
        git.deps_overridden |= head.overridden;
        if head.untracked {
            git.git_sha.clear();
        }
        let mut commit = Commit {
            parent: head.latest().id.clone().or_else(|| head.id.clone()),
            compacted_from: None,
            git,
            keep_map: plan.keep_map().clone(),
            op_answers: plan.answers().clone(),
            created_ms: now_ms(),
            sys_tables: Map::new(),
            ..start
        };
        for id in &self.fresh {
            let Some(node) = self.results.get(id).filter(|node| node.gaps.is_none()) else { continue };
            if !node.is_stored() {
                meta.nodes.insert(id.clone(), unkept(node));
                continue;
            }
            meta.nodes.insert(id.clone(), node.clone());
            meta.computed.insert(id.clone());
            for (port, root) in &node.result.tables {
                let target = key(id, port);
                let schema = plan.resolved().nodes.get(id).and_then(|node| node.tables.get(port));
                commit
                    .schemas
                    .insert(target.clone(), schema.map(|table| table.schema.clone()).unwrap_or_default());
                commit.tables.insert(target, root.clone());
            }
        }
        for (id, root) in &self.prepared.given.sources {
            let target = key(id, "");
            if let Some(schema) = plan.graph().nodes.get(id).and_then(|node| node.outputs.get("")) {
                commit.schemas.insert(target.clone(), schema.clone());
                commit.tables.insert(target, root.clone());
            }
        }
        self.show_pinned(&mut commit, &mut meta);
        let views = self.name(&mut commit, &known);
        self.retire(&mut commit, &meta.computed, &views);
        self.forget(&commit, &mut meta);
        let nodes = &meta.nodes;
        for (id, node) in &plan.resolved().nodes {
            if node.answers == Default::default() || !nodes.contains_key(id) {
                commit.answers.remove(id);
            } else {
                commit.answers.insert(id.clone(), node.answers.clone());
            }
        }
        commit.answers.retain(|id, _| nodes.contains_key(id));
        commit.loop_checkpoints.retain(|id, _| nodes.contains_key(id) || plan.active().contains(id));
        commit.loop_checkpoints.extend(self.checkpoints.clone());
        let dropped = |drop: &tl_types::AutoDropRecord| {
            !commit.tables.contains_key(&key(&drop.node, &drop.port)) && plan.active().contains(&drop.node)
        };
        let mut drops: Vec<_> = commit.auto_drops.iter().filter(|drop| dropped(drop)).cloned().collect();
        for new in &self.presence.auto_drops {
            drops.retain(|drop| (&drop.node, &drop.port) != (&new.node, &new.port));
            drops.push(new.clone());
        }
        commit.auto_drops = drops;
        if views == known {
            commit.sys_tables.extend(had.map(|root| (VIEWS.to_owned(), root)));
        }
        let views = (views != known && !views.is_empty()).then_some(views);
        Ok(Composed { commit, meta, views })
    }

    /// Names of the source can stand for tables of older versions, or add columns to them. The commit lists those
    /// tables too. They are results, which go with the last name that leads to them.
    fn show_pinned(&self, commit: &mut Commit, meta: &mut CommitMeta) {
        let tables = self.prepared.names.tables.values().filter(|table| !table.ephemeral);
        let views: Vec<_> = tables.filter_map(|table| View::of(&table.clone().stored())).collect();
        for target in views.iter().flat_map(View::sources) {
            let Some((root, schema, origins)) = self.prepared.given.pinned.get(&target.node) else {
                continue;
            };
            // A root names stores by their place in the origin table of its own commit.
            if same_stores(origins, &commit.origin_table) {
                commit.tables.insert(target.clone(), root.clone());
                commit.schemas.insert(target.clone(), schema.clone());
                meta.computed.insert(target.node.clone());
            }
        }
    }

    /// Leave out what the metadata says about tables that are gone, and about results that no source computes
    /// any more.
    fn forget(&self, commit: &Commit, meta: &mut CommitMeta) {
        attach(commit, &mut meta.nodes);
        let stored: Set<_> = commit.tables.keys().map(|target| &target.node).collect();
        let active = self.prepared.plan.active();
        let named: Set<_> = self.prepared.names.tables.values().map(|table| &table.row.node).collect();
        meta.nodes.retain(|id, node| {
            node.is_stored() && stored.contains(id) || active.contains(id) || named.contains(id)
        });
        // A result that was withdrawn or dropped is still no source, which an edit could write to.
        meta.computed.retain(|id| stored.contains(id) || meta.nodes.contains_key(id));
    }

    /// Bind the names of the source to tables of the commit. Returns the views that need a description.
    fn name(&self, commit: &mut Commit, known: &Map<String, View>) -> Map<String, View> {
        let mut views = Map::new();
        let head = &self.prepared.head;
        let computed = |target: &TargetKey| {
            head.meta.computed.contains(&target.node) || head.latest().meta.computed.contains(&target.node)
        };
        // A name that the source lost goes, unless it is all that leads to data that no code can compute.
        let sources = &self.prepared.names.tables;
        commit.names.retain(|name, target| {
            sources.keys().any(|path| name == path || name.starts_with(&format!("{path}.")))
                || !computed(target)
        });
        for (name, view) in known {
            if commit.names.contains_key(name) {
                views.insert(name.clone(), view.clone());
            }
        }
        for (path, table) in sources.iter().filter(|(_, table)| !table.ephemeral) {
            let Some(view) = View::of(&table.clone().stored()) else { continue };
            if !view.sources().all(|target| commit.tables.contains_key(target)) {
                // Queries can then tell why the table is not there.
                if self.presence.auto_drops.iter().any(|drop| drop.node == view.row.node) {
                    commit.names.insert(path.clone(), view.row);
                }
                continue;
            }
            commit.names.insert(path.clone(), view.row.clone());
            for (field, target, _) in view.columns.iter().filter(|(_, target, _)| *target != view.row) {
                commit.names.insert(format!("{path}.{}", field.name), target.clone());
            }
            let plain =
                commit.schemas.get(&view.row).is_some_and(|schema| View::plain(&view.row, schema) == view);
            if plain {
                views.remove(path);
            } else {
                views.insert(path.clone(), view);
            }
        }
        views
    }

    /// Drop results that no name, no target and no operation of the source leads to.
    fn retire(&self, commit: &mut Commit, computed: &Set<NodeId>, views: &Map<String, View>) {
        let mut used: Set<TargetKey> = commit.names.values().cloned().collect();
        used.extend(views.values().flat_map(View::sources).cloned());
        let active = self.prepared.plan.active();
        let keep = |target: &TargetKey| {
            used.contains(target)
                || active.contains(&target.node)
                || self.fresh.contains(&target.node)
                || !computed.contains(&target.node)
        };
        commit.tables.retain(|target, _| keep(target));
        commit.schemas.retain(|target, _| commit.tables.contains_key(target));
    }
}
