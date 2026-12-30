//! Every version of every named table that the histories of a store have.
use std::collections::VecDeque;
use std::sync::Arc;

use futures_util::{StreamExt, TryStreamExt, stream};
use tl_core::{Hash, Map, Result, Set, invalid};
use tl_graph::NodeId;
use tl_refs::RefKeys;
use tl_run::CommitId;
use tl_tables::{CommitRef, HeadRef, Parts, PinRef, TableStore, Tables, table_version};
use tl_types::{Commit, Extent, FailedRunRecord, RunRecord, TableRoot, TargetKey};

use super::storage::Keeper;
use super::versions::{Data, Found, Listed, Walk, data, home};
use crate::engine::LocalEngine;
use crate::sql::decode;

/// Table versions of one answer. It says whether there are more.
const VERSIONS: usize = 8192;
/// Commits that are searched for them. What something keeps is read in any case.
const COMMITS: usize = 10_000;
/// Commits whose description is read at once.
const PARALLEL: usize = 8;
/// Commits that wait for that. They stay in memory until then.
const WAITING: usize = 64;

/// What some tables have in this store.
#[derive(Default)]
struct Held {
    parts: Parts,
    /// Those that were read. Most commits have the same tables as the one before.
    roots: Set<Data>,
}

impl Held {
    async fn add<'a>(
        &mut self,
        tables: &TableStore,
        commit: &Commit,
        roots: impl Iterator<Item = &'a TableRoot>,
    ) -> Result<()> {
        let mut new = Vec::new();
        for root in roots {
            if self.roots.insert(data(commit, table_version(root)?)) {
                new.push(root.clone());
            }
        }
        tables.add_parts(&new, &mut self.parts).await?;
        Ok(())
    }
}

/// A result without a name, behind the loop that keeps it if that is one. Results that are no part of a loop's own come
/// first, so that what both have counts for the operation.
type Unnamed = (Option<NodeId>, NodeId);

/// What commits have, by why it is there.
#[derive(Default)]
struct Holdings {
    /// All that something keeps.
    kept: Held,
    /// Results that belong to no named table.
    unnamed: Map<Unnamed, Held>,
    /// What commits know about their runs and results.
    records: Held,
    /// Descriptions that were read, by pack and offset. An edit keeps that of its parent.
    described: Set<(String, u64)>,
    ops: Map<NodeId, Hash>,
    versions: Map<Hash, Hash>,
}

pub(super) struct Inventory {
    pub tables: Vec<Listed>,
    /// Everything that something keeps, with a name or without.
    pub kept: Parts,
    /// Results without a name, as inside of loops, each with all that it has.
    pub unnamed: Map<Unnamed, Parts>,
    /// What the commits know about their runs and results.
    pub records: Parts,
    /// The operation behind each result, and behind each version of its tables.
    pub ops: Map<NodeId, Hash>,
    pub versions: Map<Hash, Hash>,
    pub failed_runs: usize,
    pub truncated: bool,
}

/// What the iterations of loops left.
fn rounds(commit: &Commit) -> impl Iterator<Item = &TableRoot> {
    commit.loop_checkpoints.values().flatten().flat_map(|round| round.outputs.values())
}

/// Where a commit describes its tables, if that is in this store. The data of another one may be gone, and is not kept
/// here.
fn own_meta(commit: &Commit) -> Option<&Extent> {
    commit.meta_extent.as_ref().filter(|extent| extent.origin == 0 && home(commit) == 0)
}

/// Where the histories of the store start, and what keeps each of these commits.
type Tips = Map<CommitId, Set<Keeper>>;

impl LocalEngine {
    /// The versions of every named table in all histories. `head` is the version that the selected branch has now.
    pub(super) async fn inventory(&self, head: Option<&CommitId>) -> Result<Inventory> {
        let (tips, failed_runs) = self.tips().await?;
        let (walk, holdings, truncated) = self.seen(&tips, head).await?;
        let Holdings { kept, unnamed, records, ops, versions, .. } = holdings;
        let mut tables = walk.finish();
        self.trace_origins(&mut tables).await?;
        let unnamed = unnamed.into_iter().map(|(key, held)| (key, held.parts)).collect();
        let (kept, records) = (kept.parts, records.parts);
        Ok(Inventory { tables, kept, unnamed, records, ops, versions, failed_runs, truncated })
    }

    /// Everything that keeps a commit, and how many failed runs there are.
    async fn tips(&self) -> Result<(Tips, usize)> {
        let (mut tips, mut failed) = (Tips::new(), 0);
        let mut add = |commit: Option<CommitId>, kind, name: &str| {
            let Some(commit) = commit else { return };
            tips.entry(commit).or_default().insert(Keeper { kind, name: name.to_owned() });
        };
        let kinds =
            [RefKeys::heads(), RefKeys::tags(), RefKeys::pins(), RefKeys::runs(), RefKeys::failures()];
        for prefix in kinds {
            let mut entries = self.listed(prefix);
            while let Some(entry) = entries.try_next().await? {
                let name = entry.key.strip_prefix(prefix).unwrap_or(&entry.key);
                if prefix == RefKeys::heads() {
                    add(decode::<HeadRef>(&entry)?.head, "branch", name);
                } else if prefix == RefKeys::tags() {
                    add(Some(decode::<CommitRef>(&entry)?.commit), "tag", name);
                } else if prefix == RefKeys::pins() {
                    add(Some(decode::<PinRef>(&entry)?.commit), "pin", name);
                } else if prefix == RefKeys::runs() {
                    add(decode::<RunRecord>(&entry)?.partial_commit, "run", name);
                } else {
                    failed += 1;
                    add(Some(decode::<FailedRunRecord>(&entry)?.partial_commit), "run", name);
                }
            }
        }
        Ok((tips, failed))
    }

    /// Read the commits of all histories. Says whether that leaves any out, or too many versions for one answer.
    async fn seen(&self, tips: &Tips, head: Option<&CommitId>) -> Result<(Walk, Holdings, bool)> {
        // Commits that were read, and whether their tables count.
        let (mut walk, mut known) = (Walk::default(), Map::<CommitId, bool>::new());
        let (mut holdings, mut waiting, mut truncated) = (Holdings::default(), Vec::new(), false);
        // What is in use comes first and has no limit. Without all of it, the rest would seem free.
        let mut walks: VecDeque<_> =
            head.into_iter().chain(tips.keys()).map(|tip| (tip.clone(), true)).collect();
        while let Some((id, whole)) = walks.pop_front() {
            if known.get(&id).is_some_and(|known| *known || !whole) {
                continue;
            }
            let (keepers, head) = (tips.get(&id), Some(&id) == head);
            let used = keepers.is_some() || head;
            if !used && (known.len() >= COMMITS || walk.count >= VERSIONS) {
                truncated = true;
                break;
            }
            // Only what this store has counts, so the others that a commit refers to do not have to be open.
            let Some(commit) = self.stores().tables().read_commit(0, &id).await?.map(Arc::new) else {
                continue;
            };
            walk.parents.insert(id.clone(), (commit.created_ms, commit.parent.clone()));
            if whole {
                let listed = walk.add(&id, &commit, keepers.unwrap_or(&Set::new()), head)?;
                let rest = commit.tables.iter().filter(|(target, _)| !listed.contains(target));
                self.hold_unnamed(&commit, rest, &mut holdings.unnamed).await?;
                waiting.push((commit.clone(), used));
                if waiting.len() == WAITING {
                    self.hold(std::mem::take(&mut waiting), &mut holdings).await?;
                }
            }
            if let Some(parent) = commit.parent.clone() {
                // Compaction leaves what it replaced as a link to older versions. The data behind it may be gone, and
                // the same tables are in the commit that took its place.
                let replaced = commit.compacted_from.as_ref() == Some(&parent);
                walks.push_back((parent, !replaced));
            }
            known.insert(id, whole);
        }
        self.hold(waiting, &mut holdings).await?;
        truncated |= walk.count > VERSIONS;
        Ok((walk, holdings, truncated))
    }

    /// Add tables without a name, and what the iterations of loops left.
    async fn hold_unnamed<'a>(
        &self,
        commit: &'a Commit,
        tables: impl Iterator<Item = (&'a TargetKey, &'a TableRoot)>,
        unnamed: &mut Map<Unnamed, Held>,
    ) -> Result<()> {
        let mut roots = Map::<Unnamed, Vec<&TableRoot>>::new();
        for (target, root) in tables {
            // The results of a loop are those of its last iteration.
            let of_loop = commit.loop_checkpoints.contains_key(&target.node).then(|| target.node.clone());
            roots.entry((of_loop, target.node.clone())).or_default().push(root);
        }
        for (node, rounds) in &commit.loop_checkpoints {
            let outputs = rounds.iter().flat_map(|round| round.outputs.values());
            roots.entry((Some(node.clone()), node.clone())).or_default().extend(outputs);
        }
        let store = self.tables_of(commit);
        let held = roots.into_iter().map(|(key, roots)| {
            let (mut held, store) = (unnamed.remove(&key).unwrap_or_default(), &store);
            async move {
                held.add(store, commit, roots.into_iter()).await?;
                Ok::<_, tl_core::Error>((key, held))
            }
        });
        let held: Vec<_> = held.collect();
        let held: Vec<_> = stream::iter(held).buffer_unordered(PARALLEL).try_collect().await?;
        unnamed.extend(held);
        Ok(())
    }

    /// Add what these commits know about their runs, and everything of those that something keeps, as collection finds it.
    async fn hold(&self, commits: Vec<(Arc<Commit>, bool)>, holdings: &mut Holdings) -> Result<()> {
        let mut metas = Vec::with_capacity(commits.len());
        for (commit, used) in commits {
            // Commits in use come before all others, so what one of them shares is kept by the first that has it.
            let extent = own_meta(&commit);
            let new = extent.is_some_and(|at| holdings.described.insert((at.key.clone(), at.offset)));
            metas.push(async move {
                let meta = if new { self.stores().tables().commit_meta_cold(&commit).await? } else { None };
                Ok::<_, tl_core::Error>((commit, used, meta))
            });
        }
        let mut metas = stream::iter(metas).buffer_unordered(PARALLEL);
        while let Some((commit, used, meta)) = metas.try_next().await? {
            let tables = self.tables_of(&commit);
            let mut meta = meta.map(Arc::unwrap_or_clone).unwrap_or_default();
            for (id, node) in &meta.nodes {
                holdings.ops.insert(id.clone(), node.op_hash.clone());
                for root in node.result.tables.values() {
                    holdings.versions.insert(table_version(root)?, node.op_hash.clone());
                }
            }
            let known: Vec<_> =
                meta.tables_mut().map(|root| &*root).chain(commit.sys_tables.values()).collect();
            holdings.records.add(&tables, &commit, known.iter().copied()).await?;
            if let Some(extent) = &commit.meta_extent {
                tables.add_extent(extent, &mut holdings.records.parts);
            }
            if used {
                let all = commit.tables.values().chain(rounds(&commit)).chain(known);
                holdings.kept.add(&tables, &commit, all).await?;
            }
        }
        Ok(())
    }

    /// Look up how the versions came to be, once for each commit that made any.
    async fn trace_origins(&self, tables: &mut [Listed]) -> Result<()> {
        let mut made = Map::<CommitId, (Arc<Commit>, Vec<&mut Found>)>::new();
        for version in tables.iter_mut().flat_map(|table| &mut table.versions) {
            let Some(place) = version.made() else { continue };
            let (id, commit) = (place.id.clone(), place.commit.clone());
            made.entry(id).or_insert_with(|| (commit, Vec::new())).1.push(version);
        }
        let described = made.into_iter().map(|(id, (commit, versions))| async move {
            if commit.meta_extent.is_some() && own_meta(&commit).is_none() {
                // Another store knows how they came to be. They are no input of this one.
                versions.into_iter().for_each(|version| version.computed = true);
                return Ok(());
            }
            let meta = self.stores().tables().commit_meta_cold(&commit).await?;
            let meta = meta.ok_or_else(|| invalid("a commit does not tell how its tables came to be"))?;
            let node = |version: &Found| version.made().map(|place| place.target.node.clone());
            let computed = |version: &Found| node(version).filter(|node| meta.computed.contains(node));
            let any = versions.iter().any(|version| computed(version).is_some());
            let costs = if any { Some(self.known_costs(&id, &commit).await?) } else { None };
            // A part of the calls does not say what all of them took.
            let costs = costs.filter(|costs| costs.complete);
            for version in versions {
                let node = computed(version);
                version.computed = node.is_some();
                let node = node.and_then(|node| meta.nodes.get(&node));
                version.cost =
                    node.zip(costs.as_ref()).and_then(|(node, costs)| costs.ops.get(&node.op_hash).cloned());
            }
            Ok(())
        });
        stream::iter(described.collect::<Vec<_>>()).buffer_unordered(PARALLEL).try_collect().await
    }
}
