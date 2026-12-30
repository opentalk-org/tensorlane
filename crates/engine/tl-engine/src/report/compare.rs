//! What two versions have different: source, operations, results, and what those took.
use serde::Serialize;
use tl_api::{Change, Permission};
use tl_core::{Hash, Map, Result, Set};
use tl_graph::NodeId;
use tl_plan::CostHistory;
use tl_run::{Caller, CommitId};
use tl_tables::{Tables, table_version};
use tl_types::{Commit, CommitMeta, TargetKey};

use crate::access::{self, Access};
use crate::engine::LocalEngine;
use crate::plan::{Resolved, port};
use crate::publish::same_stores;
use crate::rows::source_handle;

/// A result on one side of a comparison. Its bytes are those of its columns, overlays and blobs in this store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct OutputSize {
    pub version: Hash,
    pub rows: u64,
    pub blocks: u64,
    pub bytes: u64,
}

/// A result that differs. New code gives a table another ID, so the two sides may only have the name in common.
/// The counts of blocks and rows are only known for two versions of one ID.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct OutputChange {
    pub names: Vec<String>,
    /// ID in the newer version that has it, as in every change.
    pub lineage: String,
    pub port: String,
    pub before: Option<OutputSize>,
    pub after: Option<OutputSize>,
    pub added_blocks: Option<u64>,
    pub removed_blocks: Option<u64>,
    /// Blocks of both that have other refreshed or edited rows.
    pub redrawn_blocks: Option<u64>,
    pub added_rows: Option<u64>,
    pub removed_rows: Option<u64>,
    pub changed_columns: Vec<String>,
}

/// Two versions. `changes` has what clients show of it, and `outputs` more about each result in there.
#[derive(Debug)]
pub struct CommitComparison {
    pub from: CommitId,
    pub to: CommitId,
    pub changes: Vec<Change>,
    pub outputs: Vec<OutputChange>,
}

/// One version, limited to what the caller sees.
struct Side {
    id: CommitId,
    commit: Commit,
    meta: CommitMeta,
    names: Map<TargetKey, Vec<String>>,
    nodes: Set<NodeId>,
    costs: Map<Hash, CostHistory>,
}

impl Side {
    fn cost(&self, node: &NodeId) -> Option<&CostHistory> {
        self.costs.get(&self.meta.nodes.get(node).filter(|_| self.nodes.contains(node))?.op_hash)
    }

    fn code(&self, node: &NodeId) -> Option<&Hash> {
        self.meta.nodes.get(node).filter(|_| self.nodes.contains(node)).map(|node| &node.op_hash)
    }
}

/// The same thing before and after, if it was there.
type Pair<'a, T> = [Option<&'a T>; 2];

/// Everything in either version. `moved` has the old ID of what got a new one.
fn pairs<'a, T: Ord>(
    before: impl Iterator<Item = &'a T>,
    after: impl Iterator<Item = &'a T>,
    moved: &Map<&'a T, &'a T>,
) -> Vec<Pair<'a, T>> {
    let mut left: Set<_> = before.collect();
    let mut found = Vec::new();
    for new in after {
        let old = moved.get(new).copied().unwrap_or(new);
        found.push([left.take(old), Some(new)]);
    }
    found.extend(left.into_iter().map(|old| [Some(old), None]));
    found
}

/// Tables that only one version has, by name. Several tables behind one name cannot be told apart.
fn named<'a>(side: &'a Side, other: &Side) -> Map<&'a str, Option<&'a TargetKey>> {
    let mut found = Map::new();
    for (target, names) in side.names.iter().filter(|(target, _)| !other.names.contains_key(*target)) {
        for name in names {
            found.entry(name.as_str()).and_modify(|known| *known = None).or_insert(Some(target));
        }
    }
    found
}

/// The old ID of each table that got another one with its new code.
fn moved<'a>(before: &'a Side, after: &'a Side) -> Map<&'a TargetKey, &'a TargetKey> {
    let (gone, mut used) = (named(before, after), Set::new());
    let mut found = Map::new();
    for (name, new) in named(after, before) {
        if let (Some(new), Some(Some(old))) = (new, gone.get(name))
            && !found.contains_key(new)
            && used.insert(*old)
        {
            found.insert(new, *old);
        }
    }
    found
}

/// The same for operations. One that both versions have is only itself.
fn moved_nodes<'a>(
    tables: &Map<&'a TargetKey, &'a TargetKey>,
    before: &Side,
    after: &Side,
) -> Map<&'a NodeId, &'a NodeId> {
    let (mut found, mut used) = (Map::new(), Set::new());
    for (new, old) in tables.iter().map(|(new, old)| (&new.node, &old.node)) {
        let fresh = !before.nodes.contains(new) && !after.nodes.contains(old);
        if fresh && !found.contains_key(new) && used.insert(old) {
            found.insert(new, old);
        }
    }
    found
}

impl LocalEngine {
    /// Compare two versions, by what the caller sees of them. Only one who sees every table gets the source.
    pub async fn compare_commits(&self, caller: &Caller, from: &str, to: &str) -> Result<CommitComparison> {
        let access = access::enter(&self.config().store_id, caller, Permission::Read)?;
        let (before, after) = tokio::try_join!(self.side(&access, from), self.side(&access, to))?;
        let mut changes = Vec::new();
        if access.sees_all() && before.commit.git.git_sha != after.commit.git.git_sha {
            changes.extend(
                self.source_lines(&before.commit, &after.commit).await?.into_iter().map(Change::Source),
            );
        }
        let moved = moved(&before, &after);
        let nodes = pairs(before.nodes.iter(), after.nodes.iter(), &moved_nodes(&moved, &before, &after));
        for [old, new] in &nodes {
            let Some(node) = new.or(*old) else { continue };
            let codes = [old.and_then(|node| before.code(node)), new.and_then(|node| after.code(node))];
            if codes[0] != codes[1] {
                let [before, after] = codes.map(|code| code.cloned());
                changes.push(Change::Operation { lineage: node.0.clone(), before, after });
            }
        }
        let mut outputs = Vec::new();
        for pair in pairs(before.names.keys(), after.names.keys(), &moved) {
            if let Some(change) = self.output(pair, &before, &after).await? {
                changes.push(Change::Output {
                    lineage: change.lineage.clone(),
                    port: change.port.clone(),
                    block: None,
                    before: change.before.as_ref().map(|size| size.version.clone()),
                    after: change.after.as_ref().map(|size| size.version.clone()),
                });
                outputs.push(change);
            }
        }
        for [old, new] in nodes {
            let Some(node) = new.or(old) else { continue };
            let costs = [old.and_then(|node| before.cost(node)), new.and_then(|node| after.cost(node))];
            if costs[0] != costs[1] {
                let samples = costs.map(|cost| cost.map(|cost| cost.sample));
                changes.push(Change::Metrics {
                    lineage: node.0.clone(),
                    rows: samples.map(|sample| Some(sample?.rows)),
                    // Rows without any bytes were not measured.
                    bytes: samples.map(|sample| {
                        sample
                            .filter(|sample| sample.bytes > 0 || sample.rows == 0)
                            .map(|sample| sample.bytes)
                    }),
                    worker_s: samples.map(|sample| Some(sample?.worker_s)),
                    usd: costs.map(|cost| self.usd(cost?)),
                });
            }
        }
        Ok(CommitComparison { from: before.id, to: after.id, changes, outputs })
    }

    /// What the workers of some work cost, if the store has a price for them.
    pub(super) fn usd(&self, cost: &CostHistory) -> Option<f64> {
        let price = self.services().pricing.store_pricing.as_ref()?;
        Some(price.resolve(None, &cost.placements).worker_usd_per_s * cost.sample.worker_s)
    }

    async fn side(&self, access: &Access<'_>, reference: &str) -> Result<Side> {
        let Resolved { id, commit, .. } = self.resolve_for(access, reference).await?;
        let meta = self.meta(&commit).await?;
        let mut names = Map::<TargetKey, Vec<String>>::new();
        for (name, view) in self.views(&commit).await?.into_iter().filter(|(name, _)| access.sees(name)) {
            for source in view.sources() {
                let known = names.entry(source.clone()).or_default();
                if known.last() != Some(&name) {
                    known.push(name.clone());
                }
            }
        }
        if access.sees_all() {
            for target in commit.tables.keys() {
                names.entry(target.clone()).or_default();
            }
        }
        let nodes = match access.sees_all() {
            true => meta.nodes.keys().cloned().collect(),
            false => names.keys().map(|target| target.node.clone()).collect(),
        };
        let costs = self.known_costs(&id, &commit).await?;
        // A part of the calls does not say what all of them took.
        let costs = if costs.complete { costs.ops.clone() } else { Map::new() };
        Ok(Side { id, commit, meta, names, nodes, costs })
    }

    /// The lines of a source diff, or one that names both revisions if no archive has them.
    async fn source_lines(&self, before: &Commit, after: &Commit) -> Result<Vec<String>> {
        if let Some(archive) = &self.services().archive
            && let Some(lines) = archive.diff(&before.git, &after.git).await?
        {
            return Ok(lines);
        }
        let name = |commit: &Commit| match commit.git.git_sha.as_str() {
            "" => "unknown".to_owned(),
            sha => sha.to_owned(),
        };
        Ok(vec![format!("source {} -> {}", name(before), name(after))])
    }

    async fn size(&self, target: Option<&TargetKey>, side: &Side) -> Result<Option<OutputSize>> {
        let Some(target) = target else { return Ok(None) };
        let Some(root) = side.commit.tables.get(target) else { return Ok(None) };
        let blocks = match side.meta.nodes.get(&target.node) {
            Some(node) => node.result.proof.ports.get(&port(target)).map(|handle| handle.blocks),
            None => None,
        };
        let width = side.commit.schemas.get(target).map_or(0, Vec::len);
        let blocks =
            blocks.map_or_else(|| Ok(source_handle(root, width)?.blocks), Ok::<_, tl_core::Error>)?;
        let bytes = self.tables_of(&side.commit).stored_bytes(root).await?;
        Ok(Some(OutputSize { version: table_version(root)?, rows: root.rows, blocks, bytes }))
    }

    async fn output(
        &self,
        [old, new]: Pair<'_, TargetKey>,
        before: &Side,
        after: &Side,
    ) -> Result<Option<OutputChange>> {
        let Some(target) = new.or(old) else { return Ok(None) };
        let roots = [(old, before), (new, after)].map(|(target, side)| side.commit.tables.get(target?));
        if roots[0] == roots[1] {
            return Ok(None);
        }
        let same = old == new;
        let (old, new) = tokio::try_join!(self.size(old, before), self.size(new, after))?;
        let names = after.names.get(target).or_else(|| before.names.get(target));
        let mut change = OutputChange {
            names: names.cloned().unwrap_or_default(),
            lineage: target.node.0.clone(),
            port: port(target),
            before: old,
            after: new,
            added_blocks: None,
            removed_blocks: None,
            redrawn_blocks: None,
            added_rows: None,
            removed_rows: None,
            changed_columns: Vec::new(),
        };
        let schemas = [before, after].map(|side| side.commit.schemas.get(target));
        if let [Some(old), Some(new)] = roots
            && same
            && schemas[0] == schemas[1]
            && same_stores(&before.commit.origin_table, &after.commit.origin_table)
        {
            let diff = self.tables_of(&after.commit).diff_tables(old, new).await?;
            change.added_blocks = Some(diff.added_blocks);
            change.removed_blocks = Some(diff.removed_blocks);
            change.redrawn_blocks = Some(diff.redrawn_blocks);
            change.added_rows = Some(diff.added_rows);
            change.removed_rows = Some(diff.removed_rows);
            let name = |column: &usize| Some(schemas[1]?.get(*column)?.name.clone());
            change.changed_columns = diff.changed_columns.iter().filter_map(name).collect();
        }
        Ok(Some(change))
    }
}
