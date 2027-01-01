//! The facts that a plan needs, read in one round and without any payload.
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_core::{Error, Map, Result, Set, digest};
use tl_graph::{NodeId, Schema};
use tl_plan::{DerivedKeys, InputSnapshots, Pinned, ProbeResult, ProbeSpec};
use tl_run::StoreId;
use tl_types::{
    Commit, CompletionProof, Coverage, NodeState, OriginId, Read, RowSource, TableHandle, TableRoot,
    WorkIndex,
};

use super::head::{Head, Resolved, key, port};
use crate::engine::LocalEngine;
use crate::publish::same_stores;
use crate::rows::{TableWriter, source_handle};
use crate::sql::identity;
use tl_tables::{TableStore, Tables};

/// Facts are read under the current head, which keeps what they name alive.
pub(crate) const EPOCH: u64 = 1;
/// Pack scope of everything that commits list.
pub(crate) const SCOPE: &str = "main";

/// Files outside the store whose versions are asked for at once.
const REQUESTS: usize = 16;

/// Tables that a plan reads but does not compute.
#[derive(Default)]
pub(crate) struct Given {
    pub sources: Map<NodeId, TableRoot>,
    /// Those of them that the branch does not have yet, so that nothing else can tell the plan about them.
    pub snapshots: InputSnapshots,
    /// Whose rows these tables have, as far as the branch can name them.
    pub rows: Map<NodeId, RowSource>,
    pub pinned: Map<NodeId, (TableRoot, Schema, Vec<OriginId>)>,
    /// Stores that computed these tables, other than this one.
    pub upstream: Map<NodeId, StoreId>,
}

/// The rows of a table that nobody computed. Its row index alone tells which ones it has.
async fn row_source(tables: &TableStore, node: &NodeId, root: &TableRoot) -> Result<RowSource> {
    let index = if root.rows == 0 { None } else { Some(tables.project(root, &[]).await?) };
    Ok(RowSource { node: node.clone(), rows: root.rows, index })
}

/// The store that a fetched version belongs to, by the hash of its address. The address itself may be a path of this
/// host.
fn upstream(commit: &Commit) -> Option<StoreId> {
    let origin = commit.origin_table.first().filter(|origin| **origin != 0)?;
    Some(StoreId(format!("{origin:016x}")))
}

/// Proof of a table that nobody computed.
pub(crate) fn stated(ports: Map<String, TableHandle>) -> CompletionProof {
    let version = digest("stated-v1", ports.iter().flat_map(|(port, table)| [port, &table.content]));
    let rows = ports.values().map(|table| table.rows).max().unwrap_or_default();
    CompletionProof {
        execution: version.clone(),
        dependencies: ports.values().next().map(|table| table.content.clone()).unwrap_or_default(),
        coverage: Coverage {
            root: version,
            scopes: rows,
            completed: rows,
            order: "input".into(),
            ..Coverage::default()
        },
        available: ports.keys().cloned().collect(),
        ports,
        overrides: false,
        checked_epoch: EPOCH,
    }
}

impl LocalEngine {
    pub(crate) async fn probe(
        &self,
        keys: &DerivedKeys<'_>,
        spec: &ProbeSpec,
        head: &Head,
        accepted: &Map<NodeId, NodeState>,
    ) -> Result<(ProbeResult, Given)> {
        let (mut probe, given) = self.facts(spec, head, accepted).await?;
        keys.bind_closed_inputs(&mut probe)?;
        Ok((probe, given))
    }

    /// The same before anything is known from the graph alone.
    pub(super) async fn facts(
        &self,
        spec: &ProbeSpec,
        head: &Head,
        accepted: &Map<NodeId, NodeState>,
    ) -> Result<(ProbeResult, Given)> {
        let mut probe = ProbeResult { binding: spec.binding.clone(), epoch: EPOCH, ..ProbeResult::default() };
        let mut given = Given::default();
        self.editable(spec, head, &mut probe, &mut given).await?;
        self.external(spec, &mut probe).await?;
        self.versions(spec, head, &mut probe, &mut given).await?;
        for (id, node) in head.meta.nodes.iter().filter(|(id, _)| spec.nodes.contains(*id)) {
            // The current table of an editable source is its own proof.
            probe.certificates.entry(id.clone()).or_insert_with(|| node.result.proof.clone());
            // Refreshed calls that can be undone one by one are not replaced as a whole.
            if let Some(original) = node.original.as_ref().filter(|_| !node.result.proof.overrides) {
                probe.replaced.insert(id.clone(), original.proof.clone());
            }
            if node.op_hash != node.canonical {
                probe.continued.insert(id.clone());
            }
        }
        self.growth(spec, head, &mut probe, &given).await?;
        let proofs = accepted.iter().map(|(id, node)| (id.clone(), node.result.proof.clone()));
        probe.accepted = proofs.filter(|(id, _)| spec.nodes.contains(id)).collect();
        Ok((probe, given))
    }

    async fn editable(
        &self,
        spec: &ProbeSpec,
        head: &Head,
        probe: &mut ProbeResult,
        given: &mut Given,
    ) -> Result<()> {
        let tables = self.tables_of(&head.commit);
        for (id, schema) in &spec.editable {
            let known = head.commit.tables.get(&key(id, ""));
            let root = match known {
                Some(root) => root.clone(),
                // The first use of a source finds it empty. Such a table is all in its root, so a plan writes
                // nothing to the store.
                None => TableWriter::new(&tables, SCOPE, schema, "").finish().await?.root,
            };
            let handle = source_handle(&root, schema.len())?;
            given.rows.insert(id.clone(), row_source(&tables, id, &root).await?);
            probe.certificates.insert(id.clone(), stated(Map::from([(String::new(), handle.clone())])));
            match known {
                Some(_) => drop(probe.sources.insert(id.clone(), handle)),
                None => drop(given.snapshots.insert(id.clone(), handle)),
            }
            given.sources.insert(id.clone(), root);
        }
        Ok(())
    }

    /// The new rows of sources that only grew since an operation read them. After any other edit the plan counts all
    /// of its calls, and the run finds the ones that stay.
    async fn growth(
        &self,
        spec: &ProbeSpec,
        head: &Head,
        probe: &mut ProbeResult,
        given: &Given,
    ) -> Result<()> {
        let tables = self.tables_of(&head.commit);
        for (id, node) in head.meta.nodes.iter().filter(|(id, _)| spec.nodes.contains(*id)) {
            for (target, Read { table: before, index, .. }) in &node.reads {
                let now = probe.sources.get(&target.node).filter(|now| {
                    now.content != before.content && now.rows > before.rows && now.blocks > before.blocks
                });
                let current = given.rows.get(&target.node).and_then(|source| source.index.as_ref());
                let Some(((now, old), new)) = now.zip(index.as_ref()).zip(current) else { continue };
                let changes = tables.diff_tables(old, new).await?;
                if changes.removed_rows > 0
                    || changes.redrawn_blocks > 0
                    || changes.added_rows != now.rows - before.rows
                {
                    continue;
                }
                let work = WorkIndex {
                    root: digest("growth-v1", [before.content.as_str(), now.content.as_str()]),
                    units: now.blocks - before.blocks,
                    rows: changes.added_rows,
                    generation: EPOCH,
                };
                probe.accumulated.insert(id.clone(), (target.node.clone(), before.clone(), work));
                break;
            }
        }
        Ok(())
    }

    /// Files outside the store, by what their current versions are.
    async fn external(&self, spec: &ProbeSpec, probe: &mut ProbeResult) -> Result<()> {
        let tables = self.stores().tables();
        let uris: Set<_> = spec.external.values().map(|source| source.uri.clone()).collect();
        let ask = |uri: String| {
            let inputs = tables.inputs();
            async move { Ok::<_, Error>((inputs.version(&uri).await?, uri)) }
        };
        let mut versions = stream::iter(uris.into_iter().map(ask)).buffer_unordered(REQUESTS);
        while let Some((version, uri)) = versions.try_next().await? {
            probe.external_etags.insert(uri, version);
        }
        for (id, source) in &spec.external {
            let token = &probe.external_etags[&source.uri];
            let provider = token.provider_gen.as_deref().unwrap_or_default();
            let parts = [&source.schema_hash, &source.format, &source.uri, &token.etag].map(String::as_str);
            let version = digest("external-v1", parts.into_iter().chain([provider]));
            probe.external_versions.insert(id.clone(), version);
        }
        Ok(())
    }

    async fn versions(
        &self,
        spec: &ProbeSpec,
        head: &Head,
        probe: &mut ProbeResult,
        given: &mut Given,
    ) -> Result<()> {
        for (id, (source, reference)) in &spec.versions {
            // `bind_references` checked what the source named, and left the commit behind it.
            if reference.len() != 64 {
                return Err(Error::PlanStale);
            }
            let Resolved { id: commit_id, commit, .. } = self.resolve(reference).await?;
            if let Some(store) = upstream(&commit) {
                given.upstream.insert(id.clone(), store);
            }
            let tables = self.tables_of(&commit);
            let commit_nodes = self.meta(&commit).await?.nodes;
            let (mut handles, mut schemas) = (Map::new(), Map::new());
            for (target, root) in commit.tables.iter().filter(|(target, _)| target.node == source.node) {
                let gone = || Error::VersionGone(format!("@{reference} does not record its columns"));
                let schema = commit.schemas.get(target).cloned().ok_or_else(gone)?;
                handles.insert(port(target), source_handle(root, schema.len())?);
                if target.port == source.port {
                    // Its row index names other stores than the branch does, if their origin tables differ.
                    if same_stores(&commit.origin_table, &head.commit.origin_table) {
                        let own = row_source(&tables, &target.node, root).await?;
                        let computed = commit_nodes.get(&target.node);
                        given.rows.insert(id.clone(), identity(&own, computed).clone());
                    }
                    let pin = (root.clone(), schema.clone(), commit.origin_table.clone());
                    given.pinned.insert(id.clone(), pin);
                }
                schemas.insert(port(target), schema);
            }
            if !given.pinned.contains_key(id) {
                return Err(Error::VersionGone(format!("this table does not exist at @{reference}")));
            }
            let pinned = Pinned { commit: commit_id, proof: stated(handles), schemas };
            probe.versions.insert(id.clone(), pinned);
        }
        Ok(())
    }
}
