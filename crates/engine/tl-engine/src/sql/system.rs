//! The 13 system tables. Runs left four of them behind, and the others are computed for each query.
use std::sync::Arc;

use futures_util::{StreamExt, TryStreamExt};
use tl_core::{Result, Set, runtime};
use tl_graph::{OpKind, OpNode, OpSource};
use tl_refs::{RefKeys, RefListEntry, RefsBackend};
use tl_tables::{CommitRef, HeadRef, PinKind, PinRef, decode_cbor, table_version};
use tl_types::{Commit, PeerInfo, TargetKey};

use super::history::{PAGE, persisted, projected};
use super::schema::{
    EdgeRow, NodeRow, OpRow, PinRow, ProjectRow, RefRow, SystemRow, TableRow, Time, WorkerRow,
};
use super::{Relation, Snapshot, View};
use crate::engine::LocalEngine;
use crate::plan::{Head, label};

pub(crate) fn decode<T: serde::de::DeserializeOwned>(entry: &RefListEntry) -> Result<T> {
    let body = entry.state.body.as_deref().ok_or_else(|| runtime("a listed ref is gone"))?;
    decode_cbor(body).map_err(|error| error.context(&entry.key))
}

pub(super) fn json(value: &impl serde::Serialize) -> Result<String> {
    serde_json::to_string(value).map_err(runtime)
}

/// Text that is not empty.
pub(crate) fn known(text: &str) -> Option<String> {
    (!text.is_empty()).then(|| text.to_owned())
}

fn kind(op: &OpNode) -> &'static str {
    match &op.kind {
        OpKind::Input(_) => "input",
        OpKind::Compute { .. } => "compute",
        OpKind::Sql(_) => "sql",
        OpKind::Union => "union",
        OpKind::Loop { .. } => "loop",
    }
}

fn memory<R: SystemRow>(rows: &[R]) -> Result<Relation> {
    Ok(Relation::Memory(vec![R::batch(rows)?].into()))
}

/// The last part of the key of a ref.
fn name<'a>(entry: &'a RefListEntry, prefix: &str) -> &'a str {
    entry.key.strip_prefix(prefix).unwrap_or(&entry.key)
}

fn branch(entry: &RefListEntry) -> Result<RefRow> {
    Ok(RefRow {
        name: name(entry, RefKeys::heads()).into(),
        kind: "branch".into(),
        commit_id: decode::<HeadRef>(entry)?.head,
        updated_at: Time(entry.modified_ms),
    })
}

fn tag(entry: &RefListEntry) -> Result<RefRow> {
    Ok(RefRow {
        name: name(entry, RefKeys::tags()).into(),
        kind: "tag".into(),
        commit_id: Some(decode::<CommitRef>(entry)?.commit),
        updated_at: Time(entry.modified_ms),
    })
}

fn pin(entry: &RefListEntry) -> Result<PinRow> {
    let pin: PinRef = decode(entry)?;
    let kind = match pin.kind {
        PinKind::Commit => "commit",
        PinKind::Table => "table",
        PinKind::Column => "column",
    };
    Ok(PinRow {
        id: name(entry, RefKeys::pins()).into(),
        kind: kind.into(),
        label: pin.label,
        lineage_hash: pin.lineage_hash,
        snapshot_hash: Some(pin.snapshot_hash.unwrap_or(pin.commit)),
        created_at: Time(entry.modified_ms),
    })
}

fn worker(entry: &RefListEntry) -> Result<WorkerRow> {
    let peer: PeerInfo = decode(entry)?;
    Ok(WorkerRow {
        id: peer.peer_id,
        addr: peer.addr,
        region: peer.region,
        labels: json(&peer.labels)?,
        cpu_millis: peer.cpu_millis.into(),
        ram_bytes: peer.ram_bytes,
        gpu_millis: peer.gpu_millis.into(),
        vram_bytes: peer.vram_bytes,
        free_disk_bytes: peer.free_disk_bytes,
        heartbeat: Time(peer.heartbeat_ms),
    })
}

/// How the refs below a prefix become rows.
type Listing<R> = (&'static str, fn(&RefListEntry) -> Result<R>);

impl LocalEngine {
    pub(super) async fn system(&self, table: &str, at: &Snapshot) -> Result<Relation> {
        match table {
            _ if persisted(table) => Ok(self.left_by_runs(table, at)),
            "refs" => Ok(self.refs_table(vec![(RefKeys::heads(), branch), (RefKeys::tags(), tag)])),
            "pins" => Ok(self.refs_table(vec![(RefKeys::pins(), pin)])),
            "workers" => Ok(self.refs_table(vec![(RefKeys::peers(), worker)])),
            "versions" => Ok(self.history_of(at)),
            "tables" => memory(&at.views.iter().map(|view| table_row(at, view)).collect::<Result<Vec<_>>>()?),
            "projects" => memory(&[ProjectRow {
                id: self.config().store_id.0.clone(),
                name: self.config().store_id.0.clone(),
                current: true,
                refs_backend: match self.config().refs_backend {
                    RefsBackend::Object => "object".into(),
                    RefsBackend::Postgres => "postgres".into(),
                },
            }]),
            _ => self.source_table(table, at).await,
        }
    }

    /// One row for each live ref.
    fn refs_table<R: SystemRow + Send + 'static>(&self, listings: Vec<Listing<R>>) -> Relation {
        let engine = self.clone();
        Relation::Live(Arc::new(move |columns| {
            let rows = listings.iter().map(|(prefix, row)| {
                let row = *row;
                engine.listed(*prefix).map(move |entry| row(&entry?))
            });
            let rows = futures_util::stream::iter(rows.collect::<Vec<_>>()).flatten();
            let pages = rows.try_chunks(PAGE).map(|rows| R::batch(&rows.map_err(|failed| failed.1)?));
            projected(Box::pin(pages), columns)
        }))
    }

    /// `ops`, `edges` and `nodes`: the source of a version.
    async fn source_table(&self, table: &str, at: &Snapshot) -> Result<Relation> {
        let empty = at.commit.git.run_id.is_empty();
        let head = Head { id: at.id.clone(), commit: at.commit.clone(), ..Head::default() };
        let source = if empty { None } else { Some(self.earlier(&head).await?) };
        let graph = source.as_ref().map(|source| &source.graph.nodes);
        let nodes = graph.into_iter().flatten();
        match table {
            "nodes" => {
                let proofs = self.meta(&at.commit).await?.nodes;
                let row = |(id, op): (&tl_graph::NodeId, &OpNode)| {
                    let stored = op
                        .outputs
                        .keys()
                        .filter_map(|port| at.commit.tables.get(&crate::plan::key(id, port)));
                    let rows = stored.map(|root| root.rows).max();
                    let state = match rows {
                        _ if at.commit.auto_drops.iter().any(|drop| drop.node == *id) => "dropped",
                        None => "missing",
                        Some(_) if proofs.get(id).is_some_and(|node| node.op_hash != op.op_hash) => "stale",
                        Some(_) => "stored",
                    };
                    let named = source.as_ref().map(|s| label(&s.names, id, op.outputs.keys().cloned()));
                    NodeRow {
                        id: id.0.clone(),
                        name: named.unwrap_or_default(),
                        kind: kind(op).into(),
                        op_hash: op.op_hash.clone(),
                        persist: op.persist.as_str().into(),
                        state: state.into(),
                        rows,
                    }
                };
                memory(&nodes.map(row).collect::<Vec<_>>())
            }
            "edges" => {
                let row = |(id, op): (&tl_graph::NodeId, &OpNode)| {
                    let edge = |(slot, input): (&String, &tl_graph::InputRef)| EdgeRow {
                        source: input.node.0.clone(),
                        source_port: input.port.clone(),
                        target: id.0.clone(),
                        slot: slot.clone(),
                    };
                    op.inputs.iter().map(edge).collect::<Vec<_>>()
                };
                memory(&nodes.flat_map(row).collect::<Vec<_>>())
            }
            _ => {
                let Some(source) = &source else { return memory::<OpRow>(&[]) };
                // Every module that imports a function has a name for it. The function counts once, by the
                // name of its own source.
                let imported =
                    |name: &str| name.rsplit_once(':').is_some_and(|(file, _)| file.ends_with(".tlane"));
                let names = &source.names;
                let (aliases, own): (Vec<_>, Vec<_>) = names.ops.iter().partition(|(name, _)| imported(name));
                let (mut seen, mut rows) = (Set::new(), Vec::new());
                for (name, nodes) in own.into_iter().chain(aliases) {
                    for op in nodes.iter().filter_map(|id| source.graph.nodes.get(id)) {
                        if seen.insert(&op.op_hash) {
                            let code = names.implementations.get(&op.op_hash);
                            rows.extend(op_rows(name, op, code, &at.commit)?);
                        }
                    }
                }
                memory(&rows)
            }
        }
    }
}

/// An executable, and the one whose results it continues.
fn op_rows(name: &str, op: &OpNode, source: Option<&OpSource>, commit: &Commit) -> Result<Vec<OpRow>> {
    let (init, args) = match &op.kind {
        OpKind::Compute { call, .. } => (Some(json(&call.constructor)?), Some(json(&call.args)?)),
        _ => (None, None),
    };
    let base = commit.keep_map.get(&op.op_hash);
    let own = OpRow {
        name: name.into(),
        hash: op.op_hash.clone(),
        code_hash: source.map(|source| source.code_hash.clone()),
        packages: source.map(|source| json(&source.packages)).transpose()?,
        reaches: source.map(|source| json(&source.reaches)).transpose()?,
        init,
        args,
        doc: source.and_then(|source| source.doc.clone()),
        current: true,
        keeps: base.cloned(),
    };
    let kept = base.map(|base| OpRow { name: name.into(), hash: base.clone(), ..OpRow::default() });
    Ok(std::iter::once(own).chain(kept).collect())
}

fn table_row(at: &Snapshot, (name, view): (&String, &View)) -> Result<TableRow> {
    let TargetKey { node, port } = &view.row;
    let gone = || runtime(format!("{name} has no rows in this version"));
    let root = at.commit.tables.get(&view.row).ok_or_else(gone)?;
    let columns: Vec<_> = view.columns.iter().map(|(field, ..)| &field.name).collect();
    Ok(TableRow {
        name: name.clone(),
        node: node.0.clone(),
        port: port.clone(),
        rows: root.rows,
        columns: json(&columns)?,
        version: table_version(root)?,
    })
}
