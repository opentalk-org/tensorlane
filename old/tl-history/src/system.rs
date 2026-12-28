//! Project-scoped metadata scans. No transaction spans a consumer poll.
//! Reject a changed catalog before mixing two versions in one result.
mod calls;
mod operations;
mod workers;
pub(super) type Operations = Map<String, operations::Details>;

#[derive(Default)]
pub(super) struct Context {
    pub pins: Set<String>,
    pub operations: Arc<Operations>,
    pub workers: Arc<Map<String, tl_run::NodeCapacity>>,
    pub(super) pages: Vec<(String, String)>,
}

impl Context {
    pub(crate) fn detail(&mut self, tx: &dyn Transaction) -> Result<Option<RecordBatch>> {
        let Some((job, hash)) = self.pages.pop() else { return Ok(None) };
        let page = tl_owner::CallHistory::read(tx, &job, &hash)?;
        if let Some(key) = &page.previous {
            self.pages.push((job, key.clone()));
        }
        calls::page(&page).map(Some)
    }
}
use crate::{
    commits::Commit,
    history::History,
    proofs::Certificate,
    reads::{Fence, Transaction, offline::dependencies::authorize_origin, query::QueryAccess},
};
use arrow_array::{ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::DataType;
use std::sync::Arc;
use tl_core::{Error, Map, Result, Set, runtime};
use tl_db::Relation;
use tl_graph::{Field, Schema, TypeSpec};
use tl_owner::{Branch, PinEntry};

pub(super) fn relation(name: &str) -> Option<Relation> {
    Some(match name {
        "projects" => Relation::Authority,
        "refs" => Relation::Branch,
        "pins" => Relation::Pin,
        "versions" | "jobs" | "errors" | "workers" | "calls" | "logs" => Relation::Commit,
        "nodes" | "edges" | "tables" | "ops" => Relation::Page,
        _ => return None,
    })
}

type SystemInputs = Map<String, (String, Schema)>;

impl<S> History<'_, S> {
    /// Only the owner can issue catalog grants. A worker cannot extend
    /// its own assignment by passing an arbitrary system name to scan.
    pub fn grant_system(
        self,
        access: &mut QueryAccess<S>,
        names: Vec<&str>,
        inspection_branch: Option<&str>,
    ) -> Result<(String, SystemInputs)> {
        if access.inspection.is_some() || !Arc::ptr_eq(self.owner.readers(), access.store.readers()) {
            return Err(Error::PermissionDenied("incompatible catalog grant".into()));
        }
        let snapshot = &access._snapshot;
        let mut inputs = Map::new();
        self.owner.read(|tx, f| {
            snapshot.check(f)?;
            for name in names {
                if relation(name).is_none() {
                    continue;
                }
                let mut schema = Vec::new();
                // Derive names and types from the same Arrow builder as the scan.
                for field in batch(tx, f, name, &[], None, &mut Context::default())?.schema_ref().fields() {
                    let ty = match field.data_type() {
                        DataType::Utf8 => TypeSpec::Str,
                        DataType::Int64 => TypeSpec::Int,
                        DataType::Float64 => TypeSpec::Float,
                        DataType::Boolean => TypeSpec::Bool,
                        _ => return Err(Error::PlanStale),
                    };
                    schema.push(Field::new(field.name(), TypeSpec::Nullable(Box::new(ty))));
                }
                // An inspection reads one commit. Its own metadata pages
                // (nodes, edges, tables, ops) are scanned from that commit, so
                // they stay inside the inspected history; so do its branch's
                // errors. Project-wide tables need an unpinned query.
                let root = match inspection_branch {
                    None => format!("catalog/{name}"),
                    Some(branch) if name == "errors" && snapshot.base.destination.is_some() => {
                        format!("catalog/errors/{branch}")
                    }
                    Some(_)
                        if relation(name) == Some(Relation::Page) && snapshot.base.destination.is_some() =>
                    {
                        format!("catalog/{name}")
                    }
                    Some(_) => return Err(Error::PermissionDenied("outside inspected history".into())),
                };
                inputs.insert(name.to_owned(), (root, schema));
            }
            Ok(())
        })?;
        access.roots.extend(inputs.values().map(|(root, _)| root.clone()));
        Ok((format!("catalog/{}/{}", snapshot.base.owner_term, snapshot.revision), inputs))
    }
}

fn strings(values: impl Iterator<Item = Option<impl AsRef<str>>>) -> ArrayRef {
    Arc::new(StringArray::from_iter(values))
}

fn counts(values: impl Iterator<Item = u64>) -> Result<ArrayRef> {
    let values = values.map(|v| i64::try_from(v).map_err(runtime)).collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Int64Array::from(values)))
}

pub(super) fn batch(
    tx: &dyn Transaction,
    f: &Fence,
    name: &str,
    keys: &[String],
    scope: Option<(&str, &Option<String>)>,
    context: &mut Context,
) -> Result<RecordBatch> {
    let fields = match name {
        "projects" => vec![
            ("id", strings(keys.iter().filter(|k| *k == "owner").map(|_| Some(&f.id().0)))),
            ("owner_term", counts(keys.iter().filter(|k| *k == "owner").map(|_| f.term()))?),
        ],
        "refs" => {
            let mut rows = Vec::new();
            for key in keys {
                let branch: Branch = tx.get(Relation::Branch, key)?.ok_or(Error::PlanStale)?;
                if let Some(id) = branch.commit {
                    rows.push((key, id, branch.updated_at));
                }
            }
            vec![
                ("name", strings(rows.iter().map(|r| Some(r.0)))),
                (
                    "kind",
                    strings(
                        rows.iter()
                            .map(|r| Some(if r.0.starts_with("failed/") { "failed" } else { "branch" })),
                    ),
                ),
                ("commit_id", strings(rows.iter().map(|r| Some(&r.1)))),
                ("updated_at", counts(rows.iter().map(|r| r.2))?),
            ]
        }
        "pins" => {
            let pins = keys
                .iter()
                .map(|id| tx.get(Relation::Pin, id)?.ok_or(Error::PlanStale))
                .collect::<Result<Vec<PinEntry>>>()?;
            vec![
                ("id", strings(pins.iter().map(|p| Some(&p.id)))),
                ("kind", strings(pins.iter().map(|p| Some(p.kind())))),
                ("label", strings(pins.iter().map(|p| Some(&p.path)))),
                ("lineage_hash", strings(pins.iter().map(|p| p.lineage.as_ref().map(|l| &l.0)))),
                ("snapshot_hash", strings(pins.iter().map(|p| p.snapshot_hash.as_ref()))),
                ("created_at", counts(pins.iter().map(|p| p.created_at))?),
                ("commit_id", strings(pins.iter().map(|p| Some(&p.commit)))),
            ]
        }
        "nodes" | "edges" | "tables" | "ops" => {
            let mut nodes = Vec::new();
            for key in keys {
                let entry = crate::commits::Entry::load(tx, key)?;
                authorize_origin(tx, &entry.node)?;
                nodes.push(entry);
            }
            match name {
                "nodes" => vec![
                    ("id", strings(nodes.iter().map(|n| Some(&n.node.lineage_hash)))),
                    ("op_hash", strings(nodes.iter().map(|n| Some(&n.node.canonical_op_hash)))),
                    ("snapshot_hash", strings(nodes.iter().map(|n| Some(&n.node.snapshot_hash)))),
                    ("execution", strings(nodes.iter().map(|n| n.node.execution.as_ref()))),
                    ("origin_store", strings(nodes.iter().map(|n| Some(&n.node.origin.as_ref()?.store.0)))),
                    ("origin_commit", strings(nodes.iter().map(|n| Some(&n.node.origin.as_ref()?.commit)))),
                ],
                "ops" => operations::rows(&nodes, &context.operations),
                "tables" => {
                    let tables = nodes
                        .iter()
                        .flat_map(|n| {
                            n.node.tables.iter().filter_map(|(port, table)| {
                                Some((&n.node.lineage_hash, port, table.root.as_ref()?))
                            })
                        })
                        .collect::<Vec<_>>();
                    vec![
                        ("node", strings(tables.iter().map(|r| Some(r.0)))),
                        ("port", strings(tables.iter().map(|r| Some(r.1)))),
                        ("content", strings(tables.iter().map(|r| Some(&r.2.content)))),
                        ("rows", counts(tables.iter().map(|r| r.2.rows))?),
                        ("blocks", counts(tables.iter().map(|r| r.2.blocks))?),
                    ]
                }
                _ => {
                    let mut edges = Vec::new();
                    for entry in &nodes {
                        let node = &entry.node;
                        let id = tl_graph::LineageId(node.lineage_hash.clone());
                        let proof = Certificate::load(tx, f, &id, node)?;
                        for (slot, (source, _)) in proof.inputs.into_iter().flatten() {
                            edges.push((&node.lineage_hash, slot, source));
                        }
                    }
                    vec![
                        ("node", strings(edges.iter().map(|e| Some(e.0)))),
                        ("slot", strings(edges.iter().map(|e| Some(&e.1)))),
                        ("source", strings(edges.iter().map(|e| Some(&e.2.node.0)))),
                        ("port", strings(edges.iter().map(|e| e.2.port.as_ref()))),
                        (
                            "ordinal",
                            Arc::new(Int64Array::from_iter(
                                edges.iter().map(|e| e.2.column.map(|i| i as i64)),
                            )),
                        ),
                    ]
                }
            }
        }
        _ => {
            let mut rows = Vec::new();
            let mut logs = Vec::new();
            for key in keys {
                let revision = Commit::load(tx, key)?;
                let log_root = revision.logs.clone();
                // Jobs expose the op snapshot of their own targets and executed
                // nodes only, never carried-forward sibling graphs.
                let mut row = if name == "jobs" {
                    let header = &revision.header;
                    let own = header.metrics.keys().chain(header.targets.iter().map(|t| &t.node));
                    let own = own.cloned().collect();
                    revision.manifest(tx, Some(&own))?
                } else {
                    revision.header
                };
                if let Some((branch, parent)) = scope {
                    // Inspection follows retained failures only. The durable run
                    // outcome may still exist after the failed reference expires.
                    if row.branch != branch
                        || &row.parent != parent
                        || !matches!(row.status.as_str(), "failed" | "partial" | "cancelled")
                    {
                        continue;
                    }
                    let id = &row.git.run_id;
                    let head = f.head(tx, &format!("failed/{id}"))?;
                    if head.expected.as_ref() != Some(key)
                        || tl_owner::load_run(tx, id)?.head.authorization != head.authorization
                    {
                        continue;
                    }
                }
                if name == "versions" || row.status != "edit" {
                    if name == "calls"
                        && let Some(key) = row.stats.as_ref().and_then(|s| s.call_history.previous.as_ref())
                    {
                        context.pages.push((row.git.run_id.clone(), key.clone()));
                        row.metrics.retain(|_, m| m.call.is_some());
                    }
                    if name == "logs"
                        && let Some(root) = log_root
                    {
                        let records: Map<tl_graph::NodeId, Vec<tl_work::LogLine>> =
                            tl_owner::load_record(tx, &root)?;
                        for (op, records) in records {
                            for line in records {
                                logs.push((rows.len(), op.0.clone(), line));
                            }
                        }
                    }
                    rows.push(row);
                }
            }
            match name {
                "versions" => vec![
                    ("commit_id", strings(rows.iter().map(|r| Some(&r.id)))),
                    ("parent", strings(rows.iter().map(|r| r.parent.as_ref()))),
                    ("branch", strings(rows.iter().map(|r| Some(&r.branch)))),
                    ("status", strings(rows.iter().map(|r| Some(&r.status)))),
                    ("created_at", counts(rows.iter().map(|r| r.created_at))?),
                ],
                "jobs" => vec![
                    ("id", strings(rows.iter().map(|r| Some(&r.git.run_id)))),
                    ("name", strings(rows.iter().map(|r| r.git.run_message.lines().next()))),
                    (
                        "description",
                        strings(rows.iter().map(|r| Some(r.git.run_message.split_once('\n')?.1))),
                    ),
                    ("status", strings(rows.iter().map(|r| Some(&r.status)))),
                    (
                        "submitted",
                        Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.stats.as_ref()?.submitted_at))),
                    ),
                    ("options", strings(rows.iter().map(|r| r.stats.as_ref()?.options.as_ref()))),
                    (
                        "pinned",
                        Arc::new(BooleanArray::from_iter(
                            rows.iter().map(|r| Some(context.pins.contains(&r.id))),
                        )),
                    ),
                    ("started", counts(rows.iter().map(|r| r.created_at))?),
                    (
                        "targets",
                        strings(
                            rows.iter()
                                .map(|r| serde_json::to_string(&r.targets).map_err(runtime))
                                .collect::<Result<Vec<_>>>()?
                                .into_iter()
                                .map(Some),
                        ),
                    ),
                    ("plan_hash", strings(rows.iter().map(|r| Some(&r.stats.as_ref()?.plan_hash)))),
                    ("branch", strings(rows.iter().map(|r| Some(&r.branch)))),
                    (
                        "finished",
                        Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.stats.as_ref()?.finished_at))),
                    ),
                    ("parent_job", strings(rows.iter().map(|r| r.stats.as_ref()?.retry_of.as_ref()))),
                    ("git_sha", strings(rows.iter().map(|r| Some(&r.git.git_sha)))),
                    ("base_git_sha", strings(rows.iter().map(|r| r.git.base_git_sha.as_ref()))),
                    (
                        "dirty_worktree",
                        Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.git.dirty_worktree)))),
                    ),
                    ("run_message", strings(rows.iter().map(|r| Some(&r.git.run_message)))),
                    ("commit_id", strings(rows.iter().map(|r| Some(&r.id)))),
                    // The target-pruned op snapshot: each retained node and the
                    // executable hash it ran, never the source or bound values.
                    (
                        "ops",
                        strings(
                            rows.iter()
                                .map(|r| serde_json::to_string(&r.ops).map_err(runtime))
                                .collect::<Result<Vec<_>>>()?
                                .into_iter()
                                .map(Some),
                        ),
                    ),
                ],
                "calls" => calls::rows(&rows)?,
                "errors" => calls::errors(&rows)?,
                "logs" => vec![
                    ("job", strings(logs.iter().map(|(i, ..)| Some(&rows[*i].git.run_id)))),
                    ("op", strings(logs.iter().map(|(_, op, _)| Some(op)))),
                    (
                        "worker",
                        strings(logs.iter().map(|(_, _, e)| (!e.worker.is_empty()).then_some(&e.worker))),
                    ),
                    ("process", counts(logs.iter().map(|(_, _, e)| e.process.into()))?),
                    (
                        "stream",
                        strings(
                            logs.iter().map(|(_, _, e)| Some(if e.stderr { "stderr" } else { "stdout" })),
                        ),
                    ),
                    ("line", strings(logs.iter().map(|(_, _, e)| Some(&e.line)))),
                    ("time", counts(logs.iter().map(|(_, _, e)| e.time))?),
                    (
                        "truncated",
                        Arc::new(BooleanArray::from_iter(logs.iter().map(|(_, _, e)| Some(e.truncated)))),
                    ),
                ],
                "workers" => workers::rows(&rows, std::mem::take(&mut context.workers))?,
                _ => return Err(Error::PlanStale),
            }
        }
    };
    RecordBatch::try_from_iter(fields).map_err(runtime)
}
