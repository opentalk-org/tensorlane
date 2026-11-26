//! Tables with writers (`p.table(name, X)`, design §3.3). Each writer is its own definition,
//! keyed by (table, name): a job's client sends the writers it defines, and rows of the
//! table's other writers stay as committed. Writers that copy a table's rows become arms of
//! one view node (kept, `S/sql/writers.rs`).

use std::collections::{BTreeMap, BTreeSet};

use fg_core::Result;
use fg_protocol::{GraphSpec, NodeKind, NodeSpec, SourceArm, TableSource, WriterRows};

use crate::catalog::db::{Catalog, CatalogTx};
use crate::catalog::records::SourceRow;

/// Gives every writer of `graph` its rank, and turns the writers that copy a table into arms
/// of one view node per table.
pub async fn resolve_writers(
    catalog: &Catalog,
    project: &str,
    graph: &mut GraphSpec,
) -> Result<()> {
    for i in 0..graph.tables.len() {
        let table = graph.tables[i].name.clone();
        let TableSource::Writers { writers } = &mut graph.tables[i].source else {
            continue;
        };
        let current = catalog.sources(project, &table).await?;
        let id = format!("{table}:sources");
        let mut arms = Vec::new();
        for w in writers.iter_mut() {
            // plan gap: no planned item reserves a writer's rank (today
            // `Catalog::reserve_source`); a writer already current keeps its rank, a new one
            // takes the next value of the durable counter `source:<table>`, never reused.
            let rank = match current.iter().find(|s| s.name == w.name) {
                Some(s) => s.rank as u64,
                None => {
                    catalog
                        .reserve_block(project, &format!("source:{table}"), 1)
                        .await?
                        .start
                }
            };
            w.rank = Some(rank);
            if let WriterRows::Table { table: t, column } = &w.rows {
                arms.push(SourceArm {
                    name: w.name.clone(),
                    table: t.clone(),
                    column: column.clone(),
                    rank,
                });
                w.rows = WriterRows::Node { node: id.clone() };
            }
        }
        if arms.is_empty() {
            continue;
        }
        arms.sort_by_key(|a| a.rank);
        // Each input once, in rank order.
        let mut seen = BTreeSet::new();
        let inputs: Vec<String> = arms
            .iter()
            .filter(|a| seen.insert(a.table.clone()))
            .map(|a| a.table.clone())
            .collect();
        let sql = crate::sql::rewrite::sources_sql(arms.iter().map(|a| {
            (
                a.name.as_str(),
                a.table.as_str(),
                a.column.as_deref(),
                a.rank,
            )
        }));
        graph.nodes.push(NodeSpec {
            id,
            kind: NodeKind::View {
                sql,
                params: BTreeMap::new(),
                store: true,
                inputs,
                sources: arms,
            },
        });
    }
    Ok(())
}

/// Records the writers `graph`'s client defines as the current ones of their tables, in the
/// job's catalog transaction. Runs after `resolve_writers` (every writer has its rank).
pub async fn record_writers(
    tx: &mut CatalogTx<'_>,
    project: &str,
    graph: &GraphSpec,
    job: &str,
) -> Result<()> {
    for t in &graph.tables {
        let TableSource::Writers { writers } = &t.source else {
            continue;
        };
        for w in writers {
            let no_rank = || {
                fg_core::Error::Definition(format!(
                    "writer {} of {} has no rank; resolve the job's writers first",
                    w.name, t.name
                ))
            };
            let rank = w.rank.ok_or_else(no_rank)?;
            let input = match &w.rows {
                WriterRows::Table { table, column } => match column {
                    Some(c) => format!("{table}.{c}"),
                    None => table.clone(),
                },
                WriterRows::Node { node } => graph
                    .nodes
                    .iter()
                    .find(|n| n.id == *node)
                    .and_then(|n| match &n.kind {
                        NodeKind::View { sources, .. } => sources
                            .iter()
                            .find(|a| a.name == w.name)
                            .map(|a| match &a.column {
                                Some(c) => format!("{}.{c}", a.table),
                                None => a.table.clone(),
                            }),
                        _ => None,
                    })
                    .unwrap_or_else(|| node.clone()),
            };
            let row = SourceRow {
                name: w.name.clone(),
                rank: rank as i64,
                input,
                job: Some(job.to_string()),
            };
            tx.define_source(project, &t.name, &row).await?;
        }
    }
    Ok(())
}
