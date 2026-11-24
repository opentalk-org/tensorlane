//! Tables with writers (`p.table(name, X)`, design §3.3). Each writer is its own definition,
//! keyed by (table, name): a job's client sends the writers it defines, and rows of the
//! table's other writers stay as committed, so two scripts adding different writers never
//! overwrite each other. Writers that copy a table's rows become arms of one view node.

use std::collections::BTreeMap;

use crate::catalog::Catalog;
use fg_core::Result;
use fg_protocol::{GraphSpec, NodeKind, NodeSpec, SourceArm, TableSource, WriterRows};

/// Give every writer of `graph` its rank, and turn the writers that copy a table into arms
/// of one view node per table.
pub async fn resolve_writers(catalog: &Catalog, graph: &mut GraphSpec) -> Result<()> {
    for i in 0..graph.tables.len() {
        let table = graph.tables[i].name.clone();
        let TableSource::Writers { writers } = &mut graph.tables[i].source else {
            continue;
        };
        let id = format!("{table}:sources");
        let mut arms = Vec::new();
        for w in writers.iter_mut() {
            let rank = catalog.reserve_source(&table, &w.name).await? as u64;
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
        let mut inputs: Vec<String> = Vec::new();
        for a in &arms {
            if !inputs.contains(&a.table) {
                inputs.push(a.table.clone());
            }
        }
        graph.nodes.push(NodeSpec {
            id,
            kind: NodeKind::View {
                sql: crate::sql::sources_sql(arms.iter().map(|a| {
                    (
                        a.name.as_str(),
                        a.table.as_str(),
                        a.column.as_deref(),
                        a.rank,
                    )
                })),
                params: BTreeMap::new(),
                store: true,
                inputs,
                sources: arms,
            },
        });
    }
    Ok(())
}

/// Record the writers `graph`'s client defines as the current ones of their tables.
pub async fn record_writers(catalog: &Catalog, graph: &GraphSpec, job: &str) -> Result<()> {
    for t in &graph.tables {
        let TableSource::Writers { writers } = &t.source else {
            continue;
        };
        for w in writers {
            catalog
                .define_source(&t.name, &w.name, &w.name, job)
                .await?;
        }
    }
    Ok(())
}
