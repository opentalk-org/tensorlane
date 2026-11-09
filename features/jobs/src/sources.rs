//! Tables with sources (`t.sources`, design §3.3). Each source is its own definition, keyed
//! by (table, name): a job's client sends the sources it defines, and planning adds the
//! table's other current sources from the catalog, so two scripts adding different sources
//! never overwrite each other. The table becomes a view of all its sources.

use std::collections::BTreeMap;

use fg_catalog::Catalog;
use fg_core::{Error, Result};
use fg_protocol::{GraphSpec, NodeKind, NodeSpec, SourceArm, TableSource, TableSpec};

/// Turn every table with sources in `graph` into a view of its current sources: those the
/// client defines (each keeps the rank it got when first added) and the catalog's others,
/// whose tables are read as committed.
pub(crate) async fn resolve(catalog: &Catalog, graph: &mut GraphSpec) -> Result<()> {
    for i in 0..graph.tables.len() {
        let TableSource::Sources { sources } = &graph.tables[i].source else {
            continue;
        };
        let (table, defined) = (graph.tables[i].name.clone(), sources.clone());
        let mut arms = Vec::new();
        for d in &defined {
            if d.table == table {
                return Err(Error::Definition(format!(
                    "{table}.sources[{:?}] is {table} itself",
                    d.name
                )));
            }
            arms.push(SourceArm {
                name: d.name.clone(),
                table: d.table.clone(),
                rank: catalog.reserve_source(&table, &d.name).await? as u64,
                defined: true,
            });
        }
        for s in catalog.sources(&table).await? {
            if defined.iter().any(|d| d.name == s.name) {
                continue;
            }
            if graph.table(&s.input).is_none() {
                graph.tables.push(TableSpec {
                    name: s.input.clone(),
                    source: TableSource::Existing,
                    columns: Vec::new(),
                    named: !s.input.starts_with('_'),
                    index: Vec::new(),
                    location: None,
                    doc: None,
                    disk_cache: false,
                });
            }
            arms.push(SourceArm {
                name: s.name,
                table: s.input,
                rank: s.rank as u64,
                defined: false,
            });
        }
        if arms.is_empty() {
            graph.tables[i].source = TableSource::Existing;
            let id = format!("{table}:sources");
            for n in &mut graph.nodes {
                if let NodeKind::Graph { inner, .. } = &mut n.kind {
                    inner.retain(|i| *i != id);
                }
            }
            continue;
        }
        arms.sort_by_key(|a| a.rank);
        let mut inputs: Vec<String> = Vec::new();
        for a in &arms {
            if !inputs.contains(&a.table) {
                inputs.push(a.table.clone());
            }
        }
        let id = format!("{table}:sources");
        graph.nodes.push(NodeSpec {
            id: id.clone(),
            kind: NodeKind::View {
                sql: fg_sql::sources_sql(
                    arms.iter()
                        .map(|a| (a.name.as_str(), a.table.as_str(), a.rank)),
                ),
                params: BTreeMap::new(),
                store: true,
                inputs,
                sources: arms,
            },
        });
        graph.tables[i].source = TableSource::Node { node: id };
    }
    Ok(())
}

/// Record the sources `graph`'s client defines as the current ones of their tables.
pub(crate) async fn record(catalog: &Catalog, graph: &GraphSpec, job: &str) -> Result<()> {
    for t in &graph.tables {
        let TableSource::Node { node } = &t.source else {
            continue;
        };
        let Some(NodeKind::View { sources, .. }) = graph.node(node).map(|n| &n.kind) else {
            continue;
        };
        for a in sources.iter().filter(|a| a.defined) {
            catalog
                .define_source(&t.name, &a.name, &a.table, job)
                .await?;
        }
    }
    Ok(())
}
